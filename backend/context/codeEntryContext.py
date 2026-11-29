# file: backend/context/codeEntryContext.py ; version: 36
from __future__ import annotations

from copy import deepcopy
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from backend.llm.llmTypes import LlmQuery
from backend.observation import ObservationFacade, ObservationOwner, ObservationSession
from backend.orchestration.runtime import recordCleanupFailures
from backend.process.context import ProcessFacade
from backend.process.runtime import ProcessRunner, ProcessToolRegistry
from backend.process.capture import ProcessInvocation
from backend.runtime.clock import Clock, SystemClock
from backend.values.committed import ValueState
from backend.workspace.context import WorkspaceFacade
from backend.workspace.runtime import EphemeralWorkspace

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

    from backend.capabilities.runtime import CapabilityHandler, CapabilityRegistry
    from backend.core.immutableValue import ImmutableValue
    from backend.io.managedIo import ManagedIo, ManagedIoTransaction
    from backend.llm.llmTypes import LlmStreamEvent, LlmStreamProvider
    from backend.llm.streamingRuntime import (
        LlmProcessingPipeline,
        LlmProcessingPreview,
        LlmProcessingResult,
        LlmProviderRegistry,
        StreamingLlmResult,
    )
    from backend.orchestration.cancellation import CancellationSignal
    from backend.packs.runtime import DeclaredSourceEntry
    from backend.registration import RegistrationScope
    from backend.values.committed import CommittedValueLayer, CommittedValueTransaction

__all__ = ["CodeEntryContext", "CodeEntryIdentity", "InspectionRefused"]


class InspectionRefused(RuntimeError):
    """A mutating or executing facility was used from an inspection context (CP-5.01)."""


class _IoFacade:
    """Invocation-bound facade over Tertalis-mediated filesystem I/O."""

    def __init__(self, *, io: ManagedIo | ManagedIoTransaction, requireValid: Callable[[], None], readOnly: bool = False) -> None:
        """Binds one managed-I/O view to the owning invocation lifetime."""
        self._io = io
        self._requireValid = requireValid
        self._readOnly = readOnly

    def _requireWritable(self) -> None:
        self._requireValid()
        if self._readOnly:
            raise InspectionRefused("ctx.io is read-only in an inspection context.")

    def observeFile(self, path: str | Path, *, contentHash: bool = False) -> dict[str, object]:
        """Returns JSON-compatible Tertalis source-observation evidence."""
        self._requireValid()
        return self._io.observeFile(path, contentHash=contentHash).snapshot()

    def readObservedText(self, path: str | Path) -> dict[str, object]:
        """Returns exact UTF-8 text together with its source observation."""
        self._requireValid()
        value, observation = self._io.readObservedText(path)
        return {"value": value, "observation": observation.snapshot()}

    def readObservedLines(self, path: str | Path) -> dict[str, object]:
        """Returns exact UTF-8 lines together with their source observation."""
        self._requireValid()
        value, observation = self._io.readObservedLines(path)
        return {"value": value, "observation": observation.snapshot()}

    def readObservedJson(self, path: str | Path) -> dict[str, object]:
        """Returns JSON together with its Tertalis source observation."""
        self._requireValid()
        value, observation = self._io.readObservedJson(path)
        return {"value": value, "observation": observation.snapshot()}

    def readText(self, path: str | Path) -> str:
        """Reads UTF-8 text through the invocation's managed-I/O view."""
        self._requireValid()
        return self._io.readText(path)

    def readJson(self, path: str | Path) -> dict[str, object]:
        """Reads JSON through the invocation's managed-I/O view."""
        self._requireValid()
        return self._io.readJson(path)

    def readLines(self, path: str | Path) -> tuple[str, ...]:
        """Reads UTF-8 lines through the invocation's managed-I/O view."""
        self._requireValid()
        return self._io.readLines(path)

    def writeTextAtomic(self, path: str | Path, text: str) -> None:
        """Requests an atomic text write through the managed-I/O view."""
        self._requireWritable()
        self._io.writeTextAtomic(path, text)

    def writeJsonAtomic(self, path: str | Path, value: object) -> None:
        """Requests an atomic JSON write through the managed-I/O view."""
        self._requireWritable()
        self._io.writeJsonAtomic(path, value)


class _MemoryTransactionFacade:
    """Invocation-bound access to one authoritative Value System transaction."""

    __slots__ = ("_producer", "_register", "_transaction", "_requireValid")

    def __init__(self, *, transaction: CommittedValueTransaction, requireValid: Callable[[], None], register: Callable[["_MemoryTransactionFacade"], None], producer: dict[str, object]) -> None:
        """Binds one speculative transaction to invocation and producer identity."""
        self._transaction = transaction
        self._requireValid = requireValid
        self._register = register
        self._producer = deepcopy(producer)

    def load(self, address: str) -> object:
        """Loads the value currently visible at an address."""
        self._requireValid()
        return self._transaction.load(address)

    def state(self, address: str) -> ValueState:
        """Returns the authority state currently visible at an address."""
        self._requireValid()
        return self._transaction.state(address)

    def metadata(self, address: str) -> dict[str, object] | None:
        """Returns generic Tertalis metadata visible through this transaction."""
        self._requireValid()
        return self._transaction.metadata(address)

    def describe(self, address: str) -> dict[str, object]:
        """Returns generic speculative revision/state/metadata evidence."""
        self._requireValid()
        return self._transaction.describe(address)

    def dependency(self, address: str) -> dict[str, object]:
        """Returns commit-stable identity for a derivation input."""
        self._requireValid()
        return self._transaction.dependency(address)

    def isCurrent(self, address: str, *, state: str, validity: dict[str, object]) -> bool:
        """Returns whether visible authority state matches producer and validity."""
        self._requireValid()
        try:
            expectedState = ValueState(state)
        except (TypeError, ValueError) as err:
            raise ValueError(f"Unsupported Value authority state {state!r}.") from err
        if self._transaction.state(address) is not expectedState:
            return False
        metadata = self._transaction.metadata(address)
        return isinstance(metadata, dict) and metadata.get("formatId") == "tertalis.derived-value-metadata@1" and metadata.get("producer") == self._producer and metadata.get("validity") == validity

    def isReusable(self, address: str, *, validity: dict[str, object]) -> bool:
        """Returns whether PRESENT state matches producer and validity."""
        return self.isCurrent(address, state="present", validity=validity)

    def set(self, address: str, value: object, *, validity: dict[str, object] | None = None, provenance: dict[str, object] | None = None) -> None:
        """Stages a value with producer and derivation metadata."""
        self._requireValid()
        self._transaction.set(address, value, metadata=self._metadata(validity=validity, provenance=provenance))

    def setAbsent(self, address: str, *, validity: dict[str, object] | None = None, provenance: dict[str, object] | None = None) -> None:
        """Stages authoritative absence with derivation metadata."""
        self._requireValid()
        self._transaction.setAbsent(address, metadata=self._metadata(validity=validity, provenance=provenance))

    def invalidate(self, address: str, *, validity: dict[str, object] | None = None, provenance: dict[str, object] | None = None) -> None:
        """Stages invalidation with derivation metadata."""
        self._requireValid()
        self._transaction.invalidate(address, metadata=self._metadata(validity=validity, provenance=provenance))

    def _metadata(self, *, validity: dict[str, object] | None, provenance: dict[str, object] | None) -> dict[str, object]:
        """Builds detached generic metadata for one staged transition."""
        if validity is not None and not isinstance(validity, dict):
            raise TypeError("Value validity metadata must be an object or null.")
        if provenance is not None and not isinstance(provenance, dict):
            raise TypeError("Value provenance metadata must be an object or null.")
        return {"formatId": "tertalis.derived-value-metadata@1", "producer": deepcopy(self._producer), "validity": {} if validity is None else deepcopy(validity), "provenance": {} if provenance is None else deepcopy(provenance)}

    def openTransaction(self) -> "_MemoryTransactionFacade":
        """Opens a nested invocation-owned speculative transaction."""
        self._requireValid()
        facade = _MemoryTransactionFacade(transaction=self._transaction.openTransaction(), requireValid=self._requireValid, register=self._register, producer=self._producer)
        self._register(facade)
        return facade

    def commit(self) -> None:
        """Commits this transaction into its parent authority boundary."""
        self._requireValid()
        self._transaction.commit()

    def abort(self) -> None:
        """Aborts this transaction without publishing staged transitions."""
        self._requireValid()
        self._transaction.abort()


class _MemoryFacade:
    """Invocation-scoped gateway to Application authoritative memory."""

    __slots__ = ("_inspection", "_openedTransactions", "_producer", "_state", "_requireValid")

    def __init__(self, *, state: CommittedValueLayer | CommittedValueTransaction, requireValid: Callable[[], None], producer: dict[str, object], inspection: bool = False) -> None:
        """Binds one visible Value System view to an invocation and producer."""
        self._state = state
        self._requireValid = requireValid
        self._producer = deepcopy(producer)
        self._openedTransactions: list[_MemoryTransactionFacade] = []
        self._inspection = inspection

    def load(self, address: str) -> object:
        """Loads the value currently visible at an address."""
        self._requireValid()
        return self._state.load(address)

    def state(self, address: str) -> ValueState:
        """Returns the authority state currently visible at an address."""
        self._requireValid()
        return self._state.state(address)

    def revisionId(self, address: str) -> int:
        """Returns the visible committed revision identity for an address."""
        self._requireValid()
        return self._state.revisionId(address)

    def metadata(self, address: str) -> dict[str, object] | None:
        """Returns generic Tertalis metadata for the visible revision."""
        self._requireValid()
        return self._state.metadata(address)

    def describe(self, address: str) -> dict[str, object]:
        """Returns generic revision/state/metadata evidence."""
        self._requireValid()
        return self._state.describe(address)

    def dependency(self, address: str) -> dict[str, object]:
        """Returns commit-stable identity for a derivation input."""
        self._requireValid()
        return self._state.dependency(address)

    def isCurrent(self, address: str, *, state: str, validity: dict[str, object]) -> bool:
        """Returns whether visible authority state matches producer and validity."""
        self._requireValid()
        try:
            expectedState = ValueState(state)
        except (TypeError, ValueError) as err:
            raise ValueError(f"Unsupported Value authority state {state!r}.") from err
        if self._state.state(address) is not expectedState:
            return False
        metadata = self._state.metadata(address)
        return isinstance(metadata, dict) and metadata.get("formatId") == "tertalis.derived-value-metadata@1" and metadata.get("producer") == self._producer and metadata.get("validity") == validity

    def isReusable(self, address: str, *, validity: dict[str, object]) -> bool:
        """Returns whether PRESENT state matches producer and validity."""
        return self.isCurrent(address, state="present", validity=validity)

    def openTransaction(self) -> _MemoryTransactionFacade:
        """Opens a nested speculative transaction owned by this invocation."""
        self._requireValid()
        if self._inspection:
            raise InspectionRefused("ctx.memory cannot open transactions in an inspection context.")
        facade = _MemoryTransactionFacade(transaction=self._state.openTransaction(), requireValid=self._requireValid, register=self._openedTransactions.append, producer=self._producer)
        self._openedTransactions.append(facade)
        return facade

    def close(self) -> None:
        """
        Aborts every still-active transaction opened by this invocation.

        Facades are registered in creation order and a child is always created
        after its parent, so reverse order aborts innermost first. Aborts go
        through the internal transaction handles because invocation authority
        has normally already ended when close runs. Transactions the
        capability already committed or aborted are skipped; every real abort
        failure is collected and raised together after all were attempted.
        """
        opened, self._openedTransactions[:] = list(self._openedTransactions), []
        errors: list[BaseException] = []
        for facade in reversed(opened):
            transaction = facade._transaction
            if not transaction.active:
                continue
            try:
                transaction.abort()
            except BaseException as error:  # noqa: BLE001 - collected as cleanup evidence.
                errors.append(error)
        if errors:
            if all(isinstance(error, Exception) for error in errors):
                raise ExceptionGroup("Memory transaction cleanup failed.", errors)
            raise BaseExceptionGroup("Memory transaction cleanup failed.", errors)


class _CapabilityFacade:
    """Invocation-scoped gateway to capability registration and invocation."""

    def __init__(self, *, ownerId: str, registry: CapabilityRegistry, scope: RegistrationScope, invoker: Callable[[str, object | None], object], requireValid: Callable[[], None], allowRegistration: bool) -> None:
        """Binds capability authority to one CodeEntry invocation and owner."""
        self._ownerId = ownerId
        self._registry = registry
        self._scope = scope
        self._invoker = invoker
        self._requireValid = requireValid
        self._allowRegistration = allowRegistration

    def register(self, capabilityId: str, handler: CapabilityHandler) -> None:
        """Registers a capability when this invocation permits registration."""
        self._requireValid()
        if not self._allowRegistration:
            raise RuntimeError("Capability registration is not available in this invocation Context.")
        self._registry.register(self._scope, ownerId=self._ownerId, capabilityId=capabilityId, handler=handler)

    def call(self, capabilityId: str, payload: object | None = None) -> object:
        """Invokes a capability through runtime mediation."""
        self._requireValid()
        return self._invoker(capabilityId, payload)


class _ClockFacade:
    """Invocation-scoped read-only access to the host Clock (CP-11.04)."""

    __slots__ = ("_clock", "_requireValid")

    def __init__(self, *, clock: Clock, requireValid: Callable[[], None]) -> None:
        self._clock = clock
        self._requireValid = requireValid

    def now(self) -> datetime:
        """Returns the host's current aware local datetime."""
        self._requireValid()
        return self._clock.now()

    def monotonic(self) -> float:
        """Returns the host's monotonic seconds."""
        self._requireValid()
        return self._clock.monotonic()


class _InspectionLlmFacade:
    """ctx.llm of an inspection context: every LLM facility is refused (CP-5.01)."""

    __slots__ = ("_requireValid",)

    def __init__(self, *, requireValid: Callable[[], None]) -> None:
        self._requireValid = requireValid

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)

        def refused(*_args, **_kwargs):
            self._requireValid()
            raise InspectionRefused(f"ctx.llm.{name} is not available in an inspection context.")

        return refused


class _CancellationFacade:
    """Invocation-scoped read/check access to the owning execution cancellation signal."""

    def __init__(
        self,
        *,
        signal: CancellationSignal | None,
        requireValid: Callable[[], None],
    ) -> None:
        """Binds cancellation observation to this invocation lifetime."""
        self._signal = signal
        self._requireValid = requireValid

    @property
    def requested(self) -> bool:
        """Reports whether cancellation has been requested for the owning work."""
        self._requireValid()
        return self._signal is not None and self._signal.requested

    def raiseIfRequested(self) -> None:
        """Raises the execution cancellation outcome when a request is active."""
        self._requireValid()
        if self._signal is not None:
            self._signal.raiseIfRequested()


class _LlmFacade:
    """Invocation-scoped gateway to registered LLM providers and processing."""

    def __init__(self, *, ownerId: str, registry: LlmProviderRegistry, scope: RegistrationScope, pipeline: LlmProcessingPipeline, memory: CommittedValueLayer | CommittedValueTransaction, requireValid: Callable[[], None], allowRegistration: bool, cancellationSignal: CancellationSignal | None = None, observationOwner: ObservationOwner | None = None, executionAccess=None, io: ManagedIo | ManagedIoTransaction | None = None) -> None:
        """Binds LLM authority to one CodeEntry invocation and memory view."""
        self._ownerId = ownerId
        self._registry = registry
        self._scope = scope
        self._pipeline = pipeline
        self._memory = memory
        self._requireValid = requireValid
        self._allowRegistration = allowRegistration
        self._cancellationSignal = cancellationSignal
        self._observationOwner = observationOwner
        self._executionAccess = executionAccess
        self._io = io

    def registerProvider(self, name: str, provider: LlmStreamProvider) -> None:
        """Registers an LLM provider when this invocation permits registration."""
        self._requireValid()
        if not self._allowRegistration:
            raise RuntimeError("LLM provider registration is not available in this invocation Context.")
        self._registry.register(self._scope, ownerId=self._ownerId, name=name, provider=provider)

    def profile(self, *, providerName, model=None):
        """Looks up a host-approved profile without granting transition authority."""
        self._requireValid()
        return self._registry.executions.profile(self._registry, self._executionAccess, providerName, model)

    def transitionProfile(self, profile):
        """Requests an explicitly host-granted idle transition; Busy is immediate."""
        self._requireValid()
        return self._registry.executions.transition(self._executionAccess, profile)

    def reserveConversation(self, profile):
        """Reserves exclusive admission without retaining this invocation Context."""
        self._requireValid()
        return self._registry.executions.reserve(self._executionAccess, profile)

    def estimateInputTokens(self, *, providerName, query, model=None, providerOptions=None, session=None):
        """Estimates in the admitted scope, including narrowly granted helper borrowing."""
        self._requireValid()
        if not isinstance(query, LlmQuery):
            raise TypeError("query must be an LlmQuery.")
        return self._pipeline.estimateInputTokens(providerName=providerName, query=query,
            model=model, providerOptions=providerOptions, session=session,
            executionAccess=self._executionAccess, cancellationSignal=self._cancellationSignal)

    def runPreview(self, preview, *, session=None, context=None):
        """Revalidates the exact preview generation with fresh invocation authority."""
        self._requireValid()
        return self._pipeline.runPreview(preview, session=session, context=context,
            executionAccess=self._executionAccess, cancellationSignal=self._cancellationSignal)

    def run(self, *, providerName: str, query: LlmQuery, model: str | None = None, providerOptions: Mapping[str, ImmutableValue] | None = None, streamObserver: Callable[[LlmStreamEvent], None] | None = None, observation: ObservationSession | None = None, session=None, context=None) -> StreamingLlmResult:
        """Runs a query with an optional same-application, single-use observation.

        Invocation authority is required even for independently owned sessions.
        Every pipeline exit stops RUN collection; explicit APPLICATION ownership
        survives. Optional observation never supplies execution authority.
        """
        self._requireValid()
        streamObservation = None if observation is None else observation.forExecution(self._observationOwner)
        try:
            return self._pipeline.run(providerName=providerName, query=query, model=model, providerOptions=providerOptions, streamObserver=streamObserver, cancellationSignal=self._cancellationSignal, executionAccess=self._executionAccess, session=session, context=context, streamObservation=streamObservation)
        finally:
            if observation is not None:
                observation.finishExecution()

    def prepareProcessing(self, *, memoryKey: str, inputValue: object, buildQueryItemsCapabilityId: str, buildQueryCapabilityId: str, providerName: str, model: str | None = None, providerOptions: Mapping[str, ImmutableValue] | None = None, filterQueryItemsCapabilityId: str | None = None, session=None, context=None) -> LlmProcessingPreview:
        """Prepares the exact model-facing query without provider inference."""
        self._requireValid()
        return self._pipeline.prepareProcessing(memoryKey=memoryKey, inputValue=inputValue, buildQueryItemsCapabilityId=buildQueryItemsCapabilityId, buildQueryCapabilityId=buildQueryCapabilityId, filterQueryItemsCapabilityId=filterQueryItemsCapabilityId, providerName=providerName, model=model, providerOptions=providerOptions, memoryView=self._memory, cancellationSignal=self._cancellationSignal, executionAccess=self._executionAccess, session=session, context=context, ioView=self._io)

    def runProcessing(self, *, memoryKey: str, inputValue: object, buildQueryItemsCapabilityId: str, buildQueryCapabilityId: str, providerName: str, model: str | None = None, providerOptions: Mapping[str, ImmutableValue] | None = None, filterQueryItemsCapabilityId: str | None = None, completionCapabilityId: str | None = None, completionInput: object | None = None, streamObserver: Callable[[LlmStreamEvent], None] | None = None, observation: ObservationSession | None = None, session=None, context=None) -> LlmProcessingResult:
        """Runs transactional processing with optional same-application observation.

        RUN collection ends after completion/transaction work, on every exit.
        The recorded stream outcome describes only the provider span and may
        differ from the eventual ProcessingRun or Job outcome.
        """
        self._requireValid()
        streamObservation = None if observation is None else observation.forExecution(self._observationOwner)
        try:
            return self._pipeline.runProcessing(memoryKey=memoryKey, inputValue=inputValue, buildQueryItemsCapabilityId=buildQueryItemsCapabilityId, buildQueryCapabilityId=buildQueryCapabilityId, filterQueryItemsCapabilityId=filterQueryItemsCapabilityId, completionCapabilityId=completionCapabilityId, completionInput=completionInput, providerName=providerName, model=model, providerOptions=providerOptions, streamObserver=streamObserver, memoryView=self._memory, cancellationSignal=self._cancellationSignal, executionAccess=self._executionAccess, session=session, context=context, streamObservation=streamObservation, ioView=self._io)
        finally:
            if observation is not None:
                observation.finishExecution()


class _PacksFacade:
    """Read-only view of recorded non-executed CodeEntries of active Packs."""

    def __init__(self, *, declaredEntries: Callable[[str], tuple[DeclaredSourceEntry, ...]] | None, requireValid: Callable[[], None]) -> None:
        """Binds an optional loader query and the owning context's validity check."""
        self._declaredEntries = declaredEntries
        self._requireValid = requireValid

    def declaredEntries(self, entryFormat: str) -> tuple[DeclaredSourceEntry, ...]:
        """Returns the immutable declared entries of one format, in activation order."""
        self._requireValid()
        if self._declaredEntries is None:
            return ()
        return self._declaredEntries(entryFormat)


@dataclass(frozen=True, slots=True)
class CodeEntryIdentity:
    """Runtime and implementation identity of one loaded CodeEntry instance."""

    applicationId: str
    applicationRunId: str
    packId: str
    packVersion: str
    codeEntryId: str
    codeEntryInstanceId: str
    sourceSha256: str
    implementationFormat: str
    implementationId: str

    def producerSnapshot(self) -> dict[str, object]:
        """Returns stable producer identity suitable for persisted Value metadata."""
        return {"packId": self.packId, "packVersion": self.packVersion, "codeEntryId": self.codeEntryId, "sourceSha256": self.sourceSha256, "implementationFormat": self.implementationFormat, "implementationId": self.implementationId}


class CodeEntryContext:
    """Fresh invocation-scoped gateway supplied to Pack CodeEntry code."""

    def __init__(self, *, identity: CodeEntryIdentity, packRoot: Path, io: ManagedIo | ManagedIoTransaction, capabilities: CapabilityRegistry, llmProviders: LlmProviderRegistry, llmPipeline: LlmProcessingPipeline, memory: CommittedValueLayer | CommittedValueTransaction, registrationScope: RegistrationScope, config: dict[str, object], capabilityInvoker: Callable[[str, object | None], object], process: ProcessFacade | None = None, workspace: EphemeralWorkspace | None = None, allowRegistration: bool = False, cancellationSignal: CancellationSignal | None = None, observationOwner: ObservationOwner | None = None, executionAccess=None, declaredEntries: Callable[[str], tuple[DeclaredSourceEntry, ...]] | None = None, clock: Clock | None = None, inspection: bool = False) -> None:
        """Creates one call-specific authority context from runtime-owned facilities.

        Production ApplicationRuntime construction supplies process authority and
        an invocation-owned ephemeral workspace explicitly. Low-level direct
        construction defaults to deny-all process authority and still receives a
        private workspace so no ambient filesystem write authority is implied.

        An inspection context (CP-5.01) can load and describe memory but not open
        transactions, has read-only IO and no LLM facilities; the caller supplies
        deny-all process authority, no execution access and no registration.
        """
        self.inspection = inspection
        self.identity = identity
        self.packRoot = packRoot
        self.config = deepcopy(config)
        self._valid = True
        self._executionAccess = executionAccess
        self._workspace = workspace or EphemeralWorkspace()
        self.io = _IoFacade(io=io, requireValid=self.requireValid, readOnly=inspection)
        self.workspace = WorkspaceFacade(workspace=self._workspace, requireValid=self.requireValid)
        self.process = process or ProcessFacade(runner=ProcessRunner(ProcessToolRegistry()), requireValid=self.requireValid)
        self._processInvocation = ProcessInvocation(identity, cancellationSignal, self._workspace)
        self.process._bind(self._processInvocation)
        self.memory = _MemoryFacade(state=memory, requireValid=self.requireValid, producer=identity.producerSnapshot(), inspection=inspection)
        self.cancellation = _CancellationFacade(signal=cancellationSignal, requireValid=self.requireValid)
        self.capabilities = _CapabilityFacade(ownerId=identity.codeEntryInstanceId, registry=capabilities, scope=registrationScope, invoker=capabilityInvoker, requireValid=self.requireValid, allowRegistration=allowRegistration)
        self.observations = ObservationFacade(observationOwner, self.requireValid)
        self.packs = _PacksFacade(declaredEntries=declaredEntries, requireValid=self.requireValid)
        self.clock = _ClockFacade(clock=SystemClock() if clock is None else clock, requireValid=self.requireValid)
        if inspection:
            self.llm = _InspectionLlmFacade(requireValid=self.requireValid)
        else:
            self.llm = _LlmFacade(ownerId=identity.codeEntryInstanceId, registry=llmProviders, scope=registrationScope, pipeline=llmPipeline, memory=memory, requireValid=self.requireExecution, allowRegistration=allowRegistration, cancellationSignal=cancellationSignal, observationOwner=observationOwner, executionAccess=executionAccess, io=io)

    def requireExecution(self):
        """Compose sticky process quarantine with existing invocation/LLM authority."""
        self.requireValid()
        self.process._runner.requireReady()

    def requireValid(self) -> None:
        """Rejects use after Tertalis has ended this invocation turn."""
        if not self._valid:
            raise RuntimeError("CodeEntryContext is no longer valid.")

    def invalidate(self) -> None:
        """Ends invocation authority and releases invocation-owned resources."""
        if not self._valid:
            return
        primary = sys.exception()
        self._valid = False
        self._processInvocation.valid.clear()
        if self.process._prepared is not None and not self.process._prepared._used:
            self.process._prepared._environment = None
        self.process._prepared = None
        errors = []
        actions = [self.observations.close, self.memory.close, self._workspace.close]
        if self._executionAccess is not None:
            actions.insert(0, self._executionAccess.close)
        for action in actions:
            try:
                action()
            except BaseException as error:
                errors.append(error)
        if errors:
            # Execution-owned evidence first: it survives a caught exception,
            # nested invocations and the raise paths below (CP-8.01).
            recordCleanupFailures(errors)
            if primary is not None:
                try:
                    primary.invocationCleanupFailed = True
                    primary.invocationCleanupErrors = tuple(getattr(primary, "invocationCleanupErrors", ())) + tuple(errors)
                except BaseException:
                    pass
            else:
                critical = next((e for e in errors if not isinstance(e, Exception)), None)
                if critical is not None:
                    raise critical
                raise ExceptionGroup("Invocation cleanup failed.", errors)
