# file: backend/application/applicationRuntime.py ; version: 37
from __future__ import annotations

from contextlib import suppress
from copy import deepcopy
import threading
import time
from contextvars import ContextVar
from dataclasses import dataclass
from threading import RLock
from typing import TYPE_CHECKING

from backend.application.runtime import Application, ApplicationRun, ApplicationRunState
from backend.capabilities.runtime import CapabilityRegistry
from backend.application.executionScope import ExecutionAdmissionRefused, currentExecutionScope
from backend.context.codeEntryContext import CodeEntryContext, CodeEntryIdentity, InspectionRefused
from backend.io.managedIo import ManagedIo, ManagedIoTransaction
from backend.llm.executionSessions import helperCancellation, lifetimeBoundary, jobExecutionBoundary, noteJobMutation
from backend.llm.providerComposition import (invocationBoundary, requireNoPendingComposition,
    requireReady, requireInvocationEntry, hasLifecycleWork, finishBrokerEffects)
from backend.runtime.executionResources import ExecutionResourceService
from backend.llm.streamingRuntime import LlmProcessingPipeline, LlmProviderRegistry
from backend.observation import ObservationService
from backend.orchestration.cancellation import CancellationSignal, ExecutionCancelled
from backend.orchestration.runtime import (InvocationCleanupFailed, Job, JobAuthority, JobCleanupEvidence,
    JobCleanupFailed, JobState, OrchestrationUnit, OrchestrationUnitOutcome, cleanupEvidenceScope,
    dispatchBoundary, jobDispatchBoundary)
from backend.packs.runtime import PackLoader, PackResolver
from backend.process.configuration import processToolDefinitionsFromConfig
from backend.process.context import ProcessFacade
from backend.process.runtime import ProcessRunner, ProcessToolRegistry
from backend.process.capture import processJobScope
from backend.registration import RegistrationScope
from backend.save import ApplicationStore, LoadedApplicationSave, SaveBundle
from backend.runtime.clock import Clock, SystemClock
from backend.tracing import Tracer, TraceSinkDestination

if TYPE_CHECKING:
    from pathlib import Path

    from backend.values.committed import CommittedValueLayer, CommittedValueTransaction

__all__ = ["ApplicationRunTerminationIncomplete", "ApplicationRunUnsafe", "ApplicationRuntime",
           "DEFAULT_TERMINATION_TIMEOUT", "TerminationOutcome", "isIncompleteCleanup"]

DEFAULT_TERMINATION_TIMEOUT = 30.0
# The runtimes whose inspection is in flight in this context (nested inspections
# of the same runtime belong to the outer one; other runtimes are unaffected).
_inInspection: ContextVar[frozenset] = ContextVar("tertalis.application.inInspection", default=frozenset())
# The runtimes whose termination or cleanup this context owns (S5-R1).
_terminating: ContextVar[frozenset] = ContextVar("tertalis.application.terminating", default=frozenset())


def isIncompleteCleanup(error: BaseException) -> bool:
    """
    Whether a cleanup error means teardown is incomplete and must stay
    retryable (pending LLM/resource/process cleanup, incomplete termination),
    as opposed to a completed teardown that reports ordinary hook errors.
    """
    from backend.llm.errors import LlmExecutionCleanupError
    from backend.process.capture import ProcessCleanupPendingError
    from backend.runtime.executionResources import ResourceCleanupError
    if isinstance(error, BaseExceptionGroup):
        return any(isIncompleteCleanup(inner) for inner in error.exceptions)
    return isinstance(error, (LlmExecutionCleanupError, ProcessCleanupPendingError, ResourceCleanupError,
                              ApplicationRunTerminationIncomplete))


@dataclass(frozen=True, slots=True)
class TerminationOutcome:
    """
    Result of the termination contract's execution phase (CP-16): complete
    means the executor (if any) is stopped, inspection admission is closed and
    no inspection is in flight, so destructive cleanup may run. Incomplete
    means nothing destructive ran and the runtime keeps its ownership.
    """

    complete: bool
    reason: str = ""
    executorOutcome: object | None = None


class ApplicationRunTerminationIncomplete(RuntimeError):
    """Termination could not complete within its timeout; nothing destructive ran (CP-16.03)."""

    def __init__(self, outcome: TerminationOutcome) -> None:
        self.outcome = outcome
        super().__init__(f"ApplicationRun termination is incomplete: {outcome.reason}")


class ApplicationRunUnsafe(RuntimeError):
    """
    Refuses new authority-bearing work after a Job ended with unresolved or
    partially accepted authority (CP-8.02): Jobs, every mediated capability
    invocation, SaveBundle capture and save. There is no automatic recovery:
    the ApplicationRun can be inspected (unsafeAuthority, lastJob, host-side
    reads of committed state, which are not reconciled) and terminated. job is the
    Job whose disposition made the run unsafe, or None when the authority is
    unknown without a terminal culprit (for example an executor worker
    failure); evidence then describes it.
    """

    def __init__(self, job: Job | None = None, evidence: dict[str, object] | None = None) -> None:
        self.job = job
        self.evidence = evidence
        if job is not None:
            what = f"Job {job.jobId} ended with authority {job.authority}"
        else:
            kind = None if evidence is None else evidence.get("kind")
            jobId = None if evidence is None else evidence.get("jobId")
            what = f"authority is unknown ({kind}; Job {jobId})"
        super().__init__(
            f"ApplicationRun is unsafe: {what}; "
            "no further Jobs, capability invocations or saves are admitted.",
        )


class ApplicationRuntime:
    """
    Live Tertalis execution environment for exactly one ApplicationRun.

    Tracing is evidence only. Trace publication or tracer-close failures are
    deliberately isolated here so loss of observability cannot alter runtime
    lifecycle, capability execution, Job outcome, or authoritative state.

    Host-configured process tools are resolved once for this ApplicationRun and
    exposed to CodeEntry calls only through invocation-bound ``ctx.process``.
    """

    def __init__(
        self,
        *,
        appPackId: str | None = None,
        application: Application | None = None,
        saveBundle: SaveBundle | None = None,
        applicationStore: ApplicationStore | None = None,
        packResolver: PackResolver,
        config: dict[str, object] | None = None,
        tracer: Tracer | None = None,
        observationService: ObservationService | None = None,
        llmExecutionBindings=None,
        providerComposers=(),
        executionResourceService=None,
        clock: Clock | None = None,
    ) -> None:
        """
        Creates one ApplicationRun and its mediated runtime services.

        Args:
            appPackId: Defining AppPack identity when creating a new Application.
            application: Existing in-memory Application to run.
            saveBundle: Durable Application snapshot to restore instead.
            applicationStore: Optional durable store used by saveApplication().
            packResolver: Resolver used by this run's PackLoader.
            config: Detached host/application runtime configuration.
            tracer: Optional externally owned tracer.
            observationService: Host-owned shared observation composition. When
                omitted, a standalone runtime composes inactive local observation.

        Raises:
            ValueError: If mutually exclusive or inconsistent Application inputs
                are supplied, or a new Application has no valid AppPack ID.
            TypeError: If the supplied store or resolver has the wrong type, or
                process-tool configuration is structurally invalid.

        """
        if application is not None and saveBundle is not None:
            raise ValueError("ApplicationRuntime accepts either application or saveBundle, not both.")
        if application is not None and appPackId is not None and application.appPackId != appPackId:
            raise ValueError("ApplicationRuntime appPackId does not match supplied Application.")
        if saveBundle is not None and appPackId is not None and saveBundle.appPackId != appPackId:
            raise ValueError("ApplicationRuntime appPackId does not match supplied SaveBundle.")

        if applicationStore is not None and not isinstance(applicationStore, ApplicationStore):
            raise TypeError("applicationStore must be an ApplicationStore.")
        if not isinstance(packResolver, PackResolver):
            raise TypeError("packResolver must be a PackResolver.")
        self._applicationStore = applicationStore
        self._saveBundle = saveBundle
        if saveBundle is None:
            if application is None:
                if type(appPackId) is not str or not appPackId:
                    raise ValueError("ApplicationRuntime requires appPackId when creating a new Application.")
                resolvedApplication = Application.new(appPackId=appPackId)
            else:
                resolvedApplication = application
        else:
            resolvedApplication = Application(
                appPackId=saveBundle.appPackId,
                applicationId=saveBundle.applicationId,
                committedState=saveBundle.restoreCommittedState(),
                saveBundleId=saveBundle.saveBundleId,
                durableGeneration=saveBundle.generation,
            )

        if clock is not None and not isinstance(clock, Clock):
            raise TypeError("clock must be a Clock.")
        self.clock = SystemClock() if clock is None else clock
        self.applicationRun = ApplicationRun(application=resolvedApplication)
        self.io = ManagedIo()
        self.capabilities = CapabilityRegistry()
        self.llmProviders = LlmProviderRegistry()
        self.llmExecutions = llmExecutionBindings if llmExecutionBindings is not None else self.llmProviders.executions
        self.llmProviders.executions = self.llmExecutions
        self.providerComposers = tuple(providerComposers)
        self._ownsExecutionResources = executionResourceService is None
        self.executionResources = executionResourceService or ExecutionResourceService()
        self._compositionAttempt = None
        self._admissionLane = RLock()
        self._invocationAdmissions = {}
        self._cleanupAdmissions = set()
        self._shutdownAdmission = False
        self._unloadAdmission = False
        self._llmOwners = {}
        self.lastLlmCleanup = ()
        self._llmClosePrepared = False
        self._config = {} if config is None else deepcopy(config)
        self.processTools = ProcessToolRegistry(processToolDefinitionsFromConfig(self._config))
        self.processRunner = ProcessRunner(self.processTools)
        self._codeEntries: dict[str, tuple[CodeEntryIdentity, Path]] = {}
        self._lane = RLock()
        self._initializing = False
        self._ownsTracer = tracer is None
        self._tracerClosed = False
        self._closed = False
        self._unsafeJob: Job | None = None
        self._unsafeEvidence: dict[str, object] | None = None
        self._unsafeLock = RLock()
        self._lastJob: Job | None = None
        self._executor = None
        # Termination contract (CP-16): one owner for the execution phase.
        self._termination = threading.Condition()
        self._terminationState = "live"  # live | terminating | drained | incomplete
        self._terminationOwner: int | None = None
        self._terminationOutcome: TerminationOutcome | None = None
        self._notificationReported = False
        self._pendingNotification: BaseException | None = None
        self._cleanupOwner: int | None = None
        # Inspection admission and draining (S4-R4).
        self._inspections = threading.Condition()
        self._inspectionsOpen = True
        self._inspectionsInFlight = 0
        self.tracer = tracer or Tracer(origin="tertalis.runtime", destinations=(TraceSinkDestination(),))
        self.llmPipeline = LlmProcessingPipeline(
            providers=self.llmProviders,
            state=self.applicationRun.application.committedState,
            # Helpers run with the owning invocation's memory and IO views (S4-R1a).
            capabilityInvoker=lambda capabilityId, payload=None, memoryView=None, ioView=None: self._invokeTrustedCapability(
                capabilityId,
                payload,
                memoryView=memoryView, ioView=ioView, cancellationSignal=helperCancellation(),
            ),
            trace=lambda reason, attributes: self.trace(reason, attributes=attributes),
        )
        self._observationService = observationService if observationService is not None else ObservationService()
        self._observationOwner = self._observationService.owner()
        self.packLoader = PackLoader(runtime=self, resolver=packResolver)

    @property
    def config(self) -> dict[str, object]:
        """Returns a detached copy of this ApplicationRun's configuration."""
        return deepcopy(self._config)

    @property
    def acceptedSaveBundle(self) -> SaveBundle | None:
        """Returns this Application's currently accepted immutable SaveBundle generation."""
        return self._saveBundle

    @classmethod
    def loadApplication(
        cls,
        *,
        applicationStore: ApplicationStore,
        appPackId: str,
        applicationId: str,
        packResolver: PackResolver,
        config: dict[str, object] | None = None,
        tracer: Tracer | None = None,
        observationService: ObservationService | None = None,
        llmExecutionBindings=None,
        providerComposers=(),
        executionResourceService=None,
        clock: Clock | None = None,
    ) -> tuple[ApplicationRuntime, LoadedApplicationSave]:
        """
        Creates a fresh ApplicationRuntime from one durable Application root snapshot.

        Loading restores only the SaveBundle's committed root. No transaction
        hierarchy exists in the new runtime. AppPack lifecycle hooks are a later
        layer above this storage operation.
        """
        if not isinstance(applicationStore, ApplicationStore):
            raise TypeError("applicationStore must be an ApplicationStore.")
        loaded = applicationStore.load(appPackId=appPackId, applicationId=applicationId)
        runtime = cls(
            saveBundle=loaded.bundle,
            applicationStore=applicationStore,
            packResolver=packResolver,
            config=config,
            tracer=tracer,
            observationService=observationService, llmExecutionBindings=llmExecutionBindings,
            providerComposers=providerComposers, executionResourceService=executionResourceService,
            clock=clock,
        )
        runtime.applicationRun.application.durableGeneration = loaded.durableGeneration
        return runtime, loaded

    def _nextSaveBundleCandidate(self) -> SaveBundle:
        """Captures root state without advancing accepted persistence identity."""
        if self._saveBundle is None:
            return SaveBundle.create(
                appPackId=self.applicationRun.application.appPackId,
                applicationId=self.applicationRun.application.applicationId,
                committedState=self.applicationRun.application.committedState,
            )
        if (
            self._saveBundle.appPackId != self.applicationRun.application.appPackId
            or self._saveBundle.applicationId != self.applicationRun.application.applicationId
        ):
            raise RuntimeError("Bound SaveBundle Application identity no longer matches ApplicationRun.")
        application = self.applicationRun.application
        durableGeneration = application.durableGeneration
        if durableGeneration is None:
            durableGeneration = self._saveBundle.generation
        targetGeneration = durableGeneration + 1
        if targetGeneration == self._saveBundle.generation + 1:
            return self._saveBundle.nextGeneration(committedState=application.committedState)
        return self._saveBundle.advanceToGeneration(
            generation=targetGeneration,
            committedState=application.committedState,
        )

    def _acceptSaveBundle(self, bundle: SaveBundle) -> None:
        """Accepts an already captured or published SaveBundle identity."""
        self._saveBundle = bundle
        application = self.applicationRun.application
        application.saveBundleId = bundle.saveBundleId
        application.durableGeneration = bundle.generation

    def saveApplication(self, applicationStore: ApplicationStore | None = None) -> SaveBundle:
        """
        Persists exactly one snapshot of the current authoritative root.

        Filesystem publication is attempted before the runtime accepts the new
        SaveBundle generation. A failed publication therefore leaves the
        runtime's accepted durable generation unchanged and retryable.
        """
        with self._lane:
            # Never accept or publish a known-inconsistent checkpoint; the
            # last accepted generation and durable data stay as they are.
            self.requireAuthoritySafe()
            store = applicationStore or self._applicationStore
            if store is None:
                raise RuntimeError("ApplicationRuntime has no ApplicationStore bound for persistence.")
            if not isinstance(store, ApplicationStore):
                raise TypeError("applicationStore must be an ApplicationStore.")

            candidate = self._nextSaveBundleCandidate()
            if self._saveBundle is None:
                store.createApplication(candidate)
            else:
                store.publish(candidate)
            self._applicationStore = store
            self._acceptSaveBundle(candidate)
            return candidate

    def captureSaveBundle(self) -> SaveBundle:
        """
        Captures the next in-memory SaveBundle generation for this Application.

        The returned bundle protects committed state at the instant of capture.
        This method does not claim filesystem or persistent-I/O publication;
        storage authority remains a separate boundary.

        When this host was loaded from a SaveBundle, capture preserves that
        saveBundleId and advances its generation. For a new Application, the
        first capture establishes generation 1 of a new SaveBundle identity.
        """
        with self._lane:
            self.requireAuthoritySafe()
            bundle = self._nextSaveBundleCandidate()
            self._acceptSaveBundle(bundle)
            return bundle

    def trace(
        self,
        reason: str,
        *,
        message: str = "",
        attributes: dict[str, object] | None = None,
        level: str = "info",
    ) -> bool:
        """Attempts to emit runtime evidence without affecting execution semantics."""
        try:
            self.tracer.emitEvent(
                domain="runtime",
                level=level,
                message=message,
                label=reason,
                attributes={} if attributes is None else attributes,
            )
        except Exception:  # noqa: BLE001 - tracing failure must not alter runtime semantics.
            return False
        return True

    def beginInitialization(self) -> None:
        """Opens the initialization phase for a fresh ApplicationRun."""
        with self._lane:
            if self.applicationRun.state is not ApplicationRunState.CREATED:
                raise RuntimeError("Runtime initialization requires a newly created ApplicationRun.")
            if self._initializing:
                raise RuntimeError("Runtime initialization is already active.")
            self._initializing = True
            self.trace(
                "application-run-initialization-started",
                attributes={
                    "applicationId": self.applicationRun.application.applicationId,
                    "applicationRunId": self.applicationRun.applicationRunId,
                },
            )

    def abortInitialization(self) -> None:
        """Ends an active initialization phase without starting the run."""
        with self._lane:
            if not self._initializing:
                return
            self._initializing = False
            self.trace(
                "application-run-initialization-aborted",
                attributes={
                    "applicationId": self.applicationRun.application.applicationId,
                    "applicationRunId": self.applicationRun.applicationRunId,
                },
                level="warning",
            )

    def start(self) -> None:
        """Starts the initialized ApplicationRun and closes initialization."""
        with self._lane:
            self.applicationRun.start()
            self._initializing = False
            self.trace(
                "application-run-started",
                attributes={
                    "applicationId": self.applicationRun.application.applicationId,
                    "applicationRunId": self.applicationRun.applicationRunId,
                },
            )

    def terminationParticipation(self) -> str | None:
        """
        Why the current caller cannot wait for this run's termination, if it
        cannot (S5-R1): it is this run's executor worker, it is inside an
        in-flight inspection of this run, or it is (inside) this run's own
        termination or cleanup owner. Such callers get an incomplete outcome
        at once instead of waiting on themselves.
        """
        if id(self) in _inInspection.get():
            return "called from an in-flight inspection of this run"
        if id(self) in _terminating.get():
            return "called from inside this run's own termination"
        executor = self._executor
        thread = None if executor is None else executor._thread
        if thread is not None and thread is threading.current_thread():
            return "called from this run's executor worker"
        me = threading.get_ident()
        with self._termination:
            if me in (self._terminationOwner, self._cleanupOwner):
                return "called by this run's own termination owner"
        return None

    def terminateExecution(self, timeout: float | None = None) -> TerminationOutcome:
        """
        The termination contract's execution phase (CP-16.02/16.03). Exactly one
        caller owns it: the first caller closes inspection admission, stops the
        executor (if any) and drains in-flight inspections; concurrent callers
        wait for that outcome within their own timeout. A complete outcome is
        sticky; after an incomplete one the next caller becomes the owner and
        retries. Nothing destructive happens here. A caller that participates
        in this run's execution (see terminationParticipation) gets an
        incomplete outcome at once.

        The timeout bounds this phase only; the cleanup that follows in
        stop/close/terminate takes the run lane as it always did.
        """
        timeout = DEFAULT_TERMINATION_TIMEOUT if timeout is None else max(0.0, float(timeout))
        deadline = time.monotonic() + timeout
        participation = self.terminationParticipation()
        if participation is not None:
            with self._termination:
                if self._terminationState == "drained":
                    return self._terminationOutcome
            return TerminationOutcome(False, participation)
        me = threading.get_ident()
        with self._termination:
            while True:
                if self._terminationState == "drained":
                    return self._terminationOutcome
                if self._terminationState != "terminating":
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._termination.wait(remaining):
                    if self._terminationState == "terminating":
                        return TerminationOutcome(False, "another caller is still terminating this run")
            self._terminationState = "terminating"
            self._terminationOwner = me
        outcome: TerminationOutcome | None = None
        token = _terminating.set(_terminating.get() | {id(self)})
        try:
            outcome = self._drainExecution(deadline)
        finally:
            _terminating.reset(token)
            with self._termination:
                notification = None if outcome is None else getattr(outcome.executorOutcome, "notificationError", None)
                if notification is not None and self._pendingNotification is None and not self._notificationReported:
                    # Kept across incomplete attempts until reported (S5-R3).
                    self._pendingNotification = notification
                if outcome is not None and outcome.complete:
                    self._terminationState = "drained"
                    self._terminationOutcome = outcome
                else:
                    self._terminationState = "incomplete"
                self._terminationOwner = None
                self._termination.notify_all()
        self.trace("application-run-execution-terminated" if outcome.complete
                   else "application-run-termination-incomplete",
                   attributes={"applicationRunId": self.applicationRun.applicationRunId, "reason": outcome.reason})
        return outcome

    def _drainExecution(self, deadline: float) -> TerminationOutcome:
        with self._inspections:
            self._inspectionsOpen = False
        executorOutcome = None
        executor = self._executor
        if executor is not None:
            executorOutcome = executor.stop(max(0.0, deadline - time.monotonic()), raiseCritical=False)
            if not executorOutcome.complete:
                return TerminationOutcome(False, f"executor stop incomplete: {executorOutcome.reason}", executorOutcome)
        with self._inspections:
            drained = self._inspections.wait_for(lambda: self._inspectionsInFlight == 0,
                                                 max(0.0, deadline - time.monotonic()))
        if not drained:
            return TerminationOutcome(False, "an inspection is still in flight", executorOutcome)
        return TerminationOutcome(True, "execution stopped", executorOutcome)

    def _requireTermination(self, timeout: float | None) -> TerminationOutcome:
        outcome = self.terminateExecution(timeout)
        if not outcome.complete:
            raise ApplicationRunTerminationIncomplete(outcome)
        return outcome

    def takeTerminationNotification(self) -> BaseException | None:
        """
        Claims, once, the critical done-callback failure recorded while the
        executor stopped (in any attempt, complete or not). A host that owns a
        larger teardown claims it before that teardown and either raises it
        after the teardown completed or gives it back with
        restoreTerminationNotification when the teardown is incomplete.
        """
        with self._termination:
            error = self._pendingNotification
            if error is None or self._notificationReported:
                return None
            self._notificationReported = True
            self._pendingNotification = None
            return error

    def restoreTerminationNotification(self, error: BaseException | None) -> None:
        """Returns a claimed, unreported notification after an incomplete teardown."""
        if error is None:
            return
        with self._termination:
            self._notificationReported = False
            self._pendingNotification = error

    def _ownedCleanup(self, deadline: float, cleanup) -> None:
        """
        Runs one cleanup (stop or close) as the run's single cleanup owner
        (S5-R2): concurrent stop/close/terminate callers are serialized, including
        their LLM preflight, within their own deadline; a later close after a
        stop still performs the close upgrade. A cleanup that is incomplete
        (retryable) keeps the notification pending; a completed one (also with
        ordinary hook errors) reports it once, after the cleanup.
        """
        reason = self.acquireCleanupOwnership(deadline)
        if reason is not None:
            raise ApplicationRunTerminationIncomplete(TerminationOutcome(False, reason))
        token = _terminating.set(_terminating.get() | {id(self)})
        try:
            try:
                cleanup()
            except BaseException as cleanupError:
                if isIncompleteCleanup(cleanupError):
                    raise
                error = self.takeTerminationNotification()
                if error is None:
                    raise
                error.add_note(f"Cleanup after termination also reported: {cleanupError!r}")
                raise error from cleanupError
            error = self.takeTerminationNotification()
            if error is not None:
                error.add_note("Raised by a done callback while the executor stopped; termination completed.")
                raise error
        finally:
            _terminating.reset(token)
            self.releaseCleanupOwnership()

    def acquireCleanupOwnership(self, deadline: float) -> str | None:
        """
        Becomes this run's single cleanup owner, waiting until deadline. Returns
        None on success, otherwise why not (re-entry by the owner itself, or
        another owner still live). A host acquires it before its LLM/resource
        preflight and registry work, and never while holding its own lane
        (S5-R2a); it then cleans up with closeAsCleanupOwner().
        """
        me = threading.get_ident()
        with self._termination:
            while self._cleanupOwner is not None:
                if self._cleanupOwner == me:
                    return "cleanup re-entered by its own owner"
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._termination.wait(remaining):
                    if self._cleanupOwner is not None:
                        return "another caller is still cleaning up this run"
            self._cleanupOwner = me
        return None

    def releaseCleanupOwnership(self) -> None:
        """Ends cleanup ownership held by the calling thread."""
        with self._termination:
            if self._cleanupOwner == threading.get_ident():
                self._cleanupOwner = None
                self._termination.notify_all()

    def ownsCleanup(self) -> bool:
        with self._termination:
            return self._cleanupOwner == threading.get_ident()

    def closeAsCleanupOwner(self) -> None:
        """
        The close cleanup for a caller that already owns cleanup (a host inside
        its own preflight-protected teardown). Requires a complete execution
        phase. Notifications are left to that owner.
        """
        if not self.ownsCleanup():
            raise RuntimeError("closeAsCleanupOwner requires the calling thread to own this run's cleanup.")
        outcome = self.terminateExecution(0)
        if not outcome.complete:
            raise ApplicationRunTerminationIncomplete(outcome)
        token = _terminating.set(_terminating.get() | {id(self)})
        try:
            self._closeRun(_deferLlmClose=True)
        finally:
            _terminating.reset(token)

    def _deadline(self, timeout: float | None) -> float:
        return time.monotonic() + (DEFAULT_TERMINATION_TIMEOUT if timeout is None else max(0.0, float(timeout)))

    def terminate(self, timeout: float | None = None) -> TerminationOutcome:
        """
        Full termination (CP-16.01): the execution phase, then the existing close
        cleanup under the single cleanup owner. Raises
        ApplicationRunTerminationIncomplete, with nothing destructive done, when
        the execution phase is incomplete.
        """
        deadline = self._deadline(timeout)
        outcome = self._requireTermination(timeout)
        self._ownedCleanup(deadline, self._closeRun)
        return outcome

    def stop(self, *, timeout: float | None = None, _deferLlmClose=False) -> None:
        """
        Stops an active run after attempting Pack cleanup. Goes through the
        termination contract first: the executor (if any) is stopped and
        inspections drained before any Pack cleanup (CP-16.03).
        """
        deadline = self._deadline(timeout)
        self._requireTermination(timeout)
        self._ownedCleanup(deadline, lambda: self._stopRun(_deferLlmClose=_deferLlmClose))

    def close(self, *, timeout: float | None = None, _deferLlmClose=False) -> None:
        """
        Closes Pack/runtime resources and the internally owned tracer once, after
        the termination contract's execution phase (CP-16.03).
        """
        deadline = self._deadline(timeout)
        self._requireTermination(timeout)
        self._ownedCleanup(deadline, lambda: self._closeRun(_deferLlmClose=_deferLlmClose))

    @dispatchBoundary
    @lifetimeBoundary
    def _stopRun(self, *, _deferLlmClose=False) -> None:
        """Stops an active run after attempting Pack cleanup."""
        if not _deferLlmClose:
            self.prepareLlmClose()
        else:
            requireNoPendingComposition(self)
            if hasLifecycleWork(self):
                from backend.llm.errors import LlmExecutionCleanupError
                raise LlmExecutionCleanupError()
            self._llmClosePrepared = True
        with self._lane:
            for codeEntryId in tuple(self._llmOwners):
                self.revokeLlmCodeEntry(codeEntryId)
            if not self.applicationRun.active:
                self.processRunner.requireDrained()
                return

            self._observationOwner.release()
            errors: list[Exception] = []
            try:
                self.packLoader.close()
            except Exception as err:  # noqa: BLE001 - Pack cleanup may execute arbitrary Pack code.
                errors.append(err)

            self.trace(
                "application-run-stopped",
                attributes={
                    "applicationId": self.applicationRun.application.applicationId,
                    "applicationRunId": self.applicationRun.applicationRunId,
                },
            )
            self.applicationRun.stop()
            try:
                self.processRunner.requireDrained()
            except Exception as error:
                errors.append(error)

            if errors:
                raise ExceptionGroup(
                    "ApplicationRuntime stop reported Pack cleanup errors.",
                    errors,
                )

    @dispatchBoundary
    @lifetimeBoundary
    def _closeRun(self, *, _deferLlmClose=False) -> None:
        """Closes Pack/runtime resources and the internally owned tracer once."""
        if not _deferLlmClose:
            self.prepareLlmClose()
        else:
            requireNoPendingComposition(self)
            if hasLifecycleWork(self):
                from backend.llm.errors import LlmExecutionCleanupError
                raise LlmExecutionCleanupError()
            self._llmClosePrepared = True
        with self._lane:
            for codeEntryId in tuple(self._llmOwners):
                self.revokeLlmCodeEntry(codeEntryId)
            if self._closed:
                self.processRunner.requireDrained()
                return

            self._observationOwner.release()
            errors: list[Exception] = []
            if self.applicationRun.active:
                try:
                    self._stopRun(_deferLlmClose=True)
                except Exception as err:  # noqa: BLE001 - runtime cleanup may cross arbitrary Pack code.
                    errors.append(err)
            else:
                try:
                    self.packLoader.close()
                except Exception as err:  # noqa: BLE001 - Pack cleanup may execute arbitrary Pack code.
                    errors.append(err)
                try:
                    self.abortInitialization()
                except Exception as err:  # noqa: BLE001 - initialization cleanup is aggregated best-effort.
                    errors.append(err)

            if self._ownsTracer and not self._tracerClosed:
                with suppress(Exception):
                    self.tracer.close()
                self._tracerClosed = True

            self._closed = True
            try:
                self.processRunner.requireDrained()
            except Exception as error:
                errors.append(error)
            if errors:
                raise ExceptionGroup(
                    "ApplicationRuntime close reported errors.",
                    errors,
                )

    def prepareLlmClose(self, *, permanent=True):
        """Revokes and attempts controlled stops before acquiring the runtime lane.

        Pending calls keep the runtime intact for explicit retry; this does not
        wait, recover unknown provider state, or change Job cancellation outcomes.
        """
        if permanent:
            requireNoPendingComposition(self)
        else:
            requireNoPendingComposition(self, permanent=False)
        self.llmExecutions.revokeRegistry(self.llmProviders, permanent=permanent)
        try:
            finishBrokerEffects(self.llmExecutions, self.executionResources, (self,), self.llmProviders)
        except ExceptionGroup:
            pass  # Final lifetime boundary reports retained cleanup evidence.
        if self.llmExecutions.pendingCalls(self.llmProviders) or hasLifecycleWork(self):
            from backend.llm.errors import LlmExecutionCleanupError
            raise LlmExecutionCleanupError()
        self._llmClosePrepared = True

    def requireCompositionReady(self):
        """Exclude invocation through leaked references before trusted composition."""
        requireReady(self)

    @property
    def unsafeAuthority(self) -> Job | None:
        """The terminal Job whose unresolved/partial authority made this run unsafe, if any."""
        return self._unsafeJob

    @property
    def unsafeEvidence(self) -> dict[str, object] | None:
        """Run-level evidence when authority became unknown without a terminal culprit Job."""
        with self._unsafeLock:
            return None if self._unsafeEvidence is None else dict(self._unsafeEvidence)

    @property
    def authorityUnsafe(self) -> bool:
        """Sticky: whether this run refuses authority-bearing work (CP-8.03)."""
        return self._unsafeJob is not None or self._unsafeEvidence is not None

    def markAuthorityUnknown(self, evidence: dict[str, object]) -> None:
        """
        Records that authority is unknown (CP-8.03) when no terminal culprit Job
        exists. Sticky; the first evidence is kept. Takes no runtime lane, so an
        executor may call it under its own lock.
        """
        with self._unsafeLock:
            if self._unsafeEvidence is None:
                self._unsafeEvidence = dict(evidence)

    @property
    def executor(self):
        """The ApplicationExecutor of an opted-in run, or None (caller-driven run)."""
        return self._executor

    def bindExecutor(self, executor) -> None:
        """
        Opts this run in (CP-2.03, CP-3): from now on only the executor admits
        top-level Jobs and only invokeInspection reaches capabilities from outside
        an admitted Job. Binding happens once.
        """
        with self._lane:
            if self._executor is not None:
                raise RuntimeError("ApplicationRuntime already has an executor.")
            if getattr(executor, "runtime", None) is not self:
                raise ValueError("executor must belong to this ApplicationRuntime.")
            self._executor = executor

    def _requireAdmittedInvocation(self) -> None:
        """
        On an opted-in run the public invokeCapability is refused everywhere,
        even inside an admitted Job (CP-3.03, S4-R1): it accepts caller-chosen
        views, including the committed root. Work inside a Job reaches other
        capabilities through its context (inherited views); hosts use the
        executor or invokeInspection().
        """
        if self._executor is None:
            return
        raise ExecutionAdmissionRefused(
            "This ApplicationRun is executor-driven: submit work through its executor, "
            "call capabilities through the invocation context, or read through invokeInspection().",
        )

    @property
    def lastJob(self) -> Job | None:
        """The most recently admitted Job, terminal once runJob has exited in any way."""
        return self._lastJob

    def requireAuthoritySafe(self) -> None:
        """Refuses authority-bearing work after unresolved or partial Job authority."""
        if self._unsafeJob is not None:
            raise ApplicationRunUnsafe(self._unsafeJob)
        if self._unsafeEvidence is not None:
            raise ApplicationRunUnsafe(None, self.unsafeEvidence)

    def requireActive(self) -> None:
        """Requires this runtime to own an active ApplicationRun."""
        if not self.applicationRun.active:
            raise RuntimeError("ApplicationRun is not active.")

    def requireOperational(self) -> None:
        """Requires initialization or active-run authority for runtime work."""
        if not self._initializing and not self.applicationRun.active:
            raise RuntimeError("ApplicationRuntime is neither initializing nor running an active ApplicationRun.")

    def createContext(
        self,
        *,
        identity: CodeEntryIdentity,
        packRoot: Path,
        registrationScope: RegistrationScope,
        allowRegistration: bool = False,
        memoryView: CommittedValueLayer | CommittedValueTransaction | None = None,
        ioView: ManagedIo | ManagedIoTransaction | None = None,
        cancellationSignal: CancellationSignal | None = None,
        allowExecution: bool = False,
        inspection: bool = False,
    ) -> CodeEntryContext:
        """Creates one fresh call-specific CodeEntryContext with explicit facilities."""
        self.requireOperational()
        if inspection:
            allowExecution = False
            allowRegistration = False
            memoryView = self.applicationRun.application.committedState
            ioView = self.io
        contextReference: CodeEntryContext | None = None

        def requireContextValid() -> None:
            """Delegates process-facade lifetime checks to the constructed context."""
            if contextReference is None:
                raise RuntimeError("CodeEntryContext process authority is not initialized.")
            contextReference.requireValid()

        process = ProcessFacade(
            # Inspection gets deny-all process authority (CP-5.01).
            runner=ProcessRunner(ProcessToolRegistry()) if inspection else self.processRunner,
            requireValid=requireContextValid,
        )
        if inspection:
            def capabilityInvoker(capabilityId, payload=None):
                return self.invokeInspection(capabilityId, payload)
        else:
            def capabilityInvoker(capabilityId, payload=None):
                return self._invokeTrustedCapability(
                    capabilityId,
                    payload,
                    memoryView=self.applicationRun.application.committedState if memoryView is None else memoryView,
                    ioView=self.io if ioView is None else ioView,
                    cancellationSignal=cancellationSignal,
                )
        context = CodeEntryContext(
            identity=identity,
            packRoot=packRoot,
            io=self.io if ioView is None else ioView,
            capabilities=self.capabilities,
            llmProviders=self.llmProviders,
            llmPipeline=self.llmPipeline,
            observationOwner=self._observationOwner,
            executionAccess=self._llmOwners[identity.codeEntryInstanceId].invocation(cancellationSignal) if allowExecution else None,
            process=process,
            memory=self.applicationRun.application.committedState if memoryView is None else memoryView,
            registrationScope=registrationScope,
            config=self._config,
            capabilityInvoker=capabilityInvoker,
            allowRegistration=allowRegistration,
            cancellationSignal=cancellationSignal,
            declaredEntries=self.packLoader.declaredEntries,
            clock=self.clock,
            inspection=inspection,
        )
        contextReference = context
        return context

    def registerCodeEntry(self, identity: CodeEntryIdentity, packRoot: Path) -> None:
        """Registers one loaded CodeEntry as eligible for runtime invocation."""
        self.requireOperational()
        if identity.codeEntryInstanceId in self._codeEntries:
            raise RuntimeError(f"CodeEntry instance is already active: {identity.codeEntryInstanceId}.")
        self._codeEntries[identity.codeEntryInstanceId] = (identity, packRoot.resolve())
        self._llmOwners[identity.codeEntryInstanceId] = self.llmExecutions.owner(self.llmProviders)
        self._llmClosePrepared = False

    def unregisterCodeEntry(self, codeEntryInstanceId: str) -> None:
        """Withdraws one loaded CodeEntry instance from runtime invocation."""
        self.revokeLlmCodeEntry(codeEntryInstanceId)
        self._codeEntries.pop(codeEntryInstanceId, None)

    def revokeLlmCodeEntry(self, codeEntryInstanceId):
        """Revokes exact owner/provider authority before withdrawal, without callbacks."""
        owner = self._llmOwners.get(codeEntryInstanceId)
        if owner is not None:
            owner.revoke()
        self.llmExecutions.revokeRegistration(self.llmProviders, codeEntryInstanceId)

    @dispatchBoundary
    @invocationBoundary
    @lifetimeBoundary
    def invokeCapability(
        self,
        capabilityId: str,
        payload: object | None = None,
        *,
        memoryView: CommittedValueLayer | CommittedValueTransaction | None = None,
        ioView: ManagedIo | ManagedIoTransaction | None = None,
        cancellationSignal: CancellationSignal | None = None,
    ) -> object:
        """Invokes one resolved capability with a fresh call-specific context."""
        with self._lane:
            requireInvocationEntry(self)
            self.requireOperational()
            # Every mediated invocation, whatever view the caller supplies:
            # a view is not evidence of running inside the admitted Job.
            self.requireAuthoritySafe()
            self._requireAdmittedInvocation()
            return self._invokeLocked(capabilityId, payload, memoryView=memoryView, ioView=ioView,
                                      cancellationSignal=cancellationSignal)

    @dispatchBoundary
    @invocationBoundary
    @lifetimeBoundary
    def _invokeTrustedCapability(
        self,
        capabilityId: str,
        payload: object | None = None,
        *,
        memoryView: CommittedValueLayer | CommittedValueTransaction | None = None,
        ioView: ManagedIo | ManagedIoTransaction | None = None,
        cancellationSignal: CancellationSignal | None = None,
    ) -> object:
        """
        Trusted private entry: a Job's own capability (with that Job's staging
        views) and calls made from inside an invocation context (ctx.capabilities,
        LLM pipeline helpers, with the context's inherited views). It runs within
        its caller's authority, so the top-level admission check does not apply;
        unsafe containment does.
        """
        with self._lane:
            requireInvocationEntry(self)
            self.requireOperational()
            self.requireAuthoritySafe()
            return self._invokeLocked(capabilityId, payload, memoryView=memoryView, ioView=ioView,
                                      cancellationSignal=cancellationSignal)

    def invokeInspection(self, capabilityId: str, payload: object | None = None) -> object:
        """
        Narrow read path for hosts (CP-5). The capability runs with an inspection
        context: memory loads but no transactions, read-only IO, no LLM or process
        execution, no registration; nested calls are inspections too. Refused while
        the run is unsafe, stopping or torn down. Serialized by the run lane.

        Every inspection is admitted and counted here, outside all of its
        execution boundaries, so termination can refuse new ones and drain the
        ones in flight before destructive cleanup (S4-R4). Nested inspections
        belong to their outer inspection.
        """
        active = _inInspection.get()
        nested = id(self) in active
        with self._inspections:
            if not nested and not self._inspectionsOpen:
                raise InspectionRefused("Inspection is refused: the run is terminating.")
            self._inspectionsInFlight += 1
        token = _inInspection.set(active | {id(self)})
        try:
            return self._invokeInspection(capabilityId, payload)
        finally:
            _inInspection.reset(token)
            with self._inspections:
                self._inspectionsInFlight -= 1
                self._inspections.notify_all()

    @dispatchBoundary
    @invocationBoundary
    @lifetimeBoundary
    def _invokeInspection(self, capabilityId: str, payload: object | None = None) -> object:
        """The decorated inspection body; see invokeInspection."""
        with self._lane:
            requireInvocationEntry(self)
            self.requireOperational()
            self.requireAuthoritySafe()
            executor = self._executor
            if executor is not None and not executor.inspectionAllowed():
                raise InspectionRefused(f"Inspection is refused while the executor is {executor.phase}.")
            return self._invokeLocked(capabilityId, payload, inspection=True)

    def _invokeLocked(
        self,
        capabilityId: str,
        payload: object | None,
        *,
        memoryView: CommittedValueLayer | CommittedValueTransaction | None = None,
        ioView: ManagedIo | ManagedIoTransaction | None = None,
        cancellationSignal: CancellationSignal | None = None,
        inspection: bool = False,
    ) -> object:
        """Resolves and invokes one capability; the caller holds the lane and did the checks."""
        registration = self.capabilities.resolve(capabilityId)
        try:
            identity, packRoot = self._codeEntries[registration.ownerId]
        except KeyError as err:
            raise RuntimeError(f"Capability owner is not an active CodeEntry: {registration.ownerId}.") from err
        self.trace(
            "capability-invocation-started",
            attributes={
                "capabilityId": capabilityId,
                "ownerId": registration.ownerId,
                "codeEntryInstanceId": identity.codeEntryInstanceId,
            },
        )
        scope = RegistrationScope()
        context = self.createContext(
            identity=identity,
            packRoot=packRoot,
            registrationScope=scope,
            memoryView=memoryView,
            ioView=ioView,
            cancellationSignal=cancellationSignal, allowExecution=not inspection,
            inspection=inspection,
        )
        try:
            result = self.capabilities.invokeResolved(registration, context=context, payload=payload)
            self.processRunner.requireReady()
        except ExecutionCancelled:
            self.trace(
                "capability-invocation-cancelled",
                attributes={"capabilityId": capabilityId, "ownerId": registration.ownerId},
            )
            raise
        except Exception as err:
            self.trace(
                "capability-invocation-failed",
                message=str(err),
                attributes={"capabilityId": capabilityId, "ownerId": registration.ownerId},
                level="error",
            )
            raise
        else:
            self.trace(
                "capability-invocation-completed",
                attributes={"capabilityId": capabilityId, "ownerId": registration.ownerId},
            )
            return result
        finally:
            context.invalidate()
            scope.withdraw()

    def runJob(
        self,
        capabilityId: str,
        payload: object | None = None,
        *,
        job: Job | None = None,
    ) -> Job:
        """
        Runs one serialized mutating capability Job with cancellation-aware boundaries.

        Supplying a Pending Job lets the caller retain its stable handle before this
        blocking execution begins and request cancellation from another thread.
        Existing callers may omit job and receive the internally created handle after
        execution as before.

        This outermost wrapper owns the Job's execution: done callbacks become
        eligible only after every lane, lock and decorated boundary below has
        been left, on normal and exceptional exit alike (CP-10.02). Callbacks
        registered or due inside the Job run at this wrapper's exit.
        """
        activeJob = Job.new() if job is None else job
        if not isinstance(activeJob, Job):
            raise TypeError("job must be a Job or None.")
        with jobDispatchBoundary():
            owned = activeJob.beginExecution(failureReporter=self._reportDoneCallbackFailure)
            try:
                return self._runJob(capabilityId, payload, job=activeJob)
            finally:
                if owned:
                    activeJob.endExecution()

    def _reportDoneCallbackFailure(self, job: Job, callback: object, error: Exception) -> None:
        """Traces an isolated done-callback failure; the Job is unchanged."""
        self.trace(
            "job-done-callback-failed",
            message=f"{type(error).__name__}: {error}",
            attributes={"jobId": job.jobId, "callback": repr(callback), "applicationRunId": self.applicationRun.applicationRunId},
            level="error",
        )

    @invocationBoundary
    @lifetimeBoundary
    @jobExecutionBoundary
    def _runJob(self, capabilityId: str, payload: object | None, *, job: Job) -> Job:
        """Admits and executes one Job; see runJob."""
        with self._lane:
            requireInvocationEntry(self)
            self.requireActive()
            self.requireAuthoritySafe()
            activeJob = job
            scope = None
            if self._executor is not None:
                # CP-3.01/3.02: exactly the executor's admission for this run and Job.
                scope = currentExecutionScope()
                # The live admission the executor issued for exactly this Job, on
                # its worker; a copied or fabricated scope is not (S4-R1).
                if (scope is None or not self._executor.isCurrentAdmission(scope)
                        or scope.applicationRunId != self.applicationRun.applicationRunId
                        or scope.jobId != activeJob.jobId or scope.admitted):
                    raise ExecutionAdmissionRefused(
                        "This ApplicationRun is executor-driven: only its executor admits top-level Jobs.",
                    )
                scope.admitted = True
            started = activeJob.tryStart()
            if scope is not None:
                scope.started = started
            self._lastJob = activeJob
            noteJobMutation(activeJob)
            if not started:
                self.trace(
                    "job-cancelled",
                    attributes={
                        "jobId": activeJob.jobId,
                        "applicationId": self.applicationRun.application.applicationId,
                        "applicationRunId": self.applicationRun.applicationRunId,
                        "capabilityId": capabilityId,
                        "phase": "before-start",
                    },
                )
                return activeJob

            unit: OrchestrationUnit | None = None
            ioTransaction: ManagedIoTransaction | None = None
            orchestrationAttributes = {
                "jobId": activeJob.jobId,
                "applicationId": self.applicationRun.application.applicationId,
                "applicationRunId": self.applicationRun.applicationRunId,
                "capabilityId": capabilityId,
                "workKind": "job-capability",
            }
            # From here the Job is admitted (Running): every exit records a
            # terminal Job with an authority disposition (CP-8.01, CP-8.02).
            evidence = JobCleanupEvidence()
            try:
                with cleanupEvidenceScope(evidence):
                    unit = OrchestrationUnit.mutation(
                        applicationRunId=self.applicationRun.applicationRunId,
                        transactionBase=self.applicationRun.application.committedState,
                    )
                    ioTransaction = self.io.openTransaction()
                    orchestrationAttributes = {
                        "jobId": activeJob.jobId,
                        "orchestrationUnitId": unit.orchestrationUnitId,
                        "applicationId": self.applicationRun.application.applicationId,
                        "applicationRunId": unit.applicationRunId,
                        "transactionId": unit.transactionId,
                        "ioTransactionId": ioTransaction.ioTransactionId,
                        "capabilityId": capabilityId,
                        "workKind": "job-capability",
                    }
                    self.trace("OrchestrationUnitCreated", attributes=orchestrationAttributes)
                    self.trace("OrchestrationUnitTransactionOpened", attributes=orchestrationAttributes)
                    self.trace("managed-io-transaction-opened", attributes=orchestrationAttributes)
                    unit.start()
                    self.trace("OrchestrationUnitStarted", attributes=orchestrationAttributes)
                    self.trace("job-started", attributes=orchestrationAttributes)
                    activeJob.cancellationSignal.raiseIfRequested()
                    with processJobScope(activeJob):
                        # Private trusted entry: the Job's own staging views (S4-R1).
                        result = self._invokeTrustedCapability(
                            capabilityId,
                            payload,
                            memoryView=unit.memoryView,
                            ioView=ioTransaction,
                            cancellationSignal=activeJob.cancellationSignal,
                        )
                    if evidence.errors:
                        # A nested invocation's cleanup failed and the capability
                        # caught it: the staging must not be accepted.
                        raise InvocationCleanupFailed(
                            "Invocation cleanup failed inside the Job; its staging is not accepted.",
                        )
                    activeJob.cancellationSignal.raiseIfRequested()
                    # A nested Job may have made the run unsafe meanwhile.
                    self.requireAuthoritySafe()
                    unit.commitMutation()
                    activeJob.authoritativeStateAccepted = True
                    self.trace("OrchestrationUnitTransactionCommitted", attributes=orchestrationAttributes)
                    try:
                        ioTransaction.commit()
                    except Exception as err:
                        self.trace(
                            "managed-io-transaction-failed",
                            message=str(err),
                            attributes=orchestrationAttributes,
                            level="error",
                        )
                        raise
                    self.trace("managed-io-transaction-committed", attributes=orchestrationAttributes)
                    unit.finish(OrchestrationUnitOutcome.COMPLETED)
            except BaseException as err:  # noqa: BLE001 - capability failure may originate from arbitrary Pack code.
                cancelled = isinstance(err, ExecutionCancelled)
                self._terminateJob(
                    activeJob,
                    unit,
                    ioTransaction,
                    primary=err,
                    cancelled=cancelled,
                    invocationEvidence=evidence.errors,
                    attributes=orchestrationAttributes,
                )
                if not isinstance(err, Exception):
                    # Interrupts keep propagating; the Job is already terminal
                    # and the cleanup evidence stays on it.
                    raise
                if activeJob.cleanupErrors:
                    raise JobCleanupFailed(activeJob) from (None if cancelled else err)
            else:
                activeJob.succeed(result)
                self.trace("OrchestrationUnitCompleted", attributes=orchestrationAttributes)
                self.trace("job-completed", attributes=orchestrationAttributes)
            return activeJob

    def _terminateJob(
        self,
        job: Job,
        unit: OrchestrationUnit | None,
        ioTransaction: ManagedIoTransaction | None,
        *,
        primary: BaseException,
        cancelled: bool,
        invocationEvidence: tuple[BaseException, ...],
        attributes: dict[str, object],
    ) -> None:
        """
        Releases a failed or cancelled Job's staging and makes the Job terminal.

        Each cleanup step is attempted regardless of earlier failures; every
        failure, including invocation cleanup errors recorded on the primary,
        becomes cleanup evidence on the Job. The Job is terminal before any
        trace is emitted, so tracing cannot leave it Running. invocationEvidence is the
        Job's execution-owned invocation cleanup evidence; a Job left with
        unresolved or partial authority makes the run unsafe.
        """
        cleanupErrors: list[BaseException] = list(invocationEvidence)
        mutationWasResolved = unit is None or unit.mutationResolved
        ioAborted = False
        if ioTransaction is not None and ioTransaction.state == "active":
            try:
                ioTransaction.abort()
            except BaseException as error:  # noqa: BLE001 - collected as cleanup evidence.
                cleanupErrors.append(error)
            else:
                ioAborted = True
        if unit is not None and unit.started and unit.outcome is None:
            try:
                unit.finish(OrchestrationUnitOutcome.CANCELLED if cancelled else OrchestrationUnitOutcome.FAILED)
            except BaseException as error:  # noqa: BLE001 - collected as cleanup evidence.
                cleanupErrors.append(error)
        elif unit is not None and not unit.started and unit.memoryView is not None and unit.memoryView.active:
            try:
                unit.memoryView.abort()
            except BaseException as error:  # noqa: BLE001 - collected as cleanup evidence.
                cleanupErrors.append(error)
        memoryResolved = unit is None or unit.mutationResolved or (unit.memoryView is not None and not unit.memoryView.active)
        ioState = None if ioTransaction is None else ioTransaction.state
        if job.authoritativeStateAccepted and ioState != "committed":
            authority = JobAuthority.PARTIALLY_ACCEPTED
        elif cleanupErrors or not memoryResolved or ioState == "active":
            authority = JobAuthority.UNRESOLVED
        else:
            authority = JobAuthority.RESOLVED
        evidence = tuple(cleanupErrors)
        if cancelled:
            job.cancel(authority=authority, cleanupErrors=evidence)
        else:
            job.fail(primary, authority=authority, cleanupErrors=evidence)
        if authority is not JobAuthority.RESOLVED and self._unsafeJob is None:
            self._unsafeJob = job

        if ioAborted:
            self.trace("managed-io-transaction-aborted", attributes=attributes)
        if not mutationWasResolved and memoryResolved:
            self.trace("OrchestrationUnitTransactionAborted", attributes=attributes)
        if cancelled:
            self.trace("OrchestrationUnitCancelled", attributes=attributes)
            self.trace("job-cancelled", attributes=attributes)
        else:
            self.trace("OrchestrationUnitFailed", message=str(primary), attributes=attributes, level="error")
            self.trace("job-failed", message=str(primary), attributes=attributes, level="error")
        if evidence or authority is not JobAuthority.RESOLVED:
            self.trace(
                "job-authority-unresolved",
                message="; ".join(f"{type(error).__name__}: {error}" for error in evidence) or str(primary),
                attributes={**attributes, "authority": str(authority), "cleanupErrorCount": len(evidence)},
                level="error",
            )
