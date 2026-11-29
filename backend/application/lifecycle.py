# file: backend/application/lifecycle.py ; version: 10
from __future__ import annotations

from backend.packs.runtime import ManualActivationPlan
from backend.application.applicationRuntime import ApplicationRuntime
from backend.orchestration.runtime import dispatchBoundary
from backend.save import SaveBundle
from backend.llm.providerComposition import ActivationAttempt, _lifecycle
from threading import get_ident

__all__ = ["ApplicationDeclarationError", "ApplicationLifecycle"]


class ApplicationDeclarationError(ValueError):
    """The AppPack's "application" declaration cannot be honoured (CP-2.02)."""


class ApplicationLifecycle:
    """Coordinates Pack activation, Application hooks, and persistence order.

    Storage representation remains ApplicationRuntime/ApplicationStore responsibility.
    ApplicationRuntime owns its PackLoader, which performs mechanical CodeEntry
    hook invocation. This coordinator
    supplies the semantic ordering between those boundaries.
    """

    @classmethod
    @dispatchBoundary
    def create(
        cls,
        *,
        runtime: ApplicationRuntime,
        plan: ManualActivationPlan,
    ) -> SaveBundle:
        """Creates and publishes a new persistent Application, then starts its run."""
        if runtime.acceptedSaveBundle is not None:
            raise RuntimeError("Application creation requires an ApplicationRuntime with no accepted SaveBundle.")

        accepted = cls._execute(runtime=runtime, plan=plan, mode="create")
        cls.activateExecutor(runtime)  # CP-13.04: standalone, after _execute returned
        return accepted

    @staticmethod
    def _createExecutor(runtime: ApplicationRuntime) -> None:
        """
        CP-2.02: after the defining AppPack's CodeEntries are loaded and their
        registrations published, validate its "application" declaration and
        create the inactive executor. Any failure is an activation failure, so
        no executor (and no worker) exists. An AppPack without the declaration
        keeps caller-driven behaviour (CP-2.03).
        """
        pack = runtime.packLoader.definingPack()
        declaration = None if pack is None else pack.application
        if declaration is None:
            return
        step = declaration.step
        try:
            registration = runtime.capabilities.resolve(step)
        except LookupError as err:
            raise ApplicationDeclarationError(
                f"AppPack {pack.packId!r} declares step {step!r}, which is not registered.") from err
        owner = runtime._codeEntries.get(registration.ownerId)
        if owner is None or owner[0].packId != pack.packId:
            raise ApplicationDeclarationError(
                f"AppPack {pack.packId!r} declares step {step!r}, which is not registered by its own CodeEntries.")
        if not callable(registration.value.handler):
            raise ApplicationDeclarationError(f"Step {step!r} is not invocable as a Job.")
        from backend.application.executor import ApplicationExecutor
        ApplicationExecutor(runtime, stepCapabilityId=step)
        runtime.trace("application-executor-created", attributes={
            "applicationRunId": runtime.applicationRun.applicationRunId, "stepCapabilityId": step})

    @staticmethod
    def activateExecutor(runtime: ApplicationRuntime) -> None:
        """
        Starts the executor of a fully published run (CP-13.01/13.04), outside
        lanes. A start failure is a published-run failure: the run is
        terminated through the shared contract, then the failure is raised.
        """
        executor = runtime.executor
        if executor is None:
            return
        try:
            executor.activate()
        except BaseException as primary:
            try:
                runtime.terminate()
            except BaseException as cleanup:  # noqa: BLE001 - keep the start failure primary.
                primary.add_note(f"Termination after the failed executor start also failed: {cleanup!r}")
            raise

    @classmethod
    def _resumeCreate(cls, *, runtime):
        """Preserve create/load/run and authoritative save ordering after composition."""
        cls._createExecutor(runtime)
        root = runtime.applicationRun.application.committedState
        creationTransaction = root.openTransaction()
        try:
            runtime.packLoader.invokeApplicationCreate(memoryView=creationTransaction)
            creationTransaction.commit()
        except Exception:
            try:
                creationTransaction.abort()
            except RuntimeError:
                pass
            raise

        accepted = runtime.saveApplication()

        beforeLoad = root.snapshot()
        runtime.packLoader.invokeApplicationLoad()
        if root.snapshot() != beforeLoad:
            accepted = runtime.saveApplication()

        runtime.start()
        runtime.packLoader.invokeApplicationRun()
        return accepted

    @classmethod
    @dispatchBoundary
    def load(
        cls,
        *,
        runtime: ApplicationRuntime,
        plan: ManualActivationPlan,
    ) -> SaveBundle:
        """Runs loaded-Application lifecycle and starts a fresh ApplicationRun."""
        accepted = runtime.acceptedSaveBundle
        if accepted is None:
            raise RuntimeError("Application loading requires an ApplicationRuntime restored from an accepted SaveBundle.")

        accepted = cls._execute(runtime=runtime, plan=plan, mode="load")
        cls.activateExecutor(runtime)
        return accepted

    @classmethod
    def _resumeLoad(cls, *, runtime):
        """Preserve create/load/run and authoritative save ordering after composition."""
        cls._createExecutor(runtime)
        accepted = runtime.acceptedSaveBundle
        root = runtime.applicationRun.application.committedState
        beforeLoad = root.snapshot()
        runtime.packLoader.invokeApplicationLoad()
        if root.snapshot() != beforeLoad:
            accepted = runtime.saveApplication()

        runtime.start()
        runtime.packLoader.invokeApplicationRun()
        return accepted

    @classmethod
    def prepare(cls, *, runtime, plan, mode):
        """Stage the complete activation before hooks, commits, save or start."""
        attempt = ActivationAttempt(runtime, initial=True, mode=mode)
        runtime.beginInitialization()
        runtime.packLoader._activatePlan(plan)
        attempt.seal()
        return attempt

    @classmethod
    @dispatchBoundary
    def resume(cls, attempt):
        """Only a live issued continuation can enter serialized application hooks."""
        with attempt._gate:
            attempt.requireCurrent()
            if attempt.phase != "ready":
                raise RuntimeError("Provider composition is not ready.")
            attempt.phase = "running"
            attempt.continuationThread = get_ident()
        token = _lifecycle.set(attempt)
        try:
            result = (cls._resumeCreate(runtime=attempt.runtime) if attempt.mode == "create"
                      else cls._resumeLoad(runtime=attempt.runtime))
            attempt.complete()
            return result
        finally:
            _lifecycle.reset(token)

    @classmethod
    @dispatchBoundary
    def abort(cls, runtime, primary):
        """Unwind partial initialization outside host lanes and preserve failures."""
        errors = []
        attempt = runtime._compositionAttempt
        if attempt is not None:
            try:
                attempt.abort()
            except Exception as error:
                errors.append(error)
        if runtime._compositionAttempt is None:
            errors.extend(cls._cleanupFailedStart(runtime=runtime))
        if errors:
            primary.llmCompositionCleanup = tuple(errors)
            raise ExceptionGroup("Initialization and cleanup failed.", [primary, *errors]) from None

    @classmethod
    def _execute(cls, *, runtime, plan, mode):
        """Standalone create/load uses the identical pre-hook composition barrier."""
        try:
            with runtime._lane:
                attempt = cls.prepare(runtime=runtime, plan=plan, mode=mode)
            attempt.compose()
            with runtime._lane:
                return cls.resume(attempt)
        except Exception as primary:
            cls.abort(runtime, primary)
            raise

    @staticmethod
    def _cleanupFailedStart(
        *,
        runtime: ApplicationRuntime,
    ) -> list[Exception]:
        """Close failed initialization after composition rollback, preserving errors."""
        try:
            runtime.close()
        except Exception as err:
            return [err]
        return []
