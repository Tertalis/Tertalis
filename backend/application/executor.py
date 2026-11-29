# file: backend/application/executor.py ; version: 1
"""
ApplicationExecutor: one worker per opted-in ApplicationRun
(application-execution checkpoint rev 3, sections 3, 4, 6, 7, 8, 10, 11).

The Application owns work selection (what its step does, from committed
state); the executor owns execution opportunity: when a submitted Job or the
declared step may run, admission, pause, faults and shutdown.

Lock discipline: the executor Condition guards executor state only. Jobs run
outside it. Queued-Job cancellation, callback dispatch and tracing happen
after it is released. The worker wraps each admitted Job in an outer
dispatch boundary that also covers releasing the execution scope and
publishing the outcome, so done callbacks observe a coherent executor.
"""
from __future__ import annotations

import threading
from collections import deque
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from backend.application.executionScope import ExecutionScope, executionScope
from backend.capabilities.runtime import requireCapabilityId
from backend.orchestration.runtime import Job, JobAuthority, JobState, jobDispatchBoundary

if TYPE_CHECKING:
    from backend.application.applicationRuntime import ApplicationRuntime

__all__ = [
    "ApplicationExecutor",
    "ExecutorAdmissionClosed",
    "ExecutorFault",
    "ExecutorPhase",
    "ExecutorUnsafe",
    "StepDirective",
    "StopOutcome",
    "parseStepDirective",
]

DEFAULT_STOP_TIMEOUT = 30.0
_REASON_ORDER = ("start", "event", "due", "wake", "resume", "continue")
_SNAPSHOT_QUEUE_IDS = 10


class ExecutorPhase(StrEnum):
    """Executor phase (CP-4.05); control requests are reported separately."""

    STARTING = "starting"
    RUNNING = "running"
    SLEEPING = "sleeping"
    IDLE = "idle"
    PAUSED = "paused"
    FAULTED = "faulted"
    STOPPING = "stopping"
    STOPPED = "stopped"
    UNSAFE = "unsafe"


class ExecutorAdmissionClosed(RuntimeError):
    """The executor no longer admits requests (stopping, stopped or unsafe)."""


class ExecutorUnsafe(RuntimeError):
    """The run is unsafe (CP-8.03): only termination is possible."""


@dataclass(frozen=True, slots=True)
class StopOutcome:
    """Result of stop(): complete, or incomplete naming the still running Job (CP-7.02)."""

    complete: bool
    runningJobId: str | None = None
    reason: str = ""


@dataclass(frozen=True, slots=True)
class ExecutorFault:
    """Last fault: kind, reason, Job id."""

    kind: str
    reason: str
    jobId: str | None


@dataclass(frozen=True, slots=True)
class StepDirective:
    """A validated step directive (CP-6.02)."""

    next: str
    at: datetime | None = None


def parseStepDirective(value: object) -> StepDirective:
    """Validates a step result as exactly one directive; raises ValueError otherwise."""
    if not isinstance(value, dict):
        raise ValueError("A step must return a directive object.")
    kind = value.get("next")
    if kind in ("now", "idle"):
        if set(value) != {"next"}:
            raise ValueError(f"Directive {kind!r} takes no other keys.")
        return StepDirective(next=kind)
    if kind == "at":
        if set(value) != {"next", "at"}:
            raise ValueError("Directive 'at' takes exactly the key 'at'.")
        text = value["at"]
        if type(text) is not str:
            raise ValueError("Directive 'at' must be an ISO-8601 string.")
        try:
            at = datetime.fromisoformat(text)
        except ValueError as err:
            raise ValueError(f"Directive 'at' is not ISO-8601: {text!r}.") from err
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("Directive 'at' must carry a UTC offset; naive times are invalid.")
        return StepDirective(next="at", at=at)
    raise ValueError(f"Unknown step directive {kind!r}; expected 'now', 'at' or 'idle'.")


@dataclass(slots=True)
class _Work:
    job: Job
    capabilityId: str
    payload: object
    kind: str  # "submitted" | "step"
    reason: str | None = None
    admittedWake: int = 0
    startedAt: datetime | None = None


class ApplicationExecutor:
    """
    The only admission path for top-level Jobs of one opted-in ApplicationRun.

    Created inactive and bound to its runtime at construction; activate()
    starts the worker. Requests are thread-safe.
    """

    def __init__(self, runtime: ApplicationRuntime, *, stepCapabilityId: str) -> None:
        self.runtime = runtime
        self.stepCapabilityId = requireCapabilityId(stepCapabilityId)
        self.clock = runtime.clock
        self.applicationRunId = runtime.applicationRun.applicationRunId
        self._cond = threading.Condition(threading.RLock())
        self._phase = ExecutorPhase.STARTING
        self._activated = False
        self._admissionOpen = True
        self._pauseRequested = False
        self._stopRequested = False
        self._queue: deque[_Work] = deque()
        self._stepPending = True
        self._reasons: set[str] = {"start"}
        self._nextStepAt: datetime | None = None
        self._wakeGeneration = 0
        self._current: _Work | None = None
        self._lastFault: ExecutorFault | None = None
        self._unsafe: dict[str, object] | None = None
        self._notificationFailures = 0
        self._thread: threading.Thread | None = None
        runtime.bindExecutor(self)

    # ------------------------------------------------------------------
    # Requests
    # ------------------------------------------------------------------

    def activate(self) -> None:
        """Starts the worker once; a no-op after stop (CP-13.02)."""
        with self._cond:
            if self._activated or self._stopRequested:
                return
            self._activated = True
            self._thread = threading.Thread(
                target=self._work,
                name=f"tertalis-executor-{self.applicationRunId}",
                daemon=True,
            )
            self._thread.start()
        self._trace("executor-activated")

    @property
    def phase(self) -> ExecutorPhase:
        with self._cond:
            return self._phase

    def inspectionAllowed(self) -> bool:
        """Inspection is refused while stopping, stopped or unsafe (CP-5.02)."""
        with self._cond:
            return not self._stopRequested and self._phase not in (
                ExecutorPhase.STOPPING, ExecutorPhase.STOPPED, ExecutorPhase.UNSAFE)

    def submit(self, capabilityId: str, payload: object | None = None) -> Job:
        """Queues one input Job for an own-AppPack capability; returns its handle."""
        capabilityId = requireCapabilityId(capabilityId)
        if capabilityId == self.stepCapabilityId:
            raise ValueError("The step capability is run by the executor itself; use wake().")
        registration = self.runtime.capabilities.resolve(capabilityId)
        owner = self.runtime._codeEntries.get(registration.ownerId)
        appPackId = self.runtime.applicationRun.application.appPackId
        if owner is None or owner[0].packId != appPackId:
            raise ValueError(f"Capability {capabilityId!r} is not owned by the AppPack {appPackId!r}.")
        work = _Work(job=Job.new(), capabilityId=capabilityId, payload=deepcopy(payload), kind="submitted")
        with self._cond:
            self._requireAdmissionLocked()
            self._queue.append(work)
            self._cond.notify_all()
        self._trace("executor-job-submitted", jobId=work.job.jobId, capabilityId=capabilityId)
        return work.job

    def wake(self) -> None:
        """Requests a step opportunity; never lost (CP-4.04)."""
        with self._cond:
            self._requireAdmissionLocked()
            self._wakeGeneration += 1
            self._stepPending = True
            self._reasons.add("wake")
            self._cond.notify_all()

    def pause(self) -> None:
        """Stops starting new Jobs at the next boundary (CP-4.05)."""
        with self._cond:
            self._requireAdmissionLocked()
            if self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED):
                return
            if self._phase in (ExecutorPhase.IDLE, ExecutorPhase.SLEEPING, ExecutorPhase.STARTING) and self._current is None:
                self._phase = ExecutorPhase.PAUSED
            else:
                self._pauseRequested = True
            self._cond.notify_all()

    def resume(self) -> None:
        """Restarts after pause or a recoverable fault, with one step opportunity."""
        with self._cond:
            self._requireAdmissionLocked()
            if not (self._pauseRequested or self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED)):
                return
            self._pauseRequested = False
            if self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED):
                self._phase = ExecutorPhase.RUNNING if self._current is not None else ExecutorPhase.IDLE
            self._wakeGeneration += 1
            self._stepPending = True
            self._reasons.add("resume")
            self._cond.notify_all()

    def cancel(self, jobId: str) -> bool:
        """Cancels a queued Job, or requests cancellation of the running one (CP-4.07)."""
        target = None
        with self._cond:
            for work in self._queue:
                if work.job.jobId == jobId:
                    self._queue.remove(work)
                    target = work.job
                    break
            else:
                if self._current is not None and self._current.job.jobId == jobId:
                    target = self._current.job
        if target is None:
            return False
        target.requestCancellation()
        return True

    def snapshot(self) -> dict[str, object]:
        """Coherent copy of executor state, taken under the executor lock (CP-4.06)."""
        with self._cond:
            current = self._current
            return {
                "phase": str(self._phase),
                "pauseRequested": self._pauseRequested,
                "stopRequested": self._stopRequested,
                "admission": "open" if self._admissionOpen else "closed",
                "current": None if current is None else {
                    "jobId": current.job.jobId,
                    "capabilityId": current.capabilityId,
                    "kind": current.kind,
                    "reason": current.reason,
                    "startedAt": None if current.startedAt is None else current.startedAt.isoformat(),
                },
                "queued": len(self._queue),
                "queuedJobIds": [work.job.jobId for work in list(self._queue)[:_SNAPSHOT_QUEUE_IDS]],
                "nextStepAt": None if self._nextStepAt is None else self._nextStepAt.isoformat(),
                "stepPending": self._stepPending,
                "wakeGeneration": self._wakeGeneration,
                "lastFault": None if self._lastFault is None else {
                    "kind": self._lastFault.kind, "reason": self._lastFault.reason, "jobId": self._lastFault.jobId},
                "unsafe": self._unsafe is not None,
                "notificationFailures": self._notificationFailures,
            }

    @property
    def unsafeEvidence(self) -> dict[str, object] | None:
        """Primary error and cleanup evidence that made the executor unsafe (CP-8.03)."""
        with self._cond:
            return None if self._unsafe is None else dict(self._unsafe)

    def stop(self, timeout: float = DEFAULT_STOP_TIMEOUT) -> StopOutcome:
        """
        Closes admission, cancels queued unstarted Jobs, waits up to timeout for
        the running Job and the worker (CP-7.01). Idempotent and retryable; an
        expired wait is incomplete and names the running Job (CP-7.02). Must be
        called outside host and runtime locks.
        """
        with self._cond:
            self._stopRequested = True
            self._admissionOpen = False
            self._pauseRequested = False
            cancelled = [work.job for work in self._queue]
            self._queue.clear()
            self._stepPending = False
            if self._phase not in (ExecutorPhase.UNSAFE, ExecutorPhase.STOPPED):
                self._phase = ExecutorPhase.STOPPING
            thread = self._thread
            self._cond.notify_all()
        for job in cancelled:
            job.requestCancellation()
        if cancelled:
            self._trace("executor-queued-cancelled", count=len(cancelled))
        if thread is not None and thread is threading.current_thread():
            return StopOutcome(False, None, "stop requested from the executor worker; it exits after this notification")
        if thread is not None:
            thread.join(timeout)
            if thread.is_alive():
                with self._cond:
                    running = None if self._current is None else self._current.job.jobId
                self._trace("executor-stop-incomplete", jobId=running)
                return StopOutcome(False, running, "timeout")
        with self._cond:
            self._phase = ExecutorPhase.STOPPED
        self._trace("executor-stopped")
        return StopOutcome(True, None, "stopped")

    # ------------------------------------------------------------------
    # Worker
    # ------------------------------------------------------------------

    def _requireAdmissionLocked(self) -> None:
        if self._unsafe is not None:
            raise ExecutorUnsafe("The ApplicationRun is unsafe; only termination is possible.")
        if not self._admissionOpen:
            raise ExecutorAdmissionClosed(f"The executor is {self._phase}; it admits no requests.")

    def _work(self) -> None:
        """Worker outer boundary: never dies silently (CP-8.03)."""
        try:
            while True:
                work = self._select()
                if work is None:
                    return
                self._execute(work)
        except BaseException as error:  # noqa: BLE001 - the worker boundary records everything.
            cancelled = []
            with self._cond:
                if self._unsafe is None:
                    cancelled = self._enterUnsafeLocked("worker-failed", error, None)
            for job in cancelled:
                job.requestCancellation()
            self._trace("executor-unsafe", kind="worker-failed", reason=f"{type(error).__name__}: {error}")
        finally:
            with self._cond:
                self._cond.notify_all()

    def _wakeNeeded(self) -> bool:
        return bool(
            self._stopRequested or self._unsafe is not None or self._pauseRequested
            or self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED)
            or self._queue or self._stepPending or self._due()
        )

    def _due(self) -> bool:
        return self._nextStepAt is not None and self.clock.now() >= self._nextStepAt

    def _select(self) -> _Work | None:
        """Boundary selection (CP-4.02): oldest submitted Job, then the step."""
        with self._cond:
            while True:
                if self._stopRequested or self._unsafe is not None:
                    return None
                if self._pauseRequested:
                    self._pauseRequested = False
                    self._phase = ExecutorPhase.PAUSED
                    self._cond.notify_all()
                if self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED):
                    self._cond.wait()
                    continue
                if self._queue:
                    work = self._queue.popleft()
                    return self._admitLocked(work)
                due = self._due()
                if self._stepPending or due:
                    reasons = set(self._reasons)
                    if due:
                        reasons.add("due")
                    reason = next((name for name in _REASON_ORDER if name in reasons), "continue")
                    self._reasons.clear()
                    self._stepPending = False
                    self._nextStepAt = None
                    work = _Work(job=Job.new(), capabilityId=self.stepCapabilityId, payload=None, kind="step",
                                 reason=reason, admittedWake=self._wakeGeneration)
                    return self._admitLocked(work)
                if self._nextStepAt is None:
                    self._phase = ExecutorPhase.IDLE
                    deadline = None
                else:
                    self._phase = ExecutorPhase.SLEEPING
                    remaining = (self._nextStepAt - self.clock.now()).total_seconds()
                    deadline = self.clock.monotonic() + max(0.0, remaining)
                self._cond.notify_all()
                # Clock advances only re-evaluate the predicate (CP-4.04a).
                self.clock.waitFor(self._cond, self._wakeNeeded, deadline=deadline)

    def _admitLocked(self, work: _Work) -> _Work:
        work.startedAt = self.clock.now()
        if work.kind == "step":
            work.payload = {"reason": work.reason, "now": work.startedAt.isoformat()}
        self._current = work
        self._phase = ExecutorPhase.RUNNING
        self._cond.notify_all()
        return work

    def _execute(self, work: _Work) -> None:
        """Runs one admitted Job inside its scope and the worker's outer dispatch boundary."""
        self._trace("executor-job-admitted", jobId=work.job.jobId, capabilityId=work.capabilityId,
                    kind=work.kind, reason=work.reason)
        try:
            with jobDispatchBoundary():
                scope = ExecutionScope(applicationRunId=self.applicationRunId, jobId=work.job.jobId)
                raised: BaseException | None = None
                with executionScope(scope):
                    try:
                        self.runtime.runJob(work.capabilityId, work.payload, job=work.job)
                    except BaseException as error:  # noqa: BLE001 - classified below.
                        raised = error
                # Scope released; publish before any callback becomes eligible.
                self._publish(work, scope, raised)
        except _PublicationFailed:
            raise
        except BaseException as error:  # noqa: BLE001 - done-callback (notification) failure.
            # Publication already happened: the Job, its directive and authority
            # stand; the worker continues (S3 review note).
            with self._cond:
                self._notificationFailures += 1
            self._trace("executor-notification-failed", jobId=work.job.jobId,
                        reason=f"{type(error).__name__}: {error}")

    def _publish(self, work: _Work, scope: ExecutionScope, raised: BaseException | None) -> None:
        try:
            self._publishOutcome(work, scope, raised)
        except BaseException as error:  # noqa: BLE001
            raise _PublicationFailed() from error

    def _publishOutcome(self, work: _Work, scope: ExecutionScope, raised: BaseException | None) -> None:
        job = work.job
        cancelled: list[Job] = []
        events: list[tuple[str, dict[str, object]]] = []
        with self._cond:
            self._current = None
            unsafe = self._unsafeReason(job, raised)
            if unsafe is not None:
                kind, error = unsafe
                cancelled = self._enterUnsafeLocked(kind, error, job.jobId)
                self._unsafe["job"] = job
                self._unsafe["cleanupErrors"] = job.cleanupErrors or self._unsafe["cleanupErrors"]
                events.append(("executor-unsafe", {"kind": kind, "jobId": job.jobId,
                                                   "reason": f"{type(error).__name__}: {error}" if error else kind}))
            elif work.kind == "submitted":
                if scope.started:
                    # A submitted Job that reached execution is an event for the step (CP-4.03).
                    self._wakeGeneration += 1
                    self._stepPending = True
                    self._reasons.add("event")
            else:
                self._applyStepOutcomeLocked(work, events)
            if self._phase is ExecutorPhase.RUNNING:
                self._phase = ExecutorPhase.STOPPING if self._stopRequested else ExecutorPhase.IDLE
            self._cond.notify_all()
        for queued in cancelled:
            queued.requestCancellation()
        events.append(("executor-job-finished", {"jobId": job.jobId, "kind": work.kind,
                                                 "state": str(job.state), "authority": str(job.authority)}))
        for name, attributes in events:
            self._trace(name, **attributes)

    def _unsafeReason(self, job: Job, raised: BaseException | None) -> tuple[str, BaseException | None] | None:
        """Outcome d (CP-6.03): no terminal Job or authority possibly unresolved."""
        if raised is not None and not (job.terminal and job.authority is JobAuthority.RESOLVED and raised is job.error):
            return ("execution-raised", raised)
        if not job.terminal:
            return ("no-terminal-job", raised)
        if job.authority is not JobAuthority.RESOLVED:
            return (f"authority-{job.authority}", job.error)
        if self.runtime.unsafeAuthority is not None:
            return ("run-unsafe", self.runtime.unsafeAuthority.error)
        return None

    def _applyStepOutcomeLocked(self, work: _Work, events: list) -> None:
        job = work.job
        if job.state is JobState.CANCELLED:
            # Not a fault: exactly one fresh opportunity unless pausing/stopping (CP-4.07).
            if not (self._pauseRequested or self._stopRequested):
                self._stepPending = True
                self._reasons.add("continue")
            return
        if job.state is not JobState.SUCCEEDED:
            self._faultLocked("step-failed", f"{type(job.error).__name__}: {job.error}", job.jobId, events)
            return
        try:
            directive = parseStepDirective(job.result)
        except ValueError as err:
            # Outcome b: committed state stays committed (CP-6.03).
            self._faultLocked("invalid-directive", str(err), job.jobId, events)
            return
        if directive.next == "now":
            self._stepPending = True
            self._reasons.add("continue")
        elif directive.next == "at":
            self._nextStepAt = directive.at
        else:
            self._nextStepAt = None
        if directive.next != "now" and self._wakeGeneration != work.admittedWake:
            # A wake or event arrived while the step ran: no sleep (CP-4.04).
            self._stepPending = True

    def _faultLocked(self, kind: str, reason: str, jobId: str | None, events: list) -> None:
        self._lastFault = ExecutorFault(kind=kind, reason=reason, jobId=jobId)
        self._pauseRequested = False
        self._phase = ExecutorPhase.FAULTED
        events.append(("executor-fault", {"kind": kind, "reason": reason, "jobId": jobId}))

    def _enterUnsafeLocked(self, kind: str, error: BaseException | None, jobId: str | None) -> list[Job]:
        """Unsafe (CP-8.03): admission closed, queued Jobs returned for observable cancellation."""
        self._unsafe = {"kind": kind, "jobId": jobId, "error": error,
                        "cleanupErrors": () if error is None else getattr(error, "cleanupErrors", ())}
        self._lastFault = ExecutorFault(kind=kind, reason="" if error is None else f"{type(error).__name__}: {error}",
                                        jobId=jobId)
        self._phase = ExecutorPhase.UNSAFE
        self._admissionOpen = False
        self._pauseRequested = False
        self._stepPending = False
        cancelled = [work.job for work in self._queue]
        self._queue.clear()
        self._cond.notify_all()
        return cancelled

    def _trace(self, label: str, /, **attributes: object) -> None:
        self.runtime.trace(label, attributes={"applicationRunId": self.applicationRunId,
                                               **{k: v for k, v in attributes.items() if v is not None}})


class _PublicationFailed(Exception):
    """Internal: outcome publication itself failed (worker boundary makes the run unsafe)."""
