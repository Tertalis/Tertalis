# file: backend/application/executor.py ; version: 5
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
import time
import weakref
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
    "SubmittedJob",
    "ExecutorAdmissionClosed",
    "ExecutorFault",
    "ExecutorPhase",
    "ExecutorUnsafe",
    "StepDirective",
    "StopOutcome",
    "parseStepDirective",
]

DEFAULT_STOP_TIMEOUT = 30.0

# Worker termination policy: workers are NOT daemon threads, so a normal
# interpreter exit never kills a running Job mid-way. A host must stop its
# runs (RuntimeHost.stop / ApplicationRuntime.terminate). As a safety net for
# a host that forgets, interpreter shutdown (before non-daemon threads are
# joined) requests a graceful stop of every active executor: admission closes,
# queued unstarted Jobs are cancelled, the running Job finishes normally and
# the worker exits. No destructive runtime cleanup happens there.
_ACTIVE_EXECUTORS: weakref.WeakSet = weakref.WeakSet()


def _requestStopAtInterpreterShutdown() -> None:
    for executor in list(_ACTIVE_EXECUTORS):
        try:
            executor.stop(0.0, raiseCritical=False)
        except BaseException:  # noqa: BLE001 - shutdown must reach every executor.
            pass


_registerAtExit = getattr(threading, "_register_atexit", None)
if _registerAtExit is not None:
    _registerAtExit(_requestStopAtInterpreterShutdown)
# Without that hook a forgotten idle worker would block exit forever, so only
# then the worker falls back to a daemon thread.
_WORKER_DAEMON = _registerAtExit is None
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
    notificationError: BaseException | None = None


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


class SubmittedJob:
    """
    Host handle for a submitted Job: observe, wait, register done callbacks,
    request cancellation. The lifecycle transitions (start, finish, execution
    ownership) belong to the executor and are not exposed, so a host cannot
    put the Job into a state the executor did not produce.

    wait() returns at the Job's terminal publication; the executor publishes
    its own consequences (snapshot, next step opportunity) a moment later. A
    done callback runs after that publication, so use addDoneCallback when
    executor state must be observed consistently (CP-10.02).
    """

    __slots__ = ("_job",)

    def __init__(self, job: Job) -> None:
        self._job = job

    @property
    def jobId(self) -> str:
        return self._job.jobId

    @property
    def state(self) -> JobState:
        return self._job.state

    @property
    def terminal(self) -> bool:
        return self._job.terminal

    @property
    def result(self) -> object | None:
        return self._job.result

    @property
    def error(self) -> BaseException | None:
        return self._job.error

    @property
    def authority(self) -> JobAuthority | None:
        return self._job.authority

    @property
    def authoritativeStateAccepted(self) -> bool:
        return self._job.authoritativeStateAccepted

    @property
    def cleanupErrors(self) -> tuple[BaseException, ...]:
        return self._job.cleanupErrors

    @property
    def cancellationRequested(self) -> bool:
        return self._job.cancellationRequested

    def wait(self, timeout: float | None = None) -> bool:
        """Blocks until terminal publication; returns False on timeout."""
        return self._job.wait(timeout)

    def requestCancellation(self) -> bool:
        """Cancels while queued, or requests cancellation while running (CP-4.07)."""
        return self._job.requestCancellation()

    def addDoneCallback(self, callback) -> None:
        """callback(handle) runs exactly once, after the executor published the outcome."""
        if not callable(callback):
            raise TypeError("Job done callback must be callable.")
        self._job.addDoneCallback(lambda _job: callback(self))

    def __repr__(self) -> str:
        return f"SubmittedJob(jobId={self.jobId!r}, state={self.state!s})"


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
        self._liveScope: ExecutionScope | None = None
        self._disposing = 0  # detached Jobs whose terminal disposition is still in progress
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
            thread = threading.Thread(
                target=self._work,
                name=f"tertalis-executor-{self.applicationRunId}",
                daemon=_WORKER_DAEMON,  # see the worker termination policy above
            )
            # If start() raises nothing is recorded: the executor stays inactive
            # and stop() remains a plain no-worker stop.
            thread.start()
            self._activated = True
            self._thread = thread
            _ACTIVE_EXECUTORS.add(self)
        self._trace("executor-activated")

    @property
    def phase(self) -> ExecutorPhase:
        with self._cond:
            return self._phase

    def inspectionAllowed(self) -> bool:
        """Inspection is refused while stopping, stopped or unsafe (CP-5.02)."""
        with self._cond:
            return not self._stopRequested and self._unsafe is None and self._phase not in (
                ExecutorPhase.STOPPING, ExecutorPhase.STOPPED, ExecutorPhase.UNSAFE)

    def isCurrentAdmission(self, scope: ExecutionScope) -> bool:
        """
        Whether scope is exactly the live admission this executor issued, used
        on its worker (S4-R1). Called by the runtime under its lane.
        """
        with self._cond:
            return (scope is self._liveScope and scope.live
                    and self._thread is not None and threading.current_thread() is self._thread)

    def submit(self, capabilityId: str, payload: object | None = None) -> SubmittedJob:
        """
        Queues one input Job for an own-AppPack capability and returns its host
        handle (see SubmittedJob for what the handle allows and for observing
        executor state consistently).
        """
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
        return SubmittedJob(work.job)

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
        """
        Restarts after pause or a recoverable fault, with one step opportunity
        (CP-4.04: resume always counts as a wake, also when a requested pause
        is withdrawn before the boundary was reached).
        """
        with self._cond:
            self._requireAdmissionLocked()
            if not (self._pauseRequested or self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED)):
                return
            self._pauseRequested = False
            if self._phase in (ExecutorPhase.PAUSED, ExecutorPhase.FAULTED):
                if self._current is not None:
                    self._phase = ExecutorPhase.RUNNING
                elif not self._activated:
                    self._phase = ExecutorPhase.STARTING  # no worker yet
                else:
                    self._phase = ExecutorPhase.IDLE
            self._wakeGeneration += 1
            self._stepPending = True
            self._reasons.add("resume")
            self._cond.notify_all()

    def cancel(self, jobId: str) -> bool:
        """Cancels a queued Job, or requests cancellation of the running one (CP-4.07)."""
        target = None
        queued = False
        with self._cond:
            for work in self._queue:
                if work.job.jobId == jobId:
                    self._queue.remove(work)
                    target = work.job
                    queued = True
                    # Same detach accounting as stop: a concurrent stop cannot
                    # report complete while this Job is still Pending (S4-R2a).
                    self._disposing += 1
                    break
            else:
                if self._current is not None and self._current.job.jobId == jobId:
                    target = self._current.job
        if target is None:
            return False
        if queued:
            critical = self._dispose([target])
            if critical is not None:
                raise critical
        else:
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

    def stop(self, timeout: float = DEFAULT_STOP_TIMEOUT, *, raiseCritical: bool = True) -> StopOutcome:
        """
        Closes admission, cancels queued unstarted Jobs, waits for the running
        Job and the worker (CP-7.01). Idempotent and retryable; an expired wait
        is incomplete and names the running Job (CP-7.02).

        Complete means: every detached queued Job is terminal (also those a
        concurrent stop or the worker is disposing) and the worker has exited.
        The timeout is one deadline for the whole call; done callbacks of the
        Jobs this call cancels run synchronously on the calling thread first
        and count against it, but cannot be interrupted (callbacks must be
        non-blocking notifications, CP-10.04).

        This stops the worker only. It is not by itself authority for
        destructive runtime cleanup: an inspection admitted before the stop may
        still be running on the run lane, and the step 5 termination contract
        drains it (S4-R4). Must be called outside host and runtime locks.

        A critical done-callback failure from the Jobs this call cancels is
        re-raised after the stop work, or, with raiseCritical=False (the
        termination contract), returned in StopOutcome.notificationError so the
        stop disposition is never lost.
        """
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._cond:
            self._stopRequested = True
            self._admissionOpen = False
            self._pauseRequested = False
            cancelled = self._detachQueueLocked()
            self._stepPending = False
            if self._phase not in (ExecutorPhase.UNSAFE, ExecutorPhase.STOPPED):
                self._phase = ExecutorPhase.STOPPING
            thread = self._thread
            self._cond.notify_all()
        critical = self._dispose(cancelled)
        if cancelled:
            self._trace("executor-queued-cancelled", count=len(cancelled))
        outcome = self._awaitStop(thread, deadline)
        if critical is not None:
            if not raiseCritical:
                return StopOutcome(outcome.complete, outcome.runningJobId, outcome.reason, critical)
            critical.add_note(f"Raised by a done callback during executor stop; stop outcome: {outcome}.")
            raise critical
        return outcome

    def _awaitStop(self, thread: threading.Thread | None, deadline: float) -> StopOutcome:
        if thread is not None and thread is threading.current_thread():
            return StopOutcome(False, None, "stop requested from the executor worker; it exits after this notification")
        if thread is not None:
            thread.join(max(0.0, deadline - time.monotonic()))
            if thread.is_alive():
                with self._cond:
                    running = None if self._current is None else self._current.job.jobId
                self._trace("executor-stop-incomplete", jobId=running)
                return StopOutcome(False, running, "timeout")
        with self._cond:
            drained = self._cond.wait_for(lambda: self._disposing == 0, max(0.0, deadline - time.monotonic()))
            if drained:
                self._phase = ExecutorPhase.STOPPED
            unknown = None
            if self._current is not None and not self._current.job.terminal:
                unknown = self._current.job.jobId
        if not drained:
            self._trace("executor-stop-incomplete", reason="queued work disposal in progress")
            return StopOutcome(False, None, "queued work disposal in progress")
        self._trace("executor-stopped", unknownJobId=unknown)
        if unknown is not None:
            return StopOutcome(True, None, f"stopped; run unsafe, outcome of Job {unknown} unknown")
        return StopOutcome(True, None, "stopped")

    def _detachQueueLocked(self) -> list[Job]:
        """Detaches queued Jobs for disposal; counted until they are terminal."""
        jobs = [work.job for work in self._queue]
        self._queue.clear()
        self._disposing += len(jobs)
        return jobs

    def _dispose(self, jobs: list[Job]) -> BaseException | None:
        """
        Cancels detached unstarted Jobs as one batch (S4-R2): every Job becomes
        terminal before any done callback runs, so a callback failure cannot
        strand the rest. Callback failures are notification failures: counted
        and traced; a critical one is returned for the caller to re-raise after
        its own work. Inside an enclosing boundary (the worker) callbacks are
        deferred to it.
        """
        if not jobs:
            return None
        try:
            with jobDispatchBoundary():
                try:
                    for job in jobs:
                        job.requestCancellation()
                finally:
                    with self._cond:
                        self._disposing -= len(jobs)
                        self._cond.notify_all()
        except BaseException as error:  # noqa: BLE001 - raised by done callbacks after all were terminal.
            with self._cond:
                self._notificationFailures += 1
            self._trace("executor-notification-failed", errorType=type(error).__name__)
            if not isinstance(error, Exception):
                return error
        return None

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
                if not self._execute(work):
                    return
        except BaseException as error:  # noqa: BLE001 - the worker boundary records everything.
            critical = self._enterWorkerFailure(error)
            if critical is not None:
                with self._cond:
                    self._unsafe.setdefault("notificationErrors", []).append(critical)
        finally:
            with self._cond:
                self._cond.notify_all()

    def _enterWorkerFailure(self, error: BaseException) -> BaseException | None:
        """
        Unsafe because the worker itself failed. The selected Job stays named:
        disposed of if it never started, kept as current when it is Running with
        an unknown outcome (no fabricated terminal result), released when it
        is already terminal.
        """
        with self._cond:
            current = self._current
            jobs: list[Job] = []
            if self._unsafe is None:
                jobs = self._enterUnsafeLocked("worker-failed", error, None if current is None else current.job)
            if current is not None:
                if current.job.state is JobState.PENDING:
                    jobs.append(current.job)
                    self._disposing += 1
                    self._current = None
                elif current.job.terminal:
                    self._current = None
        critical = self._dispose(jobs)
        self._trace("executor-unsafe", kind="worker-failed", errorType=type(error).__name__,
                    jobId=None if current is None else current.job.jobId)
        return critical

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

    def _execute(self, work: _Work) -> bool:
        """
        Runs one admitted Job inside its live scope and the worker's outer
        dispatch boundary. A failure before or during publication is handled
        inside the boundary (unsafe evidence, closed admission, disposal), so
        deferred callbacks become eligible only after that is published
        (S4-R3a); anything escaping the boundary afterwards is a done-callback
        notification failure. Returns False when the worker must stop.
        """
        failed = False
        try:
            with jobDispatchBoundary():
                try:
                    self._trace("executor-job-admitted", jobId=work.job.jobId, capabilityId=work.capabilityId,
                                kind=work.kind, reason=work.reason)
                    scope = ExecutionScope(applicationRunId=self.applicationRunId, jobId=work.job.jobId)
                    raised: BaseException | None = None
                    with self._cond:
                        self._liveScope = scope
                    try:
                        with executionScope(scope):
                            try:
                                self.runtime.runJob(work.capabilityId, work.payload, job=work.job)
                            except BaseException as error:  # noqa: BLE001 - classified at publication.
                                raised = error
                    finally:
                        with self._cond:
                            scope.expire()
                            self._liveScope = None
                    # Scope expired; publish before any callback becomes eligible.
                    self._publishOutcome(work, scope, raised)
                except BaseException as error:  # noqa: BLE001 - worker failure, published before callbacks.
                    failed = True
                    self._enterWorkerFailure(error)
        except BaseException as error:  # noqa: BLE001 - raised by deferred done callbacks.
            with self._cond:
                self._notificationFailures += 1
                if self._unsafe is not None and not isinstance(error, Exception):
                    self._unsafe.setdefault("notificationErrors", []).append(error)
            self._trace("executor-notification-failed", jobId=work.job.jobId, errorType=type(error).__name__)
        return not failed

    def _publishOutcome(self, work: _Work, scope: ExecutionScope, raised: BaseException | None) -> None:
        job = work.job
        cancelled: list[Job] = []
        events: list[tuple[str, dict[str, object]]] = []
        with self._cond:
            # The selected work stays current until its outcome or evidence is
            # published (S4-R3a).
            refused = (raised is not None and not scope.admitted and job.state is JobState.PENDING
                       and not self.runtime.authorityUnsafe)
            unsafe = None if refused else self._unsafeReason(job, raised)
            if refused:
                # runJob refused the request before admission (runtime stopping or
                # closed, admission refused): nothing ran, authority is untouched.
                # The Job is disposed of; a refused step is a recoverable fault.
                cancelled.append(job)
                self._disposing += 1
                events.append(("executor-job-refused", {"jobId": job.jobId, "kind": work.kind,
                                                        "errorType": type(raised).__name__}))
                if work.kind == "step":
                    self._faultLocked("step-refused", f"{type(raised).__name__}: {raised}", job.jobId, events,
                                      errorType=type(raised).__name__)
            elif unsafe is not None:
                kind, error = unsafe
                cancelled = self._enterUnsafeLocked(kind, error, job)
                if job.state is JobState.PENDING:
                    # runJob raised before the single tryStart: never stranded (S4-R3).
                    cancelled.append(job)
                    self._disposing += 1
                if job.state is JobState.PENDING or job.terminal:
                    self._current = None
                # A Running Job with unknown outcome stays current: no fabricated result.
                events.append(("executor-unsafe", {"kind": kind, "jobId": job.jobId,
                                                   "errorType": None if error is None else type(error).__name__}))
            elif work.kind == "submitted":
                if scope.started:
                    # A submitted Job that reached execution is an event for the step (CP-4.03).
                    self._wakeGeneration += 1
                    self._stepPending = True
                    self._reasons.add("event")
            else:
                self._applyStepOutcomeLocked(work, events)
            if unsafe is None:
                self._current = None
            if self._phase is ExecutorPhase.RUNNING:
                self._phase = self._boundaryPhaseLocked()
            self._cond.notify_all()
        self._dispose(cancelled)  # inside the worker boundary: callbacks deferred to it
        events.append(("executor-job-finished", {"jobId": job.jobId, "kind": work.kind,
                                                 "state": str(job.state), "authority": str(job.authority)}))
        for name, attributes in events:
            self._trace(name, **attributes)

    def _boundaryPhaseLocked(self) -> ExecutorPhase:
        """
        Phase right after publication, before the next selection: what the
        executor is about to do, never paused before the boundary is handled.
        """
        if self._stopRequested:
            return ExecutorPhase.STOPPING
        if self._queue or self._stepPending or self._pauseRequested:
            return ExecutorPhase.RUNNING
        if self._nextStepAt is not None:
            return ExecutorPhase.SLEEPING
        return ExecutorPhase.IDLE

    def _unsafeReason(self, job: Job, raised: BaseException | None) -> tuple[str, BaseException | None] | None:
        """Outcome d (CP-6.03): no terminal Job or authority possibly unresolved."""
        if self.runtime.authorityUnsafe and raised is not None and not job.terminal:
            culprit = self.runtime.unsafeAuthority
            return ("run-unsafe", raised if culprit is None else culprit.error)
        if raised is not None and not (job.terminal and job.authority is JobAuthority.RESOLVED and raised is job.error):
            return ("execution-raised", raised)
        if not job.terminal:
            return ("no-terminal-job", raised)
        if job.authority is not JobAuthority.RESOLVED:
            return (f"authority-{job.authority}", job.error)
        if self.runtime.authorityUnsafe:
            culprit = self.runtime.unsafeAuthority
            return ("run-unsafe", None if culprit is None else culprit.error)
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
            self._faultLocked("step-failed", f"{type(job.error).__name__}: {job.error}", job.jobId, events,
                              errorType=type(job.error).__name__)
            return
        try:
            directive = parseStepDirective(job.result)
        except ValueError as err:
            # Outcome b: committed state stays committed (CP-6.03).
            self._faultLocked("invalid-directive", str(err), job.jobId, events, errorType="ValueError")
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

    def _faultLocked(self, kind: str, reason: str, jobId: str | None, events: list,
                     errorType: str | None = None) -> None:
        self._lastFault = ExecutorFault(kind=kind, reason=reason, jobId=jobId)
        self._pauseRequested = False
        self._phase = ExecutorPhase.FAULTED
        # Traces carry no payload-derived text: the error type only (the full
        # reason stays in snapshot()["lastFault"]).
        events.append(("executor-fault", {"kind": kind, "jobId": jobId, "errorType": errorType}))

    def _enterUnsafeLocked(self, kind: str, error: BaseException | None, job: Job | None) -> list[Job]:
        """
        Unsafe (CP-8.03): admission closed; queued Jobs detached for observable
        cancellation; the run's authority is marked unknown at the runtime too,
        so saves and mediated work are refused there (S4-R3). First evidence
        is kept.
        """
        jobId = None if job is None else job.jobId
        reason = "" if error is None else f"{type(error).__name__}: {error}"
        cleanupErrors: tuple = ()
        if job is not None and job.cleanupErrors:
            cleanupErrors = job.cleanupErrors
        elif error is not None:
            cleanupErrors = getattr(error, "cleanupErrors", ())
        self._unsafe = {
            "kind": kind, "jobId": jobId, "job": job, "jobState": None if job is None else str(job.state),
            "error": error, "cleanupErrors": cleanupErrors,
        }
        self._lastFault = ExecutorFault(kind=kind, reason=reason, jobId=jobId)
        self._phase = ExecutorPhase.UNSAFE
        self._admissionOpen = False
        self._pauseRequested = False
        self._stepPending = False
        self.runtime.markAuthorityUnknown({"kind": f"executor-{kind}", "jobId": jobId, "reason": reason})
        cancelled = self._detachQueueLocked()
        self._cond.notify_all()
        return cancelled

    def _trace(self, label: str, /, **attributes: object) -> None:
        self.runtime.trace(label, attributes={"applicationRunId": self.applicationRunId,
                                               **{k: v for k, v in attributes.items() if v is not None}})

