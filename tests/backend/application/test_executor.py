# file: tests/backend/application/test_executor.py ; version: 1
"""
ApplicationExecutor core (application-execution checkpoint rev 3 sections 3-8,
10, 11; plan step 4). The fixture AppPack's step is scripted by the test and
driven by events and a ManualClock; nothing here waits with arbitrary sleeps.
"""
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backend.application.applicationRuntime import ApplicationRuntime
from backend.application.executionScope import ExecutionAdmissionRefused, currentExecutionScope
from backend.application.executor import (ApplicationExecutor, ExecutorAdmissionClosed, ExecutorPhase,
                                          ExecutorUnsafe, parseStepDirective)
from backend.context import CodeEntryIdentity, InspectionRefused
from backend.io.managedIo import IoWriteError, ManagedIoTransaction
from backend.orchestration import Job, JobState
from backend.orchestration.runtime import JobAuthority
from backend.packs.runtime import PackResolver
from backend.registration import RegistrationScope
from backend.runtime.clock import ManualClock
from backend.values import MISSING

TIMEOUT = 5
START = datetime(2026, 11, 27, 18, 0, tzinfo=timezone(timedelta(hours=1)))
STEP = "test.step@1"


class Rig:
    """One opted-in run: runtime, executor, scripted step and helper capabilities."""

    def __init__(self, clock=None, appPackId="test.app"):
        self.clock = clock or ManualClock(START)
        self.runtime = ApplicationRuntime(appPackId=appPackId, packResolver=PackResolver(roots=()), clock=self.clock)
        self.runtime.start()
        self.identity = CodeEntryIdentity(
            applicationId=self.runtime.applicationRun.application.applicationId,
            applicationRunId=self.runtime.applicationRun.applicationRunId,
            packId=appPackId, packVersion="1.0.0", codeEntryId="entry",
            codeEntryInstanceId=f"executor-entry-{id(self)}", sourceSha256="sha",
            implementationFormat="python-source@1", implementationId="impl",
        )
        self.runtime.registerCodeEntry(self.identity, Path.cwd())
        self.scopes = []
        self.changed = threading.Condition()
        self.steps = []          # step payloads, in order
        self.order = []          # ("step", reason) / ("work", name)
        self.script = []         # callables(ctx, payload) -> directive
        self.register(STEP, self._step)
        self.register("test.work@1", self._workHandler)
        self.executor = ApplicationExecutor(self.runtime, stepCapabilityId=STEP)

    def register(self, capabilityId, handler, ownerId=None):
        scope = RegistrationScope()
        self.runtime.capabilities.register(scope, ownerId=ownerId or self.identity.codeEntryInstanceId,
                                           capabilityId=capabilityId, handler=handler)
        scope.publish()
        self.scopes.append(scope)

    def _record(self, item):
        with self.changed:
            self.order.append(item)
            self.changed.notify_all()

    def _step(self, ctx, payload):
        with self.changed:
            self.steps.append(payload)
        action = self.script.pop(0) if self.script else (lambda c, p: {"next": "idle"})
        self._record(("step", payload["reason"]))
        return action(ctx, payload)

    def _workHandler(self, ctx, payload):
        payload = payload or {}
        gate = payload.get("gate")
        if gate is not None:
            assert GATES[gate].wait(TIMEOUT)
        if payload.get("write"):
            transaction = ctx.memory.openTransaction()
            transaction.set(payload["write"], payload.get("value", True))
            transaction.commit()
        self._record(("work", payload.get("name")))
        return payload.get("name")

    def waitFor(self, predicate, what="condition"):
        with self.changed:
            assert self.changed.wait_for(predicate, TIMEOUT), f"timed out waiting for {what}"

    def waitSteps(self, count):
        self.waitFor(lambda: len(self.steps) >= count, f"{count} steps")

    def waitPhase(self, *phases, settled=True):
        """Waits until the executor is in one of phases with nothing running or pending."""
        executor = self.executor

        def reached():
            if executor._phase not in phases:
                return False
            if settled and executor._phase in (ExecutorPhase.IDLE, ExecutorPhase.SLEEPING):
                return executor._current is None and not executor._stepPending and not executor._queue
            return True

        with executor._cond:
            assert executor._cond.wait_for(reached, TIMEOUT), f"timed out waiting for {phases}, at {executor._phase}"

    def close(self):
        outcome = self.executor.stop(TIMEOUT)
        assert outcome.complete, outcome
        for scope in self.scopes:
            scope.withdraw()
        self.runtime.unregisterCodeEntry(self.identity.codeEntryInstanceId)
        self.runtime.close()


GATES: dict[str, threading.Event] = {}


@pytest.fixture
def rig():
    GATES.clear()
    created = []

    def make(**kwargs):
        instance = Rig(**kwargs)
        created.append(instance)
        return instance

    yield make
    for instance in created:
        for gate in GATES.values():
            gate.set()
        instance.close()


def gate(name):
    GATES[name] = threading.Event()
    return GATES[name]


def blockingStep(event, *, directive=None, check=None):
    def action(ctx, payload):
        assert event.wait(TIMEOUT)
        if check:
            check(ctx)
        return directive or {"next": "idle"}
    return action


# ---------------------------------------------------------------------------
# Directives
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", [None, [], {}, {"next": "later"}, {"next": "now", "x": 1},
                                   {"next": "at"}, {"next": "at", "at": 5}, {"next": "at", "at": "2026-11-27T18:00:00"},
                                   {"next": "at", "at": "not a time"}, {"next": "idle", "at": "2026-11-27T18:00:00+01:00"}])
def test_invalid_directives_are_rejected(value):
    with pytest.raises(ValueError):
        parseStepDirective(value)


def test_valid_directives():
    assert parseStepDirective({"next": "now"}).next == "now"
    assert parseStepDirective({"next": "idle"}).next == "idle"
    at = parseStepDirective({"next": "at", "at": "2026-11-27T18:00:00+01:00"})
    assert at.next == "at" and at.at == START


# ---------------------------------------------------------------------------
# Start, chaining, sleeping
# ---------------------------------------------------------------------------


def test_inactive_until_activate_then_start_step_with_clock_now(rig):
    r = rig()
    assert r.executor.phase is ExecutorPhase.STARTING and r.steps == []
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.steps == [{"reason": "start", "now": START.isoformat()}]
    r.executor.activate()  # idempotent


def test_now_chains_steps(rig):
    r = rig()
    r.script = [lambda c, p: {"next": "now"}, lambda c, p: {"next": "now"}]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "continue", "continue"]


def test_at_sleeps_until_due_under_manual_clock(rig):
    r = rig()
    r.script = [lambda c, p: {"next": "at", "at": (START + timedelta(seconds=60)).isoformat()}]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.SLEEPING)
    assert r.executor.snapshot()["nextStepAt"] == (START + timedelta(seconds=60)).isoformat()
    r.clock.advance(30)
    r.waitPhase(ExecutorPhase.SLEEPING)
    assert len(r.steps) == 1
    r.clock.advance(30)
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "due"]
    assert r.steps[1]["now"] == (START + timedelta(seconds=60)).isoformat()


def test_past_at_is_due_at_once(rig):
    r = rig()
    r.script = [lambda c, p: {"next": "at", "at": (START - timedelta(seconds=10)).isoformat()}]
    r.executor.activate()
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "due"]


def test_clock_advance_while_idle_never_creates_a_step(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    for _ in range(20):
        r.clock.advance(3600)
        r.waitPhase(ExecutorPhase.IDLE)
    r.clock.setWall(START + timedelta(days=30))
    r.waitPhase(ExecutorPhase.IDLE)
    assert len(r.steps) == 1


def test_no_step_while_sleeping_over_a_long_interval(rig):
    r = rig()
    due = START + timedelta(days=1)
    r.script = [lambda c, p: {"next": "at", "at": due.isoformat()}]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.SLEEPING)
    for _ in range(143):  # 143 x 10 min < 1 day
        r.clock.advance(600)
        r.waitPhase(ExecutorPhase.SLEEPING)
    assert len(r.steps) == 1
    r.clock.advance(600)
    r.waitSteps(2)
    assert r.steps[1]["reason"] == "due"


def test_advance_during_a_step_is_reconciled_when_directive_applies(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release, directive={"next": "at", "at": (START + timedelta(seconds=30)).isoformat()})]
    r.executor.activate()
    r.waitSteps(1)
    r.clock.advance(60)  # during the step: no opportunity by itself
    release.set()
    r.waitSteps(2)
    assert r.steps[1]["reason"] == "due"


# ---------------------------------------------------------------------------
# Submitted work, wake, coalescing
# ---------------------------------------------------------------------------


def test_idle_until_submit_then_event_step(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    job = r.executor.submit("test.work@1", {"name": "A"})
    assert job.wait(TIMEOUT) and job.state is JobState.SUCCEEDED and job.result == "A"
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.order == [("step", "start"), ("work", "A"), ("step", "event")]


def test_fifo_submitted_before_step_and_coalesced_opportunity(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    a = r.executor.submit("test.work@1", {"name": "A"})
    b = r.executor.submit("test.work@1", {"name": "B"})
    r.executor.wake()
    assert r.executor.snapshot()["queuedJobIds"] == [a.jobId, b.jobId]
    release.set()
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.order == [("step", "start"), ("work", "A"), ("work", "B"), ("step", "event")]


def test_pre_start_cancelled_submission_creates_no_opportunity(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    queued = r.executor.submit("test.work@1", {"name": "never"})
    calls = []
    queued.addDoneCallback(calls.append)
    assert r.executor.cancel(queued.jobId) is True
    assert queued.state is JobState.CANCELLED and calls == [queued]
    release.set()
    r.waitPhase(ExecutorPhase.IDLE)
    assert len(r.steps) == 1 and ("work", "never") not in r.order
    assert r.executor.cancel(queued.jobId) is False


def test_handle_cancelled_queued_submission_reaches_selection_but_creates_no_opportunity(rig):
    """Cancelled through its handle, the Job stays queued, is selected, never starts."""
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    queued = r.executor.submit("test.work@1", {"name": "never"})
    assert queued.requestCancellation() is True
    assert r.executor.snapshot()["queuedJobIds"] == [queued.jobId]
    release.set()
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.executor.snapshot()["queued"] == 0
    assert len(r.steps) == 1 and ("work", "never") not in r.order


def test_wake_and_generation_together_are_never_lost(rig):
    """Many wakes during one step coalesce into exactly one further step."""
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    for _ in range(5):
        r.executor.wake()
    release.set()
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "wake"]


def test_wake_during_a_step_returning_idle_is_not_lost(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    r.executor.wake()
    release.set()
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "wake"]
    assert r.executor.snapshot()["wakeGeneration"] == 1


def test_submit_rules(rig):
    r = rig()
    with pytest.raises(ValueError):
        r.executor.submit(STEP)
    r.register("other.work@1", lambda ctx, p: None, ownerId=None)
    foreign = CodeEntryIdentity(
        applicationId=r.runtime.applicationRun.application.applicationId,
        applicationRunId=r.runtime.applicationRun.applicationRunId,
        packId="other.mod", packVersion="1.0.0", codeEntryId="entry", codeEntryInstanceId="foreign-entry",
        sourceSha256="sha", implementationFormat="python-source@1", implementationId="impl")
    r.runtime.registerCodeEntry(foreign, Path.cwd())
    try:
        r.register("foreign.work@1", lambda ctx, p: None, ownerId="foreign-entry")
        with pytest.raises(ValueError, match="not owned"):
            r.executor.submit("foreign.work@1")
    finally:
        r.scopes.pop().withdraw()
        r.runtime.unregisterCodeEntry("foreign-entry")
    with pytest.raises(LookupError):
        r.executor.submit("missing.work@1")


# ---------------------------------------------------------------------------
# Cancellation, pause, resume
# ---------------------------------------------------------------------------


def test_cancelled_step_gets_exactly_one_fresh_opportunity(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release, check=lambda ctx: ctx.cancellation.raiseIfRequested())]
    r.executor.activate()
    r.waitSteps(1)
    stepJobId = r.executor.snapshot()["current"]["jobId"]
    assert r.executor.cancel(stepJobId) is True
    release.set()
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert [p["reason"] for p in r.steps] == ["start", "continue"]
    assert r.executor.snapshot()["lastFault"] is None


def test_cancelled_step_while_pause_requested_gets_no_opportunity(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release, check=lambda ctx: ctx.cancellation.raiseIfRequested())]
    r.executor.activate()
    r.waitSteps(1)
    r.executor.pause()
    snapshot = r.executor.snapshot()
    assert snapshot["phase"] == "running" and snapshot["pauseRequested"] is True
    r.executor.cancel(snapshot["current"]["jobId"])
    release.set()
    r.waitPhase(ExecutorPhase.PAUSED)
    assert len(r.steps) == 1 and r.executor.snapshot()["pauseRequested"] is False
    r.executor.resume()
    r.waitSteps(2)
    assert r.steps[1]["reason"] == "resume"


def test_pause_holds_submitted_work_until_resume(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    r.executor.pause()
    assert r.executor.phase is ExecutorPhase.PAUSED
    job = r.executor.submit("test.work@1", {"name": "held"})
    assert job.wait(0.05) is False and job.state is JobState.PENDING
    r.executor.resume()
    assert job.wait(TIMEOUT)
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.order[1:] == [("work", "held"), ("step", "event")]


def test_cancel_running_submitted_job(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    gate("running")
    entered = threading.Event()

    def cancellable(ctx, payload):
        entered.set()
        assert GATES["running"].wait(TIMEOUT)
        ctx.cancellation.raiseIfRequested()
        return "done"

    r.register("test.cancellable@1", cancellable)
    job = r.executor.submit("test.cancellable@1")
    assert entered.wait(TIMEOUT)  # really started, not merely selected
    assert r.executor.cancel(job.jobId) is True
    GATES["running"].set()
    assert job.wait(TIMEOUT) and job.state is JobState.CANCELLED
    r.waitSteps(2)  # it reached execution: one event opportunity
    assert r.steps[1]["reason"] == "event"


# ---------------------------------------------------------------------------
# Admission and inspection
# ---------------------------------------------------------------------------


def test_direct_run_job_and_invocation_are_refused_running_and_paused(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    refused = []

    def attempt():
        for call in (lambda: r.runtime.runJob("test.work@1"), lambda: r.runtime.invokeCapability("test.work@1")):
            try:
                call()
            except ExecutionAdmissionRefused as err:
                refused.append(err)

    probe = threading.Thread(target=attempt)
    probe.start()
    release.set()
    probe.join(TIMEOUT)
    assert len(refused) == 2
    r.waitPhase(ExecutorPhase.IDLE)
    r.executor.pause()
    with pytest.raises(ExecutionAdmissionRefused):
        r.runtime.runJob("test.work@1")
    with pytest.raises(ExecutionAdmissionRefused):
        r.runtime.invokeCapability("test.work@1")
    assert ("work", None) not in r.order


def test_nested_capability_call_inside_step_allowed_but_nested_job_refused(rig):
    r = rig()
    r.register("test.helper@1", lambda ctx, payload: {"helped": payload})
    seen = {}

    def step(ctx, payload):
        seen["helper"] = ctx.capabilities.call("test.helper@1", 7)
        scope = currentExecutionScope()
        seen["scope"] = (scope.applicationRunId, scope.admitted, scope.started)
        try:
            r.runtime.runJob("test.work@1")
        except ExecutionAdmissionRefused:
            seen["nested"] = "refused"
        return {"next": "idle"}

    r.script = [step]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    assert seen == {"helper": {"helped": 7}, "scope": (r.runtime.applicationRun.applicationRunId, True, True),
                    "nested": "refused"}


def test_inspection_reads_while_paused_and_refuses_mutation(rig, tmp_path):
    r = rig()
    r.script = [lambda ctx, p: (ctx.memory.openTransaction().set("test/state", 41) or None) or {"next": "idle"}]

    def commitStep(ctx, payload):
        transaction = ctx.memory.openTransaction()
        transaction.set("test/state", 41)
        transaction.commit()
        return {"next": "idle"}

    r.script = [commitStep]
    attempts = {}
    target = tmp_path / "inspection.json"

    def inspect(ctx, payload):
        attempts["load"] = ctx.memory.load("test/state")
        for name, action in {
            "transaction": lambda: ctx.memory.openTransaction(),
            "io": lambda: ctx.io.writeJsonAtomic(target, {}),
            "llm": lambda: ctx.llm.run(providerName="x", query=None),
            "llmProfile": lambda: ctx.llm.profile(providerName="x"),
            "nested": lambda: ctx.capabilities.call("test.inspectNested@1"),
        }.items():
            try:
                action()
                attempts[name] = "allowed"
            except InspectionRefused:
                attempts[name] = "refused"
        try:
            ctx.capabilities.register("test.late@1", lambda c, p: None)
            attempts["register"] = "allowed"
        except Exception:  # noqa: BLE001
            attempts["register"] = "refused"
        return "inspected"

    def nested(ctx, payload):
        ctx.memory.openTransaction()

    r.register("test.inspect@1", inspect)
    r.register("test.inspectNested@1", nested)
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    r.executor.pause()
    assert r.runtime.invokeInspection("test.inspect@1") == "inspected"
    assert attempts == {"load": 41, "transaction": "refused", "io": "refused", "llm": "refused",
                        "llmProfile": "refused", "nested": "refused", "register": "refused"}
    assert not target.exists()


def test_inspection_refused_when_stopping_or_unsafe(rig, tmp_path):
    r = rig()
    r.register("test.inspectOk@1", lambda ctx, p: "ok")
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.runtime.invokeInspection("test.inspectOk@1") == "ok"
    assert r.executor.stop(TIMEOUT).complete
    with pytest.raises(InspectionRefused):
        r.runtime.invokeInspection("test.inspectOk@1")


# ---------------------------------------------------------------------------
# Faults and unsafe
# ---------------------------------------------------------------------------


def test_invalid_directive_after_commit_faults_without_undoing_state(rig):
    r = rig()

    def step(ctx, payload):
        transaction = ctx.memory.openTransaction()
        transaction.set("test/committed", "kept")
        transaction.commit()
        return {"next": "tomorrow"}

    r.script = [step]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.FAULTED)
    snapshot = r.executor.snapshot()
    assert snapshot["lastFault"]["kind"] == "invalid-directive"
    assert r.runtime.applicationRun.application.committedState.load("test/committed") == "kept"
    job = r.executor.submit("test.work@1", {"name": "while-faulted"})
    assert job.wait(0.05) is False
    r.executor.resume()
    assert job.wait(TIMEOUT)
    r.waitSteps(2)
    assert r.steps[1]["reason"] in ("event", "resume")


def test_failed_step_faults_and_is_not_retried(rig):
    r = rig()

    def step(ctx, payload):
        transaction = ctx.memory.openTransaction()
        transaction.set("test/failed", "never")
        raise ValueError("step broke")

    r.script = [step]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.FAULTED)
    assert r.executor.snapshot()["lastFault"]["kind"] == "step-failed"
    assert "step broke" in r.executor.snapshot()["lastFault"]["reason"]
    assert r.runtime.applicationRun.application.committedState.load("test/failed") is MISSING
    assert len(r.steps) == 1
    r.executor.resume()
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert r.steps[1]["reason"] == "resume"


def test_partial_acceptance_makes_executor_unsafe(rig, tmp_path):
    r = rig()
    output = tmp_path / "partial.json"

    def writing(ctx, payload):
        transaction = ctx.memory.openTransaction()
        transaction.set("test/partial", "accepted")
        transaction.commit()
        ctx.io.writeJsonAtomic(output, {"saved": True})
        return "ok"

    r.register("test.partial@1", writing)
    r.register("test.inspectOk@1", lambda ctx, p: "ok")
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    originalCommit = ManagedIoTransaction.commit

    def failingCommit(self):
        if self._writes:  # only the Job that actually writes files
            raise IoWriteError("injected")
        return originalCommit(self)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ManagedIoTransaction, "commit", failingCommit)
        partial = r.executor.submit("test.partial@1")
        queued = r.executor.submit("test.work@1", {"name": "never"})
        calls = []
        notified = threading.Event()
        queued.addDoneCallback(lambda j: (calls.append(j), notified.set()))
        release.set()
        assert partial.wait(TIMEOUT)
        r.waitPhase(ExecutorPhase.UNSAFE, settled=False)
    assert partial.authority is JobAuthority.PARTIALLY_ACCEPTED
    # Dispatched by the worker after its publication (observable cancellation).
    assert notified.wait(TIMEOUT)
    assert queued.state is JobState.CANCELLED and calls == [queued]
    evidence = r.executor.unsafeEvidence
    assert evidence["job"] is partial and evidence["kind"].startswith("authority-")
    for request in (lambda: r.executor.submit("test.work@1"), r.executor.wake, r.executor.resume, r.executor.pause):
        with pytest.raises(ExecutorUnsafe):
            request()
    with pytest.raises(Exception):
        r.runtime.invokeInspection("test.inspectOk@1")
    assert r.executor.snapshot()["admission"] == "closed"
    assert ("work", "never") not in r.order


def test_unexpected_run_job_exception_is_unsafe_with_evidence(rig):
    r = rig()
    boom = RuntimeError("injected tryStart failure")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Job, "tryStart", lambda self: (_ for _ in ()).throw(boom))
        r.executor.activate()
        r.waitPhase(ExecutorPhase.UNSAFE, settled=False)
    evidence = r.executor.unsafeEvidence
    assert evidence["kind"] == "execution-raised" and evidence["error"] is boom
    assert r.executor.snapshot()["admission"] == "closed"
    with pytest.raises(ExecutorUnsafe):
        r.executor.submit("test.work@1")


# ---------------------------------------------------------------------------
# Stop
# ---------------------------------------------------------------------------


def test_stop_closes_admission_and_cancels_queued(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release)]
    r.executor.activate()
    r.waitSteps(1)
    queued = r.executor.submit("test.work@1", {"name": "queued"})
    stopping = []
    stopper = threading.Thread(target=lambda: stopping.append(r.executor.stop(TIMEOUT)))
    stopper.start()
    assert queued.wait(TIMEOUT) and queued.state is JobState.CANCELLED
    with pytest.raises(ExecutorAdmissionClosed):
        r.executor.submit("test.work@1")
    release.set()
    stopper.join(TIMEOUT)
    assert stopping[0].complete and r.executor.phase is ExecutorPhase.STOPPED
    assert r.executor.stop(TIMEOUT).complete  # idempotent
    r.executor.activate()  # no-op after stop
    assert r.executor.phase is ExecutorPhase.STOPPED


def test_stop_timeout_is_incomplete_and_retryable_after_cancellation(rig):
    r = rig()
    release = threading.Event()
    r.script = [blockingStep(release, check=lambda ctx: ctx.cancellation.raiseIfRequested())]
    r.executor.activate()
    r.waitSteps(1)
    stepJobId = r.executor.snapshot()["current"]["jobId"]
    outcome = r.executor.stop(0.05)
    assert outcome.complete is False and outcome.runningJobId == stepJobId
    assert r.executor._thread.is_alive()
    assert r.executor.cancel(stepJobId) is True
    release.set()
    retry = r.executor.stop(TIMEOUT)
    assert retry.complete and r.executor.phase is ExecutorPhase.STOPPED
    assert len(r.steps) == 1  # cancelled step during stopping: no fresh opportunity


def test_stop_before_activation(rig):
    r = rig()
    job = r.executor.submit("test.work@1", {"name": "never"})
    assert r.executor.stop(TIMEOUT).complete
    assert job.state is JobState.CANCELLED and r.steps == []


# ---------------------------------------------------------------------------
# Callbacks on the worker
# ---------------------------------------------------------------------------


def test_callbacks_run_after_scope_release_and_coherent_publication(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    observed = []

    def callback(job):
        snapshot = r.executor.snapshot()
        acquired = []

        def probe():
            ok = r.runtime._lane.acquire(timeout=TIMEOUT)
            acquired.append(ok)
            if ok:
                r.runtime._lane.release()

        thread = threading.Thread(target=probe)
        thread.start()
        thread.join(TIMEOUT)
        observed.append((threading.current_thread() is r.executor._thread, currentExecutionScope(),
                         snapshot["current"], snapshot["stepPending"] or snapshot["phase"] == "running", acquired))

    job = r.executor.submit("test.work@1", {"name": "A"})
    job.addDoneCallback(callback)
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert observed == [(True, None, None, True, [True])]


def test_critical_callback_failure_does_not_lose_the_worker(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    job = r.executor.submit("test.work@1", {"name": "A"})
    job.addDoneCallback(lambda j: (_ for _ in ()).throw(KeyboardInterrupt()))
    r.waitSteps(2)
    r.waitPhase(ExecutorPhase.IDLE)
    assert job.state is JobState.SUCCEEDED
    assert r.executor.snapshot()["notificationFailures"] == 1
    assert r.executor.snapshot()["lastFault"] is None
    second = r.executor.submit("test.work@1", {"name": "B"})
    assert second.wait(TIMEOUT) and second.state is JobState.SUCCEEDED


def test_callback_requesting_stop_from_worker(rig):
    r = rig()
    r.executor.activate()
    r.waitPhase(ExecutorPhase.IDLE)
    outcomes = []
    job = r.executor.submit("test.work@1", {"name": "A"})
    job.addDoneCallback(lambda j: outcomes.append(r.executor.stop(TIMEOUT)))
    r.executor._thread.join(TIMEOUT)
    assert not r.executor._thread.is_alive()
    assert outcomes and outcomes[0].complete is False and "worker" in outcomes[0].reason
    assert r.executor.stop(TIMEOUT).complete
    assert len(r.steps) == 1  # stop requested before the event step


# ---------------------------------------------------------------------------
# Independence
# ---------------------------------------------------------------------------


def test_two_runs_two_executors_share_a_manual_clock(rig):
    clock = ManualClock(START)
    first, second = rig(clock=clock), rig(clock=clock)
    first.script = [lambda c, p: {"next": "at", "at": (START + timedelta(seconds=10)).isoformat()}]
    second.script = [lambda c, p: {"next": "at", "at": (START + timedelta(seconds=20)).isoformat()}]
    first.executor.activate()
    second.executor.activate()
    first.waitPhase(ExecutorPhase.SLEEPING)
    second.waitPhase(ExecutorPhase.SLEEPING)
    clock.advance(10)
    first.waitSteps(2)
    first.waitPhase(ExecutorPhase.IDLE)
    second.waitPhase(ExecutorPhase.SLEEPING)
    assert len(second.steps) == 1
    clock.advance(10)
    second.waitSteps(2)
    assert [p["reason"] for p in first.steps] == ["start", "due"]
    assert [p["reason"] for p in second.steps] == ["start", "due"]
    assert first.executor.applicationRunId != second.executor.applicationRunId


def test_runtime_binds_one_executor(rig):
    r = rig()
    with pytest.raises(RuntimeError):
        ApplicationExecutor(r.runtime, stepCapabilityId=STEP)
    assert r.runtime.executor is r.executor


def test_system_clock_wall_jump_is_reconciled_while_sleeping(rig, monkeypatch):
    """Monotonic waits re-check wall-clock targets every reconciliation slice (CP-11.02)."""
    from backend.runtime import clock as clockModule

    class JumpingClock(clockModule.SystemClock):
        offset = timedelta(0)

        def now(self):
            return super().now() + self.offset

    monkeypatch.setattr(clockModule, "WALL_RECONCILE_SECONDS", 0.01)
    jumping = JumpingClock()
    r = rig(clock=jumping)
    target = jumping.now() + timedelta(hours=1)
    r.script = [lambda c, p: {"next": "at", "at": target.isoformat()}]
    r.executor.activate()
    r.waitPhase(ExecutorPhase.SLEEPING)
    jumping.offset = timedelta(hours=2)  # wall jumps; monotonic deadline is still an hour away
    r.waitSteps(2)
    assert r.steps[1]["reason"] == "due"
