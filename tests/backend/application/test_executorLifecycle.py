# file: tests/backend/application/test_executorLifecycle.py ; version: 4
"""
Executor lifecycle and host integration (application-execution checkpoint rev 3
sections 2.02, 7, 13, 16; plan step 5). Real AppPacks on disk, real hosts;
coordination through a probe module and events, never arbitrary sleeps.
"""
import json
import sys
import threading
import types
from pathlib import Path

import pytest

from backend.application import ApplicationLifecycle, ApplicationRuntime
from backend.application.applicationRuntime import ApplicationRunTerminationIncomplete
from backend.application.executor import ApplicationExecutor, ExecutorPhase
from backend.application.lifecycle import ApplicationDeclarationError
from backend.context import InspectionRefused
from backend.orchestration import JobState
from backend.packs.runtime import ManualActivationPlan, PackResolver
from backend.runtime import RuntimeHost, RuntimeHostState
from backend.runtime.runtimeHost import RuntimeHostStopIncomplete
from backend.save import ApplicationStore

TIMEOUT = 5
PROBE = "tertalisLifecycleProbe"

APP_CODE = """
import tertalisLifecycleProbe as probe

def onLoad(ctx):
    ctx.capabilities.register("test.step@1", lambda c, p: probe.step(c, p))
    ctx.capabilities.register("test.work@1", lambda c, p: probe.work(c, p))
    ctx.capabilities.register("test.inspect@1", lambda c, p: probe.inspect(c, p))
    ctx.capabilities.register("test.block@1", lambda c, p: probe.block(c, p))
"""


class Probe(types.ModuleType):
    def __init__(self):
        super().__init__(PROBE)
        self.changed = threading.Condition()
        self.steps = []
        self.gate = None          # threading.Event blocking the next step
        self.inspectGate = None
        self.inspectEntered = threading.Event()
        self.observe = None       # callable(ctx, payload) run inside each step
        self.afterInspect = None  # callable() run inside test.inspect@1 after its gate
        self.blockGate = threading.Event()
        self.blockEntered = threading.Event()

    def step(self, ctx, payload):
        if self.observe is not None:
            self.observe(ctx, payload)
        gate = self.gate
        if gate is not None:
            assert gate.wait(TIMEOUT)
        with self.changed:
            self.steps.append(payload["reason"])
            self.changed.notify_all()
        return {"next": "idle"}

    def work(self, ctx, payload):
        return payload

    def inspect(self, ctx, payload):
        self.inspectEntered.set()
        if self.inspectGate is not None:
            assert self.inspectGate.wait(TIMEOUT)
        if self.afterInspect is not None:
            self.afterInspect()
        return "inspected"

    def block(self, ctx, payload):
        self.blockEntered.set()
        assert self.blockGate.wait(TIMEOUT)
        return "unblocked"

    def waitSteps(self, count):
        with self.changed:
            assert self.changed.wait_for(lambda: len(self.steps) >= count, TIMEOUT), self.steps


@pytest.fixture
def probe():
    module = Probe()
    sys.modules[PROBE] = module
    try:
        yield module
    finally:
        for gate in (module.gate, module.inspectGate, module.blockGate):
            if gate is not None:
                gate.set()
        sys.modules.pop(PROBE, None)


def writeAppPack(root: Path, *, application=None, code=APP_CODE, packId="test.app"):
    directory = root / packId.replace(".", "_")
    directory.mkdir(parents=True)
    manifest = {"packId": packId, "kind": "appPack", "version": "0.0.0",
                "codeEntries": [{"id": "entry", "source": "codeEntry.py"}]}
    if application is not None:
        manifest["application"] = application
    (directory / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8", newline="\n")
    (directory / "codeEntry.py").write_text(code, encoding="utf-8", newline="\n")


def makeHost(tmp_path, *, application={"step": "test.step@1"}, code=APP_CODE):
    packs = tmp_path / "packs"
    packs.mkdir(parents=True)
    writeAppPack(packs, application=application, code=code)
    host = RuntimeHost(applicationStore=ApplicationStore(tmp_path / "saves"), packResolver=PackResolver(roots=(packs,)))
    host.start()
    return host


PLAN = ManualActivationPlan(packIds=("test.app",))


def workers():
    return [thread for thread in threading.enumerate() if thread.name.startswith("tertalis-executor-")]


def waitPhase(executor, *phases):
    with executor._cond:
        assert executor._cond.wait_for(lambda: executor._phase in phases, TIMEOUT), executor._phase


@pytest.fixture
def hosts():
    created = []
    yield created
    for host in created:
        try:
            host.stop(timeout=TIMEOUT)
        except Exception:  # noqa: BLE001 - teardown best effort
            pass


# ---------------------------------------------------------------------------
# Activation (CP-2.02, CP-13)
# ---------------------------------------------------------------------------


def test_first_step_runs_only_after_host_publication(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    seen = {}

    def observe(ctx, payload):
        if "registered" not in seen:
            runId = ctx.identity.applicationRunId
            # No host lane taken here: the table must already hold the run.
            seen["registered"] = runId in host._runtimesByRunId and not host._lane._is_owned()
            seen["daemon"] = threading.current_thread().daemon

    probe.observe = observe
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    assert seen == {"registered": True, "daemon": False}  # non-daemon worker (termination policy)
    assert isinstance(runtime.executor, ApplicationExecutor)
    assert probe.steps == ["start"]
    host.closeApplicationRun(runtime.applicationRun.applicationRunId)
    assert host.activeApplicationRuntimes == ()
    assert runtime.executor.phase is ExecutorPhase.STOPPED and not workers()


def test_app_without_declaration_stays_caller_driven(tmp_path, probe, hosts):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    assert runtime.executor is None and probe.steps == []
    assert runtime.runJob("test.work@1", {"x": 1}).result == {"x": 1}


@pytest.mark.parametrize("step", ["test.missing@1", "test.foreign@1"])
def test_invalid_declaration_is_an_activation_failure_without_worker(tmp_path, probe, hosts, step):
    packs = tmp_path / "packs"
    packs.mkdir(parents=True)
    writeAppPack(packs, application={"step": step})
    modDirectory = packs / "test_mod"
    modDirectory.mkdir()
    (modDirectory / "manifest.json").write_text(json.dumps({
        "packId": "test.mod", "kind": "modPack", "version": "0.0.0",
        "codeEntries": [{"id": "entry", "source": "codeEntry.py"}]}), encoding="utf-8", newline="\n")
    (modDirectory / "codeEntry.py").write_text(
        "def onLoad(ctx):\n    ctx.capabilities.register('test.foreign@1', lambda c, p: {'next': 'idle'})\n",
        encoding="utf-8", newline="\n")
    host = RuntimeHost(applicationStore=ApplicationStore(tmp_path / "saves"), packResolver=PackResolver(roots=(packs,)))
    host.start()
    hosts.append(host)
    with pytest.raises(BaseException) as caught:
        host.createApplication(appPackId="test.app", plan=ManualActivationPlan(packIds=("test.mod", "test.app")))
    errors = caught.value.exceptions if isinstance(caught.value, BaseExceptionGroup) else (caught.value,)
    assert any(isinstance(error, ApplicationDeclarationError) for error in errors)
    assert host.activeApplicationRuntimes == () and not workers() and probe.steps == []


def test_worker_start_failure_after_publication_terminates_the_run(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path)
    hosts.append(host)
    captured = {}
    original = threading.Thread.start

    def failingStart(thread):
        if thread.name.startswith("tertalis-executor-"):
            raise RuntimeError("cannot start worker")
        return original(thread)

    originalActivate = ApplicationExecutor.activate

    def recordingActivate(executor):
        captured["runtime"] = executor.runtime
        captured["registered"] = executor.runtime in host.activeApplicationRuntimes
        return originalActivate(executor)

    monkeypatch.setattr(threading.Thread, "start", failingStart)
    monkeypatch.setattr(ApplicationExecutor, "activate", recordingActivate)
    with pytest.raises(RuntimeError, match="cannot start worker"):
        host.createApplication(appPackId="test.app", plan=PLAN)
    runtime = captured["runtime"]
    assert captured["registered"] is True  # the failure happened after publication
    assert host.activeApplicationRuntimes == ()
    assert runtime._closed and not runtime.applicationRun.active
    from backend.runtime import sharedServices
    assert runtime.applicationRun.applicationRunId not in sharedServices._servicesByApplicationRunId
    assert not workers() and probe.steps == []


@pytest.mark.parametrize("racer", ["closeApplicationRun", "hostStop"])
def test_close_or_host_stop_winning_the_race_means_no_worker_ever_starts(tmp_path, probe, hosts, monkeypatch, racer):
    host = makeHost(tmp_path)
    hosts.append(host)
    original = ApplicationExecutor.activate
    outcome = {}

    def racedActivate(executor):
        runId = executor.runtime.applicationRun.applicationRunId

        def race():
            if racer == "closeApplicationRun":
                host.closeApplicationRun(runId)
            else:
                host.stop()
            outcome["done"] = True

        thread = threading.Thread(target=race)
        thread.start()
        thread.join(TIMEOUT)
        return original(executor)

    monkeypatch.setattr(ApplicationExecutor, "activate", racedActivate)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    assert outcome == {"done": True}
    assert runtime.executor.phase is ExecutorPhase.STOPPED and runtime.executor._thread is None
    assert not workers() and probe.steps == []
    if racer == "hostStop":
        assert host.state is RuntimeHostState.STOPPED


def test_standalone_lifecycle_activates_after_execute(tmp_path, probe):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    probe.waitSteps(1)
    assert probe.steps == ["start"]
    runtime.close()
    assert runtime.executor.phase is ExecutorPhase.STOPPED and not workers()


# ---------------------------------------------------------------------------
# Termination contract (CP-16)
# ---------------------------------------------------------------------------


def blockedRun(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    probe.gate = threading.Event()
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    waitPhase(runtime.executor, ExecutorPhase.RUNNING)
    return host, runtime


def test_close_with_incomplete_stop_keeps_registration_and_resources_then_retry(tmp_path, probe, hosts):
    host, runtime = blockedRun(tmp_path, probe, hosts)
    runId = runtime.applicationRun.applicationRunId
    with pytest.raises(ApplicationRunTerminationIncomplete) as caught:
        host.closeApplicationRun(runId, timeout=0.05)
    assert caught.value.outcome.executorOutcome.runningJobId is not None
    assert host.applicationRuntime(runId) is runtime
    assert runtime.applicationRun.active and not runtime._closed
    assert runtime.packLoader.definingPack() is not None  # Packs still loaded
    probe.gate.set()
    host.closeApplicationRun(runId)
    assert host.activeApplicationRuntimes == () and runtime._closed and not workers()


def test_host_stop_incomplete_is_retryable_and_refuses_new_initialization(tmp_path, probe, hosts):
    host, runtime = blockedRun(tmp_path, probe, hosts)
    with pytest.raises(RuntimeHostStopIncomplete) as caught:
        host.stop(timeout=0.05)
    assert [runId for runId, _ in caught.value.incomplete] == [runtime.applicationRun.applicationRunId]
    assert host.state is RuntimeHostState.ACTIVE
    assert host.activeApplicationRuntimes == (runtime,) and runtime.applicationRun.active
    with pytest.raises(RuntimeError, match="not active"):
        host.createApplication(appPackId="test.app", plan=PLAN)
    probe.gate.set()
    host.stop()
    assert host.state is RuntimeHostState.STOPPED and runtime._closed and not workers()


def test_worker_finishes_its_job_while_close_waits(tmp_path, probe, hosts):
    """Lock order: closeApplicationRun waits outside the host lane; no deadlock."""
    host, runtime = blockedRun(tmp_path, probe, hosts)
    runId = runtime.applicationRun.applicationRunId
    done = []
    closer = threading.Thread(target=lambda: (host.closeApplicationRun(runId, timeout=TIMEOUT), done.append(True)))
    closer.start()
    with runtime.executor._cond:
        assert runtime.executor._cond.wait_for(lambda: runtime.executor._stopRequested, TIMEOUT)
    assert host.applicationRuntime(runId) is runtime  # host lane is free while close waits
    probe.gate.set()
    closer.join(TIMEOUT)
    assert done == [True] and probe.steps == ["start"] and host.activeApplicationRuntimes == ()


def test_concurrent_and_repeated_termination_share_one_owner(tmp_path, probe, hosts, monkeypatch):
    host, runtime = blockedRun(tmp_path, probe, hosts)
    calls = []
    original = ApplicationExecutor.stop

    def countingStop(executor, *args, **kwargs):
        calls.append(threading.get_ident())
        return original(executor, *args, **kwargs)

    monkeypatch.setattr(ApplicationExecutor, "stop", countingStop)
    outcomes = []
    first = threading.Thread(target=lambda: outcomes.append(runtime.terminateExecution(TIMEOUT)))
    first.start()
    with runtime._termination:
        assert runtime._termination.wait_for(lambda: runtime._terminationState == "terminating", TIMEOUT)
    second = threading.Thread(target=lambda: outcomes.append(runtime.terminateExecution(TIMEOUT)))
    second.start()
    probe.gate.set()
    first.join(TIMEOUT)
    second.join(TIMEOUT)
    assert len(outcomes) == 2 and outcomes[0] is outcomes[1] and outcomes[0].complete
    assert len(calls) == 1
    assert runtime.terminateExecution(0) is outcomes[0]  # repeated: same outcome
    host.closeApplicationRun(runtime.applicationRun.applicationRunId)
    assert len(calls) == 1


def test_standalone_stop_and_close_honour_incomplete_executor_stop(tmp_path, probe):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    probe.gate = threading.Event()
    ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    waitPhase(runtime.executor, ExecutorPhase.RUNNING)
    for attempt in (lambda: runtime.stop(timeout=0.05), lambda: runtime.close(timeout=0.05),
                    lambda: runtime.terminate(timeout=0.05)):
        with pytest.raises(ApplicationRunTerminationIncomplete):
            attempt()
        assert runtime.applicationRun.active and not runtime._closed
    probe.gate.set()
    runtime.close()
    assert runtime._closed and not runtime.applicationRun.active and not workers()


def test_inflight_inspection_is_drained_before_cleanup(tmp_path, probe, hosts):
    """S4-R4: worker-only stop is not cleanup authority; termination drains inspections."""
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    waitPhase(runtime.executor, ExecutorPhase.IDLE)
    probe.inspectGate = threading.Event()
    results = []
    inspector = threading.Thread(target=lambda: results.append(runtime.invokeInspection("test.inspect@1")))
    inspector.start()
    assert probe.inspectEntered.wait(TIMEOUT)
    runId = runtime.applicationRun.applicationRunId
    with pytest.raises(ApplicationRunTerminationIncomplete) as caught:
        host.closeApplicationRun(runId, timeout=0.05)
    assert "inspection" in caught.value.outcome.reason
    assert runtime.executor.phase is ExecutorPhase.STOPPED  # the worker is stopped ...
    assert not runtime._closed and host.applicationRuntime(runId) is runtime  # ... but nothing destroyed
    with pytest.raises(InspectionRefused):
        runtime.invokeInspection("test.inspect@1")  # no new inspection
    probe.inspectGate.set()
    inspector.join(TIMEOUT)
    assert results == ["inspected"]
    host.closeApplicationRun(runId)
    assert runtime._closed


def test_termination_from_the_worker_or_an_inspection_does_not_wait_on_itself(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    fromWorker = []
    runtime.executor.pause()  # register before the Job can finish
    handle = runtime.executor.submit("test.work@1", {"n": 1})
    called = threading.Event()
    handle.addDoneCallback(lambda h: (fromWorker.append(runtime.terminateExecution(TIMEOUT)), called.set()))
    runtime.executor.resume()
    assert handle.wait(TIMEOUT) and called.wait(TIMEOUT)
    assert fromWorker and fromWorker[0].complete is False and "worker" in fromWorker[0].reason
    assert runtime.executor._thread.is_alive()  # refused without side effects: the worker keeps running
    assert not runtime._closed
    # A participating caller is refused before any side effect: inspection stays admitted.
    assert runtime.invokeInspection("test.inspect@1") == "inspected"
    host.closeApplicationRun(runtime.applicationRun.applicationRunId)
    assert runtime._closed


def test_inspection_calling_termination_returns_incomplete(tmp_path, probe, hosts):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    seen = []
    original = probe.inspect

    def inspect(ctx, payload):
        seen.append(runtime.terminateExecution(TIMEOUT))
        return original(ctx, payload)

    probe.inspect = inspect
    assert runtime.invokeInspection("test.inspect@1") == "inspected"
    assert seen[0].complete is False and "inspection" in seen[0].reason
    host.closeApplicationRun(runtime.applicationRun.applicationRunId)


def test_critical_notification_during_termination_keeps_disposition_and_cleanup(tmp_path, probe, hosts):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    probe.waitSteps(1)
    runtime.executor.pause()
    queued = runtime.executor.submit("test.work@1", {"n": 1})
    queued.addDoneCallback(lambda h: (_ for _ in ()).throw(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt) as caught:
        runtime.close()
    assert any("termination completed" in note for note in caught.value.__notes__)
    assert queued.state is JobState.CANCELLED
    assert runtime._closed and not workers()
    runtime.close()  # repeated close is a no-op


def test_unsafe_run_can_still_be_terminated(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    runtime.markAuthorityUnknown({"kind": "injected"})
    handle = runtime.executor.submit("test.work@1", {"n": 1})
    waitPhase(runtime.executor, ExecutorPhase.UNSAFE)
    assert handle.wait(TIMEOUT) and handle.state is JobState.CANCELLED
    with pytest.raises(Exception):
        runtime.saveApplication()  # no authoritative unsafe save
    host.closeApplicationRun(runtime.applicationRun.applicationRunId)
    assert runtime._closed and runtime.unsafeEvidence == {"kind": "injected"}  # evidence kept


def test_host_termination_timeout_is_configurable(tmp_path, probe, hosts):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    with pytest.raises(ValueError):
        RuntimeHost(applicationStore=ApplicationStore(tmp_path / "s0"), packResolver=PackResolver(roots=(packs,)),
                    terminationTimeout=-1)
    host = RuntimeHost(applicationStore=ApplicationStore(tmp_path / "saves"), packResolver=PackResolver(roots=(packs,)),
                       terminationTimeout=0.05)
    host.start()
    hosts.append(host)
    probe.gate = threading.Event()
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    waitPhase(runtime.executor, ExecutorPhase.RUNNING)
    with pytest.raises(ApplicationRunTerminationIncomplete):
        host.closeApplicationRun(runtime.applicationRun.applicationRunId)  # host default: 0.05 s
    probe.gate.set()
    host.closeApplicationRun(runtime.applicationRun.applicationRunId, timeout=TIMEOUT)


# ---------------------------------------------------------------------------
# Self-review gap fixes
# ---------------------------------------------------------------------------


def _criticalQueued(runtime):
    runtime.executor.pause()
    handle = runtime.executor.submit("test.work@1", {"n": 1})
    handle.addDoneCallback(lambda h: (_ for _ in ()).throw(KeyboardInterrupt()))
    return handle


def test_host_stop_completes_teardown_before_raising_a_critical_notification(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    handle = _criticalQueued(runtime)
    with pytest.raises(KeyboardInterrupt) as caught:
        host.stop()
    assert any("host stopped" in note for note in caught.value.__notes__)
    assert host.state is RuntimeHostState.STOPPED  # not half-stopped
    assert host.activeApplicationRuntimes == () and runtime._closed and handle.state is JobState.CANCELLED


def test_close_application_run_completes_before_raising_a_critical_notification(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    _criticalQueued(runtime)
    from backend.runtime import sharedServices
    runId = runtime.applicationRun.applicationRunId
    with pytest.raises(KeyboardInterrupt):
        host.closeApplicationRun(runId)
    assert host.activeApplicationRuntimes == () and runtime._closed
    assert runId not in sharedServices._servicesByApplicationRunId


def test_host_stop_terminates_runs_concurrently(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    packs = tmp_path / "packs2"
    packs.mkdir()
    writeAppPack(packs, application=None, packId="test.other")
    host._packResolver = PackResolver(roots=(tmp_path / "packs", packs))
    second = host.createApplication(appPackId="test.other", plan=ManualActivationPlan(packIds=("test.other",)))
    barrier = threading.Barrier(2)
    original = ApplicationRuntime.terminateExecution

    calls = []

    def rendezvous(runtime, timeout=None):
        calls.append(runtime)
        if len(calls) <= 2:  # the host's execution phase, not the later legacy close
            barrier.wait(TIMEOUT)  # breaks (raises) if the two runs were terminated one after the other
        return original(runtime, timeout)

    monkeypatch.setattr(ApplicationRuntime, "terminateExecution", rendezvous)
    host.stop()
    assert host.state is RuntimeHostState.STOPPED and first._closed and second._closed


def test_inspection_of_one_run_does_not_block_terminating_another(tmp_path, probe, hosts):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    packs = tmp_path / "packs2"
    packs.mkdir()
    writeAppPack(packs, application=None, packId="test.other")
    host._packResolver = PackResolver(roots=(tmp_path / "packs", packs))
    second = host.createApplication(appPackId="test.other", plan=ManualActivationPlan(packIds=("test.other",)))
    seen = []
    original = probe.inspect

    def inspect(ctx, payload):
        seen.append(second.terminateExecution(TIMEOUT))
        return original(ctx, payload)

    probe.inspect = inspect
    assert first.invokeInspection("test.inspect@1") == "inspected"
    assert seen[0].complete  # another run's termination is not "inside its inspection"


def test_interpreter_shutdown_hook_requests_a_graceful_stop(tmp_path, probe, hosts):
    from backend.application import executor as executorModule
    host = makeHost(tmp_path)
    hosts.append(host)
    probe.gate = threading.Event()
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    waitPhase(runtime.executor, ExecutorPhase.RUNNING)
    queued = runtime.executor.submit("test.work@1", {"n": 1})
    executorModule._requestStopAtInterpreterShutdown()
    assert queued.state is JobState.CANCELLED
    snapshot = runtime.executor.snapshot()
    assert snapshot["admission"] == "closed" and snapshot["current"] is not None  # running Job not cancelled
    assert not runtime.executor.snapshot()["current"]["jobId"] == queued.jobId
    probe.gate.set()
    runtime.executor._thread.join(TIMEOUT)
    assert not runtime.executor._thread.is_alive() and probe.steps == ["start"]  # finished, not killed
    assert not runtime._closed  # no destructive cleanup from the hook


def test_standalone_worker_start_failure_terminates_the_runtime(tmp_path, probe, monkeypatch):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    original = threading.Thread.start

    def failingStart(thread):
        if thread.name.startswith("tertalis-executor-"):
            raise RuntimeError("cannot start worker")
        return original(thread)

    monkeypatch.setattr(threading.Thread, "start", failingStart)
    with pytest.raises(RuntimeError, match="cannot start worker"):
        ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    assert runtime._closed and not runtime.applicationRun.active and not workers() and probe.steps == []


def test_cleanup_error_does_not_lose_a_critical_notification(tmp_path, probe, monkeypatch):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"})
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    probe.waitSteps(1)
    _criticalQueued(runtime)
    original = ApplicationRuntime._closeRun

    def failingClose(self, **kwargs):
        original(self, **kwargs)
        raise ExceptionGroup("cleanup", [OSError("cleanup failed")])

    monkeypatch.setattr(ApplicationRuntime, "_closeRun", failingClose)
    with pytest.raises(KeyboardInterrupt) as caught:
        runtime.close()
    assert any("Cleanup after termination also reported" in note for note in caught.value.__notes__)
    assert isinstance(caught.value.__cause__, ExceptionGroup)


# ---------------------------------------------------------------------------
# Review corrections S5-R1 .. S5-R4
# ---------------------------------------------------------------------------

import subprocess  # noqa: E402
import time  # noqa: E402

from backend.application.applicationRuntime import TerminationOutcome  # noqa: E402
from backend.packs.runtime import PackLoader  # noqa: E402
from backend.process.capture import ProcessCleanupPendingError  # noqa: E402


def _secondApp(tmp_path, host):
    packs = tmp_path / "packs2"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"}, packId="test.other")
    host._packResolver = PackResolver(roots=(tmp_path / "packs", packs))
    return host.createApplication(appPackId="test.other", plan=ManualActivationPlan(packIds=("test.other",)))


def test_r1_worker_callback_self_close_while_another_owner_terminates(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    runtime.executor.pause()
    handle = runtime.executor.submit("test.block@1")
    seen = []
    handle.addDoneCallback(lambda h: seen.append((
        _attempt(lambda: runtime.close(timeout=TIMEOUT)), runtime._terminationState)))
    runtime.executor.resume()
    assert probe.blockEntered.wait(TIMEOUT)
    owner = threading.Thread(target=lambda: runtime.terminateExecution(TIMEOUT))
    owner.start()
    with runtime._termination:
        assert runtime._termination.wait_for(lambda: runtime._terminationState == "terminating", TIMEOUT)
    started = time.monotonic()
    probe.blockGate.set()
    owner.join(TIMEOUT)
    assert not owner.is_alive() and time.monotonic() - started < TIMEOUT / 2  # no mutual wait
    (error, stateAtCall), = seen
    assert isinstance(error, ApplicationRunTerminationIncomplete) and "worker" in error.outcome.reason
    assert stateAtCall == "terminating"  # refused while the other owner was still live


def _attempt(call):
    try:
        call()
    except BaseException as error:  # noqa: BLE001 - returned for assertions
        return error
    return None


def test_r1_inspection_self_close_while_another_owner_drains(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    probe.inspectGate = threading.Event()
    seen = []
    probe.afterInspect = lambda: seen.append(_attempt(lambda: runtime.close(timeout=TIMEOUT)))
    inspector = threading.Thread(target=lambda: runtime.invokeInspection("test.inspect@1"))
    inspector.start()
    assert probe.inspectEntered.wait(TIMEOUT)
    outcomes = []
    owner = threading.Thread(target=lambda: outcomes.append(runtime.terminateExecution(TIMEOUT)))
    owner.start()
    with runtime._inspections:
        assert runtime._inspections.wait_for(lambda: not runtime._inspectionsOpen, TIMEOUT)
    started = time.monotonic()
    probe.inspectGate.set()
    inspector.join(TIMEOUT)
    owner.join(TIMEOUT)
    assert time.monotonic() - started < TIMEOUT / 2
    assert isinstance(seen[0], ApplicationRunTerminationIncomplete) and "inspection" in seen[0].outcome.reason
    assert outcomes[0].complete


@pytest.mark.parametrize("caller", ["worker", "inspection"])
def test_r1_multi_run_host_stop_from_a_participant_returns_at_once(tmp_path, probe, hosts, caller):
    host = makeHost(tmp_path)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    second = _secondApp(tmp_path, host)
    probe.waitSteps(2)
    seen, done = [], threading.Event()

    def stopFromInside(*_args):
        started = time.monotonic()
        seen.append((_attempt(lambda: host.stop(timeout=TIMEOUT)), time.monotonic() - started))
        done.set()

    if caller == "worker":
        first.executor.pause()
        handle = first.executor.submit("test.work@1", {"n": 1})
        handle.addDoneCallback(stopFromInside)
        first.executor.resume()
    else:
        probe.afterInspect = stopFromInside
        threading.Thread(target=lambda: first.invokeInspection("test.inspect@1")).start()
    assert done.wait(TIMEOUT)
    error, elapsed = seen[0]
    assert isinstance(error, RuntimeHostStopIncomplete) and elapsed < TIMEOUT / 2
    assert [runId for runId, _ in error.incomplete] == [first.applicationRun.applicationRunId]
    assert caller in error.incomplete[0][1].reason
    assert second.executor.phase is ExecutorPhase.STOPPED  # the other run was terminated
    probe.afterInspect = None
    host.stop()
    assert host.state is RuntimeHostState.STOPPED


def test_r1_callback_reentering_host_stop_during_host_termination(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    _secondApp(tmp_path, host)
    probe.waitSteps(2)
    first.executor.pause()
    handle = first.executor.submit("test.work@1", {"n": 1})
    seen = []
    handle.addDoneCallback(lambda h: seen.append((threading.current_thread().name, _attempt(lambda: host.stop()))))
    started = time.monotonic()
    host.stop()
    assert time.monotonic() - started < TIMEOUT / 2
    assert host.state is RuntimeHostState.STOPPED
    (threadName, error), = seen
    assert threadName == "tertalis-host-terminate"
    assert isinstance(error, RuntimeHostStopIncomplete)
    assert any("own termination" in outcome.reason for _runId, outcome in error.incomplete)


def _blockFirstPackClose(monkeypatch):
    entered, release, calls = threading.Event(), threading.Event(), []
    original = PackLoader.close

    def gatedClose(loader):
        calls.append(loader)
        if len(calls) == 1:
            entered.set()
            assert release.wait(TIMEOUT)
        return original(loader)

    monkeypatch.setattr(PackLoader, "close", gatedClose)
    return entered, release, calls


def test_r2_concurrent_standalone_stop_and_close_share_cleanup_ownership(tmp_path, probe, monkeypatch):
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application=None)
    runtime = ApplicationRuntime(appPackId="test.app", packResolver=PackResolver(roots=(packs,)),
                                 applicationStore=ApplicationStore(tmp_path / "saves"))
    ApplicationLifecycle.create(runtime=runtime, plan=PLAN)
    entered, release, calls = _blockFirstPackClose(monkeypatch)
    stopper = threading.Thread(target=runtime.stop)
    stopper.start()
    assert entered.wait(TIMEOUT)
    with pytest.raises(ApplicationRunTerminationIncomplete) as caught:
        runtime.close(timeout=0.05)
    assert "cleaning up" in caught.value.outcome.reason and not runtime._closed
    release.set()
    stopper.join(TIMEOUT)
    assert not runtime.applicationRun.active and not runtime._closed  # stopped, not yet closed
    runtime.close()  # upgrade
    assert runtime._closed and len(calls) == 2


def test_r2_hosted_close_versus_host_stop(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    entered, release, calls = _blockFirstPackClose(monkeypatch)
    results = {}
    closer = threading.Thread(target=lambda: results.setdefault(
        "close", _attempt(lambda: host.closeApplicationRun(runtime.applicationRun.applicationRunId))))
    closer.start()
    assert entered.wait(TIMEOUT)
    stopper = threading.Thread(target=lambda: results.setdefault("stop", _attempt(host.stop)))
    stopper.start()
    release.set()
    closer.join(TIMEOUT)
    stopper.join(TIMEOUT)
    assert results == {"close": None, "stop": None}
    assert host.state is RuntimeHostState.STOPPED and runtime._closed
    assert len(calls) == 1  # exactly one destructive Pack cleanup


@pytest.mark.parametrize("path", ["closeApplicationRun", "hostStop"])
def test_r2_incomplete_cleanup_keeps_registration_bindings_and_services(tmp_path, probe, hosts, monkeypatch, path):
    from backend.runtime import sharedServices
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    runId = runtime.applicationRun.applicationRunId
    failures = [ProcessCleanupPendingError()]
    original = type(runtime.processRunner).requireDrained

    def pendingOnce(runner):
        if failures and runner is runtime.processRunner:
            raise failures.pop()
        return original(runner)

    monkeypatch.setattr(type(runtime.processRunner), "requireDrained", pendingOnce)
    attempt = (lambda: host.closeApplicationRun(runId)) if path == "closeApplicationRun" else host.stop
    with pytest.raises(BaseExceptionGroup) as caught:
        attempt()
    def flat(group):
        for error in group.exceptions:
            yield from (flat(error) if isinstance(error, BaseExceptionGroup) else (error,))

    assert any(isinstance(error, ProcessCleanupPendingError) for error in flat(caught.value))
    assert host.applicationRuntime(runId) is runtime
    assert runId in sharedServices._servicesByApplicationRunId
    assert host.state is RuntimeHostState.ACTIVE
    attempt()  # retry completes
    assert runId not in sharedServices._servicesByApplicationRunId
    if path == "hostStop":
        assert host.state is RuntimeHostState.STOPPED
    else:
        assert host.activeApplicationRuntimes == ()


def _queuedCriticalAndBlocked(runtime, probe):
    runtime.executor.pause()
    blocked = runtime.executor.submit("test.block@1")
    queued = runtime.executor.submit("test.work@1", {"n": 1})
    queued.addDoneCallback(lambda h: (_ for _ in ()).throw(KeyboardInterrupt()))
    runtime.executor.resume()
    assert probe.blockEntered.wait(TIMEOUT)
    return blocked, queued


@pytest.mark.parametrize("finalPath", ["closeApplicationRun", "hostStop"])
def test_r3_notification_survives_incomplete_attempts_and_is_reported_once(tmp_path, probe, hosts, finalPath):
    host = makeHost(tmp_path)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    probe.waitSteps(1)
    blocked, queued = _queuedCriticalAndBlocked(runtime, probe)
    runId = runtime.applicationRun.applicationRunId
    with pytest.raises(ApplicationRunTerminationIncomplete):
        host.closeApplicationRun(runId, timeout=0.05)  # queued Job cancelled here, worker still busy
    assert queued.state is JobState.CANCELLED
    probe.blockGate.set()
    assert blocked.wait(TIMEOUT)
    final = (lambda: host.closeApplicationRun(runId)) if finalPath == "closeApplicationRun" else host.stop
    with pytest.raises(KeyboardInterrupt):
        final()
    assert runtime._closed and runId not in [r.applicationRun.applicationRunId for r in host.activeApplicationRuntimes]
    runtime.close()  # reported once: a repeated close is quiet


def test_r4_pending_initialization_versus_host_stop(tmp_path, probe, hosts, monkeypatch):
    from backend.llm.providerComposition import ActivationAttempt
    from backend.runtime import sharedServices
    host = makeHost(tmp_path)
    hosts.append(host)
    entered, release = threading.Event(), threading.Event()
    original = ActivationAttempt.compose

    def gatedCompose(attempt):
        entered.set()
        assert release.wait(TIMEOUT)
        return original(attempt)

    monkeypatch.setattr(ActivationAttempt, "compose", gatedCompose)
    results = {}
    initializer = threading.Thread(target=lambda: results.setdefault(
        "init", _attempt(lambda: host.createApplication(appPackId="test.app", plan=PLAN))))
    initializer.start()
    assert entered.wait(TIMEOUT)
    pending = next(iter(host._pendingInitializations.values()))
    runId = pending.applicationRun.applicationRunId
    first = _attempt(host.stop)  # composition still owns the pending run
    assert first is not None and host.state is RuntimeHostState.ACTIVE
    assert runId in sharedServices._servicesByApplicationRunId  # nothing destroyed under the live owner
    release.set()
    initializer.join(TIMEOUT)
    assert isinstance(results["init"], BaseException)  # admission closed: never published
    host.stop()
    assert host.state is RuntimeHostState.STOPPED and host.activeApplicationRuntimes == ()
    assert runId not in sharedServices._servicesByApplicationRunId and not workers()


def test_r4_failure_after_publication_before_activation_closes_the_run(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path)
    hosts.append(host)
    original = RuntimeHost._runtimeIdentity
    failures = [RuntimeError("after publication")]
    captured = []

    def failingOnce(runtime):
        captured.append(runtime)
        if failures:
            raise failures.pop()
        return original(runtime)

    monkeypatch.setattr(RuntimeHost, "_runtimeIdentity", staticmethod(failingOnce))
    with pytest.raises(RuntimeError, match="after publication"):
        host.createApplication(appPackId="test.app", plan=PLAN)
    runtime = captured[0]
    assert host.activeApplicationRuntimes == () and runtime._closed and not workers() and probe.steps == []


def test_r4_activation_failure_concurrent_with_host_stop(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path)
    hosts.append(host)
    stopped = {}

    admissionClosed = threading.Event()
    originalTerminate = RuntimeHost._terminateConcurrently

    def signallingTerminate(runtimes, budget, **kwargs):
        admissionClosed.set()  # host stop has closed admission and taken its snapshot
        return originalTerminate(runtimes, budget, **kwargs)

    monkeypatch.setattr(RuntimeHost, "_terminateConcurrently", staticmethod(signallingTerminate))

    def failingActivate(executor):
        def stopHost():
            stopped["result"] = _attempt(host.stop)

        thread = threading.Thread(target=stopHost)
        thread.start()
        assert admissionClosed.wait(TIMEOUT)
        stopped["thread"] = thread
        raise RuntimeError("cannot start worker")

    monkeypatch.setattr(ApplicationExecutor, "activate", failingActivate)
    with pytest.raises(RuntimeError, match="cannot start worker") as caught:
        host.createApplication(appPackId="test.app", plan=PLAN)
    stopped["thread"].join(TIMEOUT)
    assert stopped["result"] is None and host.state is RuntimeHostState.STOPPED
    assert host.activeApplicationRuntimes == () and not workers()
    assert any("Host stop owns" in note or "host stop now owns" in note for note in caught.value.__notes__)


def test_normal_interpreter_exit_lets_the_running_job_finish(tmp_path):
    """Subprocess: no host stop called; exit must neither kill the Job nor hang."""
    marker = tmp_path / "finished.txt"
    script = tmp_path / "exitProbe.py"
    packs = tmp_path / "packs"
    packs.mkdir()
    writeAppPack(packs, application={"step": "test.step@1"}, code=(
        "import time\n"
        "def onLoad(ctx):\n"
        "    def step(c, p):\n"
        f"        time.sleep(0.3)\n"
        f"        open({str(marker)!r}, 'w').write('done')\n"
        "        return {'next': 'idle'}\n"
        "    ctx.capabilities.register('test.step@1', step)\n"))
    script.write_text(
        "import threading\n"
        "from pathlib import Path\n"
        "from backend.application import ApplicationLifecycle, ApplicationRuntime\n"
        "from backend.packs.runtime import ManualActivationPlan, PackResolver\n"
        "from backend.save import ApplicationStore\n"
        f"runtime = ApplicationRuntime(appPackId='test.app', packResolver=PackResolver(roots=(Path({str(packs)!r}),)),\n"
        f"    applicationStore=ApplicationStore(Path({str(tmp_path / 'saves')!r})))\n"
        "ApplicationLifecycle.create(runtime=runtime, plan=ManualActivationPlan(packIds=('test.app',)))\n"
        "import time\n"
        "while runtime.executor.snapshot()['current'] is None and runtime.executor.phase.value != 'idle':\n"
        "    time.sleep(0.01)\n"
        "print('exiting main with', runtime.executor.phase.value)\n",
        encoding="utf-8", newline="\n")
    import os
    env = dict(os.environ)
    root = str(Path(__file__).resolve().parents[3])
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [env.get("PYTHONPATH"), root]))
    completed = subprocess.run([sys.executable, str(script)], env=env, cwd=root, timeout=60,
                               capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr
    assert marker.read_text() == "done"  # the running step finished: not killed


# ---------------------------------------------------------------------------
# Review r2 corrections S5-R2a, S5-R3a, S5-R1a
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("hostedPath", ["closeApplicationRun", "hostStop"])
def test_r2a_hosted_cleanup_is_pending_at_once_under_a_standalone_owner(tmp_path, probe, hosts,
                                                                                    monkeypatch, hostedPath):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    runId = runtime.applicationRun.applicationRunId
    entered, release, calls = threading.Event(), threading.Event(), []
    original = PackLoader.close

    def unloadNeedingHostLane(loader):
        calls.append(loader)
        if len(calls) == 1:
            entered.set()
            assert release.wait(TIMEOUT)
            acquired = host._lane.acquire(timeout=TIMEOUT)  # the hook needs the host lane
            assert acquired, "host lane held by a waiting hosted close"
            host._lane.release()
        return original(loader)

    monkeypatch.setattr(PackLoader, "close", unloadNeedingHostLane)
    waiting = threading.Event()
    originalAcquire = ApplicationRuntime.acquireCleanupOwnership

    def signallingAcquire(rt, deadline):
        if threading.current_thread().name == "hosted-close":
            waiting.set()
        return originalAcquire(rt, deadline)

    monkeypatch.setattr(ApplicationRuntime, "acquireCleanupOwnership", signallingAcquire)
    results = {}
    standalone = threading.Thread(target=lambda: results.setdefault("standalone", _attempt(runtime.close)))
    standalone.start()
    assert entered.wait(TIMEOUT)
    from backend.llm.errors import LlmExecutionCleanupError
    hostedCall = (lambda: host.closeApplicationRun(runId)) if hostedPath == "closeApplicationRun" else host.stop
    started = time.monotonic()
    hosted = threading.Thread(target=lambda: results.setdefault("hosted", _attempt(hostedCall)), name="hosted-close")
    hosted.start()
    assert waiting.wait(TIMEOUT)
    hosted.join(TIMEOUT)
    # Pending at once, holding nothing: the standalone owner's hook still gets the host lane.
    assert isinstance(results["hosted"], LlmExecutionCleanupError) and time.monotonic() - started < TIMEOUT / 2
    assert host.applicationRuntime(runId) is runtime  # nothing unregistered under the live owner
    release.set()
    standalone.join(TIMEOUT)
    assert results["standalone"] is None and runtime._closed
    hostedCall()  # retry completes
    assert host.activeApplicationRuntimes == () and len(calls) == 1
    if hostedPath == "hostStop":
        assert host.state is RuntimeHostState.STOPPED


def test_r2a_competing_hosted_preflights_do_not_overlap(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path, application=None)
    hosts.append(host)
    runtime = host.createApplication(appPackId="test.app", plan=PLAN)
    runId = runtime.applicationRun.applicationRunId
    bindings = type(host.llmExecutions)
    events, entered, release = [], threading.Event(), threading.Event()
    originalRevoke, originalRevokeAll = bindings.revokeRegistry, bindings.revokeAll

    def gatedRevoke(self, *args, **kwargs):
        if threading.current_thread().name == "hosted-close" and "close-preflight" not in events:
            events.append("close-preflight")
            entered.set()
            assert release.wait(TIMEOUT)
            events.append("close-preflight-end")
        return originalRevoke(self, *args, **kwargs)

    def recordingRevokeAll(self, *args, **kwargs):
        events.append("stop-preflight")
        return originalRevokeAll(self, *args, **kwargs)

    monkeypatch.setattr(bindings, "revokeRegistry", gatedRevoke)
    monkeypatch.setattr(bindings, "revokeAll", recordingRevokeAll)
    results = {}
    closer = threading.Thread(target=lambda: results.setdefault(
        "close", _attempt(lambda: host.closeApplicationRun(runId))), name="hosted-close")
    closer.start()
    assert entered.wait(TIMEOUT)
    stopper = threading.Thread(target=lambda: results.setdefault("stop", _attempt(host.stop)))
    stopper.start()
    release.set()
    closer.join(TIMEOUT)
    stopper.join(TIMEOUT)
    # While the close owns the run's cleanup, the stop is pending at once and runs
    # no preflight; or it runs only after the close finished. Never overlapping.
    from backend.llm.errors import LlmExecutionCleanupError
    assert results["close"] is None or "not active" in str(results["close"])
    assert results["stop"] is None or isinstance(results["stop"], LlmExecutionCleanupError)
    if "stop-preflight" in events:
        assert events.index("close-preflight-end") < events.index("stop-preflight")
    if results["stop"] is not None:
        host.stop()
    assert host.state is RuntimeHostState.STOPPED and runtime._closed and host.activeApplicationRuntimes == ()


def test_r3a_removed_runs_notification_is_kept_by_the_host_and_reported_once(tmp_path, probe, hosts, monkeypatch):
    host = makeHost(tmp_path)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    second = _secondApp(tmp_path, host)
    probe.waitSteps(2)
    first.executor.pause()
    queued = first.executor.submit("test.work@1", {"n": 1})
    queued.addDoneCallback(lambda h: (_ for _ in ()).throw(KeyboardInterrupt()))
    failures = [ProcessCleanupPendingError()]
    original = type(second.processRunner).requireDrained

    def pendingOnce(runner):
        if failures and runner is second.processRunner:
            raise failures.pop()
        return original(runner)

    monkeypatch.setattr(type(second.processRunner), "requireDrained", pendingOnce)
    with pytest.raises(BaseExceptionGroup):
        host.stop()  # first run cleaned and removed, second retained (incomplete)
    assert host.activeApplicationRuntimes == (second,) and first._closed
    with pytest.raises(KeyboardInterrupt):
        host.stop()  # retry completes and reports the removed run's notification
    assert host.state is RuntimeHostState.STOPPED and queued.state is JobState.CANCELLED
    host.stop()  # reported once: quiet now


def test_r1a_both_helpers_reentering_host_stop_return_promptly(tmp_path, probe, hosts):
    host = makeHost(tmp_path)
    hosts.append(host)
    first = host.createApplication(appPackId="test.app", plan=PLAN)
    second = _secondApp(tmp_path, host)
    probe.waitSteps(2)
    seen = []
    for runtime in (first, second):
        runtime.executor.pause()
        handle = runtime.executor.submit("test.work@1", {"n": 1})
        handle.addDoneCallback(lambda h: seen.append(_attempt(host.stop)))
    started = time.monotonic()
    host.stop(timeout=TIMEOUT)
    assert time.monotonic() - started < TIMEOUT / 2
    assert host.state is RuntimeHostState.STOPPED
    assert len(seen) == 2 and all(isinstance(error, RuntimeHostStopIncomplete) for error in seen)
    assert all("re-entered" in outcome.reason for error in seen for _runId, outcome in error.incomplete)
