# file: tests/backend/application/test_executorLifecycle.py ; version: 2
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
        return "inspected"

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
        for gate in (module.gate, module.inspectGate):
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
    handle.addDoneCallback(lambda h: fromWorker.append(runtime.terminateExecution(TIMEOUT)))
    runtime.executor.resume()
    assert handle.wait(TIMEOUT)
    runtime.executor._thread.join(TIMEOUT)
    assert fromWorker and fromWorker[0].complete is False and "worker" in fromWorker[0].reason
    assert not runtime._closed
    with pytest.raises(InspectionRefused):
        runtime.invokeInspection("test.inspect@1")  # admission already closed by the attempt above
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
