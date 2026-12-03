"""Bounded ordinary single-model execution-control research; PRIVATE output only."""

import argparse
import io
import json
from pathlib import Path
import platform
import select
import socket
import subprocess
import sys
import threading
import time
import uuid
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from characterize import IsolatedServer, MachineSampler, OwnedConnection, nowNs, requestJson, sha256File, writeJson
from protocol import SseParser, StreamLedger


class ExperimentalRawReader(io.RawIOBase):
    def __init__(self, owner):
        super().__init__()
        self.owner = owner

    def readable(self):
        return True

    def readinto(self, buffer):
        while True:
            self.owner.checkRunning()
            try:
                return self.owner.socket.recv_into(buffer)
            except BlockingIOError:
                self.owner.waitSocket()


class ExperimentalHttpSocket:
    """HTTP buffering borrows the raw descriptor; only reader finalization closes it."""

    def __init__(self, owner):
        self.owner = owner

    def sendall(self, data):
        remaining = memoryview(data)
        while remaining:
            self.owner.checkRunning()
            try:
                count = self.owner.socket.send(remaining)
                if count <= 0:
                    raise OSError("socket closed during send")
                remaining = remaining[count:]
            except BlockingIOError:
                self.owner.waitSocket(writing=True)

    def makefile(self, mode):
        if mode != "rb":
            raise ValueError("only binary reader supported")
        return io.BufferedReader(ExperimentalRawReader(self.owner))

    def close(self):
        pass  # HTTPConnection may drop its reference before HTTPResponse reads the body.


class ReaderOwnedConnection(OwnedConnection):
    """Stop-aware nonblocking polling avoids Windows timeout-read shutdown delays.

    Technique follows the inspected ownedTransport.py raw-reader seam, with no
    provider import, platform edits, retries or native-quiescence semantics.
    """

    def __init__(self, port, deadlineSeconds):
        super().__init__(port, deadlineSeconds)
        self.interrupted = threading.Event()
        self.deadlineSeconds = float(deadlineSeconds)
        self.absoluteDeadline = 0.0

    def __enter__(self):
        self.absoluteDeadline = time.monotonic() + self.deadlineSeconds
        super().__enter__()
        assert self.socket is not None
        self.socket.setblocking(False)
        connection: Any = self.connection
        connection.sock = ExperimentalHttpSocket(self)
        return self

    def checkRunning(self):
        if self.expired.is_set() or time.monotonic() >= self.absoluteDeadline:
            raise TimeoutError("bounded HTTP deadline")
        if self.interrupted.is_set():
            raise InterruptedError("owned local delivery stopped")

    def waitSocket(self, writing=False):
        channel = self.socket
        assert channel is not None
        while True:
            self.checkRunning()
            remaining = self.absoluteDeadline - time.monotonic()
            ready, writable, error = select.select(
                [] if writing else [channel],
                [channel] if writing else [],
                [channel],
                min(0.02, max(0, remaining)),
            )
            self.checkRunning()
            if ready or writable or error:
                return

    def interrupt(self):
        self.interrupted.set()
        if self.socket is not None:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        # Reader closes file buffers and descriptor after its polling read exits.

    def __exit__(self, *exc):
        try:
            super().__exit__(*exc)
        finally:
            if self.socket is not None:
                self.socket.close()


class SpeechOperation:
    """One HTTP attempt, one owning reader, observable client barriers, bounded close."""

    def __init__(
        self,
        port,
        body,
        *,
        label,
        timeout=30,
        sampleRate=24000,
        channels=1,
        abortAfter=None,
        readDelay=0,
        pauseAfter=None,
        pauseSeconds=0,
    ):
        self.port = port
        self.body = body
        self.timeout = timeout
        self.sampleRate = sampleRate
        self.channels = channels
        self.abortAfter = abortAfter
        self.readDelay = readDelay
        self.pauseAfter = pauseAfter
        self.pauseSeconds = pauseSeconds
        self.lock = threading.Lock()
        self.fullySent = threading.Event()
        self.headers = threading.Event()
        self.firstDelta = threading.Event()
        self.finished = threading.Event()
        self.stopRequested = threading.Event()
        self.owned = None
        self.row: dict[str, Any] = {
            "clientOperationId": uuid.uuid4().hex[:12],
            "label": label,
            "disposition": "unknown",
            "timeoutSeconds": timeout,
            "readDelaySeconds": readDelay,
            "pauseAfterDeltas": pauseAfter,
            "pauseSeconds": pauseSeconds,
            "abortAfterDeltas": abortAfter,
            "nativeRequestIdentity": "unavailable",
            "nativeQuiescence": "unknown",
        }
        self.thread = threading.Thread(target=self.readOperation, name=f"audio-probe-{label}", daemon=True)

    def update(self, **fields):
        with self.lock:
            self.row.update(fields)

    def snapshot(self):
        with self.lock:
            return dict(self.row)

    def start(self):
        self.thread.start()
        return self

    def requestStop(self, reason):
        with self.lock:
            if not self.stopRequested.is_set():
                self.row.update(localAbortNs=nowNs(), localAbortReason=reason)
                self.stopRequested.set()
        owned = self.owned
        if owned:
            owned.interrupt()  # No response-file close on this controller thread.
            self.update(socketShutdownReturnedNs=nowNs())

    def join(self, seconds):
        self.thread.join(timeout=seconds)
        return not self.thread.is_alive()

    def readOperation(self):
        parser = SseParser()
        ledger = StreamLedger(channels=self.channels)
        eof = False
        received = 0
        paused = False
        sock = None
        started = nowNs()
        self.update(startedNs=started)
        try:
            with ReaderOwnedConnection(self.port, self.timeout) as owned:
                self.owned = owned
                sock = owned.socket
                if self.stopRequested.is_set():
                    return
                self.update(sendStartNs=nowNs())
                owned.connection.request(
                    "POST",
                    "/v1/audio/speech",
                    json.dumps(self.body).encode(),
                    {"Content-Type": "application/json", "Accept": "text/event-stream"},
                )
                self.update(sendEndNs=nowNs())
                self.fullySent.set()
                response = owned.connection.getresponse()
                owned.response = response
                contentType = response.getheader("Content-Type")
                self.update(headersNs=nowNs(), status=response.status, contentType=contentType)
                self.headers.set()
                if response.status != 200 or "text/event-stream" not in (contentType or ""):
                    diagnostic = response.read(65536)
                    self.update(privateErrorBody=diagnostic.decode(errors="replace"), disposition="failed")
                else:
                    while not self.stopRequested.is_set():
                        if self.readDelay and self.stopRequested.wait(self.readDelay):
                            break
                        chunk = response.read1(65536)
                        receivedAt = nowNs()
                        if not chunk:
                            eof = True
                            batch = parser.feed(b"", final=True)
                        else:
                            received += len(chunk)
                            if received > 128 * 1024 * 1024:
                                raise ValueError("wire bound")
                            batch = parser.feed(chunk)
                        for index, (event, data) in enumerate(batch):
                            if self.stopRequested.is_set():
                                break
                            ledger.observeFrame(event, data, receivedAt - started)
                            self.update(observedDeltaCount=ledger.deltaCount, observedAudioBytes=ledger.audioBytes)
                            if ledger.deltaCount and not self.firstDelta.is_set():
                                self.update(firstDeltaObservedNs=receivedAt)
                                self.firstDelta.set()
                            if ledger.audioDone and "audioDoneObservedNs" not in self.row:
                                self.update(audioDoneObservedNs=receivedAt)
                            if ledger.done and "doneMarkerObservedNs" not in self.row:
                                self.update(doneMarkerObservedNs=receivedAt)
                            if ledger.error:
                                with self.lock:
                                    self.row.setdefault("privateErrorFrames", []).append(data[:65536])
                            if self.abortAfter and ledger.deltaCount >= self.abortAfter:
                                remaining = batch[index + 1 :]
                                terminalReceived = any(
                                    payload == "[DONE]" or json.loads(payload).get("type") == "speech.audio.done"
                                    for _, payload in remaining
                                )
                                self.update(
                                    terminalAlreadyReceived=terminalReceived,
                                    receivedButUnprocessedFrames=len(remaining),
                                    cancelBeforeAudioDone=not ledger.audioDone and not terminalReceived,
                                )
                                self.requestStop("planned delta boundary")
                                break
                            if self.pauseAfter and not paused and ledger.deltaCount >= self.pauseAfter:
                                self.update(pauseStartNs=nowNs(), pauseTerminalAlreadyObserved=ledger.audioDone)
                                self.stopRequested.wait(self.pauseSeconds)
                                self.update(pauseEndNs=nowNs())
                                paused = True
                                if self.stopRequested.is_set():
                                    break
                        if eof:
                            break
                    self.update(
                        disposition=ledger.disposition(eof, parser.hasPartialFrame(), self.stopRequested.is_set())
                    )
                self.update(deadlineExpired=owned.expired.is_set())
        except Exception as exc:
            self.update(exceptionType=type(exc).__name__)
            if isinstance(exc, TimeoutError):
                self.update(socketTimeout=True)
        finally:
            self.update(**ledger.summary(self.sampleRate, self.channels))
            self.update(
                eof=eof,
                partialFrame=parser.hasPartialFrame(),
                wireBytes=received,
                readerReturnedNs=nowNs(),
                socketClosed=sock is not None and sock.fileno() == -1,
                stopRequested=self.stopRequested.is_set(),
                deadlineExpired=bool(self.owned and self.owned.expired.is_set()),
            )
            self.finished.set()


def waitForDelta(operation, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if operation.firstDelta.wait(min(0.02, max(0, deadline - time.monotonic()))):
            return not operation.finished.is_set()
        if operation.finished.is_set():
            break
    return False


def finishOperations(operations, timeout=35):
    deadline = time.monotonic() + timeout
    for operation in operations:
        operation.join(max(0, deadline - time.monotonic()))
    alive = [op for op in operations if op.thread.is_alive()]
    for operation in alive:
        operation.requestStop("bounded controller join deadline")
    for operation in alive:
        operation.join(3)
    return not any(op.thread.is_alive() for op in operations)


def preHeaderDisconnect(port, body, delaySeconds=0.0005):
    """No HTTP consumer: inspect actual kernel-available bytes before raw close."""
    row: dict[str, Any] = {
        "clientOperationId": uuid.uuid4().hex[:12],
        "label": "pre-header",
        "startedNs": nowNs(),
        "disposition": "unknown",
        "delaySeconds": delaySeconds,
        "nativeQuiescence": "unknown",
    }
    sock = socket.socket()
    sock.settimeout(5)
    try:
        sock.connect(("127.0.0.1", port))
        payload = json.dumps(body).encode()
        envelope = (
            f"POST /v1/audio/speech HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
        ).encode()
        row["sendStartNs"] = nowNs()
        sock.sendall(envelope + payload)
        row["sendEndNs"] = nowNs()
        row["sentBodyBytes"] = len(payload)
        readable, _, _ = select.select([sock], [], [], delaySeconds)
        row["readabilityReturnedNs"] = nowNs()
        row["readabilitySignal"] = bool(readable)
        # A final nonblocking peek checks bytes, not whether an HTTP reader was scheduled.
        sock.setblocking(False)
        try:
            prefix = sock.recv(32, socket.MSG_PEEK)
            row.update(peekBytes=len(prefix), peerEof=not prefix, httpPrefixObserved=prefix.startswith(b"HTTP/"))
        except BlockingIOError:
            row.update(peekBytes=0, peerEof=False, httpPrefixObserved=False)
        row["lastPeekNs"] = nowNs()
        row["boundary"] = "missed: response bytes observed" if row["peekBytes"] else "no response bytes at final peek"
        row["localAbortNs"] = nowNs()
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        row["socketShutdownReturnedNs"] = nowNs()
    except Exception as exc:
        row["exceptionType"] = type(exc).__name__
    finally:
        sock.close()
        row.update(socketClosed=sock.fileno() == -1, returnedNs=nowNs())
    row["raceLimit"] = "Bytes may arrive between last peek and shutdown; native admission unknown"
    return row


class ScenarioRunner:
    def __init__(self, config, port):
        self.config = config
        self.port = port
        self.operations = []

    def speech(self, label, long=False, **controls):
        operation = SpeechOperation(
            self.port,
            self.config["longSpeechBody" if long else "speechBody"],
            label=label,
            timeout=self.config.get("controlRequestSeconds", 30),
            sampleRate=self.config.get("sampleRate"),
            channels=self.config.get("channels"),
            **controls,
        )
        self.operations.append(operation)
        return operation.start()

    def complete(self, label, long=False, **controls):
        op = self.speech(label, long, **controls)
        finishOperations([op])
        if op.snapshot()["disposition"] != "completed":
            raise RuntimeError("baseline/probe did not complete; no replay")
        return op

    def models(self):
        return requestJson(self.port, "GET", "/v1/models", timeout=5)

    def unload(self):
        return requestJson(
            self.port,
            "POST",
            "/v1/tasks/unload_models",
            {"model_ids": [self.config["speechBody"]["model"]]},
            timeout=15,
        )

    def activeA(self, label):
        a = self.speech(label, long=True)
        if not waitForDelta(a):
            raise RuntimeError("active audio barrier unavailable")
        return a

    def run(self, scenario, repetitions):
        result: dict[str, Any] = {"trials": [], "disposition": "unknown"}
        try:
            self.complete("warmup")
            self.complete("isolated-long-baseline", long=True)
            self.complete("isolated-short-baseline")
            if scenario == "disconnect-unload":
                result["idleUnload"] = self.unload()
                result["idleAfterModels"] = self.models()
                self.complete("reload-after-idle-unload")
            for index in range(repetitions):
                trial: dict[str, Any] = {"index": index, "barrierNs": nowNs()}
                result["trials"].append(trial)
                if scenario == "disconnect-unload":
                    a = self.speech(f"abort-{index}", long=True, abortAfter=3)
                    finishOperations([a])
                    if not a.snapshot().get("cancelBeforeAudioDone"):
                        raise RuntimeError("mid-stream abort boundary unavailable")
                    trial["abortedOperationId"] = a.row["clientOperationId"]
                    trial["unload"] = self.unload()
                    trial["afterUnloadModels"] = self.models()
                    trial["reloadOperationId"] = self.complete(f"reload-{index}").row["clientOperationId"]
                elif scenario in ("overlap", "busy-timeout"):
                    a = self.activeA(f"A-{index}")
                    trial["trigger"] = a.snapshot()
                    b = self.speech(f"B-{index}")
                    trial.update(aOperationId=a.row["clientOperationId"], bOperationId=b.row["clientOperationId"])
                    finishOperations([a, b])
                    trial["aFinishedAtBAudioObservation"] = (
                        a.snapshot().get("readerReturnedNs", 0) <= b.snapshot().get("firstDeltaObservedNs", 0)
                        if b.firstDelta.is_set()
                        else None
                    )
                    self.complete(f"reuse-{index}")
                elif scenario == "active-unload":
                    a = self.activeA(f"A-{index}")
                    trial.update(aOperationId=a.row["clientOperationId"], trigger=a.snapshot())
                    trial["unload"] = self.unload()
                    finishOperations([a])
                    trial["afterUnloadModels"] = self.models()
                    self.complete(f"reload-{index}")
                elif scenario == "pre-header":
                    trial["abandoned"] = preHeaderDisconnect(
                        self.port, self.config["longSpeechBody"], self.config.get("preHeaderDelaySeconds", 0.0005)
                    )
                    trial["unload"] = self.unload()
                    trial["afterUnloadModels"] = self.models()
                    self.complete(f"separate-followup-{index}")
                elif scenario == "waiting-disconnect":
                    a = self.activeA(f"A-{index}")
                    b = self.speech(f"abandoned-B-{index}")
                    sent = b.fullySent.wait(3)
                    header = b.headers.wait(0.05) if sent else False
                    trial.update(
                        aOperationId=a.row["clientOperationId"],
                        bOperationId=b.row["clientOperationId"],
                        aAtAbandonment=a.snapshot(),
                        bAtAbandonment=b.snapshot(),
                        bFullySentBarrier=sent,
                        bHeadersBarrier=header,
                        waitingHypothesisOnly=True,
                        intendedBoundary=sent
                        and not b.firstDelta.is_set()
                        and not b.finished.is_set()
                        and not a.finished.is_set(),
                    )
                    b.requestStop("planned abandonment before B audio while A active")
                    finishOperations([a, b])
                    trial["afterModels"] = self.models()
                    self.complete(f"separate-C-{index}")
                elif scenario == "slow-consumer":
                    self.complete(f"normal-{index}", long=True)
                    self.complete(f"delayed-{index}", long=True, readDelay=0.04)
                    self.complete(f"paused-{index}", long=True, pauseAfter=3, pauseSeconds=1.5)
                trial["afterModels"] = self.models()
                if any(op.thread.is_alive() for op in self.operations):
                    raise RuntimeError("operation still active after bounded finish")
            result["disposition"] = "completed"  # Planned observation collection, not provider success.
        except Exception as exc:
            result.update(exceptionType=type(exc).__name__, disposition="blocked")
        finally:
            finishOperations(self.operations, timeout=2)
            result["operations"] = [op.snapshot() for op in self.operations]
            result["readerThreadsTerminated"] = not any(op.thread.is_alive() for op in self.operations)
        return result


SCENARIOS = (
    "disconnect-unload",
    "overlap",
    "busy-timeout",
    "active-unload",
    "pre-header",
    "waiting-disconnect",
    "slow-consumer",
)


def runScenario(config, scenario, directory, busyTimeoutMs=None):
    selected = dict(config)
    selected["command"] = list(config["command"])
    if busyTimeoutMs is not None:
        selected["command"].extend(["--busy-timeout-ms", str(busyTimeoutMs)])
    row: dict[str, Any] = {
        "scenario": scenario,
        "disposition": "unknown",
        "startedNs": nowNs(),
        "busyTimeoutMsOverride": busyTimeoutMs,
        "runtime": "ordinary; no parallel-jobs flag",
    }
    server = IsolatedServer(selected, directory)
    controller = None
    sampler = None
    try:
        with server:
            assert server.process is not None
            with MachineSampler(server.process.pid) as sampler:
                row["health"] = requestJson(server.port, "GET", "/health", timeout=5)
                row["startupModels"] = requestJson(
                    server.port, "GET", "/v1/models?include_session_options=true", timeout=5
                )
                controller = ScenarioRunner(config, server.port)
                row.update(controller.run(scenario, config.get("repetitions", 3)))
    except Exception as exc:
        row.update(disposition="failed", exceptionType=type(exc).__name__)
    finally:
        row["cleanup"] = server.cleanup
        if controller:
            finishOperations(controller.operations, timeout=2)
            row["operations"] = [op.snapshot() for op in controller.operations]
            row["readerThreadsTerminatedAfterServerStop"] = not any(
                op.thread.is_alive() for op in controller.operations
            )
        row["machineSamples"] = sampler.samples if sampler else []
        row["finishedNs"] = nowNs()
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--busy-timeout-ms", type=int, choices=[50, 8000])
    args = parser.parse_args()
    config = json.loads(args.config.read_text(encoding="utf-8-sig"))
    if not 1 <= config.get("repetitions", 3) <= 3:
        parser.error("repetitions must be1..3")
    if not 0 < config.get("controlRequestSeconds", 30) <= 30:
        parser.error("control request deadline must be positive and at most30s")
    if not 0 <= config.get("preHeaderDelaySeconds", 0.0005) <= 0.02:
        parser.error("pre-header delay must be0..0.02s")
    if config.get("sampleRate") != 24000 or config.get("channels") != 1 or not config.get("formatEvidence"):
        parser.error("requires the previously established24kHz mono profile and format evidence")
    if any("parallel" in str(arg) for arg in config["command"]):
        parser.error("parallel runtime not authorized")
    if args.scenario == "busy-timeout" and args.busy_timeout_ms is None:
        parser.error("busy-timeout scenario requires explicit50 or8000ms policy")
    workspace = Path(__file__).resolve().parents[1]
    runId = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + args.scenario + "-" + uuid.uuid4().hex[:8]
    directory = workspace / "local" / runId
    directory.mkdir(parents=True, exist_ok=False)
    metadata = {
        "runId": runId,
        "sourceCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "harnessSha256": {p.name: sha256File(p) for p in Path(__file__).parent.glob("*.py")},
        "binarySha256": sha256File(config["command"][0]),
        "python": sys.version,
        "platform": platform.platform(),
        "clockEpochNs": nowNs(),
        "wallEpochNs": time.time_ns(),
    }
    writeJson(directory / "metadata.json", metadata)
    print(f"Private run: {runId}", flush=True)
    result = runScenario(config, args.scenario, directory, args.busy_timeout_ms)
    writeJson(directory / "observations.private.json", result)
    print(
        json.dumps(
            {
                "runId": runId,
                "disposition": result["disposition"],
                "readerThreadsTerminated": result.get("readerThreadsTerminatedAfterServerStop"),
            }
        )
    )
    return 0 if result["disposition"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
