"""Standalone owned-loopback audio.cpp characterization. Writes PRIVATE local output."""

import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import threading
import time
import uuid
import wave
from typing import Any

# The repository's isolated embedded Python does not add the script directory.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from protocol import SseParser, StreamLedger


def nowNs():
    return time.perf_counter_ns()


def sha256File(path):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def writeJson(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")


class OwnedConnection:
    """One attempt only; independent watchdog interrupts blocked header/body I/O."""

    def __init__(self, port, deadlineSeconds):
        self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=deadlineSeconds)
        self.socket = None
        self.response = None
        self.expired = threading.Event()
        self.timer = threading.Timer(deadlineSeconds, self.expire)
        self.timer.daemon = True

    def expire(self):
        self.expired.set()
        self.interrupt()

    def interrupt(self):
        sock = self.socket
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

    def __enter__(self):
        # Connect first under the socket timeout; publish socket before watchdog starts.
        self.connection.connect()
        self.socket = self.connection.sock
        self.timer.start()
        return self

    def __exit__(self, *exc):
        self.timer.cancel()
        self.timer.join(timeout=1)
        self.interrupt()
        if self.response is not None:
            self.response.close()
        self.connection.close()


def requestJson(port, method, path, body=None, timeout=30, maxBytes=4 * 1024 * 1024):
    started = nowNs()
    row = {"method": method, "path": path, "startedNs": started, "disposition": "unknown"}
    try:
        with OwnedConnection(port, timeout) as owned:
            payload = None if body is None else json.dumps(body).encode("utf-8")
            row["sendStartNs"] = nowNs()
            owned.connection.request(method, path, body=payload, headers={"Content-Type": "application/json"})
            row["sendEndNs"] = nowNs()
            response = owned.connection.getresponse()
            owned.response = response
            row.update(status=response.status, headersNs=nowNs(), contentType=response.getheader("Content-Type"))
            data = response.read(maxBytes + 1)
            if len(data) > maxBytes:
                raise ValueError("response bound")
            row["body"] = json.loads(data)
            row["disposition"] = "completed" if 200 <= response.status < 300 else "failed"
    except Exception as exc:
        row["exceptionType"] = type(exc).__name__
        # Intentionally do not serialize exception text (paths/response content).
    row["closedNs"] = nowNs()
    return row


def runSpeech(port, body, timeout, cancelAfter=None, sampleRate=None, channels=None, maxBytes=128 * 1024 * 1024):
    started = nowNs()
    row = {"startedNs": started, "disposition": "unknown", "cancelAfterDeltas": cancelAfter}
    parser = SseParser()
    ledger = StreamLedger(channels=channels)
    eof = False
    cancelled = False
    received = 0
    try:
        with OwnedConnection(port, timeout) as owned:
            row["sendStartNs"] = nowNs() - started
            owned.connection.request(
                "POST",
                "/v1/audio/speech",
                json.dumps(body).encode("utf-8"),
                {"Content-Type": "application/json", "Accept": "text/event-stream"},
            )
            row["sendEndNs"] = nowNs() - started
            response = owned.connection.getresponse()
            owned.response = response
            row.update(
                status=response.status, headersNs=nowNs() - started, contentType=response.getheader("Content-Type")
            )
            row["audioFormatHeaders"] = {
                k: v for k, v in response.getheaders() if k.lower().startswith(("x-audio-", "x-sample-"))
            }
            if response.status != 200 or "text/event-stream" not in (row["contentType"] or ""):
                diagnostic = response.read(65536)
                row["bodyBytes"] = len(diagnostic)
                row["privateErrorBody"] = diagnostic.decode("utf-8", errors="replace")
                row["disposition"] = "failed"
            else:
                while True:
                    chunk = response.read1(65536)
                    elapsed = nowNs() - started
                    if not chunk:
                        eof = True
                        for event, data in parser.feed(b"", final=True):
                            ledger.observeFrame(event, data, elapsed)
                        break
                    received += len(chunk)
                    if received > maxBytes:
                        raise ValueError("wire bound")
                    batch = parser.feed(chunk)
                    for frameIndex, (event, data) in enumerate(batch):
                        ledger.observeFrame(event, data, elapsed)
                        if ledger.error:
                            row.setdefault("privateErrorFrames", []).append(data[:65536])
                        if cancelAfter and ledger.deltaCount >= cancelAfter:
                            row["cancelBoundaryNs"] = nowNs() - started
                            remaining = batch[frameIndex + 1 :]
                            row["receivedButUnprocessedFrames"] = len(remaining)
                            row["terminalAlreadyReceived"] = any(
                                payload == "[DONE]" or json.loads(payload).get("type") == "speech.audio.done"
                                for _, payload in remaining
                            )
                            row["cancelBeforeAudioDone"] = not ledger.audioDone and not row["terminalAlreadyReceived"]
                            owned.interrupt()
                            row["socketShutdownReturnedNs"] = nowNs() - started
                            response.close()  # Release the HTTP reader's socket-file reference on this thread.
                            row["responseClosedNs"] = nowNs() - started
                            row["socketClosed"] = owned.socket.fileno() == -1
                            cancelled = True
                            break
                    if cancelled:
                        break
                row["deadlineExpired"] = owned.expired.is_set()
                row["disposition"] = ledger.disposition(eof, parser.hasPartialFrame(), cancelled)
    except Exception as exc:
        row["exceptionType"] = type(exc).__name__
    row.update(ledger.summary(sampleRate, channels))
    row.update(eof=eof, partialFrame=parser.hasPartialFrame(), wireBytes=received, closedNs=nowNs() - started)
    row["nativeRequestQuiescence"] = "unknown"
    row["readerTerminated"] = True  # Synchronous reader has returned; no background reader exists.
    if row.get("audioDurationSeconds") and row["disposition"] == "completed":
        row["clientRtf"] = row["closedNs"] / 1e9 / row["audioDurationSeconds"]
    return row


def runOfflineSpeech(port, body, timeout, maxBytes=128 * 1024 * 1024, **unused):
    """WAV-only residency probe for installed builds that reject Qwen3 streaming."""
    started = nowNs()
    row = {"startedNs": started, "disposition": "unknown", "transport": "offline-wav"}
    request = dict(body)
    request.pop("stream_format", None)
    request["response_format"] = "wav"
    try:
        with OwnedConnection(port, timeout) as owned:
            row["sendStartNs"] = nowNs() - started
            owned.connection.request(
                "POST", "/v1/audio/speech", json.dumps(request).encode(), {"Content-Type": "application/json"}
            )
            row["sendEndNs"] = nowNs() - started
            response = owned.connection.getresponse()
            owned.response = response
            row.update(
                status=response.status, headersNs=nowNs() - started, contentType=response.getheader("Content-Type")
            )
            data = response.read(maxBytes + 1)
            row["responseBytes"] = len(data)
            if len(data) > maxBytes:
                raise ValueError("response bound")
            if response.status != 200 or "audio/wav" not in (row["contentType"] or ""):
                row["privateErrorBody"] = data[:65536].decode(errors="replace")
                row["disposition"] = "failed"
            else:
                with wave.open(io.BytesIO(data), "rb") as audio:
                    row.update(
                        sampleRate=audio.getframerate(),
                        channels=audio.getnchannels(),
                        sampleWidth=audio.getsampwidth(),
                        frames=audio.getnframes(),
                        compression=audio.getcomptype(),
                    )
                    actual = len(audio.readframes(audio.getnframes()))
                    row["audioBytes"] = actual
                    if actual != audio.getnframes() * audio.getnchannels() * audio.getsampwidth():
                        raise ValueError("truncated WAV")
                    if audio.getnframes() > 0:
                        row["audioDurationSeconds"] = audio.getnframes() / audio.getframerate()
                        row["disposition"] = "completed"
    except Exception as exc:
        row["exceptionType"] = type(exc).__name__
    row["closedNs"] = nowNs() - started
    row["nativeRequestQuiescence"] = "unknown"
    if row.get("audioDurationSeconds") and row["disposition"] == "completed":
        row["clientRtf"] = row["closedNs"] / 1e9 / row["audioDurationSeconds"]
    return row


class BoundedLog:
    """Drain the owned process continuously but retain at most 8 MiB locally."""

    def __init__(self, source, path, limit=8 * 1024 * 1024):
        self.source = source
        self.path = path
        self.limit = limit
        self.totalBytes = 0
        self.thread = threading.Thread(target=self.drain, daemon=True)
        self.thread.start()

    def drain(self):
        with self.path.open("wb") as target:
            while chunk := self.source.read(8192):
                available = max(0, self.limit - self.totalBytes)
                target.write(chunk[:available])
                self.totalBytes += len(chunk)

    def close(self):
        self.thread.join(timeout=3)
        if not self.thread.is_alive():
            self.source.close()


class MachineSampler:
    """Independent clocked observer; samples are observations, never residency proof."""

    def __init__(self, pid):
        self.pid = pid
        self.samples = []
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.sampleLoop, daemon=True)

    def sampleLoop(self):
        try:
            import psutil

            process = psutil.Process(self.pid)
        except Exception:
            process = None
        while not self.stop.is_set() and len(self.samples) < 7200:
            row = {"startNs": nowNs()}
            if process:
                try:
                    row["processRssBytes"] = process.memory_info().rss
                except Exception:
                    row["processRamUnavailable"] = True
            # Optional existing NVIDIA CLI; device-wide, no provider attribution.
            try:
                result = subprocess.run(
                    [
                        "nvidia-smi",
                        "--query-gpu=index,name,memory.used,utilization.gpu",
                        "--format=csv,noheader,nounits",
                    ],
                    capture_output=True,
                    timeout=2,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
                row["gpuCsv"] = result.stdout.decode("utf-8", errors="replace").strip()[:4096]
            except OSError, subprocess.TimeoutExpired:
                row["gpuUnavailable"] = True
            row["endNs"] = nowNs()
            self.samples.append(row)
            self.stop.wait(0.5)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join(timeout=4)


class IsolatedServer:
    def __init__(self, config, directory):
        self.config = config
        self.directory = directory
        self.process = None
        self.log = None
        self.cleanup = {}
        self.port = None

    def __enter__(self):
        # Only a generated, reviewed command naming 127.0.0.1 and this unused port.
        with socket.socket() as reservation:
            if os.name == "nt":
                reservation.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            reservation.bind(("127.0.0.1", 0))
            self.port = reservation.getsockname()[1]
            command = [str(value).replace("{port}", str(self.port)) for value in self.config["command"]]
            if not any("127.0.0.1" in value for value in command):
                raise ValueError("explicit loopback command required")
            if not any(str(self.port) in value for value in command):
                raise ValueError("generated port command required")
            # Release the reservation immediately before spawn; fail rather than reuse a listener.
        try:
            self.process = subprocess.Popen(
                command,
                cwd=self.config.get("cwd"),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            self.log = BoundedLog(self.process.stdout, self.directory / "server.log")
            deadline = time.monotonic() + self.config.get("startupSeconds", 180)
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise RuntimeError("owned server exited during startup")
                health = requestJson(self.port, "GET", "/health", timeout=2)
                if health.get("status") == 200:
                    # Check listener PID when psutil is available. Refuse ambiguous ownership.
                    import psutil

                    listeners = [
                        c
                        for c in psutil.net_connections(kind="tcp")
                        if c.laddr and c.laddr.port == self.port and c.status == "LISTEN"
                    ]
                    if not listeners or any(c.pid != self.process.pid or c.laddr.ip != "127.0.0.1" for c in listeners):
                        raise RuntimeError("listener ownership not established")
                    return self
                time.sleep(0.25)
            raise TimeoutError("startup deadline")
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def __exit__(self, *exc):
        if self.process:
            self.cleanup["pid"] = self.process.pid
            self.cleanup["stopStartNs"] = nowNs()
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.kill()  # Exact owned process only, never process-name termination.
                    self.process.wait(timeout=5)
                    self.cleanup["forcedExactProcessStop"] = True
            self.cleanup.update(exitCode=self.process.returncode, stopEndNs=nowNs())
        if self.log:
            self.log.close()
            self.cleanup["logBytesProduced"] = self.log.totalBytes
            self.cleanup["logTruncated"] = self.log.totalBytes > self.log.limit
            self.cleanup["logReaderTerminated"] = not self.log.thread.is_alive()


def performExperiment(config, experiment, directory):
    row: dict[str, Any] = {
        "experiment": experiment,
        "disposition": "unknown",
        "clock": "time.perf_counter_ns, one host",
    }
    server = IsolatedServer(config, directory)
    sampler = None
    try:
        with server:
            assert server.process is not None
            row["serverReadyNs"] = nowNs()
            with MachineSampler(server.process.pid) as sampler:
                port = server.port
                row["startupHealth"] = requestJson(port, "GET", "/health")
                row["startupModels"] = requestJson(port, "GET", "/v1/models")
                if experiment == "discovery":
                    row["openapi"] = requestJson(port, "GET", "/openapi.json")
                    for query in config.get("discoveryQueries", []):
                        row.setdefault("optionalQueries", []).append(requestJson(port, "GET", query))
                    for probe in config.get("managementProbes", []):
                        if probe["path"] not in ("/v1/models/unload", "/v1/tasks/unload_models"):
                            raise ValueError("unapproved management probe")
                        row.setdefault("managementProbes", []).append(
                            requestJson(port, "POST", probe["path"], probe["body"], timeout=10)
                        )
                elif experiment == "streaming":
                    row["requests"] = []
                    for index in range(config.get("repetitions", 3)):
                        result = runSpeech(
                            port,
                            config["speechBody"],
                            config.get("requestSeconds", 180),
                            sampleRate=config.get("sampleRate"),
                            channels=config.get("channels"),
                        )
                        result["position"] = "first-request" if index == 0 else "repeated-request"
                        row["requests"].append(result)
                        row.setdefault("modelsAfter", []).append(requestJson(port, "GET", "/v1/models"))
                        if result["disposition"] != "completed":
                            return row  # No automatic replay after ambiguous transmission.
                elif experiment == "residency":
                    synthesize = runOfflineSpeech if config.get("residencyTransport") == "wav" else runSpeech
                    row["cycles"] = []
                    for index in range(config.get("repetitions", 3)):
                        cycle: dict[str, Any] = {"index": index}
                        row["cycles"].append(cycle)
                        for label in ("first", "repeat"):
                            cycle[label] = synthesize(
                                port,
                                config["speechBody"],
                                config.get("requestSeconds", 180),
                                sampleRate=config.get("sampleRate"),
                                channels=config.get("channels"),
                            )
                            cycle[label + "Models"] = requestJson(port, "GET", "/v1/models")
                            if cycle[label]["disposition"] != "completed":
                                return row
                        unload = config.get("unloadRequest")
                        if not unload:
                            row["disposition"] = "blocked"
                            row["blocker"] = "unload API not configured from installed contract"
                            return row
                        if unload["path"] not in ("/v1/models/unload", "/v1/tasks/unload_models"):
                            raise ValueError("unapproved management endpoint")
                        cycle["unload"] = requestJson(
                            port, "POST", unload["path"], unload.get("body"), config.get("managementSeconds", 30)
                        )
                        cycle["afterUnloadModels"] = requestJson(port, "GET", "/v1/models")
                        if cycle["unload"]["disposition"] != "completed":
                            row["disposition"] = "blocked"
                            return row
                    # Establish subsequent reload after the last explicit unload too.
                    row["finalReload"] = synthesize(
                        port,
                        config["speechBody"],
                        config.get("requestSeconds", 180),
                        sampleRate=config.get("sampleRate"),
                        channels=config.get("channels"),
                    )
                    row["finalReloadModels"] = requestJson(port, "GET", "/v1/models")
                    if row["finalReload"]["disposition"] != "completed":
                        return row
                elif experiment == "cancellation":
                    row["uncancelledBaseline"] = runSpeech(
                        port,
                        config["longSpeechBody"],
                        config.get("requestSeconds", 180),
                        sampleRate=config.get("sampleRate"),
                        channels=config.get("channels"),
                    )
                    if row["uncancelledBaseline"]["disposition"] != "completed":
                        return row
                    row["cancellations"] = []
                    for index in range(config.get("repetitions", 3)):
                        trial: dict[str, Any] = {"index": index}
                        row["cancellations"].append(trial)
                        trial["aborted"] = runSpeech(
                            port,
                            config["longSpeechBody"],
                            config.get("requestSeconds", 180),
                            cancelAfter=config.get("cancelAfterDeltas", 3),
                            sampleRate=config.get("sampleRate"),
                            channels=config.get("channels"),
                        )
                        if not trial["aborted"].get("cancelBeforeAudioDone"):
                            row["disposition"] = "blocked"
                            row["blocker"] = "mid-stream cancellation boundary not established"
                            return row
                        # This is an explicitly planned probe, not replay of the aborted request.
                        trial["followup"] = runSpeech(
                            port,
                            config["speechBody"],
                            config.get("probeSeconds", 60),
                            sampleRate=config.get("sampleRate"),
                            channels=config.get("channels"),
                        )
                        trial["healthAfter"] = requestJson(port, "GET", "/health", timeout=5)
                        trial["modelsAfter"] = requestJson(port, "GET", "/v1/models", timeout=5)
                        if trial["followup"]["disposition"] != "completed":
                            return row
                row["disposition"] = "completed"  # Experiment procedure completed, not a provider guarantee.
    except Exception as exc:
        row["exceptionType"] = type(exc).__name__
        row["disposition"] = "failed"
    finally:
        row["cleanup"] = server.cleanup
        if sampler:
            row["machineSamples"] = sampler.samples
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=["discovery", "streaming", "residency", "cancellation"])
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()
    workspace = Path(__file__).resolve().parents[1]
    config = json.loads(args.config.read_text(encoding="utf-8-sig"))
    if not 1 <= config.get("repetitions", 3) <= 10:
        parser.error("repetitions must be 1..10")
    for key, default, maximum in (
        ("startupSeconds", 180, 600),
        ("requestSeconds", 180, 600),
        ("probeSeconds", 60, 120),
        ("managementSeconds", 30, 120),
    ):
        if not 0 < config.get(key, default) <= maximum:
            parser.error(f"{key} must be positive and at most {maximum}")
    if not 2 <= config.get("cancelAfterDeltas", 3) <= 100:
        parser.error("cancelAfterDeltas must be 2..100")
    runId = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + args.experiment + "-" + uuid.uuid4().hex[:8]
    directory = workspace / "local" / runId
    directory.mkdir(parents=True, exist_ok=False)
    print(f"Private run: {runId}", flush=True)
    metadata = {
        "runId": runId,
        "sourceCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=workspace, text=True).strip(),
        "python": sys.version,
        "platform": platform.platform(),
        "cpu": platform.processor(),
        "binarySha256": sha256File(config["command"][0]),
        "configSha256": sha256File(args.config),
        "clockEpochNs": nowNs(),
        "wallEpochNs": time.time_ns(),
        "harnessSha256": {path.name: sha256File(path) for path in Path(__file__).parent.glob("*.py")},
    }
    try:
        version = subprocess.run(
            [config["command"][0], "--version"],
            capture_output=True,
            timeout=10,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        metadata["versionProbe"] = {
            "exitCode": version.returncode,
            "stdout": version.stdout.decode(errors="replace")[:16384],
            "stderr": version.stderr.decode(errors="replace")[:16384],
        }
    except (OSError, subprocess.TimeoutExpired) as exc:
        metadata["versionProbe"] = {"exceptionType": type(exc).__name__}
    writeJson(directory / "metadata.json", metadata)
    result = performExperiment(config, args.experiment, directory)
    writeJson(directory / "observations.private.json", result)
    print(
        json.dumps({"runId": runId, "disposition": result["disposition"], "exceptionType": result.get("exceptionType")})
    )
    return 0 if result["disposition"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
