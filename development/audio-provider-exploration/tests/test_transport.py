"""Synthetic loopback HTTP fixtures; no model, CUDA or audio.cpp required."""

import base64
from contextlib import contextmanager
import http.server
import json
import socket
import io
import subprocess
import sys
from pathlib import Path
import threading
import time
import wave

import pytest

from .test_protocol import loadModule


runner = loadModule("characterize")


def testStandaloneEmbeddedEntryPoint():
    script = Path(runner.__file__)
    result = subprocess.run(
        [sys.executable, "-X", "frozen_modules=off", "-I", str(script), "--help"],
        capture_output=True,
        timeout=5,
    )
    assert result.returncode == 0
    assert b"discovery" in result.stdout and b"cancellation" in result.stdout


@contextmanager
def serve(handler):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


class SyntheticHandler(http.server.BaseHTTPRequestHandler):
    mode = "complete"
    calls = 0

    def log_message(self, *args):
        pass

    def do_POST(self):
        type(self).calls += 1
        self.rfile.read(int(self.headers["Content-Length"]))
        if self.mode == "header-stall":
            time.sleep(0.5)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if self.mode == "body-stall":
            self.wfile.flush()
            time.sleep(0.5)
            return
        try:
            for index in range(6):
                obj = {"type": "speech.audio.delta", "delta": base64.b64encode(b"\0" * 32).decode()}
                self.wfile.write(b"data: " + json.dumps(obj).encode() + b"\n\n")
                self.wfile.flush()
                if self.mode == "slow":
                    time.sleep(0.02)
            if self.mode != "truncated":
                self.wfile.write(b'data: {"type":"speech.audio.done"}\n\ndata: [DONE]\n\n')
                self.wfile.flush()
        except BrokenPipeError, ConnectionResetError, ConnectionAbortedError:
            pass


def makeHandler(mode):
    return type("Handler", (SyntheticHandler,), {"mode": mode, "calls": 0})


def testCompleteTransport():
    handler = makeHandler("complete")
    with serve(handler) as port:
        row = runner.runSpeech(port, {"input": "Synthetic."}, 2, sampleRate=24000, channels=1)
    assert row["disposition"] == "completed"
    assert row["deltaCount"] == 6
    assert row["audioBytes"] == 192
    assert row["sendStartNs"] <= row["sendEndNs"] <= row["headersNs"] <= row["firstDeltaNs"] <= row["closedNs"]
    assert row["nativeRequestQuiescence"] == "unknown"
    assert handler.calls == 1


@pytest.mark.parametrize("mode", ["header-stall", "body-stall", "truncated"])
def testTimeoutAndTruncationNoReplay(mode):
    handler = makeHandler(mode)
    with serve(handler) as port:
        start = time.monotonic()
        row = runner.runSpeech(port, {}, 0.1)
        elapsed = time.monotonic() - start
    assert elapsed < 0.45
    assert row["disposition"] == "unknown"
    assert row["readerTerminated"]
    assert handler.calls == 1


def testCancellationExactBoundary():
    handler = makeHandler("slow")
    with serve(handler) as port:
        row = runner.runSpeech(port, {}, 2, cancelAfter=3)
    assert row["deltaCount"] == 3
    assert row["disposition"] == "unknown"
    assert row["cancelBeforeAudioDone"]
    assert row["cancelBoundaryNs"] <= row["socketShutdownReturnedNs"] <= row["closedNs"]
    assert row["readerTerminated"]
    assert row["socketClosed"]
    assert not row["terminalAlreadyReceived"]
    assert handler.calls == 1


def testCancellationCannotIgnoreAlreadyBufferedTerminal(monkeypatch):
    # One synthetic receive batch already contains the entire stream.
    wire = (
        b"".join(b'data: {"type":"speech.audio.delta","audio":"AAAAAA=="}\n\n' for _ in range(3))
        + b'data: {"type":"speech.audio.done"}\n\ndata: [DONE]\n\n'
    )

    class Response:
        status = 200

        def getheader(self, name):
            return "text/event-stream"

        def getheaders(self):
            return []

        def close(self):
            pass

        def read1(self, size):
            return wire

    class Connection:
        def request(self, *args, **kwargs):
            pass

        def getresponse(self):
            return Response()

    class FakeOwned:
        def __init__(self, *args):
            self.connection = Connection()
            self.socket = type("Socket", (), {"fileno": lambda self: -1})()
            self.expired = threading.Event()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def interrupt(self):
            pass

    monkeypatch.setattr(runner, "OwnedConnection", FakeOwned)
    row = runner.runSpeech(1, {}, 2, cancelAfter=3)
    assert row["receivedButUnprocessedFrames"] == 2
    assert row["terminalAlreadyReceived"]
    assert not row["cancelBeforeAudioDone"]


def testResponseBound():
    handler = makeHandler("complete")
    with serve(handler) as port:
        row = runner.runSpeech(port, {}, 2, maxBytes=8)
    assert row["disposition"] == "unknown"
    assert row["exceptionType"] == "ValueError"


def testRefuseCommandWithoutLoopback(tmp_path):
    owned = runner.IsolatedServer({"command": ["unused", "{port}"]}, tmp_path)
    with pytest.raises(ValueError, match="loopback"):
        owned.__enter__()
    assert owned.process is None


def testSocketInterrupt():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        with runner.OwnedConnection(listener.getsockname()[1], 0.05) as owned:
            accepted, _ = listener.accept()
            with accepted:
                owned.expired.wait(1)
                assert owned.expired.is_set()
                assert accepted.recv(1) == b""


def testBoundedLogDrain(tmp_path):
    path = tmp_path / "private.log"
    log = runner.BoundedLog(io.BytesIO(b"x" * 32768), path, limit=64)
    log.close()
    assert log.totalBytes == 32768
    assert path.read_bytes() == b"x" * 64
    assert not log.thread.is_alive()


def testIncompleteExperimentStopsWithoutReplay(monkeypatch, tmp_path):
    class FakeServer:
        def __init__(self, *args):
            self.process = type("Process", (), {"pid": 1})()
            self.port = 1
            self.cleanup = {}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.cleanup["stopped"] = True

    class FakeSampler:
        samples = []

        def __init__(self, *args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    attempts = []

    def ambiguousSpeech(*args, **kwargs):
        attempts.append(1)
        return {"disposition": "unknown"}

    monkeypatch.setattr(runner, "IsolatedServer", FakeServer)
    monkeypatch.setattr(runner, "MachineSampler", FakeSampler)
    monkeypatch.setattr(runner, "requestJson", lambda *args, **kwargs: {})
    monkeypatch.setattr(runner, "runSpeech", ambiguousSpeech)
    result = runner.performExperiment({"speechBody": {}, "repetitions": 3}, "streaming", tmp_path)
    assert result["disposition"] == "unknown"
    assert len(attempts) == 1
    assert result["cleanup"]["stopped"]


@pytest.mark.parametrize("truncate", [False, True])
def testOfflineWavResidencyProbe(truncate):
    class WavHandler(SyntheticHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert body["response_format"] == "wav"
            assert "stream_format" not in body
            data = io.BytesIO()
            with wave.open(data, "wb") as audio:
                audio.setnchannels(1)
                audio.setsampwidth(2)
                audio.setframerate(24000)
                audio.writeframes(b"\0" * 480)
            payload = data.getvalue()
            self.send_response(200)
            self.send_header("Content-Type", "audio/wav")
            self.end_headers()
            self.wfile.write(payload[:-2] if truncate else payload)

    with serve(WavHandler) as port:
        result = runner.runOfflineSpeech(port, {"stream_format": "sse", "response_format": "pcm"}, 2)
    assert result["disposition"] == ("unknown" if truncate else "completed")
    if not truncate:
        assert result["audioDurationSeconds"] == 0.01
        assert result["sampleRate"] == 24000 and result["channels"] == 1
    assert result["nativeRequestQuiescence"] == "unknown"
