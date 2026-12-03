"""Synthetic concurrency/ownership tests, never native audio.cpp guarantees."""

import json
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from .test_protocol import loadModule
from .test_transport import serve


control = loadModule("executionControl")


def makeHandler():
    import http.server

    class Handler(http.server.BaseHTTPRequestHandler):
        released = threading.Event()
        bodyReceived = threading.Event()
        headersSent = threading.Event()
        calls = 0

        def log_message(self, *args):
            pass

        def do_POST(self):
            type(self).calls += 1
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            role = body.get("role", "normal")
            type(self).bodyReceived.set()
            if role == "hold-headers":
                type(self).released.wait(2)
            try:
                if role == "http-error":
                    self.send_response(503)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(b'{"error":{"message":"synthetic busy"}}')
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.flush()
                type(self).headersSent.set()
                if role == "sse-error":
                    self.wfile.write(b'data: {"type":"error","error":{"message":"synthetic busy"}}\n\n')
                    return
                for i in range(6):
                    self.wfile.write(b'data: {"type":"speech.audio.delta","audio":"AAAAAA=="}\n\n')
                    self.wfile.flush()
                    if role == "hold-after-first" and i == 0:
                        type(self).released.wait(2)
                self.wfile.write(b'data: {"type":"speech.audio.done","timing":{"ttft_ms":1.0}}\n\ndata: [DONE]\n\n')
                self.wfile.flush()
            except OSError, ValueError:
                pass

    return Handler


def testConcurrentReadersAndObservedBarrier():
    handler = makeHandler()
    with serve(handler) as port:
        a = control.SpeechOperation(port, {"role": "hold-after-first"}, label="A", timeout=2).start()
        try:
            assert control.waitForDelta(a, 1)
            trigger = control.nowNs()
            b = control.SpeechOperation(port, {}, label="B", timeout=2).start()
            assert b.join(1)
            assert not a.finished.is_set()
            handler.released.set()
            assert control.finishOperations([a, b], 1)
            assert a.row["firstDeltaObservedNs"] <= trigger <= b.row["sendStartNs"]
            assert a.row["clientOperationId"] != b.row["clientOperationId"]
            assert all(op.row["disposition"] == "completed" and op.row["socketClosed"] for op in (a, b))
        finally:
            handler.released.set()
            a.requestStop("test cleanup")
            control.finishOperations([a], 1)


def testIndependentDeadlineStopsReaderAndClosesDescriptor():
    handler = makeHandler()
    with serve(handler) as port:
        operation = control.SpeechOperation(port, {"role": "hold-after-first"}, label="timeout", timeout=0.1).start()
        try:
            assert operation.join(0.7)
            assert operation.row["deadlineExpired"] or operation.row.get("socketTimeout")
            assert operation.row["disposition"] == "unknown"
            assert operation.row["socketClosed"]
        finally:
            handler.released.set()


def testPreHeaderDisconnectUsesActualPeek():
    handler = makeHandler()
    with serve(handler) as port:
        try:
            row = control.preHeaderDisconnect(port, {"role": "hold-headers"}, 0.01)
            assert handler.bodyReceived.wait(1)
            assert row["peekBytes"] == 0 and not row["httpPrefixObserved"]
            assert row["socketClosed"]
            assert row["sendEndNs"] <= row["lastPeekNs"] <= row["localAbortNs"] <= row["returnedNs"]
            assert row["disposition"] == "unknown"
        finally:
            handler.released.set()


def testPreHeaderAlreadyReceivedIsMissedBoundary(monkeypatch):
    handler = makeHandler()
    realSelect = control.select.select

    def waitForServerHeaders(read, write, error, timeout):
        assert handler.headersSent.wait(1)
        return realSelect(read, write, error, 0.1)

    monkeypatch.setattr(control, "select", SimpleNamespace(select=waitForServerHeaders))
    with serve(handler) as port:
        row = control.preHeaderDisconnect(port, {}, 0)
    assert row["peekBytes"] > 0 and row["httpPrefixObserved"]
    assert row["boundary"].startswith("missed")


def testAbandonedReaderWhileAnotherRemainsActive():
    handler = makeHandler()
    with serve(handler) as port:
        a = control.SpeechOperation(port, {"role": "hold-after-first"}, label="A", timeout=2).start()
        b = None
        try:
            assert control.waitForDelta(a, 1)
            b = control.SpeechOperation(port, {"role": "hold-headers"}, label="B", timeout=2).start()
            assert b.fullySent.wait(1)
            b.requestStop("abandon before audio")
            assert b.join(0.7)
            assert b.row["deltaCount"] == 0 and b.row["socketClosed"]
            assert not a.finished.is_set()
        finally:
            handler.released.set()
            control.finishOperations([op for op in (a, b) if op], 1)


@pytest.mark.parametrize("controls", [{"readDelay": 0.01}, {"pauseAfter": 2, "pauseSeconds": 0.05}])
def testBoundedDelayedConsumptionCompletesWithoutPayloadRetention(controls):
    handler = makeHandler()
    with serve(handler) as port:
        op = control.SpeechOperation(port, {}, label="slow", timeout=2, **controls).start()
        assert op.join(1)
    assert op.row["disposition"] == "completed"
    assert op.row["deltaCount"] == 6 and op.row["audioBytes"] == 24
    assert "AAAAAA==" not in json.dumps(op.row)
    assert op.row["socketClosed"]
    if "pauseAfter" in controls:
        assert op.row["pauseEndNs"] - op.row["pauseStartNs"] >= 45_000_000


@pytest.mark.parametrize("role", ["http-error", "sse-error"])
def testHttpAndStreamRejectionsDoNotReplay(role):
    handler = makeHandler()
    with serve(handler) as port:
        op = control.SpeechOperation(port, {"role": role}, label="error", timeout=2).start()
        assert op.join(1)
    assert op.row["disposition"] == "failed"
    assert op.row["socketClosed"] and handler.calls == 1


def testBoundedJoinStopsOutstandingOwnedOperation():
    handler = makeHandler()
    with serve(handler) as port:
        op = control.SpeechOperation(port, {"role": "hold-after-first"}, label="blocked", timeout=2).start()
        try:
            assert control.waitForDelta(op, 1)
            assert control.finishOperations([op], timeout=0.01)
            assert op.row["localAbortReason"] == "bounded controller join deadline"
            assert op.row["socketClosed"]
        finally:
            handler.released.set()


def testPauseCanBeInterruptedWithoutFurtherDelivery():
    handler = makeHandler()
    with serve(handler) as port:
        op = control.SpeechOperation(port, {}, label="pause", pauseAfter=2, pauseSeconds=2, timeout=3).start()
        deadline = time.monotonic() + 1
        while "pauseStartNs" not in op.snapshot() and time.monotonic() < deadline:
            time.sleep(0.001)
        assert "pauseStartNs" in op.snapshot()
        op.requestStop("stop while paused")
        assert op.join(0.5)
    assert op.row["deltaCount"] == 2 and op.row["disposition"] == "unknown"
    assert op.row["socketClosed"]


def testCompletedAudioIsNotAnActiveBarrier():
    fake = type("Finished", (), {"firstDelta": threading.Event(), "finished": threading.Event()})()
    fake.firstDelta.set()
    fake.finished.set()
    assert not control.waitForDelta(fake, 0.1)


def testIsolatedEntryPoint():
    result = subprocess.run(
        [sys.executable, "-I", str(Path(control.__file__)), "--help"], capture_output=True, timeout=5
    )
    assert result.returncode == 0
    assert b"pre-header" in result.stdout and b"busy-timeout" in result.stdout
