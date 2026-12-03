"""Synthetic harness tests, not assertions about audio.cpp behavior."""

import importlib.util
import json
from pathlib import Path
import sys

import pytest


def loadModule(name):
    path = Path(__file__).parents[1] / "experiments" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


protocol = loadModule("protocol")


@pytest.mark.parametrize("separator", [b"\n", b"\r", b"\r\n"])
def testFragmentedFrames(separator):
    parser = protocol.SseParser()
    wire = separator.join([b": hello", b"event: speech.audio.delta", b"data: one", b"data: two", b"", b""])
    frames = []
    for byte in wire:
        frames.extend(parser.feed(bytes([byte])))
    frames.extend(parser.feed(b"", final=True))
    assert frames == [("speech.audio.delta", "one\ntwo")]


def observe(ledger, kind, elapsed=1, **fields):
    ledger.observeFrame(None, json.dumps({"type": kind, **fields}), elapsed)


@pytest.mark.parametrize("encoded", ["%%%", "YQ==", None])
def testInvalidAudio(encoded):
    with pytest.raises(protocol.ProtocolError):
        observe(protocol.StreamLedger(), "speech.audio.delta", delta=encoded)


def testCompleteAndSanitized():
    ledger = protocol.StreamLedger()
    observe(ledger, "speech.audio.delta", delta="AAAAAA==", reference="private-reference")
    observe(ledger, "speech.audio.done", 2, seconds=0.1, transcript="private-transcript")
    ledger.observeFrame(None, "[DONE]", 3)
    assert ledger.disposition(True, False) == "completed"
    summary = ledger.summary(24000, 1)
    assert summary["audioDurationSeconds"] == 4 / 48000
    serialized = json.dumps(summary)
    assert "private-reference" not in serialized and "private-transcript" not in serialized
    assert "AAAAAA==" not in serialized
    with pytest.raises(protocol.ProtocolError):
        ledger.observeFrame(None, "[DONE]", 4)


def testTruncationErrorAndCancellation():
    parser = protocol.SseParser()
    parser.feed(b"data: unfinished")
    assert parser.hasPartialFrame()
    ledger = protocol.StreamLedger()
    assert ledger.disposition(True, True) == "unknown"
    observe(ledger, "error", error={"message": "private"})
    assert ledger.disposition(True, False) == "failed"
    assert ledger.disposition(False, False, cancelled=True) == "unknown"
    assert "private" not in json.dumps(ledger.summary())


def testBoundsAndClock():
    with pytest.raises(protocol.ProtocolError):
        protocol.SseParser(8).feed(b"data: toolong")
    ledger = protocol.StreamLedger(maxEvents=1)
    observe(ledger, "metadata", 2)
    with pytest.raises(protocol.ProtocolError):
        observe(ledger, "metadata", 1)
    with pytest.raises(protocol.ProtocolError):
        observe(ledger, "metadata", 3)


def testPartialFrameAndPostAudioTerminal():
    parser = protocol.SseParser()
    assert parser.feed(b"data: [DONE]\n") == []
    assert parser.hasPartialFrame()
    assert parser.feed(b"\n") == [(None, "[DONE]")]
    ledger = protocol.StreamLedger()
    observe(ledger, "speech.audio.done")
    with pytest.raises(protocol.ProtocolError):
        observe(ledger, "speech.audio.delta", 2, delta="AAAAAA==")


def testNestedNativeTimingAndPrivateOmission():
    ledger = protocol.StreamLedger()
    observe(
        ledger,
        "speech.audio.done",
        timing={
            "ttft_ms": 12.5,
            "wall_ms": 50,
            "unavailable": None,
            "message": "private reference",
            "nested": {"audio": "AAAA"},
            "flag": True,
            "invalid": float("nan"),
        },
    )
    assert ledger.events[0]["nativeTiming"] == {"ttft_ms": 12.5, "wall_ms": 50, "unavailable": None}
    assert "private reference" not in json.dumps(ledger.summary())
    assert "AAAA" not in json.dumps(ledger.summary())


def testKnownChannelFrameAlignment():
    ledger = protocol.StreamLedger(channels=2)
    with pytest.raises(protocol.ProtocolError, match="frame"):
        observe(ledger, "speech.audio.delta", delta="AAA=")  # One sample, half a stereo frame.
    ledger = protocol.StreamLedger(channels=2)
    observe(ledger, "speech.audio.delta", audio="AAAAAA==")
    assert ledger.summary()["pcmFrameValidation"] == "full-frame"
    assert protocol.StreamLedger().summary()["pcmFrameValidation"].startswith("sample-only")
