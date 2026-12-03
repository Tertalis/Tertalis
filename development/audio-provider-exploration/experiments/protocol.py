"""Bounded experimental SSE interpretation; no provider guarantees implied."""

import base64
import binascii
import json
import math


class ProtocolError(ValueError):
    pass


class SseParser:
    def __init__(self, maxFrameBytes=2 * 1024 * 1024):
        self.maxFrameBytes = maxFrameBytes
        self.pending = bytearray()
        self.frameBytes = 0
        self.dataLines = []
        self.event = None

    def feed(self, chunk, final=False):
        self.pending.extend(chunk)
        frames = []
        while True:
            # SSE permits CR, LF and CRLF, including across reads.
            ends = [i for i in (self.pending.find(b"\r"), self.pending.find(b"\n")) if i >= 0]
            if not ends:
                break
            end = min(ends)
            if self.pending[end] == 13 and end == len(self.pending) - 1 and not final:
                break
            width = 2 if self.pending[end : end + 2] == b"\r\n" else 1
            line = bytes(self.pending[:end])
            del self.pending[: end + width]
            self.frameBytes += end + width
            if self.frameBytes > self.maxFrameBytes:
                raise ProtocolError("frame bound")
            if not line:
                if self.dataLines:
                    frames.append((self.event, b"\n".join(self.dataLines).decode("utf-8")))
                self.dataLines = []
                self.event = None
                self.frameBytes = 0
            elif not line.startswith(b":"):
                field, _, value = line.partition(b":")
                value = value.removeprefix(b" ")
                if field == b"data":
                    self.dataLines.append(value)
                elif field == b"event":
                    self.event = value.decode("utf-8")
        if self.frameBytes + len(self.pending) > self.maxFrameBytes:
            raise ProtocolError("frame bound")
        return frames

    def hasPartialFrame(self):
        return bool(self.pending or self.dataLines or self.event)


class StreamLedger:
    def __init__(self, maxEvents=4096, channels=None):
        if channels is not None and (type(channels) is not int or channels <= 0):
            raise ValueError("channels must be a positive integer or unknown")
        self.channels = channels
        self.events = []
        self.maxEvents = maxEvents
        self.audioBytes = 0
        self.deltaCount = 0
        self.audioDone = False
        self.done = False
        self.error = False
        self.lastTime = 0

    def observeFrame(self, event, data, elapsedNs):
        if elapsedNs < self.lastTime:
            raise ProtocolError("non-monotonic clock")
        if len(self.events) >= self.maxEvents:
            raise ProtocolError("event bound")
        if self.done:
            raise ProtocolError("frame after terminal marker")
        self.lastTime = elapsedNs
        row = {"elapsedNs": elapsedNs, "wireEvent": event, "dataBytes": len(data.encode("utf-8"))}
        if data == "[DONE]":
            self.done = True
            row["type"] = "[DONE]"
        else:
            obj = json.loads(data)
            if not isinstance(obj, dict):
                raise ProtocolError("non-object event")
            kind = obj.get("type", event)
            # Type/key names are protocol diagnostics; publication is separately reviewed.
            row.update(type=kind, keys=sorted(obj))
            if kind == "speech.audio.delta":
                if self.audioDone:
                    raise ProtocolError("audio after audio.done")
                encoded = obj.get("delta", obj.get("audio"))
                if not isinstance(encoded, str):
                    raise ProtocolError("missing audio string")
                try:
                    decoded = base64.b64decode(encoded, validate=True)
                except (ValueError, binascii.Error) as exc:
                    raise ProtocolError("invalid base64") from exc
                if len(decoded) % 2:
                    raise ProtocolError("unaligned PCM16")
                if self.channels and len(decoded) % (2 * self.channels):
                    raise ProtocolError("unaligned PCM16 frame")
                row["pcmBytes"] = len(decoded)
                self.audioBytes += len(decoded)
                self.deltaCount += 1
            elif kind == "speech.audio.done":
                if self.audioDone:
                    raise ProtocolError("duplicate audio.done")
                self.audioDone = True
                # Numeric native metrics are useful; never retain strings/audio here.
                row["nativeNumbers"] = {k: v for k, v in obj.items() if type(v) in (int, float)}
                timing = obj.get("timing")
                if isinstance(timing, dict):
                    # Preserve numeric timing/null availability only; omit strings and nested payloads.
                    row["nativeTiming"] = {
                        k: v for k, v in timing.items() if v is None or (type(v) in (int, float) and math.isfinite(v))
                    }
            elif kind in ("error", "speech.audio.error") or "error" in obj:
                self.error = True
        self.events.append(row)

    def disposition(self, eof, partial, cancelled=False):
        if cancelled:
            return "unknown"
        if self.error:
            return "failed"
        if eof and not partial and self.audioDone and self.done and self.deltaCount:
            return "completed"
        return "unknown"

    def summary(self, sampleRate=None, channels=None):
        deltas = [row for row in self.events if "pcmBytes" in row]
        result = {
            "events": self.events,
            "audioBytes": self.audioBytes,
            "deltaCount": self.deltaCount,
            "audioDone": self.audioDone,
            "doneMarker": self.done,
            "errorFrame": self.error,
            "pcmFrameValidation": "full-frame" if self.channels else "sample-only; channels unknown",
            "firstDeltaNs": deltas[0]["elapsedNs"] if deltas else None,
            "deltaGapsNs": [b["elapsedNs"] - a["elapsedNs"] for a, b in zip(deltas, deltas[1:])],
        }
        if sampleRate and channels:
            result["audioDurationSeconds"] = self.audioBytes / (2 * sampleRate * channels)
        return result
