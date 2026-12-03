# Audio provider exploration

Research workspace, not a platform Pack or accepted provider contract.

Canonical coordination: Tertalis/Tertalis integration, workstream
`audio-provider-exploration`. Read the canonical index, protocol, state,
handoff and inbox before proceeding; inherited coordination files on this
branch are not live authority.

Base: 725a4dccc6bea24c2ee517c3ae3d89c9f1903a60

Design input: `design/working/provider-and-audio-execution-architecture-review-01.txt`
on integration.

- experiments/: standalone characterization tools
- tests/: deterministic tests for the experiment harness
- results/: sanitized, bounded reports and observations by named experiment/run
- artifacts/: only necessary, explicitly reviewed reproducibility material

Use local untracked configuration and storage for binary/model/reference paths,
private audio/transcripts, credentials, raw large captures and machine-specific
logs. Do not commit generated audio or personal source recordings by default.
No changes to backend, first-party Packs or shared tests are authorized by
this workspace alone. Characterization findings are not provider guarantees.

## Current status

Latest execution-control research:
`results/execution-control-0.9.7-b913f2e4-2026-12-03/report.txt`.
Seven assigned scenarios exercised; local closure, ordinary contention and
selective unload observed. Native per-request quiescence and producer
backpressure remain qualified/unknown; coordinator review pending.

Earlier characterization: `results/0.9.7-b913f2e4-2026-12-03/report.txt`. Audio.cpp 0.9.7
supports the tested Qwen3 SSE path; short cold/warm streams, streaming and offline
residency cycles, and three real disconnect/followup trials were exercised.
Local delivery/socket closure was established; native request quiescence remains
unknown. The earlier `results/installed-build-2026-12-03/` is preserved unchanged
and records the old binary's streaming restriction. No production provider
capability or independent acceptance is claimed.

## Local configuration and execution

Use the repository Python 3.15 primary environment, with existing psutil for
listener ownership and optional RAM samples. No package installation is needed
in the verified checkout. Optional existing `nvidia-smi` supplies device-wide GPU
samples. Missing GPU/RAM signals are unavailable, never zero or residency proof.
No sound playback occurs; PCM bytes are validated/counts retained and discarded.

1. Copy `artifacts/config.example.json` to `local/config.json` (ignored).
2. Obtain user-approved binary/model/voice inputs. Inspect that installation's
   help/config before substituting the illustrative command placeholders; these
   are deliberately NOT claims about its CLI flags or API options.
3. Use a private, isolated model config with lazy loading and streaming enabled,
   loopback binding, no automatic browser launch, and only the assigned model.
   Preserve the user's original files. The command must contain `127.0.0.1` and
   `{port}`; the runner substitutes an unused ephemeral port and verifies the
   listener PID/address with psutil. If the installed CLI needs bind/port in a
   config file rather than argv, adapt this experimental launcher after inspecting
   that contract. Never point it at an existing service.
4. Configure native voice-reference fields locally in `speechBody` and
   `longSpeechBody` using the installed schema. Keep explicit native settings
   identical, including seed when actually supported. Set `sampleRate` and
   `channels` only after identifying reliable installed server/model metadata;
   record that source in `formatEvidence`. PCM16 alignment alone proves neither.
5. Run discovery first; inspect private responses and the embedded OpenAPI
   document. Configure optional GET queries only for discovered model-list
   parameters. Configure `unloadRequest` only from that contract, e.g. a path
   `/v1/models/unload` or `/v1/tasks/unload_models` with its exact required body.
   UI-management admission may differ; report rejection without modifying upstream.
   For a build that rejects streaming, `residencyTransport: "wav"` selects a
   bounded offline WAV probe for residency only, removes `stream_format`, and
   requests `response_format: "wav"`. It checks actual WAV frame length and
   extracts format metadata before discarding bytes. This does not satisfy the
   successful SSE experiment. `managementProbes` optionally accepts a list of
   `{ "path": ..., "body": ... }` for those two unload endpoints during
   discovery; probes only target the dedicated server's own model.
6. Invoke experiments separately from repository root:

```powershell
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/characterize.py discovery --config development/audio-provider-exploration/local/config.json
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/characterize.py streaming --config development/audio-provider-exploration/local/config.json
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/characterize.py residency --config development/audio-provider-exploration/local/config.json
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/characterize.py cancellation --config development/audio-provider-exploration/local/config.json
```

Each invocation owns a new server and unique ignored run directory. Discovery
does not synthesize. Streaming uses one first and two repeated requests by
default (one cold opportunity, not three cold repetitions). Residency performs
three first/repeat/unload cycles plus final request-driven reload. Cancellation
first runs an uncancelled long-input baseline, then three disconnect/followup
trials after three deltas. Increase text only if that boundary cannot establish
ongoing generation; no pre-header, concurrency or multi-model experiments.
After any ambiguous regular response the procedure stops. A cancellation trial's
short followup is an explicitly planned separate probe, never replay of the
aborted input. A failed/ambiguous followup stops further trials.

## Measurements, bounds and limits

`metadata.json`, `observations.private.json` and bounded `server.log` remain
PRIVATE under ignored `local/<runId>/`. They can contain private paths/config
or raw API responses. The tool does not write tracked results automatically.
Metadata records exact source commit, harness file hashes, binary/config hashes,
Python/platform/CPU, a bounded `--version` probe and wall/monotonic relationship.
Run only committed source for final observations; file hashes identify any
development-time differences. `--version` is a separate exact-process probe.

HTTP has independent watchdog interruption plus socket timeout and no retry.
Startup/request default deadlines are 180s; management 30s and followup 60s.
Configuration enforces positive upper limits. JSON response cap is 4 MiB,
SSE frame cap 2 MiB, event cap 4096 and total speech wire cap 128 MiB.
Oversized/error/truncated responses have explicit failed/unknown dispositions.
Log drain retains at most 8 MiB while continuing to drain; observer cap 7200
samples at nominal 0.5s, plus measurement overhead. Cleanup stops only the exact
owned server process with bounded waits; no process-name or existing-service stop.
This launcher assumes the native server does not delegate service ownership to
children. Inspect installed launch behavior before real execution.

Speech event times are nanoseconds relative to that request's start, and
`startedNs` is the absolute host monotonic anchor. JSON calls and machine samples
use absolute monotonic nanoseconds. All clocks share `perf_counter_ns`; GPU
sampling has its own start/end window and is device-wide. Per-delta receipt
times represent client read batches; multiple events in one read can share a
timestamp. RTF includes client connect/send/header/read/close time, including
lazy loading, and is reported only for established format and completed streams.
Native numeric terminal metrics are separate. No audio is retained by the
stream ledger. Bounded HTTP/SSE error bodies are kept only in PRIVATE diagnostics
for investigation and must be reviewed before publication. Unknown event
names/keys still require publication review.

The updated ledger retains finite numeric/null fields under
`speech.audio.done.timing` separately from top-level numbers. Known channel
counts require complete PCM16 frames, not just 2-byte sample alignment.
Cancellation records any complete terminal frame already received in the same
read batch; a buffered terminal cannot count as a mid-stream boundary. The reader
closes the HTTP response after raw socket shutdown to release its socket-file
reference, and records response close, socket descriptor closure and reader
return separately. These are local facts, not native termination acknowledgments.

For the measured 0.9.7 profile, format evidence comes from a WAV response of the
same streaming-configured model (24kHz, mono, PCM16), corroborated by the GGUF's
embedded speech-tokenizer output rate. SSE events/headers themselves provide no
format metadata. See the latest report for that evidence, exact scope and limits.

`speech.audio.done` plus `[DONE]`, nonempty aligned deltas and complete EOF are
the experimental completion criterion, not a normative provider test. Transport
closure and synchronous reader return are recorded separately. Native request
quiescence remains **unknown**, including after a successful followup or unloaded
model, unless a separately inspected native acknowledgement establishes it.
Procedure `completed` means the planned observations were collected; examine
each request and cancellation's individual disposition. Registration/listing,
actual residency, observed memory allocation and execution are distinct facts.

## Harness verification

```powershell
.\python-embedded\python.exe -X frozen_modules=off -m pytest development/audio-provider-exploration/tests -q
.\python-embedded\Scripts\ruff.exe check development/audio-provider-exploration
.\python-embedded\Scripts\ruff.exe format --check --target-version py314 development/audio-provider-exploration
.\python-embedded\Scripts\ty.exe check --output-format concise development/audio-provider-exploration/experiments
```

Formatting selects Python 3.14 syntax to preserve the assignment's fallback
compatibility. Primary execution is tested; no fallback runtime execution is
claimed. Tests use synthetic fixtures and a Python loopback HTTP server, never
audio.cpp, CUDA or a model. These are harness tests, not platform architectural
tests or upstream/provider guarantees.

## Deliberate evidence publication

Select concise `results/<namedRun>/report.txt` and `observations.json` only after
manual review. Include actual counts, source hashes/refs, exact sanitized command
and settings, reliable format evidence, outcomes/limitations, and relevant digests.
Retain relevant installed OpenAPI contract/schema with sensitive defaults/paths
removed and label any substituted synthetic fixtures. Do not copy raw output.
Omit reference recordings/transcripts, generated audio, credentials, personal
absolute paths and unredacted logs. Evidence retention follows canonical protocol
section 13; no automatic commit of generated observations is authorized.

## Execution Control and Synchronization

`experiments/executionControl.py` reuses the established ordinary single-model
streaming configuration and approved private inputs. It adds independently owned
HTTP readers, observable first-audio/send/header/finish barriers, bounded joins,
raw pre-header byte peeks and delayed consumption. No parallel runtime or model
management privilege is enabled. Exact ordinary server policies are set with
`--busy-timeout-ms`, not an assumed per-request speech option.

From repository root, use the same embedded Python and a private copy of the
latest configuration with `controlRequestSeconds: 30`, `repetitions: 3`, and
`preHeaderDelaySeconds: 0.0005`. Then run separately:

```powershell
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py disconnect-unload --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py overlap --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py busy-timeout --busy-timeout-ms 50 --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py busy-timeout --busy-timeout-ms 8000 --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py active-unload --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py pre-header --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py waiting-disconnect --config <PRIVATE_CONFIG>
.\python-embedded\python.exe -X frozen_modules=off development/audio-provider-exploration/experiments/executionControl.py slow-consumer --config <PRIVATE_CONFIG>
```

Each invocation creates one isolated server, warmup, isolated long/short
baselines, and three planned trials. Slow-consumer trials each include normal,
40 ms delayed reads and a 1.5 s pause after three deltas. Only idle selective
unload comparison adds an extra reload. A failed/unknown baseline stops the
procedure; no HTTP attempt is automatically replayed. Each operation has a new
client-only identity. Abandoned-request followups are separate planned probes.

New operation records use absolute host monotonic nanoseconds for send, header,
abort, reader and management boundaries. SSE event `elapsedNs` remains relative
to that operation's `startedNs` and denotes a network-reader batch timestamp.
Multiple events may already be in one read batch before a pause; their timestamp
is that earlier receipt, not a later processing callback or native emission time.
Pause start/end and read controls are separate fields. A native timing field has
its own provider-defined start boundary; no precise native request ID is exposed.

The new experimental transport uses a nonblocking socket and stop-aware 20 ms
poll slices under one 30 s operation deadline. Its HTTP raw-reader technique was
adapted from inspection of the existing llama.cpp private transport; it imports
no driver code and transfers no llama.cpp native guarantees. Windows shutdown
alone did not reliably wake synthetic header waits, so the reader owns HTTP
buffers and final descriptor disposal while the controller only signals stop
and raw shutdown. Pre-header probes have no HTTP consumer and use a final
nonblocking `MSG_PEEK`; bytes between that peek and shutdown remain a race.
Already-observed response bytes make the pre-header boundary missed. No observed
bytes does not establish that the server never executed the request.

Management client waits are bounded to 15 s, status queries to 5 s; an ordinary
native unload can still wait indefinitely internally. Read joins use a shared
35 s bound, stop outstanding owned sockets, then allow up to 3 s per reader for
finalization. Server stop afterward resolves owned-process cleanup, without
turning an earlier ambiguous operation into a request-specific acknowledgement.
Raw output is still ignored under unique `local/<runId>/`; nothing is published
automatically. These experiments establish observations and unknowns, not an
API guarantee, a native queue state, fairness or resource-safe reuse authority.
