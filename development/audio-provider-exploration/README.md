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
