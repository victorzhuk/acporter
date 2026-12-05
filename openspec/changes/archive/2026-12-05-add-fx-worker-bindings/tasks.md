# Tasks

Use existing-service-strict verification for the worker launch and public session contracts.
A red case must reach its intended assertion. A green run requires exit zero and evidence that each named scenario executed.
An empty filter, skipped case, unavailable manager or missing release record leaves that case open.
Limit recovery to two repair attempts per failing case.

Use these bounded runners from the repository root. Supply the actual test names when filtering.
The custom supervisor target runs serially and skips every manager case unless passed `--ignored`.
The manager wrapper replaces HOME. Pass absolute toolchain paths as the release wrapper does.

```sh
timeout 300s cargo test --locked -j 2 -p session --test registry --test acp --test launch -- --test-threads=2
timeout 300s cargo test --locked -j 2 -p acporter --test cli --test gate -- --test-threads=2
timeout 900s crates/acporter/tests/support/manager.sh env \
  CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
  cargo test --locked -j 2 -p session --test supervisor -- --ignored --test-threads=1
timeout 900s crates/acporter/tests/support/manager.sh env \
  CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
  cargo test --locked -j 2 -p acporter --test daemon --test access --test bridge -- --ignored --test-threads=1
```

## 1. Registry binding keys (A1)

- [x] 1.1 Extend registry fixtures for paths at 4096/4097 Unicode scalars, env counts at 8/9, names at 64/65 ASCII bytes and literal string values at 256/257 scalars. Exercise relative paths, control characters, empty values, wrong TOML types and malformed names. Cover every reserved name, a packaged source override, an unset source allow-list variable and a name used only by another source. Check bounded diagnostics and legacy tables. Use parser cases for exhaustive boundaries that cannot all be exercised through a running daemon.
- [x] 1.2 Implement shape validation and conflict checks against the merged registry in `registry.rs`. Preserve absent versus explicit empty env for catalog rows. Run the registry cases from 1.1.

## 2. Launch env (A2)

- [x] 2.1 Exercise literal delivery through the real gate. Run two bindings of one source concurrently with different values and one raw-source control. Check child observations, manager environment, argument redaction and private state paths. In `tests/gate.rs` check a truncated, invalid or oversized release payload, EOF before release and queued ACP bytes after release. These framing failures need a direct pipe fixture.
- [x] 2.2 Implement worker-only binding env in `launch.rs`, `supervisor.rs` and `gate.rs`. Preserve the existing raw launch and release forms. Bound payload length and release time, including cancellation. Run the gate, launch and manager cases from 2.1.

## 3. Body resolution and ACP session creation (A3–A4)

- [x] 3.1 Extend `bin/acp_peer.rs` and the scripted peer fixtures with optional v1 capabilities, per-session transcripts, synthetic rejection text, usage updates and a silent turn. Preserve default peer output. Register the new manager cases in the supervisor target's scenario table.
- [x] 3.2 Exercise the negotiated version and capability path in ACP tests. Cover v1 with `{}` or optional mode metadata, wrong path, null, non-object, missing or malformed version, version 2 and a numeric RPC rejection. Check request counts and exact `session/new` parameters with and without a body. Assert public fault codes at the supervisor boundary.
- [x] 3.3 Use one protocol version constant and the negotiated worker's own capability result in `acp.rs`. Deliver one append text block before ordered route selection. Preserve the raw-role API, the shared absolute deadline and existing bundle errors.
- [x] 3.4 On a disposable manager, cover unpinned fall-through, bad pins and fleet/read-only precedence. Prove excluded or unresolved candidates cause no body read or skip log. Exercise missing, unreadable, FIFO, directory, untrusted file/parent, empty and invalid UTF-8 bodies. Check one byte, 65,536 and 65,537 UTF-8 bytes, whitespace preservation, symlink resolution, replacement and file growth. Use a focused descriptor test for deterministic check/read races. Verify all eight skip clauses with long and path-shaped source names. Confirm an idle send uses the original body and a new spawn checks the replacement.
- [x] 3.5 Implement candidate selection and body delivery. Record one full successful transcript through the real worker gate. Exercise two workers of one source with different capabilities, worker rejection that echoes a synthetic sentinel, failed route confirmation, timeout and cancellation. Check fault codes, cleanup, no prompt or retry on refusal, and absence of submitted text or env values in errors and logs.

## 4. Turn telemetry (A5)

- [x] 4.1 Exercise cold/warm timing, message/thought/tool activity, silent turns and a worker `cancelled` response. Test valid, missing, null, malformed and foreign-session usage, pre-prompt and late notifications, 64/65-byte currency, non-monetary units, zero values and a fresh session. With fixed CPU inputs test missing samples, equal readings, decreases and the warm delta. Synthetic inputs isolate counter failures that real cgroups cannot reproduce reliably.
- [x] 4.2 Implement session-scoped usage and per-turn timing in `acp.rs` and `supervisor.rs`. Exercise overlapping status and sends, two concurrent handles, recoverable RPC failure, overflow and abort. Verify atomic replacement before idle, no retained snapshot on a new handle, and preservation of the prior snapshot on a fault. Keep existing progress and `FirstAnswer` behavior.
- [x] 4.3 Carry the same object through `daemon.rs` and `ipc.rs`. Exercise cold spawn, warm send, handled status, one-row list and close over IPC, CLI JSON, terminal and both MCP result forms. Extend `acp_status_keeps_newer_and_legacy_shapes` in the ignored bridge suite. Check legacy omission, unchanged progress frames and absence from telemetry snapshots, history, journal, analyst, board and export output.

## 5. Catalog and docs (A6)

- [x] 5.1 Exercise unscoped, explicit default and restricted fleet catalogs through the daemon and CLI. Include body only, env only, explicit empty env, both and neither. Assert the configured path, sorted key names, excluded bindings and absence of env values. Test the serialized success envelope at 1 MiB and one byte over with escaped and multibyte content. Use a missing body to show discovery is config-only. Check MCP discovery for leaks and rejected MCP overrides and ineffectual extra IPC fields.
- [x] 5.2 Implement the shared projection in `daemon.rs`. Run the daemon, access and bridge cases on the disposable manager. Retain the existing CLI terminal projection. Run the local frame-budget tests and CLI fixtures.
- [x] 5.3 Document binding shape, limits, reserved names, trust checks, read-only qualification and refusal codes in `docs/agents.md`. Document the wire fields, units, timing boundaries, v1 cost retention and status semantics in `docs/native-telemetry.md`.

## 6. Release and archive (A7)

- [x] 6.1 Extend `crates/acporter/tests/release.rs` and `release/accept.sh` with candidate-binary records for turn telemetry and catalog rows. Require a successful scenario, its test start marker and its result record. Use synthetic values and retain no raw launch data in the published evidence.
- [x] 6.2 Run `timeout 900s make test JOBS=2` and `timeout 900s make build JOBS=2`. Run the required ignored manager scenarios separately. Record the candidate revision and focused results. Exercise release assertions against the candidate. For a tagged release, verify the release records with the repository's tagged acceptance procedure.
- [x] 6.3 Before live upgrade, verify private restorable copies of affected runtime configuration, service unit and binary. Record original state and rollback checks. Check active workers before restart. Verify the upgraded daemon against the existing inventory before installing new keys. Validate a compatible registry before any downgrade. Stop if a concurrent edit makes restoration unsafe.
- [x] 6.4 Run a bounded authenticated body-bearing fx turn with a disposable compatible registry or the consumer's staged fixture. Record daemon, CLI and fx versions, negotiated version, advertised marker, confirmed route, stop reason, one actual usage update and matching telemetry. Record only selected non-secret fields. If usage is absent, verify `none` and leave the live usage observation open. Missing capability, unverified cleanup or an unavailable authenticated worker blocks acceptance. Close the handle and verify cleanup.
- [x] 6.5 After all required evidence passes, validate strictly and rehearse the three archives in a temporary copy. Check every predecessor requirement and scenario by name, including fleet pins, qualified discovery and CLI behavior. Archive `add-agent-catalog`, `add-controller-fleets`, then `add-fx-worker-bindings`. Validate the resulting main specs.
