# Proposal

## Why

Live host inspection and code audit surfaced concrete correctness, attribution, policy, and idle-resource gaps:
- `Shared::reload()` leaves `Collector` frozen at boot config, so `[sources.fx]` added via reload is missing from `telemetry --all` and live journal `seq:157` (`wf-coder`) recorded `"source":null`; newly added catalog labels also get nulled out in `Fact::Ready`.
- `minute_tools` records `in_progress` (`ToolStatus::Other`) and drops terminal outcomes (`seg-499327.jsonl` shows `"execute.other":6,"read.other":13` and zero `completed`).
- `journal.rs` hardcodes 8 controllers excluding `zcode`, even though `05-policy.toml` configures `known = ["agy", "codex", "dsh", "zcode"]`, causing `events --controller zcode` to return empty and replay `controller: null`.
- `board.rs` `Demand::Feed` sends `cursor` together with `limit: Some(60)`, violating `ipc.rs` (`"a cursor page carries no from, to or limit"`) and breaking multi-page feeds.
- `[limits] max_per_workspace` and `max_prompt_bytes` are parsed and validated in `registry.rs` but never enforced; `ReviewBudget::rounds` never prunes empty keys; traffic is dropped from `--agent`/`--controller` history filters.
- Idle clients waste wakeups, redraws, and connections: `board` wakes and redraws at 4 Hz unconditionally, `swarm --watch` polls at 50 ms and fetches full snapshots every 1 s, `telemetry-bridge` opens a new socket and demux thread per call, and `stdio-bridge`/`Client` wake every 1 s while idle.

## What Changes

- Synchronize `Shared::reload()` atomically into `Collector` (`known_sources`, `IdentityApproval`, `Limits`, and configured controller names) under `RwLock` while keeping `telemetry.export`, `endpoint`, and `detectors` restart-only and snapshot v1 `limits` fields unchanged.
- Count only terminal tool statuses (`Completed | Failed`) in `minute_tools`, paired with the existing uncommitted `track_tool_call` coalescing in `crates/session/src/supervisor.rs`.
- Attribute per-minute `Link::Acp` traffic via `worker_context`, add `Supervisor::session_labels` so `Send`/`Close`/`Message`/`Interrupt`/`Kill` IPC frames carry active session labels, update the labels returned by `Op::class()` inside `IpcSink::started` so outbound `Spawn` frames carry winning labels after fallback, and document pre-selection inbound `Spawn` request labels; emit one combined minute bucket without double-counting in the heartbeat.
- Accept historical controller labels (including `zcode`) only when they match (`[a-z][a-z0-9-]{0,63}`) in `journal.rs` replay validation instead of a hardcoded 8-host list (updating `projection_enforces_producer_types_and_labels` to test hostile non-slug input).
- Enforce `[limits] max_per_workspace` (returning `capacity`) and `[limits] max_prompt_bytes` (returning `prompt_too_large` before `max_sessions`/`body::read`/`ReviewBudget` on `spawn` and before admission on `send`/`Request::Message`, never triggering fallback, noting `ipc::MAX_FRAME` 1 MiB transport ceiling), and prune empty `VecDeque` keys from `ReviewBudget::rounds`.
- Fix `board.rs` `Demand::Feed` to omit `limit` on cursor continuation pages, dirty-flag TUI redraws, and scale `event::poll` timeout dynamically (up to `1s` when idle).
- Reuse a persistent `Client` connection in `telemetry-bridge` (with one safe reconnect attempt; update `fake_daemon` tests), make `swarm --watch` event-driven with debounced (`50-100 ms`) lifecycle-triggered snapshots and `30s` idle reconciliation only, park `mcp.rs` `spawn_sweeper` on a `Condvar` with explicit shutdown wakeup, and let `Client::demux` block until frame arrival or socket shutdown instead of 1 s timeouts.

## Capabilities

### New Capabilities

### Modified Capabilities

- `native-telemetry`: Add `Live telemetry configuration reload` (export/endpoint/detectors remain restart-only) and `Terminal minute tool accounting and labeled worker traffic`.
- `analyst-telemetry-access`: Add `Configured controller replay validation` and `Persistent telemetry bridge connection`.
- `live-board`: Add `Valid feed cursor continuation and dirty rendering` (including dynamic idle `event::poll` pacing).
- `swarm-board-mirror`: Add `Event-driven watch stream and lifecycle resynchronization`.
- `supervised-acp-sessions`: Add `Configured workspace and prompt limits` (including `ReviewBudget` key cleanup).
- `mcp-and-cli-session-access`: Add `Idle continuation sweeper parking`.
- `session-client-library`: Add `Blocking idle client demux`.

## Impact

- Code: `crates/acporter/src/{daemon.rs,board.rs,swarm.rs,mcp.rs,telemetry_bridge.rs,telemetry/{mod.rs,journal.rs}}`, `crates/session/src/{supervisor.rs,registry.rs}`, `crates/acporter-client/src/client.rs`.
- Uncommitted baseline: Folds the existing uncommitted `track_tool_call` coalescing edit in `crates/session/src/supervisor.rs` into the `minute_tools` task without discarding it.
- Compatibility: New `prompt_too_large` fault code applies only when `[limits] max_prompt_bytes` is configured and exceeded (bounded effectively by `ipc::MAX_FRAME` = `1 MiB` on the wire). Existing wire formats remain compatible; zero new external crates (`Cargo.lock` unchanged); binary stays strictly below `3,000,000` bytes.
