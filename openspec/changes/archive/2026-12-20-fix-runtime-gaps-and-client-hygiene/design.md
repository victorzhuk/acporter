# Design

## Context

See `proposal.md` - Why for live evidence of each bug and idle-client inefficiency. Note that `crates/session/src/supervisor.rs` already has an uncommitted `track_tool_call` coalescing diff in the working tree; apply MUST preserve and build on that edit rather than discarding it. Constraints: zero new external crates (`Cargo.lock` unchanged), stripped static `x86_64-unknown-linux-musl` binary strictly below `3,000,000` bytes.

## Goals / Non-Goals

**Goals:**
- Keep `Collector` consistent with `Shared::reload()` without daemon restarts (for reloadable settings).
- Make `minute_tools`, labeled traffic filters, and `zcode` journal replay reflect actual live traffic and outcomes.
- Enforce every `[limits]` field already accepted by `registry.rs`.
- Fix broken multi-page `board` findings feed continuation.
- Eliminate idle polling wakeups, redundant 4 Hz TUI redraws, stale swarm rosters, and per-call telemetry bridge reconnects.

**Non-Goals:**
- Storage format compaction or `history` window-bounded reading (covered in `optimize-telemetry-storage-and-queries`).
- `gate exec`, `manager.rs` `poll(2)`, `progressOptOut`, or atomic streaming counters (covered in `optimize-hot-path-latency-and-workers`).
- Hot-reloading `telemetry.export`, `telemetry.endpoint`, or `telemetry.detectors` (background threads spawned at daemon boot remain restart-only).

## Decisions

### 1. Live `Collector::reload()` synchronization
Wrap `known_sources`, `approval`, `limits`, and `controllers` inside `Collector` in `RwLock<Arc<CollectorRuntime>>`.
- `Shared::reload()` builds the new `CollectorRuntime` off-lock and validates it before publication. Serialize reloads and coordinate generation selection across the supervisor, live config and collector. Adjacent independent swaps alone permit mixed reads. Pin starting labels through `Ready` and keep publication locks outside callbacks and I/O.
- `Collector::snapshot`, `Fact::Starting`, `Fact::Ready`, and `detect::deadline` read `self.runtime()` once per operation.
- Explicitly keep `telemetry.export`, `telemetry.endpoint`, and `telemetry.detectors` restart-only, and keep `Collector::limits_json()` snapshot v1 fields unchanged (avoiding v1 schema churn).
- Alternative considered: restarting the daemon on config changes. Rejected because live workers must survive registry reloads.

### 2. Terminal-only `minute_tools` + existing `track_tool_call` coalescing
- Keep the uncommitted `track_tool_call` logic in `crates/session/src/supervisor.rs` that suppresses duplicate unchanged status ticks per tool call.
- In `crates/acporter/src/telemetry/mod.rs`, change the `minute_tools` branch from `if status != ToolStatus::Pending` to `if matches!(status, ToolStatus::Completed | ToolStatus::Failed)` and share the active turn's first-terminal decision with live counters. Retain the bounded key set across minute rollover until turn end. Keep key-zero terminal coverage separate. `ToolStatus::Other` (`in_progress`) no longer consumes the `(worker, turn, key)` slot and stops masking real `completed`/`failed` counts.

### 3. Labeled minute traffic attribution
Extend `minute_traffic` key in `telemetry/mod.rs` to include `(agent, controller)` and match the full tuple in `bucket_body()`. Route traffic through the same tuple admission as other samples before allocating minute keys. Preserve direction, link and partial-write bytes.
- `Link::Acp`: attach `(agent, controller)` directly via `worker_context(&state, worker)` inside `telemetry/mod.rs` (before worker removal).
- `Link::Ipc` for active sessions (`Send`, `Close`, `Message`, `Interrupt`, `Kill`): add `Supervisor::session_labels(handle, workspace) -> Option<(String, Option<String>, Option<String>)>` so `daemon.rs` resolves `(source, agent, controller)` for inbound/outbound frames.
- `Link::Ipc` for `Spawn`: update the labels returned by `Op::class()` inside `IpcSink::started(session)` so outbound `Spawn` frames (`Started`, `Update`, `Permission`, terminal `Ok`) carry the **winning** `(source, agent, controller)` even after fallback. Retain the starting controller separately because `SessionStarted` carries only source and agent labels. Use resolved workspace identity for worker-ID operations without `cwd`. Resolve before accounting and removal, and keep misses unattributed. Inbound `Spawn` request bytes counted before worker selection (`daemon.rs:count_request`) carry `(key, explicit_source, requested_agent, connection_controller)`.
- Keep the existing `63`-tuple `MINUTE_TUPLES` cap and overflow bucket semantics so cardinality stays bounded.
- Emit traffic into its matching `(key, source, agent, controller)` minute bucket so active workers produce one combined record instead of three split records, while daemon/unfiltered heartbeats merge every bucket once (no double counting).
- Note: audit `tests/telemetry.rs` assertions that expect traffic on `(key, source, None, None)` rows and update only where the new labeled attribution contract intentionally attaches worker traffic.

### 4. Controller validation in `journal.rs`
Replace the hardcoded 8-element `CONTROLLERS` allowlist in `crates/acporter/src/telemetry/journal.rs` with a structural safe-identifier check (`[a-z][a-z0-9-]{0,63}`, matching `safe_agent`, stricter than registry input) that covers both default hosts and operator-configured `[controllers] known` names (such as `zcode`).
- Because `[a-z][a-z0-9-]{0,63}` accepts `"mystery-host"`, update `projection_enforces_producer_types_and_labels` in `journal.rs` (which previously expected `"mystery-host"` to null out) to test hostile non-slug controller input (e.g., `"/usr/bin/host"` or `"Mystery Host"`).
- Alternative considered: injecting the current `CollectorRuntime` known list into `Journal::replay()`. Rejected because removing or renaming a controller in config later would retroactively blank valid historical records during replay.

### 5. Enforce `max_per_workspace` and `max_prompt_bytes` + `ReviewBudget` pruning
- Add `max_per_workspace: Option<usize>` and `max_prompt_bytes: Option<usize>` to `Limits` and populate them inside `Limits::apply_registry` (`crates/session/src/supervisor.rs`).
- Enforce `max_per_workspace` under `self.sessions` lock in `spawn` and `spawn_plan`: count all registered sessions in the canonical workspace, including starting and closing sessions. Recheck under the insertion lock before budget mutation, return `Fault::Capacity` and emit `Fact::Capacity` when full.
- Enforce `max_prompt_bytes` in `spawn()` **before** `max_sessions`, `plan_candidates`, `body::read`, and `ReviewBudget`, and before turn admission in `send_with` (which also covers `Request::Message` via `send_with_token`): if `prompt.len() > limit`, return `Fault::PromptTooLarge` with error code `"prompt_too_large"` (distinct from JSON/transport `"invalid_request"`).
- Verify `Fault::PromptTooLarge` does NOT match `fault_matches_triggers` (never triggers agent fallback).
- Document the transport ceiling: `registry.rs` allows `max_prompt_bytes` up to `64 MiB`, while `ipc::MAX_FRAME` (`1 MiB`) rejects any frame above `1 MiB` before `Supervisor` runs; configured values above `~1 MiB` remain effectively capped at `MAX_FRAME` on the wire.
- Use each review key's own window and reset marker when expiring dormant queues during budget maintenance. Never apply another agent's shorter window. Remove an empty queue on rollback. Checking only the current key before pushing a new timestamp cannot reclaim abandoned keys.

### 6. `board` multi-page feed fix, dirty rendering, and idle poll pacing
- In `crates/acporter/src/board.rs` `Demand::Feed`, pass `limit: model.feed_cursor.is_none().then_some(60)` so continuation pages obey `ipc.rs` (`"a cursor page carries no from, to or limit"`).
- Add a `dirty: bool` flag in `drive()`. Set it on connect/disconnect, received reply, key/resize event, or when a displayed second-granularity `stale_for` / `sample_age_ms` label actually changes inside `model.tick(now)`. Skip `terminal.draw(...)` when `!dirty`.
- Scale `event::poll` timeout dynamically in `drive()`: `min(WAKE, next_due - now)` while any daemon request (`snapshot`/`feed`/`page`/`control`) is in-flight, and `min(1s, next_due - now)` when idle (eliminating unnecessary 4 Hz wakeups).

### 7. Event-driven `swarm --watch` and persistent `telemetry-bridge` client
- `crates/acporter/src/swarm.rs`: replace the 50 ms `op.next(Duration::ZERO)` sleep loop with a `Condvar`/channel multiplexer forwarding `Observe` and `Snapshot` frames into one `mpsc::Receiver`. Because `Watcher::observation()` only pushes feed messages to `self.ring` and `self.members` updates solely inside `Watcher::apply(&snapshot)`, bound forwarding queues and wake waits on EOF, disconnect or shutdown. Discard stale generations on gaps. Keep one snapshot in flight and one pending refresh. Schedule a debounced (`50-100 ms`) `Snapshot` whenever a lifecycle observation arrives (`worker_started`, `worker_ready`, `turn_started`, `turn_ended`, `permission_wait`, `permission_decided`, `worker_closed`), keeping immediate full snapshots on connect, reconnect, and observation gaps, and using `30s` strictly as the **idle** reconciliation cadence.
  - Note: in `crates/acporter/tests/swarm.rs`, update `an_observation_gap_requires_a_new_snapshot_before_the_full_document` to trigger its pre-gap snapshot via a lifecycle event (or test cadence) instead of relying on the old 1s periodic poll after `"capacity"`.
- `crates/acporter/src/telemetry_bridge.rs`: store `client: Option<Client>` on `Server`, reuse it across calls, and on disconnect retry a cursor-free read once within the original deadline. Preserve the resolved window. `Cursors::take` consumes tokens, so never retry a possibly dispatched continuation. Discard failed clients and preserve daemon faults and timeout mappings.
  - Note: `crates/acporter/tests/telemetry_bridge.rs` lines 629 and 950 currently assert `connections() == 5` and `connections() == 2`, and `fake_daemon` calls `serve()` inline on the accept thread. Update both assertions to `connections() == 1`, spawn per-connection threads (or shut down active streams on `Fake::drop`) so dropping `Fake` never deadlocks on a reused socket, and add a daemon-restart reconnect test asserting `connections() == 2`.

### 8. Zero idle wakeups in `mcp.rs` and `client.rs`
- `crates/acporter/src/mcp.rs`: pair `continuations: Mutex<Continuations>` with a `Condvar` (`continuations_cv`) and an explicit stop flag. In `spawn_sweeper`, exit when stopped; if `pending.is_empty()`, call `cv.wait(guard)`; otherwise `cv.wait_timeout(guard, earliest_expiry - now)`. Notify on every insert into `continuations.pending` and set stop + `notify_all()` on `fail_disconnect` and explicit test teardown. Join outside the mutex. The sweeper holds an `Arc<Server>`, so final server drop cannot initiate shutdown.
- `crates/acporter-client/src/client.rs`: remove `READ_TICK = 1s` (`stream.set_read_timeout(None)` after handshake). Verify `FrameReader::read_frame` handles `Ok(0)`, `ECONNRESET`, and `EPIPE` cleanly when `Inner::sever()` calls `shutdown(Shutdown::Both)` on the cloned `UnixStream`, and add a `UnixStream::pair` unit test proving `Drop` wakes `demux` within `< 100 ms`.

## Risks / Trade-offs

- **New `prompt_too_large` fault code vs `ipc::MAX_FRAME`** -> Only fires when `[limits] max_prompt_bytes` is explicitly configured and exceeded (effectively capped at `1 MiB` by `ipc::MAX_FRAME`); add exact mapping in `Fault::code()`, keep excluded from `fault_matches_triggers`, and cover CLI/MCP propagation.
- **Uncommitted `supervisor.rs` edit** -> Preserve `track_tool_call` and its unit test verbatim; extend around it cleanly.
- **Controller replay test change** -> Replacing `CONTROLLERS` with `[a-z][a-z0-9-]{0,63}` accepts `"mystery-host"`; update `projection_enforces_producer_types_and_labels` to assert hostile non-slug inputs are nulled out.
- **Stale swarm roster risk** -> Debounced (`50-100 ms`) lifecycle-triggered snapshots keep `self.members` fresh immediately while idle watches rest on the `30s` reconciliation cadence.
- **Blocking `Client::demux` and `Fake` teardown** -> Repo targets Linux only (`libc`/`SO_PEERCRED`/systemd); unit tests verify `< 100 ms` `Drop` wakeup on `demux` and non-deadlocking `Fake::drop` on persistent `telemetry-bridge` connections.
- **Cross-change overlap with `optimize-hot-path-latency-and-workers`** -> When both apply together, `WorkerAtomics` `Link::Acp` flushing carries `(agent, controller)` from `worker_context` so labeled minute traffic works identically.
- **Binary size budget** -> Verify stripped static `x86_64-unknown-linux-musl` binary stays strictly below `3,000,000` bytes with `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter`.
