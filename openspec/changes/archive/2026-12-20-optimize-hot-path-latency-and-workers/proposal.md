# Proposal

## Why

Hot-path profiling and code audit show avoidable latency, RSS overhead, lock contention, and wire amplification across worker startup, streaming turns, and teardown: `fx-worker` cold starts (`60-82 ms`) spend `15-40 ms` inside `Manager::run_systemctl` (2 OS drain threads and `10 ms`/`20 ms` sleep loops per `systemctl` call); `acporter gate` stays alive (`spawn` + `wait`) consuming ~`2.5 MB` RSS, 1 PID, and masking killed signals as exit `128 + signal`; the daemon's single 1-second sweeper thread blocks `collector.sample()` during `reap()` teardowns; 3 live turns generated `11,184` ACP inbound frames -> `9,623` IPC outbound frames (~`3,200`/turn), taking 3 global `Collector::state` mutex acquisitions per chunk while dropping progress frames when callers have no `progressToken`; and `FrameReader` double-memmoves its buffer on every IPC frame.

## What Changes

- Replace `command.spawn()` + `wait()` in `acporter gate` with `CommandExt::exec` after release verification so no extra gate process lingers in worker cgroups and fatal signals preserve `ExecMainCode=killed` and the kernel signal number.
- Replace `Manager::run_systemctl` per-call drain threads and fixed `10 ms` sleep loops with single-thread `poll(2)` (using `pidfd_open(2)` with `try_wait` fallback) and adaptive `wait_active` backoff (`2 ms -> 5 ms -> 10 ms -> 20 ms`).
- Dispatch `reap()` and `expire_unclaimed()` teardowns off the 1-second daemon sweeper thread through a bounded reaper pool joined inside `Supervisor::stop(deadline)` (keeping `Phase::Closing` in `self.sessions` until after `Fact::Closed` emits) so `collector.sample()` never stalls and daemon shutdown cannot race `collector.stop()`.
- Add additive, non-breaking `progressOptOut: true` to the IPC `hello` reply (`hello_reply_with`, preserving existing `hello_reply` and `pub enum Request` variants via `Client::request_with_progress` and `Request::frame_with_progress`); `stdio-bridge` opts out when `progressToken` is absent and the CLI opts out when stderr is non-TTY. When `progress == false`, the daemon suppresses all `ipc::update` frames (`Thought`, `ToolCall`, `Other`) while preserving `Started`, `Permission`, terminal replies, and `Observer` telemetry. When `progress == true`, coalesce `Update::Thought` using leading-edge flush plus trailing coalesce (`150 ms` or `UPDATE_TEXT_CUT`) so paused streams never stall buffered text.
- Replace per-chunk global `Collector::state` locks for `Fact::Activity` and `Link::Acp` `Transfer` counters with per-worker counters (`last_activity_ns`, `acp_in_*`, `acp_out_*`) folded during `sample()`, `TurnEnded`, `Closed`, and `snapshot()` (keeping `Link::Ipc` on `Collector::traffic`, which has no `WorkerId`).
- Replace `FrameReader` double-memmove (`drain(..end)` + `remove(0)`) with a cursor-indexed buffer; replace sleep-polling waits (`WRITE_RETRY`, `PERMISSION_TICK`, `RELEASE_SLICE`, `connected_until`, `client::write_frame`) with `Condvar`/`poll(2)` (capping `POLLOUT` wait slices at `<= 50 ms` so `cancelled()` stays responsive); remove redundant 64 KiB copy in `body::read()`, retain duplicate-key checks for decoded spawn requests, and eliminate duplicate `canonicalize()` calls per request.

## Capabilities

### New Capabilities

### Modified Capabilities

- `supervised-acp-sessions`: Add `Low-overhead worker launch and cleanup` for `gate` `exec` handoff (preserving signal exit attribution), non-blocking off-sweeper reaper teardown joined before `collector.stop()`, and event-driven manager/cancel-responsive pipe waits.
- `mcp-and-cli-session-access`: Add `Progress opt-out and thought coalescing` for suppressing unconsumed `Thought`/`ToolCall`/`Other` IPC frames and leading-edge thought coalescing.
- `session-client-library`: Add `Progress opt-out capability` for non-breaking `hello` advertisement, `Client::request_with_progress`/`Request::frame_with_progress`/`hello_reply_with`, and cursor-based `FrameReader` equivalence.
- `native-telemetry`: Add `Per-worker streaming ACP telemetry` for exact atomic per-worker `last_activity` and `Link::Acp` transfer accounting without per-chunk global locking.

## Impact

- Code: `crates/acporter/src/{gate.rs,daemon.rs,mcp.rs,cli.rs,telemetry/mod.rs}`, `crates/session/src/{manager.rs,supervisor.rs,acp.rs,body.rs}`, `crates/acporter-client/src/{client.rs,ipc.rs}`.
- Compatibility: `progressOptOut`, `hello_reply_with`, `Client::request_with_progress`, and `Request::frame_with_progress` are strictly additive and non-breaking for existing `acporter-client` Rust consumers and older daemons.
- Dependencies and binary size: Zero new external crates (`Cargo.lock` unchanged). Preserves `opt-level = "z"` and stripped static `x86_64-unknown-linux-musl` size strictly below `3,000,000` bytes.
