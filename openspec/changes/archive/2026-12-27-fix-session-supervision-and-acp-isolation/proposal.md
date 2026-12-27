# Proposal

## Why

The session supervisor, systemd manager, and ACP client contain two critical lifecycle bugs: slicing `Manager::wait_active` at 250 ms converts healthy poll deadlines into `UnitEvent::Failed` while making `REGISTRATION_GRACE` (2 s) unreachable, and `ReaperPermit::submit` silently drops `control` on `state.closed` without notifying `idle_cv`, hanging shutdown for 60 seconds and leaking live workers. In addition, `verify_inaccessible` is a no-op against real systemd `/run/user/<uid>` tmpfs mounts, `fallback_on` retries forbidden protocol/capability/version errors and diverges from specs, ACP turns misroute stale/foreign-session events and deadlock on `sync_channel(16)`, and `ReviewBudget` consumes rounds on pre-prompt failures.

## What Changes

- **Startup polling and reaper shutdown**: Pass the overall startup deadline and `abort` predicate into a single `Manager::wait_active` call, mapping slice deadlines to `UnitEvent::Timeout` and preserving `REGISTRATION_GRACE` (2 s) plus `loaded`/`inactive` detection. Return rejected jobs from `ReaperPermit::submit` when `state.closed` so callers run `finish_close` inline, and always notify `idle_cv` when idle.
- **Isolation verification**: Inspect the mount stack at `/run/user/<uid>` in `verify_inaccessible` to prove systemd's `ro` inaccessible bind mount sits on top. Resolve stacked mounts by mount ID/parent/topmost entry in `verify_read_only` so workspaces that are already mount points pass. Verify `memory.swap.max` in `verify_limits` when present.
- **Opt-in `fallback_on` and configurable read-only profiles**: Update `agent-catalog` and `supervised-acp-sessions` specs to formalize opt-in `fallback_on` (`start_failed`, `worker_error`, `timeout`) and `[sources.<name>.read_only]`. Exclude `Fault::Protocol` (especially unconfirmed `read_only` bundles), `AcpError::ProtocolVersion`, and `Fault::AgentNoCapability` from `FallbackTrigger::StartFailed`. Defer `Fact::Fallback` until the next candidate passes body checks and preserve prior faults or `BodySkip`s when failover exhausts.
- **ACP protocol, framing, close, and lock safety**: Cancel stale `session/request_permission` requests in `Agent::drain` via `PassSink`. Filter `Agent::notice` and `Agent::answer` by active `sessionId`. Add a closing/drain flag in `Agent::close_input` so `spawn_reader` drains `stdout` to EOF instead of stalling on `sync_channel(16)`. Replace 27 bare `.lock().unwrap()` / `wait_timeout().unwrap()` calls in `acp.rs` with poison-recovering helpers and guard `ReaperPool::run_worker` `state.active` with an RAII drop guard plus `catch_unwind`. Fix `parse_line` handling of `"error": null`, `"id": null` requests, and malformed responses. Drain pre-request notifications on `WouldBlock` inside `write_frame` to prevent >64 KiB pipe deadlocks.
- **Budget, OS lifecycle, and hygiene**: Roll back `ReviewBudget` on every pre-prompt startup/cancel failure (including single-binding reviewers, pinned spawns, and `send_with` pre-dispatch cancel). Unify `spawn_plan` cleanup (`drop(stdin)` + `release` before `reap_child` and bounded non-leaking stderr read). Retry `remove_dir_all` on `PermissionDenied` after `chmod u+rwx` on owned non-symlink subdirs. Resolve `systemd-run` and `systemctl` independently across `PATH`. Use `libc::access(..., X_OK)` for executable checks. Reclaim orphaned `acporter-w-*.service` units after binary upgrade without deleting live `state_dir`s. Guard `Fact::Ready` against `Fact::Closed` under `session.phase`. Move `.budget-reset` stat and `state_dir` creation outside global locks. Share `ACPORTER_REVIEW_*` env parsing so empty/invalid values do not suppress `[budgets]`. Preserve built-in `tern -> omp` alias unless explicitly overridden. Format sub-second `TimeoutStopSec` in milliseconds, skip disabled agents in `IdentityApproval::from_registry`, replace `body::Descriptor` with `OwnedFd`, fix `Fault::code` docs / dead `count == 0` guard, and fix `acp_peer.rs` unescaping and clippy warnings.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `supervised-acp-sessions`: Add bounded startup polling, atomic reaper shutdown handoff, effective mount/swap verification, ACP session filtering/drain/close safety, and pre-prompt review budget rollback and lifecycle cleanup; clarify `ACP version 1 client` with opt-in `fallback_on`.
- `agent-catalog`: Align `Runnable binding order` and `Enforced read-only agents` with opt-in `fallback_on` (narrowed to exclude protocol/version/capability refusals) and `[sources.<name>.read_only]` profiles.
- `acp-source-profiles`: Add effective executable resolution, `tern -> omp` alias preservation, disabled-agent approval exclusion, and env/TOML budget precedence.

## Impact

- Code: `crates/session/src/{manager,supervisor,acp,launch,peer,body}.rs` and `crates/session/src/bin/acp_peer.rs`.
- Tests: `crates/session/tests/{supervisor,acp,launch,read_only}.rs` plus unit tests in `manager.rs`, `supervisor.rs`, `acp.rs`, `peer.rs`, and `launch.rs`.
- Dependencies: None (`Cargo.lock` unchanged).
