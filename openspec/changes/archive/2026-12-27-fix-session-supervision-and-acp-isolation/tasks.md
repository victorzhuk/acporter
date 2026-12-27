# Tasks

## 1. Startup Polling, Reaper Shutdown, and Orphan Recovery

- [x] 1.1 Refactor `Manager::wait_active` (`crates/session/src/manager.rs`) and `Supervisor::spawn_plan` (`crates/session/src/supervisor.rs`) to use one overall deadline and abort callback. Map poll deadlines to timeout. Allow `not-found` and initial `loaded/inactive` within the 2 s registration grace. Fail promptly for failed units or inactive units with evidence of a main-process exit. Verify slow startup, initial inactive-to-active transition, absent units, and terminal inactive units.
- [x] 1.2 Return rejected jobs from `ReaperPermit::submit` when `state.closed`, run them inline in `Supervisor::reap`/`enqueue_unclaimed_reap`, always notify `idle_cv` when `reserved == 0 && active == 0 && queue.is_empty()`, and guard `ReaperPool::run_worker` `state.active` with an RAII drop guard plus `catch_unwind`; verify with a deterministic reap-vs-stop concurrency test and panic test.
- [x] 1.3 Unify `spawn_plan` abort/timeout cleanup (`drop(child.stdin)` + `self.release` before `reap_child` and bounded non-leaking stderr read), emit `Fact::Ready` only after verifying `Phase::Starting && !abort()` under `session.phase`, and retry `remove_dir_all` after `chmod u+rwx` on owned non-symlink subdirs on `PermissionDenied`; verify with `supervisor.rs` unit tests.
- [x] 1.4 Update `Manager::owned_units`/`exec_start_is` (`manager.rs`) so orphaned `acporter-w-*.service` units are reclaimed after binary upgrade without removing live `state_dir`s, resolve `systemd-run`/`systemctl` independently across `PATH`, format sub-second `TimeoutStopSec` in ms, and use `libc::access(..., X_OK)` in `launch::is_executable` and `manager::is_executable_file`; verify with unit tests in `manager.rs` and `launch.rs`.

## 2. Isolation Checks, `fallback_on`, and Budget Accounting

- [x] 2.1 Fix `verify_inaccessible` (`supervisor.rs`) to validate the topmost mount over `/run/user/<uid>` against real host `tmpfs` `mountinfo` fixtures, fix `verify_read_only` to resolve stacked mounts by topmost effective entry, and verify `memory.swap.max` in `verify_limits` when present; verify with unit tests covering host `tmpfs`, mount-point workspaces, and swap mismatch.
- [x] 2.2 Narrow `fault_matches_triggers` (`supervisor.rs`) so `Fault::Protocol`, `AcpError::ProtocolVersion`, `initialize` RPC rejections, and `Fault::AgentNoCapability` never match `FallbackTrigger::StartFailed`; defer `Fact::Fallback` until the next candidate passes body checks and preserve prior faults or `BodySkip`s on exhaustion; verify with failover unit tests.
- [x] 2.3 Roll back `ReviewBudget` on every pre-prompt failure/cancel (single-binding reviewers, pinned spawns, and `send_with` pre-dispatch cancel), move `.budget-reset` `fs::metadata` and `state_dir` creation outside `self.core.sessions`/`session.phase`, share `ACPORTER_REVIEW_*` env parsing between `Limits::default` and `Limits::apply_registry`, and remove the dead `count == 0` guard; verify with `supervisor.rs` unit tests.

## 3. ACP Protocol, Framing, Drain, and Lock Safety

- [x] 3.1 Update `Agent::drain` (`crates/session/src/acp.rs`) to cancel stale permissions via `PassSink` and verify `params["sessionId"]` in `Agent::notice` and `Agent::answer`; verify with `acp` tests covering stale and foreign-session frames.
- [x] 3.2 Add an `AtomicBool` drain flag set by `Agent::close_input` so `spawn_reader` discards frames to EOF instead of stalling `wait_end` on `sync_channel(16)`, and drain pre-request notifications on `WouldBlock` inside `write_frame`; verify with tests emitting >16 frames before close and >64 KiB requests.
- [x] 3.3 Fix `parse_line` (`acp.rs`) for `"error": null` with `"result"`, `"id": null` requests, and malformed matching responses; replace all 27 bare `.lock().unwrap()` / `wait_timeout().unwrap()` calls in `acp.rs` with poison-recovering helpers; verify with `acp.rs` unit tests.

## 4. Hygiene and Session Crate Verification

- [x] 4.1 Preserve the built-in `tern -> omp` alias in `peer::host_name_with` (`crates/session/src/peer.rs`) when `[controllers.aliases]` does not override `"tern"`, skip `disabled` agents in `IdentityApproval::from_registry` (`supervisor.rs`), replace `body::Descriptor` with `OwnedFd` (`crates/session/src/body.rs`), update `Fault::code` doc comments, and fix `acp_peer.rs` single-pass unescape and `items_after_test_module` clippy warning; verify with `cargo clippy --locked -j 2 -p session --all-targets`.
- [x] 4.2 Run the session package tests with umasks `0022` and `0000`. Verify live supervisor and read-only isolation in a disposable user manager. Use a deterministic ACP fixture to verify that the confined worker cannot write the workspace and can write its private state. Keep the operator Codex scenario intact and report it separately when its prerequisites are unavailable.
