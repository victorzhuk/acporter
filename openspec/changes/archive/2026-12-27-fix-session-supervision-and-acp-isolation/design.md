# Design

## Context

See `proposal.md` for motivation and defect inventory. All edits stay inside `crates/session/` (plus matching OpenSpec delta specs). Structural file splitting of `supervisor.rs` and `acp.rs` is deferred to `modularize-core-monoliths`.

## Goals / Non-Goals

**Goals:**
- Make startup polling, `REGISTRATION_GRACE`, reaper shutdown, and close drains race-free and deterministic.
- Make `verify_inaccessible`, `verify_read_only`, and `verify_limits` accurate on real Linux systemd hosts.
- Align `fallback_on` and `[sources.<name>.read_only]` with specs while closing safety bypasses on protocol, version, and capability errors.
- Keep `acp.rs` session-isolated, deadlock-free, and poison-tolerant.

**Non-Goals:**
- Splitting `supervisor.rs` (4,049 LOC) or `acp.rs` (2,571 LOC) into submodules (handled by `modularize-core-monoliths`).
- Defining the `journal.rs` `"fallback"` schema (handled by `fix-telemetry-storage-export-and-engines`).

## Decisions

### 1. Single `wait_active` invocation with `abort` callback
- **Choice**: Pass `(unit, start_deadline, launched_at, abort)` into `Manager::wait_active` directly instead of looping 250 ms `START_SLICE` calls. Keep `SHOW_DEADLINE` independent of slice bounds and treat `ManagerError::Deadline` as `UnitEvent::Timeout`. Detect `load == "loaded" && active == "inactive"` as immediate `UnitEvent::Failed`.
- **Rationale**: Eliminates spurious `UnitEvent::Failed` aborts near 250 ms boundaries and restores `REGISTRATION_GRACE` (2 s).

### 2. Returning rejected jobs from `ReaperPermit::submit`
- **Choice**: Change `ReaperPermit::submit(self, job) -> Option<ReaperJob>` to return `Some(job)` when `state.closed` is true and notify `idle_cv` when `reserved == 0 && active == 0 && queue.is_empty()`. The caller runs the returned job inline so `Phase::Closing` always finishes. Wrap `state.active` in `run_worker` with an RAII drop guard + `catch_unwind`.
- **Rationale**: Eliminates the dropped-control hang without holding `sessions` across `finish_close`.

### 3. Topmost-mount analysis for `mountinfo`
- **Choice**: Parse `/proc/<pid>/mountinfo` into mount entries keyed by mountpoint with `(mount_id, parent_id)` hierarchy (or topmost order). Verify `verify_inaccessible` finds a `ro` bind mount backed by systemd's inaccessible node covering `/run/user/<uid>`, and `verify_read_only` checks the topmost effective mount over `workspace` and each descendant mountpoint.
- **Rationale**: Host `/run/user/<uid>` already holds a writable `tmpfs`, and workspaces can sit on dedicated mount points where systemd stacks `ro` above `rw`.

### 4. Narrowing `FallbackTrigger::StartFailed` and lazy next-body check
- **Choice**: Exclude `Fault::Protocol`, `AcpError::ProtocolVersion`, `initialize` RPC rejections, and `Fault::AgentNoCapability` from `fault_matches_triggers`. Before emitting `Fact::Fallback` and rolling back `ReviewBudget`, check whether a subsequent candidate has a runnable body; preserve the prior fault or `BodySkip`s when none remains.
- **Rationale**: Prevents read-only bundle failures, version mismatches, and missing capabilities from retrying other bindings while preserving intended opt-in `start_failed`/`worker_error`/`timeout` failover.

### 5. `acp.rs` drain flag, `sessionId` gating, and non-blocking `write_frame`
- **Choice**: Gate `Agent::notice` and `Agent::answer` on the active turn's `session_id`; use `PassSink` inside `Agent::drain`; set an `AtomicBool` drain mode on `Shared` in `close_input()` so `spawn_reader` discards events and reads to EOF; drain pre-request notifications from `rx` on `WouldBlock` inside `write_frame`; replace 27 bare `.lock().unwrap()` / `wait_timeout().unwrap()` calls with poison-recovering helpers.

### 6. Orphan unit reclamation & lock-free pre-admission checks
- **Choice**: Identify owned orphaned units by `acporter-w-<32-hex>.service` naming plus `Description=acporter worker` (or argv `gate` marker), not strict `current_exe()` canonical equality, and only remove `state_dir`s whose units are stopped/absent. Move `.budget-reset` `fs::metadata` and `state_dir` creation outside `self.core.sessions` and `session.phase`.

## Risks / Trade-offs

- [Inaccessible mount root format varies across systemd versions] -> Check both `ro` option and non-host-tmpfs distinct mount over `/run/user/<uid>` (covering systemd's `/inaccessible/dir` pattern and unit-testing against real host `mountinfo` fixtures).
- [Drain mode discarding frames after `close_input()`] -> Callers already finished the final turn before closing; draining unblocks graceful EOF exit.
- [Rolling back `ReviewBudget` on every pre-prompt failure] -> Could allow repeated retries against a broken source, bounded by rate/admission limits rather than locking out a healthy reviewer for 2 hours.
