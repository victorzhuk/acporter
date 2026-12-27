# Spec Delta

## ADDED Requirements

### Requirement: Bounded unit startup polling

`Manager::wait_active` SHALL accept the caller's overall deadline and abort predicate directly rather than restarting per 250 ms slice. Slice or poll deadlines SHALL yield `UnitEvent::Timeout`, never `UnitEvent::Failed`, and `REGISTRATION_GRACE` (2 s) SHALL span the full startup wait.

#### Scenario: Healthy spawn exceeds 250 ms

- **WHEN** a worker unit takes longer than 250 ms to finish namespace setup and become active
- **THEN** `wait_active` keeps polling until active without mapping a slice deadline to `UnitEvent::Failed`

#### Scenario: Unregistered unit fails after registration grace

- **WHEN** `systemd-run` fails to register a unit and `LoadState` stays `not-found` for 2 seconds
- **THEN** `wait_active` returns `UnitEvent::Failed` instead of stalling until `start_timeout`

#### Scenario: An inactive unit can still be registering

- **WHEN** a worker unit reports `loaded/inactive` before there is evidence its main process has run
- **THEN** `wait_active` continues polling within the same registration grace and overall deadline

#### Scenario: A terminated unit fails promptly

- **WHEN** a worker unit reports `failed`, or reports `loaded/inactive` after its main process exited
- **THEN** `wait_active` returns `UnitEvent::Failed` immediately

### Requirement: Atomic reaper shutdown handoff

When `Supervisor::stop` closes `ReaperPool`, `ReaperPermit::submit` SHALL return rejected work to the caller to run `finish_close` inline and SHALL notify `idle_cv` whenever `reserved`, `active`, and `queue` all reach zero. `ReaperPool::run_worker` SHALL guard `state.active` with an RAII drop guard and `catch_unwind`.

#### Scenario: Reap races stop

- **WHEN** `Supervisor::reap` enters `Phase::Closing` and `ReaperPool::close` runs before `permit.submit`
- **THEN** the caller executes `finish_close` inline so `Phase::Closing` never strands, `Fact::Closed` emits, and `Supervisor::stop` exits cleanly

#### Scenario: Panicking reaper job does not wedge shutdown

- **WHEN** a reaper closure panics while holding a worker slot
- **THEN** `run_worker` catches the unwind, decrements `state.active`, notifies `idle_cv`, and `acp.rs` poison-tolerant locks allow teardown to complete

### Requirement: Effective mount and swap isolation checks

`verify_inaccessible` SHALL confirm the topmost mount at `/run/user/<uid>` is systemd's read-only inaccessible bind mount. `verify_read_only` SHALL evaluate stacked mounts by topmost effective entry. `verify_limits` SHALL verify `memory.swap.max` whenever present in the cgroup directory.

#### Scenario: Real systemd user runtime tmpfs

- **WHEN** `/run/user/<uid>` already carries a host writable `tmpfs` mount and `InaccessiblePaths=` fails to apply
- **THEN** `verify_inaccessible` detects the writable topmost mount and fails launch with `Fault::Isolation`

#### Scenario: Workspace is already a mount point

- **WHEN** a read-only workspace sits on its own mount point and systemd stacks a `ro` bind mount over it
- **THEN** `verify_read_only` inspects the topmost mount entry and accepts the confined workspace

#### Scenario: Swap limit enforced

- **WHEN** `memory.swap.max` exists in the worker cgroup and disagrees with configured `memory_swap_max`
- **THEN** `verify_limits` fails launch before starting ACP

### Requirement: ACP session filtering, drain, and close safety

`Agent::drain` SHALL cancel stale permission requests via `PassSink`. `Agent::notice` and `Agent::answer` SHALL verify `params["sessionId"]` matches the active session. `Agent::close_input` SHALL enable drain mode so `spawn_reader` discards frames to EOF instead of blocking on `sync_channel(16)`. `write_frame` SHALL drain pre-request notifications on `WouldBlock`.

#### Scenario: Stale or foreign permission request

- **WHEN** a permission request arrives during `drain` or carries a mismatched `sessionId`
- **THEN** `acp.rs` answers `{"outcome": "cancelled"}` directly without forwarding to the active turn's `TurnSink`

#### Scenario: Foreign session update ignored

- **WHEN** a `session/update` notification carries a `sessionId` other than the active turn's session
- **THEN** neither message assembly, tool tracking, nor `Fact::ToolCall` receives it

#### Scenario: Unread burst before close does not stall wait_end

- **WHEN** a worker emits more than 16 frames after the last turn and exits on stdin EOF
- **THEN** `spawn_reader` discards frames under drain mode, reaches EOF, and `wait_end` returns promptly without waiting full `close_grace`

#### Scenario: Large request does not deadlock pipes

- **WHEN** `write_frame` writes a >64 KiB request while the worker emits >16 notifications before reading stdin
- **THEN** `write_frame` drains pre-request notifications on `WouldBlock` and completes without deadlocking

#### Scenario: Strict JSON-RPC line parsing

- **WHEN** a peer returns `"error": null` alongside `"result"`, a request with `"id": null`, or a malformed response carrying a non-null/matching `id`
- **THEN** `"error": null` is treated as absent, `"id": null` is not answered as a request, and malformed matching responses surface protocol errors immediately

### Requirement: Pre-prompt review budget rollback and lifecycle cleanup

`ReviewBudget` SHALL roll back rounds on every pre-prompt failure or cancellation, including single-binding reviewers and `send_with` pre-dispatch cancellations. Cleanup SHALL close `stdin` and release units before reaping `systemd-run`, retry `remove_dir_all` after `chmod u+rwx` on owned non-symlink subdirs, and emit `Fact::Ready` only while `Phase::Starting` holds.

#### Scenario: Single-binding reviewer start failure does not burn round

- **WHEN** a single-binding read-only reviewer fails with `StartFailed`, `Isolation`, or `Cancelled` before any prompt is dispatched
- **THEN** `ReviewBudget` rolls back the reserved timestamp so subsequent valid spawns are not locked out

#### Scenario: Orphaned units reclaimed after binary upgrade

- **WHEN** the daemon binary is replaced before restart while `acporter-w-*.service` units still run
- **THEN** `Manager::owned_units` identifies and stops those units before `Supervisor::start` removes their `state_dir`s

#### Scenario: Read-only subdir inside state_dir

- **WHEN** a worker creates a `0500` subdirectory inside its private `state_dir`
- **THEN** teardown applies `u+rwx` to owned non-symlink directories after `PermissionDenied` and completes removal without wedging `RetryClose`

#### Scenario: Ready never follows Closed

- **WHEN** `Supervisor::stop` races `spawn_plan` after `new_session` returns
- **THEN** `spawn_plan` checks `Phase::Starting && !abort()` under `session.phase` before emitting `Fact::Ready`

## MODIFIED Requirements

### Requirement: ACP version 1 client

The daemon SHALL request ACP version 1 in `initialize` and continue only on version 1. Any other version SHALL fail with `start_failed` naming requested and returned versions; `initialize` RPC rejections SHALL fail with `start_failed` and their code. Timeout and cancellation codes take precedence. Version mismatch, `initialize` rejection, and missing capabilities SHALL NOT trigger `fallback_on`.

#### Scenario: Worker answers version 1

- **WHEN** a worker's `initialize` result carries `protocolVersion` 1
- **THEN** negotiation succeeds and the daemon checks any required session capability before `session/new`

#### Scenario: Worker answers another version

- **WHEN** a worker's `initialize` result carries any other `protocolVersion`, or none
- **THEN** the spawn fails with `start_failed` and names the requested and returned version
- **AND** the daemon sends one `initialize` and no prompt

#### Scenario: Worker rejects version 1

- **WHEN** a worker rejects `initialize` with `-32022`
- **THEN** the spawn fails with `start_failed`, no prompt is sent, and no other binding is tried even when `fallback_on` includes `"start_failed"`
