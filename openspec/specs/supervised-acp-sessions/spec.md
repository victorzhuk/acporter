# supervised-acp-sessions Specification

## Purpose

A local caller can reuse a supervised worker in its workspace across multiple completed turns.

## Requirements

### Requirement: Private daemon endpoint

The daemon and its clients SHALL use $XDG_RUNTIME_DIR/acporter.sock within a private directory owned by the current user.

#### Scenario: Unsafe endpoint

- **WHEN** the runtime directory is invalid, or the socket path names an unexpected object
- **THEN** startup fails without removing that object or using a shared fallback

#### Scenario: Second daemon

- **WHEN** another daemon owns the endpoint
- **THEN** the second startup fails and the original daemon continues serving requests

### Requirement: Workspace-bound handoff

The daemon SHALL launch on demand, bind an opaque handle to the canonical workspace, and accept one active turn per session.

#### Scenario: Warm handoff

- **WHEN** a second parent supplies the handle from the same canonical workspace after a turn
- **THEN** the original worker receives the follow-up with its prior ACP session and conversation state

#### Scenario: Wrong workspace

- **WHEN** a caller in another workspace attempts send, close, or handle-scoped status
- **THEN** the request fails without revealing session details or changing the worker

#### Scenario: Busy worker

- **WHEN** a second prompt arrives during a turn
- **THEN** the caller receives busy and a different session can still complete its turn

#### Scenario: Handle privacy

- **WHEN** a caller requests the workspace status listing
- **THEN** the response includes worker state and available CPU and memory measurements and omits reusable handles

### Requirement: Session containment and cleanup

Every worker SHALL run under an effective per-session memory limit. The daemon SHALL bound admission and reclaim owned processes and ephemeral state on failure or shutdown.

#### Scenario: Resource exhaustion

- **WHEN** one worker reaches its hard memory limit
- **THEN** that session fails while the daemon and a sibling complete a status request and a prompt respectively

#### Scenario: Isolation unavailable

- **WHEN** the user manager cannot enforce the requested session limit
- **THEN** spawn fails before running the source outside the limit

#### Scenario: Restart with descendants

- **WHEN** the daemon terminates unexpectedly and restarts with owned workers outstanding
- **THEN** old handles expire and owned units and ephemeral directories are reclaimed before accepting new work

#### Scenario: Close

- **WHEN** a child or descendant ignores graceful shutdown
- **THEN** close escalates within its deadline and leaves no processes in the session unit

#### Scenario: Capacity

- **WHEN** the session limit has been reached
- **THEN** a new spawn receives a capacity error and existing sessions remain usable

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

### Requirement: Capability lookup follows the negotiated version

The daemon SHALL derive a session capability path from the negotiated protocol version and the capability name, reading only the `initialize` result. Under version 1 the path SHALL be `agentCapabilities.sessionCapabilities.<name>`. The `systemPrompt` capability SHALL count as advertised only when the value is an object. Its presence enables append mode without a nested mode flag.

#### Scenario: Version 1 path advertises

- **WHEN** a version 1 worker's `initialize` result carries `agentCapabilities.sessionCapabilities.systemPrompt` as `{}` or `{mode: {...}}`
- **THEN** the daemon counts the capability as advertised

#### Scenario: A second worker has different capabilities

- **WHEN** two workers of one source return different capability objects
- **THEN** the daemon evaluates each initialize result independently and never reuses the first worker's capability

#### Scenario: Capability only under another key

- **WHEN** `systemPrompt` appears only under another key, such as `capabilities.session.systemPrompt`
- **THEN** the daemon counts the capability as absent

#### Scenario: Null or non-object

- **WHEN** the version 1 path holds `null`, `false`, or a non-object
- **THEN** the daemon counts the capability as absent

### Requirement: The system prompt shape follows the worker

The daemon SHALL read `agentCapabilities._meta.fx` from the worker's own `initialize` result. An object value SHALL mark the worker as fx. For an fx worker, the daemon SHALL send `systemPrompt` as the bare content array. For every other worker, the daemon SHALL send the ACP object `{mode, content}` with mode `append`. A missing, null or non-object value SHALL NOT mark the worker as fx.

#### Scenario: The fx marker selects the bare array

- **WHEN** a version 1 worker's `initialize` result carries `agentCapabilities._meta.fx` as `{"steering": true}` and advertises `systemPrompt`
- **THEN** `session/new` carries `systemPrompt` as an array with one text block

#### Scenario: No fx marker keeps the ACP object

- **WHEN** a version 1 worker advertises `systemPrompt` and its `initialize` result carries no `agentCapabilities._meta.fx` object
- **THEN** `session/new` carries `systemPrompt` as an object with mode `append` and one text block

### Requirement: Worker ownership during startup and teardown

The daemon SHALL acquire the endpoint before recovering telemetry. A closing worker SHALL retain its slot and state directory until the manager confirms it stopped.

#### Scenario: A second daemon starts

- **WHEN** two daemons share a runtime and telemetry store
- **THEN** only the endpoint owner records a start or recovers telemetry

#### Scenario: A worker stop fails

- **WHEN** the manager cannot confirm the worker stopped
- **THEN** the supervisor refuses new turns on the retiring handle, retains its slot, and retries on a later sweep

### Requirement: Configured workspace and prompt limits

The supervisor SHALL enforce `max_per_workspace` only on spawn. It SHALL enforce `max_prompt_bytes` on spawn, send and Message before turn admission. Neither limit SHALL trigger fallback. The review budget SHALL release expired and rolled-back entries.

#### Scenario: Per-workspace session limit

- **WHEN** a workspace reaches its configured `max_per_workspace`
- **THEN** a new spawn in that workspace fails with `capacity` and emits `Fact::Capacity` while another workspace may still spawn within `max_sessions`

#### Scenario: Prompt byte limit

- **WHEN** a `spawn`, `send`, or `Request::Message` prompt exceeds the configured `max_prompt_bytes` in UTF-8 (within `ipc::MAX_FRAME`)
- **THEN** the daemon rejects the request with `prompt_too_large` before `max_sessions`, `body::read`, or `ReviewBudget` on `spawn` and before turn admission on `send`
- **AND** `Fault::PromptTooLarge` does not trigger agent fallback

#### Scenario: Review budget key cleanup

- **WHEN** review-budget timestamps expire or roll back and leave a queue empty
- **THEN** `ReviewBudget` removes the empty key for that workspace, controller and agent even if subsequent admissions use a different key

#### Scenario: Concurrent admission and reload

- **WHEN** two spawns race for one remaining slot through aliases of the same canonical workspace
- **THEN** only one reserves the slot and the loser consumes no review round
- **AND** starting and closing sessions occupy slots until removal
- **AND** lowering the limit preserves existing sessions and permits sends while blocking excess spawns

#### Scenario: Prompt boundary

- **WHEN** a multibyte user prompt exactly meets the configured byte limit
- **THEN** the limit permits the request regardless of any separately loaded agent body
- **AND** one extra byte fails without starting a worker or consuming a round
- **AND** an oversized encoded IPC frame still fails at the transport boundary

### Requirement: Low-overhead worker launch and cleanup

After release verification, `acporter gate` SHALL replace itself via `exec` and preserve native signal attribution. A bounded pool SHALL handle idle and unclaimed teardown outside the sweeper. Manager and pipe waits SHALL use `poll(2)` and remain responsive to cancellation.

#### Scenario: Gate exec handoff

- **WHEN** `acporter gate` receives a valid release and launches the worker executable
- **THEN** the worker keeps the gate PID and inherits stdin with all bytes after the release intact
- **AND** SIGKILL produces `exitCode: 2` and `exitStatus: 9`
- **AND** an `exec` failure exits `1` with the existing `gate: cannot start` diagnostic

#### Scenario: Non-blocking reaper teardown

- **WHEN** one or more idle or unclaimed workers enter teardown, including a worker ignoring graceful shutdown
- **THEN** the daemon sweeper dispatches teardown to a bounded reaper pool and continues sampling live workers on its 1-second cadence without stalling
- **AND** `Phase::Closing` remains registered until `Fact::Closed` emits, and `Supervisor::stop(deadline)` joins active reaps before `collector.stop()` runs

#### Scenario: Event-driven manager and cancel-responsive pipe waits

- **WHEN** the manager invokes `systemctl` or writes to a worker pipe under cancellation
- **THEN** `systemctl` stdout, stderr, and exit wait on a single thread using `poll(2)` without spawning two reader threads or sleeping on fixed intervals
- **AND** `poll(POLLOUT)` waits at most 50 ms per slice so polled `cancelled()` checks interrupt blocked writes promptly
- **AND** output cap or deadline failure stops and reaps the child without waiting indefinitely for pipe EOF

#### Scenario: Reaper saturation and shutdown deadline

- **WHEN** the reaper queue fills while an unclaimed session expires
- **THEN** expiry prevents adoption, the sweeper keeps sampling and pending cleanup remains eligible for retry
- **AND** racing close, shutdown and retry produce one final close event per worker
- **AND** shutdown timeout reports failure within the shared deadline and prevents subsequent writes to stopped telemetry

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
