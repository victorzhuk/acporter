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

The daemon SHALL act as an ACP version 1 client. It SHALL request version 1 in `initialize` and SHALL continue only when the worker answers version 1. Any other answered version SHALL fail the start with `start_failed` and a reason that names the requested and the returned version. An `initialize` RPC rejection SHALL return `start_failed` with its numeric code. Existing timeout and cancellation codes SHALL take precedence. The daemon SHALL send no prompt, retry nothing, and try no other binding.

#### Scenario: Worker answers version 1

- **WHEN** a worker's `initialize` result carries `protocolVersion` 1
- **THEN** negotiation succeeds and the daemon checks any required session capability before `session/new`

#### Scenario: Worker answers another version

- **WHEN** a worker's `initialize` result carries any other `protocolVersion`, or none
- **THEN** the spawn fails with `start_failed` and names the requested and returned version
- **AND** the daemon sends one `initialize` and no prompt

#### Scenario: Worker rejects version 1

- **WHEN** a worker rejects `initialize` with `-32022`
- **THEN** the spawn fails with `start_failed`, no prompt is sent, and no other binding is tried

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
