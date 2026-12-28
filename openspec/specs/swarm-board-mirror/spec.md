# swarm-board-mirror Specification

## Purpose

Expose brokered worker status and lifecycle to a local swarm viewer without exposing session content or handles.

## Requirements

### Requirement: Remote board viewer

`acporter swarm --json --roster-only` SHALL emit an NDJSON roster for each recognized requested ID. `acporter swarm --json --watch` SHALL stream member and lifecycle updates for the requested daemon or workspace scope. The stream SHALL begin with a full document and send ordered deltas when the roster or feed changes. It SHALL resynchronize after reconnect or an observation gap. It SHALL ignore non-EOF stdin input and exit on stdin EOF or stdout failure without leaving an orphan watcher.

#### Scenario: Initial roster

- **WHEN** the sidecar probes a recognized swarm with live workers
- **THEN** it receives a roster containing those workers, their controller labels, and one `acporter` owner label
- **AND** each member's `model` contains its published model label, including an eligible advertised default, or an empty string

#### Scenario: Live updates and resync

- **WHEN** a worker starts, completes a turn, and closes during watch
- **THEN** the feed reports those events in sequence and the closed worker leaves the roster
- **AND** the viewer sends a full document after a reconnect or gap

#### Scenario: Scope resolution

- **WHEN** the sidecar watches a workspace scope or an unknown ID
- **THEN** the viewer includes only workers and events for that workspace, or emits an empty roster until the ID resolves

#### Scenario: Input and watcher cleanup

- **WHEN** watch receives one input byte while stdin remains open and a worker starts
- **THEN** watch remains active and emits the worker delta
- **AND** stdin EOF or broken stdout terminates watch and releases its watcher

### Requirement: Local mirror identity

The mirror SHALL represent one local daemon with the owner label `acporter`. It SHALL retain controller attribution in a separate `controller` member field.

#### Scenario: Distinct controllers

- **WHEN** workers originate from distinct controllers
- **THEN** the roster retains each worker's controller and reports the same `acporter` owner for all workers

### Requirement: Model attribution

The mirror SHALL project the daemon snapshot's `model` field under [Published worker identity](../native-telemetry/spec.md#requirement-published-worker-identity). The mirror SHALL recheck the structural limits, including the handle format, before it copies the label. The mirror SHALL use an empty string for a missing, null, malformed, or rejected field. The member shape SHALL remain unchanged.

#### Scenario: Confirmed selection

- **WHEN** the daemon publishes a locally approved, valid label for a worker's confirmed selection
- **THEN** the roster carries the same label in that member's `model`

#### Scenario: Advertised default

- **WHEN** the daemon publishes a locally approved, valid label for a worker's advertised default
- **THEN** the roster carries the same label in that member's `model`

#### Scenario: Unapproved model

- **WHEN** a worker supplies a model label that fails local approval, or a snapshot field fails structural validation
- **THEN** full roster documents and watch updates use `""` in that member's `model` and omit the rejected label

#### Scenario: Approved multiword model

- **WHEN** the daemon publishes the approved label `Gemini 3.8 Flash` for a worker
- **THEN** the mirror publishes the complete label

#### Scenario: No confirmed selection

- **WHEN** the worker row has a missing or null `model` field
- **THEN** its member carries `""` in `model`

### Requirement: Conversation setup

`acporter swarm-setup --conversation <ID>` SHALL attach the daemon mirror to an existing agy conversation. It SHALL write compatible anchor and sidecar files only. It SHALL refuse a local swarm or foreign configuration without overwriting either. On unsupported hosts, setup SHALL report the verified direct-watch path and native limitation. It SHALL NOT claim unconditional Alt+S success.

An anchor selects the local daemon. Do not copy anchors between machines.

#### Scenario: Setup and repeat

- **WHEN** setup runs twice for a valid conversation without a local swarm
- **THEN** the first run writes the anchor and sidecar configuration and the second leaves both unchanged

#### Scenario: Conflict

- **WHEN** a native swarm, foreign anchor, or foreign sidecar configuration exists
- **THEN** setup refuses the change and preserves the existing files

#### Scenario: Unsupported native backend

- **WHEN** a host reports `unknown board backend "acporter"` despite successful direct watch
- **THEN** setup reports the direct-watch path and unsupported native rendering
- **AND** direct watch does not establish a successful native pane

### Requirement: Mirror privacy

Mirror documents SHALL expose only lifecycle facts, source names, controller names, model labels admitted by Model attribution, workspace labels, and display identifiers. They SHALL NOT expose session handles, paths, prompts, answers, or tool titles.

#### Scenario: Turn and tool activity

- **WHEN** a turn with prompt and answer text emits tool activity
- **THEN** the mirror reports lifecycle timing, outcome, and tool kind and status without transcript content

### Requirement: Event-driven watch stream and lifecycle resynchronization

`acporter swarm --json --watch` SHALL wait for frames and deadlines without polling. It SHALL debounce lifecycle refreshes and request immediate snapshots on connect, reconnect and gaps. Idle reconciliation SHALL use a 30-second interval.

#### Scenario: Event-driven watch with lifecycle-triggered snapshots

- **WHEN** `swarm --watch` runs while the daemon is idle
- **THEN** the viewer blocks waiting for incoming frames or reconciliation timer instead of waking every 50 ms or requesting a full snapshot every second
- **AND** lifecycle observations (`worker_started`, `worker_ready`, `turn_started`, `turn_ended`, `permission_wait`, `permission_decided`, `worker_closed`) trigger a debounced snapshot within `50-100 ms` unless a snapshot is already in flight
- **AND** connect, reconnect, and observation gaps still trigger immediate full-snapshot resynchronization

#### Scenario: Refresh races and blocked watch shutdown

- **WHEN** lifecycle events continue during an outstanding snapshot
- **THEN** the watcher coalesces them into one pending refresh without extending the first event's deadline
- **AND** a gap invalidates older replies and suppresses deltas until a fresh full document
- **AND** stdin EOF or output failure wakes blocked waits and releases the subscription even without daemon traffic

### Requirement: Bounded reconnect backoff and idle broken-pipe exit

`acporter swarm --json --watch` SHALL apply bounded reconnect backoff after every disconnect or failed request (including `ObserveEnded`, `SnapshotEnded`, and timeouts), spawn forwarders without panicking, use `Client::connect_bounded`, handle `StdinEof` out-of-band, and detect idle broken stdout via `POLLERR`/`POLLHUP`.

#### Scenario: Rejected Observe backs off instead of spinning

- **WHEN** a live daemon accepts `connect` and rejects `Observe` with `busy`
- **THEN** `watch` sleeps with bounded backoff (reset only after a valid snapshot) instead of looping at 100% CPU and spawning 3 threads per cycle

#### Scenario: Stdin EOF during stalled connect or observation burst

- **WHEN** `stdin` closes while `connect` is stalled, 256 observations are queued, or stdout is backpressured
- **THEN** the out-of-band EOF flag wakes and terminates `watch` promptly

#### Scenario: Idle broken stdout terminates watch

- **WHEN** stdout breaks while stdin stays open and no daemon updates arrive
- **THEN** `POLLERR`/`POLLHUP` monitoring exits `watch` cleanly and releases its subscription

### Requirement: Atomic swarm setup and symlink resistance

`acporter swarm-setup` SHALL lock and atomically replace `remote_board.json` via a sibling `0o600` temp file (`O_CREAT | O_EXCL | O_CLOEXEC`, `sync_all`, `rename`). It SHALL publish an initial `swarm.json` atomically without overwriting an existing file. It SHALL create missing setup directories with mode `0700` or more restrictive permissions. It SHALL treat only `ErrorKind::NotFound` as absent for `members.json` and reject symlinks in intermediate directories under `app`.

#### Scenario: Shorter updated remote_board.json leaves no trailing bytes

- **WHEN** `swarm-setup` updates `remote_board.json` with shorter JSON while a reader inspects it
- **THEN** atomic rename swaps complete JSON with zero corruption or concurrent-run race

#### Scenario: Symlinked intermediate directory rejected

- **WHEN** `brain/<id>`, `.system_generated/swarm`, or `sidecars/swarm_board` is a symlink
- **THEN** `swarm-setup` refuses modification without traversing the symlink

#### Scenario: Unreadable members.json fails closed

- **WHEN** `symlink_metadata` on `members.json` fails with `EACCES` or `ELOOP`
- **THEN** `swarm-setup` refuses setup instead of treating the file as absent

#### Scenario: Non-UTF-8 binary path

- **WHEN** `swarm-setup` cannot represent the current executable path as UTF-8
- **THEN** it refuses setup with an explicit error

### Requirement: Watch scope and snapshot validation

Without `--roster-only`, `acporter swarm` SHALL accept exactly one ID. `Watcher::apply` SHALL reject snapshots without a valid `workers` array and clear `labels` on daemon instance change.

#### Scenario: Multiple IDs refused in watch mode

- **WHEN** a caller invokes `acporter swarm id1 id2` without `--roster-only`
- **THEN** the CLI exits 2 instead of silently ignoring `id2`

#### Scenario: Malformed snapshot preserves roster

- **WHEN** `Watcher::apply` receives a snapshot lacking a `workers` array
- **THEN** the snapshot is rejected without wiping `self.members`, and instance changes clear `self.labels`
