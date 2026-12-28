# Spec Delta

## ADDED Requirements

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

## MODIFIED Requirements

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
