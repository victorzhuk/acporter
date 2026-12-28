# session-client-library Specification

## Purpose

A consumer in the workspace can drive daemon sessions from one library crate: the ten session operations, the early session identity, and the permission types, without the CLI or the supervisor.

## Requirements

### Requirement: Typed IPC client crate

The workspace SHALL provide the `acporter-client` library crate with the IPC frames, the endpoint discovery, the handshake, and the threaded client. The crate SHALL expose `agents`, `spawn`, `send`, `close`, `status`, `observe`, `cancel`, `interrupt`, `kill`, and `claim` without the CLI. Its public items SHALL keep the names and the behavior they had as private modules of the binary crate. The binary crate SHALL consume it as a path dependency. The crate SHALL NOT be published to a registry.

#### Scenario: The binary keeps its behavior

- **WHEN** the binary crate links the library crate instead of its private modules
- **THEN** every workspace test that passed before the extraction passes unchanged

#### Scenario: A consumer drives one session

- **WHEN** a consumer links the crate and sends `agents`, `spawn`, `send`, `close`, `status`, `observe`, `cancel`, `interrupt`, `kill`, and `claim` to the daemon
- **THEN** every call returns the reply that the binary's own client receives for the same request

#### Scenario: The lock file names one new package

- **WHEN** the workspace member list gains the crate
- **THEN** `Cargo.lock` gains exactly one package block and no dependency version changes

#### Scenario: A consumer names one crate for permission types

- **WHEN** a consumer answers a permission request through the crate
- **THEN** it names `Decision` and `Permission` from `acporter_client` and adds no dependency on `session`

### Requirement: Early handle capability

The daemon SHALL advertise `earlyHandle` in the hello reply. The client SHALL report the capability only when the reply carries the exact boolean `true`. A spawn on a daemon with the capability SHALL deliver the session identity before the first turn ends.

#### Scenario: The capability is exact

- **WHEN** the hello reply carries `earlyHandle` as `true`, as a non-boolean value, or not at all
- **THEN** the client reports true, false, and false

#### Scenario: A daemon without the capability

- **WHEN** the client connects to a daemon whose hello reply has no `earlyHandle`
- **THEN** a spawn still returns its terminal reply and delivers no `Started` frame

#### Scenario: The started frame survives a slow reader

- **WHEN** the operation queue of a spawn holds its cap of updates when the `Started` frame arrives
- **THEN** the client still delivers the `Started` frame

### Requirement: Blocking idle client demux

The idle demux thread SHALL block on socket reads without periodic timeouts and exit promptly on client drop, EOF, `ECONNRESET`, or `EPIPE`. `Client::connect` and `from_stream` SHALL bound partial-frame handshakes via `handshake_bounded`. `Client::drop` SHALL call `fail_all()` and verify real `demux` thread exit.

#### Scenario: Idle demux thread blocks until frame or close

- **WHEN** a `Client` stays connected with no frames arriving
- **THEN** its demux thread blocks in the socket read without 1-second timeout wakeups
- **AND** dropping the `Client` calls `fail_all()` and exits the `demux` thread within `< 100 ms` (verified via thread-exit flag or join, not `inner.dead`)
- **AND** `Client::connect` and `from_stream` reject trickling partial-frame handshakes at the handshake deadline
- **AND** disconnect wakes all pending operations without waiting for another frame

### Requirement: Progress opt-out capability

The daemon SHALL advertise `progressOptOut: true` via non-breaking `hello_reply_with`. `Client::progress_opt_out()` SHALL return `true` only for exact boolean `true`. Existing `Request` variants and `hello_reply` SHALL stay intact and the client SHALL negotiate support before invoking the opt-out encoder for Spawn or Send.

#### Scenario: Exact capability parsing

- **WHEN** the daemon `hello` reply carries `progressOptOut` as `true`, as a non-boolean value, or omits it
- **THEN** `Client::progress_opt_out()` returns `true`, `false`, and `false` respectively

#### Scenario: Legacy daemon compatibility

- **WHEN** a caller opts out of progress via `Client::request_with_progress(request, false)` against a daemon whose `hello` omits `progressOptOut`
- **THEN** the client omits `"progress"` on the wire so older daemons accept the request unchanged

#### Scenario: Opt-out reaches supporting daemon

- **WHEN** a caller invokes `Client::request_with_progress(request, false)` for Spawn or Send against a daemon advertising `progressOptOut: true`
- **THEN** the wire frame includes `"progress": false` and existing `Request::Spawn`/`Request::Send` literals keep compiling unchanged

#### Scenario: Progress field validation

- **WHEN** the daemon decodes a Spawn or Send request
- **THEN** omission or boolean true enables progress and boolean false disables it
- **AND** a non-boolean value or a progress field on another operation fails with `invalid_request`
- **AND** the client omits the field for every other operation

#### Scenario: Cursor frame reader preserves bounds

- **WHEN** `FrameReader` reads interleaved complete frames, partial frames split across timeouts, non-UTF-8 lines, and lines exceeding `MAX_FRAME`
- **THEN** it delivers the same frames and error outcomes as a draining buffer without shifting remaining bytes twice per frame

### Requirement: Signal-safe bounded IPC I/O

IPC frame readers and writers, `mcp` stdio framing, `gate` release reads, and `connect_attempt` SHALL retry `ErrorKind::Interrupted` without severing healthy connections or failing launches. Bounded reads SHALL recompute remaining time against the absolute deadline on each retry.

#### Scenario: Signal interrupts socket read or write

- **WHEN** `SIGHUP` interrupts a connection thread blocked on `SO_RCVTIMEO` or `SO_SNDTIMEO`
- **THEN** `FrameReader::read_chunk`, `skip_line`, and `write_frame_bounded` retry with remaining deadline time and keep the connection and active turns alive

#### Scenario: Signal interrupts gate or client connect

- **WHEN** `EINTR` interrupts `gate::released`, `mcp::read_line`, or `client::connect_attempt`
- **THEN** each retries cleanly until completion, EOF, or deadline expiration

### Requirement: Typed capability errors and write-failure fidelity

`acporter-client` SHALL expose typed capability errors (`spawnRole`, `spawnAgent`, `fleets`, `workerControl`, `peerMessaging`, `fleetMesh`) and gate `Interrupt`, `Kill`, and `Message` on `workerControl`. `Inner::write_frame` SHALL call `fail_all()` only on partial writes or broken sockets, never on zero-byte write timeouts.

#### Scenario: Distinct legacy capability errors

- **WHEN** a client sends an agent, fleet, worker-control, or mesh request to a daemon missing only that capability
- **THEN** `Client::require` refuses before writing and returns the matching typed capability error instead of collapsing every refusal to `role_unsupported`

#### Scenario: Zero-byte bounded write timeout keeps shared connection

- **WHEN** a 2-second bounded `agents` write expires with zero bytes written
- **THEN** `Inner::write_frame` returns timeout to that caller without aborting concurrent live turns on the shared `Client`

#### Scenario: Non-UTF-8 cwd and embedded NUL paths rejected safely

- **WHEN** `Request::Events` carries a non-UTF-8 `cwd` or `connect_addr` receives a path with an embedded NUL
- **THEN** the library returns a typed error without panicking or truncating the path

### Requirement: Private endpoint binding and safe frame routing

`Endpoint::bind` SHALL validate `XDG_RUNTIME_DIR` without following symlinks and require `mode & 0o7777 == 0o700`, open `acporter.lock` with `O_NOFOLLOW` verifying regular `0o600` file, probe stale sockets with a bounded non-blocking connect, and avoid exposing a world-accessible socket during bind. `client::route` and `deliver` SHALL fail closed on missing required `id` or unknown frame shapes.

#### Scenario: Symlinked runtime dir or lock rejected

- **WHEN** `XDG_RUNTIME_DIR` is a symlink or carries sticky/setgid bits, or `acporter.lock` is a symlink
- **THEN** `Endpoint::bind` fails without following or removing the target

#### Scenario: Saturated stale socket does not hang bind

- **WHEN** an existing socket has a full listen backlog with no lock holder
- **THEN** `Endpoint::bind`'s stale-socket probe returns within its connect timeout

#### Scenario: Malformed daemon frame closes client cleanly

- **WHEN** a daemon sends an `ok`, `update`, `session`, `permission`, or action-bearing `error` frame missing `id`, or an unrecognized JSON object
- **THEN** `client::route` calls `fail_all()` instead of silently dropping the frame
