# Spec Delta

## ADDED Requirements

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

## MODIFIED Requirements

### Requirement: Blocking idle client demux

The idle demux thread SHALL block on socket reads without periodic timeouts and exit promptly on client drop, EOF, `ECONNRESET`, or `EPIPE`. `Client::connect` and `from_stream` SHALL bound partial-frame handshakes via `handshake_bounded`. `Client::drop` SHALL call `fail_all()` and verify real `demux` thread exit.

#### Scenario: Idle demux thread blocks until frame or close

- **WHEN** a `Client` stays connected with no frames arriving
- **THEN** its demux thread blocks in the socket read without 1-second timeout wakeups
- **AND** dropping the `Client` calls `fail_all()` and exits the `demux` thread within `< 100 ms` (verified via thread-exit flag or join, not `inner.dead`)
- **AND** `Client::connect` and `from_stream` reject trickling partial-frame handshakes at the handshake deadline
- **AND** disconnect wakes all pending operations without waiting for another frame
