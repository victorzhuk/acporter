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

The idle demux thread SHALL block on socket reads without periodic timeouts. It SHALL exit promptly on client drop, EOF, `ECONNRESET` or `EPIPE`.

#### Scenario: Idle demux thread blocks until frame or close

- **WHEN** a `Client` stays connected with no frames arriving
- **THEN** its demux thread blocks in the socket read without 1-second timeout wakeups
- **AND** dropping the `Client` or closing the peer socket wakes and exits the demux thread within `< 100 ms`
- **AND** handshake and operation deadlines remain effective when a peer sends only a partial frame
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
