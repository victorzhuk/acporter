# Spec Delta

## ADDED Requirements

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
