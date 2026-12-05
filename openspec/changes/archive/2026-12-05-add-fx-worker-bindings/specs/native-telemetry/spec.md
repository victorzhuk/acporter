# Spec Delta — native-telemetry

## ADDED Requirements

### Requirement: Turn telemetry object

A successful spawn or send SHALL return `turnTelemetry` for every worker stop reason, including `cancelled`.
Single-handle status SHALL retain the last such object. The object SHALL carry `spawnMs`, `firstUpdateMs`, `turnMs`, `cpuUsec`, `memoryBytes`, `usageSource`, and `usage`. An unavailable measurement SHALL be null. A measured zero SHALL remain numeric zero. Fault results, listing rows, and status before such a turn SHALL omit it.

#### Scenario: Telemetry in status

- **WHEN** status is requested for one handle after a turn ended with a worker stop reason
- **THEN** the result carries that turn's `turnTelemetry` object

#### Scenario: A send is busy or fails

- **WHEN** a later send is busy or returns a recoverable worker error
- **THEN** status for the handle retains the last completed result
- **AND** successful completion publishes one complete replacement before another send can start
- **AND** a new session starts with no retained turn or cost

#### Scenario: Status before a turn

- **WHEN** status is requested for one handle before any turn ends with a worker stop reason
- **THEN** the result omits `turnTelemetry`

#### Scenario: Cancelled turn

- **WHEN** a turn ends with the worker stop reason `cancelled`
- **THEN** the result carries `turnTelemetry`

#### Scenario: Fault result

- **WHEN** a turn ends in a daemon fault such as a timeout, an abort, an output limit, or a protocol error
- **THEN** the result is today's error frame without `turnTelemetry`

#### Scenario: Unavailable resource sample

- **WHEN** the daemon cannot read the worker CPU time or memory for a turn
- **THEN** that field is null and is never reported as zero

### Requirement: Turn timing and resource measures

A cold turn SHALL report startup-to-ready milliseconds in `spawnMs`. A warm turn SHALL report null there.
`turnMs` SHALL measure admission to completion. `firstUpdateMs` SHALL measure admission to the first message, thought or tool update for the active session, or be null.
All durations SHALL be whole monotonic milliseconds. `cpuUsec` SHALL report unit CPU at cold completion or the warm turn delta.
`memoryBytes` SHALL sample `memory.current` at completion.

#### Scenario: Cold turn timing

- **WHEN** a cold spawn completes its first prompt with agent message updates
- **THEN** `spawnMs`, `firstUpdateMs`, and `turnMs` are present and `turnMs` is at least `firstUpdateMs`

#### Scenario: Warm turn timing

- **WHEN** a send completes a turn on a started worker
- **THEN** `spawnMs` is null and `turnMs` covers that turn alone

#### Scenario: Warm CPU baseline

- **WHEN** warm admission samples 100 microseconds and completion samples 137
- **THEN** the turn reports 37, and equal samples report zero
- **AND** a missing sample or decreasing counter yields null only for CPU

#### Scenario: Turn without agent activity

- **WHEN** a turn emits only `usage_update` and session metadata
- **THEN** `firstUpdateMs` is null and the other timing fields follow the cold or warm rule

### Requirement: Turn telemetry boundary

The daemon SHALL exclude per-turn objects from listings, snapshots, history, journal, analyst, board and OTLP.
Terminal session output and aggregate distributions, including message-only `FirstAnswer`, SHALL retain their existing formats and semantics.
Top-level status SHALL report current memory and cumulative CPU. Generic usage progress SHALL keep its existing shape.

#### Scenario: Telemetry stays out of listing rows and terminal output

- **WHEN** a caller lists handles or runs a session command on a terminal without the global `--json` prefix
- **THEN** no `turnTelemetry` object appears and the output equals today's

#### Scenario: Telemetry is not persisted or exported

- **WHEN** a turn with `turnTelemetry` completes and a caller reads snapshots, history, analyst output, or OTLP payloads
- **THEN** none carries the per-turn `turnTelemetry` object
- **AND** existing usage progress carries only its kind and never the context counts or cost

### Requirement: Turn usage attribution

Only valid updates for the active ACP session between its prompt request and terminal response SHALL count.
The last valid update SHALL supply unsigned 64-bit JSON integers `contextUsed` and `contextSize` from `used` and `size`.
With such an update, `usageSource` SHALL be `acp_context` and `usage` SHALL contain only those counts and `cost`.
Otherwise `usageSource` SHALL be `none` and `usage` null. Session context SHALL NOT populate turn-token fields.

#### Scenario: Reported usage mapped

- **WHEN** a turn receives two valid updates for its session
- **THEN** the result contains the last context counts and the latest reported cumulative cost
- **AND** a reported zero count or zero amount stays zero

#### Scenario: Timing without usage

- **WHEN** a turn carries no valid usage update, even after an earlier turn reported a cost
- **THEN** `usageSource` is `none`, `usage` is null, and timing and resource measurements are independent

#### Scenario: Invalid or foreign update

- **WHEN** an update has missing, negative, fractional or overflowing counts, or a malformed non-null cost
- **THEN** the daemon ignores the whole update and preserves earlier valid data
- **AND** a missing or foreign session ID, a pre-prompt update, or a queued update after the terminal response cannot supply this turn's metrics

### Requirement: Bounded cumulative session cost

The daemon SHALL retain the last valid non-null cost reported during a prompt for the same ACP session.
Before the first such report, `usage.cost` SHALL be null.
A cost SHALL project only a finite numeric `amount` and a nonempty control-free `currency` of at most 64 UTF-8 bytes.
A missing or null v1 cost SHALL preserve the retained value. Monetary and other reported units such as `credits` are valid.

#### Scenario: Omitted or null cost

- **WHEN** a valid update omits cost or supplies null after a previous update of this session reported a cost
- **THEN** the new context counts take effect and the last non-null cost is retained
- **AND** another session never inherits that cost

#### Scenario: Bounded cost projection

- **WHEN** a worker supplies a 65-byte currency string or an oversized metadata field
- **THEN** the oversized currency invalidates the update and extra metadata is never copied into the result
- **AND** a valid 64-byte currency fits the projection, and a malformed update alone never fails the turn
