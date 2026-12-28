# Spec Delta

## ADDED Requirements

### Requirement: Allowlisted analyst history and fallback replay

`history.rs` and `mask_history_for_analyst` SHALL validate disk-loaded `agent`, `controller`, `detector`, `rule`, `outcomes`, `tools`, and `evidence` keys against collector allowlists. `journal.rs` SHALL include `"fallback"` in `EVENT_KINDS`, allowlist fallback reason codes in `OUTCOMES`, and align `Accum::line` validation with `project_event` so unprojectable rows cannot break a query window.

#### Scenario: Catalog fallback does not brick events queries

- **WHEN** an agent falls back during a turn and a caller queries `acporter events` or `acp_events` covering that timestamp
- **THEN** replay returns the projected `"fallback"` event cleanly instead of failing with `journal_unavailable` or `expired_cursor`

#### Scenario: Tampered disk history fields sanitized before analyst output

- **WHEN** a history segment contains non-allowlisted `agent`, `controller`, `detector`, `rule`, or map keys
- **THEN** analyst history drops or nulls the unapproved fields instead of forwarding raw strings

### Requirement: Event query budget accounting and bridge parity

`Journal::replay` SHALL count fixed `events` reply wrapper bytes against the page budget, `PAGE_RESERVE` SHALL cover modern MCP framing plus `ID_LIMIT`, and `safe_source` SHALL have a length cap. `analyst.rs` and `telemetry_bridge.rs` SHALL match on `unknown_workspace`, `ConnectError::Refused`, empty `cwd`, `"non-negative span"` diagnostics, inverted `history` ranges, and `clean()` map keys.

#### Scenario: Large modern MCP events page stays within MAX_FRAME

- **WHEN** a caller queries `acp_events` over the modern MCP revision with maximum-length `id` and large low-quote `source` values
- **THEN** the encoded frame fits within `ipc::MAX_FRAME` without consuming a cursor for an oversized `-32603` error

#### Scenario: CLI and telemetry bridge agree on validation and errors

- **WHEN** a caller supplies `cwd: ""`, inverted `history` bounds (`from > to`), hits `unknown_workspace`, or receives `ConnectError::Refused`
- **THEN** both surfaces preserve the exact error code and reject invalid inputs before daemon contact

## MODIFIED Requirements

### Requirement: Bounded-cost journal appends and idle sleep

The writer SHALL track retained segments and bytes in memory without scanning the directory per append, recover synchronously before `Journal::build` returns, stop without AB-BA deadlock when the queue is full, and back off instead of polling at 1,000 Hz when an expired segment cannot be removed.

#### Scenario: Fast-path append without directory scans

- **WHEN** the writer appends observations within the active hour and below the journal byte cap
- **THEN** the writer updates retained byte accounting in memory without listing or repeatedly inspecting the journal directory per line
- **AND** rotation, retention expiry, cap pressure, and recovery still validate the directory and segments and reject unsafe paths

#### Scenario: Quiet idle writer with immediate drop wakeup

- **WHEN** no producer drops and no pending gaps exist
- **THEN** the idle journal writer sleeps until the next retention boundary or `Caps::idle_ceiling` without polling the filesystem every second
- **AND** a queue-full producer drop wakes the writer immediately to flush its gap envelope at the next available queue slot, before later observations
- **AND** fake-clock tests with a short `idle_ceiling` expire idle segments promptly without waiting for the production ceiling

#### Scenario: Loss during sleep or shutdown

- **WHEN** an oversized observation or a full queue causes loss without later traffic
- **THEN** a healthy writer attempts gap delivery within one second and drains accepted work in order on shutdown
- **AND** unavailable storage retains pending loss for recovery without a busy loop
- **AND** partial writes count actual bytes and rotate before the next append

#### Scenario: Queue-full stop completes without deadlock

- **WHEN** `Journal::stop()` runs while the 256-entry `CommandQueue` is full
- **THEN** `stop()` does not hold `self.producer` across `wait_space` while `Writer::next_wait()` locks it, drains pending loss and `Command::Stop`, and joins cleanly

#### Scenario: Unremovable expired segment backs off

- **WHEN** `fs::remove_file` fails on an expired journal segment or root validation fails
- **THEN** `next_wait` backs off to idle ceiling rather than waking at 1,000 Hz

#### Scenario: Immediate query after startup sees retained segments

- **WHEN** `events` runs immediately after `Journal::start` returns
- **THEN** synchronous `Writer::recover()` has already populated `prefix` and health state

## MODIFIED Requirements

### Requirement: Bounded replay descriptor reuse

Replay SHALL decode lines with a streaming visitor and skip time ranges only with verified bounds. Reopened segments SHALL compute true `max_at_ms` in `read_tail()` (or remain `bounds_unknown`). Emission SHALL open each selected segment once and fail closed on tampering or pruning.

#### Scenario: Reopened segment after clock step keeps pre-restart events visible

- **WHEN** the daemon restarts onto a clean non-empty segment and writes an older timestamp due to backward clock step
- **THEN** `rotate()` does not record a partial `VerifiedBounds`, and `replay()` still returns pre-restart events within `[request.from, old_at_ms]`

#### Scenario: Descriptor reuse within a replay page

- **WHEN** a replay emits up to 2,000 matching rows across retained hourly segments
- **THEN** replay validates and opens each distinct segment once during emission instead of once per row
- **AND** scan descriptors are not reused for emission so a segment removed, replaced, or turned unsafe between scan and emission still returns `expired_cursor` or `unavailable`
- **AND** replay skips closed segments below `from` only when their verified `max_at_ms < from`, never solely from filename timestamps

#### Scenario: Changed segment and frozen replay

- **WHEN** the segment changes identity, permissions or selected contents between scanning and completing emission
- **THEN** replay fails closed without returning a partial page
- **AND** legitimate appends beyond the frozen prefix remain invisible and do not invalidate the page

#### Scenario: Filtered gaps and rollback

- **WHEN** a closed segment has unknown or stale time bounds, or a clock rollback changes event order
- **THEN** replay scans uncertain ranges and preserves descending order, cursor ties and the original retention floor
- **AND** gaps contribute to coverage before row filtering, including unknown loss
- **AND** replay applies the same controller validation and private field projection as the existing analyst interface
