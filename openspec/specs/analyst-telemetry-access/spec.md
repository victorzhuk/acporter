# analyst-telemetry-access Specification

## Purpose

Analysts can inspect content-free local workload measurements and retained events without controlling sessions.

## Requirements

### Requirement: Read-only telemetry bridge

The system SHALL offer a separate read-only telemetry bridge for snapshots, history and events.

#### Scenario: Tool list

- **WHEN** a client lists bridge tools
- **THEN** the bridge lists exactly `acp_telemetry`, `acp_history` and `acp_events`, each with `readOnlyHint: true` and a typed input schema

#### Scenario: Legacy handshake

- **WHEN** a legacy client initializes the telemetry bridge
- **THEN** the bridge completes the legacy handshake before accepting requests

#### Scenario: Modern per-request protocol

- **WHEN** a modern client sends a valid request with the required protocol version
- **THEN** the bridge handles the request without a legacy handshake

#### Scenario: Session tool refused

- **WHEN** a client calls a session tool through the telemetry bridge
- **THEN** the bridge returns an unknown tool error without contacting the daemon

#### Scenario: Daemon unavailable

- **WHEN** a client requests telemetry while the daemon is unavailable
- **THEN** the bridge returns `daemon_unavailable`

#### Scenario: Malformed input

- **WHEN** a tool call contains an unknown field or a non-integer integer field
- **THEN** the bridge rejects the call before contacting the daemon

### Requirement: Command-line telemetry reads

The command line SHALL expose live snapshots, minute history and event queries with explicit workspace scope and machine-readable output.

#### Scenario: Scope and JSON output

- **WHEN** a caller uses `acporter --json telemetry`, `acporter --json history` or `acporter --json events` with `--all` or `--workspace PATH`
- **THEN** the command prints the scoped reply value as one compact JSON line

#### Scenario: Default scope

- **WHEN** a caller omits scope flags
- **THEN** the command queries the current directory

#### Scenario: Invalid query

- **WHEN** a caller supplies incompatible scope flags or malformed filters
- **THEN** the command reports a usage error and exits 2 before daemon connection
- **AND** an unavailable daemon produces a nonzero operational error

### Requirement: Event journal

The daemon SHALL persist content-free published observations in a private, bounded journal without blocking turns on storage failure.

#### Scenario: Persisted and bounded

- **WHEN** observations are published
- **THEN** the daemon appends typed allowlisted observations to owned private hourly segments and retains at most three days and 64 MiB including the active segment

#### Scenario: Retention pruning

- **WHEN** either journal retention bound is reached
- **THEN** the daemon rotates before crossing the byte cap and prunes the oldest eligible closed segments first

#### Scenario: Truncated tail

- **WHEN** a crash truncates the last journal line
- **THEN** the reader skips that line, reports a gap and rotates or recovers before the next append

#### Scenario: Writer failure

- **WHEN** the writer queue overflows or journal storage fails
- **THEN** telemetry reports the gap or degraded state and worker turns continue

#### Scenario: Safe segments

- **WHEN** a journal directory is foreign-owned, unsafe or a symlink, or a segment is foreign-owned, unsafe, a symlink or not a regular private file
- **THEN** the writer rejects it before opening and never truncates or deletes a foreign path
- **AND** replay and pruning accept only owned private regular segments

#### Scenario: Idle and full storage

- **WHEN** the active segment reaches the cap, storage is full, the clock moves backward, or no traffic follows a dropped event
- **THEN** retention runs at startup and while idle, the hard byte limit remains enforced, and drops are counted if it cannot be met
- **AND** ordered pending gaps flush on recovery or clean shutdown even without a later normal event
- **AND** bounded queue, line size and scan memory protect sibling turns
- **AND** journal health is distinct from history health and public `lastError` omits raw paths

#### Scenario: Gap envelope

- **WHEN** observations or crash recovery report loss
- **THEN** each gap uses `kind:"gap"`, `at`, `instance`, `seq`, and `measure:{afterSeq,lost}`
- **AND** unknown crash loss uses null, and scoped coverage never reveals other workspace identities
- **AND** coverage includes the gap even when a kind filter hides its row

#### Scenario: Private payloads

- **WHEN** recognizable markers occur in prompts, answers, tool or permission arguments, credentials, configuration values, paths, handles or errors
- **THEN** those markers do not occur in analyst primary or error payloads, journal bytes, detector input or OTLP
- **AND** analyst text and JSON use opaque workspace keys, approved labels and numeric measures without path suffixes
- **AND** `cwd` is only a query input and local board behavior is unchanged

### Requirement: Event queries

The daemon SHALL support bounded, filtered event queries with scoped pagination.

#### Scenario: Window limit

- **WHEN** an event query spans more than 24 hours
- **THEN** the daemon rejects it with `an events window spans at most 24 hours`

#### Scenario: Newest first with cursor

- **WHEN** a valid event query returns more results than its limit
- **THEN** the daemon orders events by timestamp, instance and sequence descending and supplies a cursor for the next page
- **AND** the first page freezes a high-water mark so concurrent appends cannot duplicate or skip ties

#### Scenario: Foreign cursor rejected

- **WHEN** a caller uses a cursor from another scope, filter or daemon instance
- **THEN** the daemon returns `foreign_cursor` for scope, filter or operation mismatch without consuming the valid original cursor
- **AND** an unavailable, consumed or evicted token returns `expired_cursor`

#### Scenario: Invalid request

- **WHEN** a request without a cursor omits `from`, supplies a limit outside 1 through 2000, an unknown field, both scope selectors, or mixed paging modes
- **THEN** the daemon rejects the request before scanning
- **AND** the default limit is 500
- **AND** continuations repeat the normalized scope and filters but omit time and limit

#### Scenario: Event time and identity

- **WHEN** an events query specifies a range
- **THEN** `from`, `to` and `retainedFrom` use Unix milliseconds and the interval is `[from,to)` with `to` defaulting to request-time now
- **AND** an empty interval returns no events and negative, inverted, nonintegral or over-24-hour intervals are rejected before scanning
- **AND** history ranges use Unix minutes
- **AND** worker filtering requires `instance`, and two workers numbered 1 in different daemon instances remain distinct
- **AND** source, agent, controller and window queries remain available across runs

#### Scenario: Cursor capacity and byte limit

- **WHEN** the shared cursor table creates a continuation
- **THEN** it stores operation, daemon, normalized scope, filters, range, high-water mark and position in at most 256 active tokens
- **AND** entropy failure refuses token creation
- **AND** each complete response respects the 1 MiB IPC frame and bridge framing as well as the row limit
- **AND** paging 2,000 large rows preserves all rows without duplication

#### Scenario: Version and evidence

- **WHEN** a query returns observations from multiple daemon instances
- **THEN** version 1 remains unchanged and added fields are nullable
- **AND** events include instance and sequence and historical evidence includes its minute

### Requirement: Telemetry bridge registration

The setup command SHALL print instructions for a separate telemetry bridge registration and verify its read-only interface without writing host settings.

#### Scenario: Setup instruction

- **WHEN** a caller runs `setup <host> --telemetry`
- **THEN** setup prints instructions for the operator to register server `acporter-telemetry` with argument `telemetry-bridge` and does not write host settings

#### Scenario: Verification

- **WHEN** the telemetry registration matches and its bridge lists exactly the three read-only telemetry tools
- **THEN** setup reports the registration as verified only after proving the effective name and exact argv and probing that launch for the expected bridge identity and tools
- **AND** native readback confirms the expected registration and configuration layer where the host exposes them, and confirms exact argv where it reports the launch
- **AND** when native readback omits the launch or is unavailable by design, setup proves the exact argv from the effective configuration and rechecks that evidence before reporting success

#### Scenario: Invalid registration

- **WHEN** the registration differs, the bridge is unavailable, or the tool list differs
- **THEN** setup verification exits nonzero

#### Scenario: Fleet conflict

- **WHEN** a caller combines `--telemetry` with `--fleet`
- **THEN** setup reports a usage error without changing registration

#### Scenario: Registration handoff

- **WHEN** setup previews, classifies, reads back and verifies a telemetry registration on any of the six hosts
- **THEN** preview, classification and bridge probing use the same exact registration name and argv, and readback verifies that launch with the evidence the host exposes
- **AND** the printed verification command repeats the selected profile and telemetry mode
- **AND** profile overlays, timeouts, effective imports, inactive entries and sibling server entries remain intact
- **AND** bare, matching and mismatched registrations are distinguished without modifying host settings

#### Scenario: Independent read-only protocols

- **WHEN** either supported MCP revision initializes the telemetry bridge
- **THEN** session and analyst server identities remain independent
- **AND** exactly three typed tools have the required read-only annotations
- **AND** no session operation is dispatched and no operation mutates state
- **AND** a failed scoped read never falls back to all workspaces

### Requirement: Persistent telemetry bridge connection

Consecutive calls to the read-only telemetry bridge SHALL reuse one persistent daemon connection and allow at most one reconnect within the call deadline.

#### Scenario: Persistent daemon connection reuse

- **WHEN** a client issues consecutive `acp_telemetry`, `acp_history`, and `acp_events` calls
- **THEN** the bridge reuses the existing live daemon connection without opening a new socket or demux thread per call
- **AND** after a daemon restart closes the socket, the bridge retries a first-page read once with the original arguments

#### Scenario: Lost continuation reply

- **WHEN** the connection fails after a single-use cursor might have reached the daemon
- **THEN** the bridge reports the transport failure without replaying the cursor or restarting pagination
- **AND** timeouts, daemon faults and expired cursors receive no retry
- **AND** a subsequent independent read can establish a fresh connection

### Requirement: Configured controller replay validation

Journal replay validation SHALL accept only controller labels (including `zcode`) matching `[a-z][a-z0-9-]{0,63}` while continuing to reject path-like, control-bearing, whitespace-containing, or oversized controller strings.

#### Scenario: Configured controller names survive journal replay after removal

- **WHEN** `[controllers]` configures an additional host such as `zcode` and events carry `controller: "zcode"` before a reload removes it
- **THEN** `events` replay preserves `"controller": "zcode"` and `--controller zcode` returns the matching rows
- **AND** unsafe path-like, control-bearing, non-slug, or oversized controller strings null out cleanly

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
