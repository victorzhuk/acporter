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
