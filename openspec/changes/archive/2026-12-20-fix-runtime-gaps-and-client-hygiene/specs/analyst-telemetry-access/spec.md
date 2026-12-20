# Spec Delta

## ADDED Requirements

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
