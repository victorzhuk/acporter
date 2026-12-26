# Spec Delta

## MODIFIED Requirements

### Requirement: Performance evidence

The release report SHALL compare stripped size with 3,500,000 bytes and warm IPC with one millisecond under declared conditions. It SHALL distinguish worker startup, local message handling, and provider time.

#### Scenario: Repeatable measurement

- **WHEN** the release benchmark runs on the target architecture
- **THEN** the report gives sample counts, host, payload sizes, concurrency, percentile, size and separate cold and warm observations

#### Scenario: Missed target

- **WHEN** the stripped binary reaches 3,500,000 bytes or the reported warm p95 reaches one millisecond
- **THEN** the report marks the missed target and retains the measured value

#### Scenario: Packaged board and daemon

- **WHEN** a candidate containing the live board is measured
- **THEN** the report identifies that candidate's stripped bytes and warm-status p95 with collection active and its board attached
