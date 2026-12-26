# verified-linux-release Specification

## Purpose

Operators can verify and install a tagged Linux release and inspect reproducible size and timing evidence.

## Requirements

### Requirement: Tagged release integrity

The release SHALL publish a stripped static x86_64-unknown-linux-musl executable with verifiable repository and tag provenance.

#### Scenario: Verify before replacement

- **WHEN** a downloaded artifact is corrupt, belongs to another release, or lacks required verification evidence
- **THEN** installation fails before changing the binary, unit, or service state

#### Scenario: Static binary

- **WHEN** the release is assembled
- **THEN** evidence identifies the target, exact byte count and absence of a dynamic interpreter or required shared objects

### Requirement: Recoverable service install

Installation SHALL preserve the previous binary, unit and activation state until the installed service passes a bounded readiness check. Host registration SHALL require explicit setup.

#### Scenario: Healthy install

- **WHEN** the verified release is installed for a user with a supported systemd manager
- **THEN** the user service answers an IPC request and host registrations are unchanged

#### Scenario: Failed upgrade

- **WHEN** the candidate service fails readiness
- **THEN** the installer restores verified prior files and activation state if still current and reports the failure

#### Scenario: Previous daemon answers

- **WHEN** the socket answers status but the responding daemon reports a different build version than the verified candidate
- **THEN** readiness fails and the installer enters the same guarded recovery path as a startup failure

#### Scenario: Changed during recovery

- **WHEN** an operator edits an installed file before rollback
- **THEN** rollback leaves that edit in place and identifies the unresolved recovery step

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

### Requirement: Executable identity in acceptance

Release acceptance SHALL execute the verified candidate in each scenario that invokes acporter and identify it by SHA-256. Publication SHALL require the default workspace tests to pass.

#### Scenario: The harness checkout advances beyond the tag

- **WHEN** host registration, isolation, or nested scenarios run against a published tag
- **THEN** daemon, client, and bridge invocations use the verified asset and the report requires scenario evidence
