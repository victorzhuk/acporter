# host-registration Specification

## Purpose

An operator can register and verify the local bridge for an explicitly selected parent host.

## Requirements

### Requirement: Host-aware setup

Setup SHALL support Pi, Codex, omp, and dsh, honor the selected profile, and register an absolute executable with stdio-bridge as a separate argument.

#### Scenario: Preview

- **WHEN** the operator previews setup for a host
- **THEN** the output identifies its effective destination and proposed change without modifying host settings

#### Scenario: Discovery

- **WHEN** setup runs in a disposable profile for each supported host
- **THEN** each host discovers one effective acporter registration and lists its session tools

#### Scenario: Already registered

- **WHEN** the effective registration already matches, including through supported config imports
- **THEN** setup succeeds without adding another entry or rewriting the configuration

#### Scenario: Register a host that is also a source

- **WHEN** the operator registers omp or dsh as a parent host while a trusted ACP source profile exists for that executable
- **THEN** the host discovers the bridge and the source still launches with its previously configured command, arguments and state settings

### Requirement: Recoverable updates

Setup MUST preserve unrelated settings, verify recovery data before replacement, and protect concurrent edits during update and rollback.

#### Scenario: Name collision

- **WHEN** an existing acporter registration launches a different command
- **THEN** setup reports a conflict and preserves the entry

#### Scenario: Interrupted update

- **WHEN** verification fails after a registration change
- **THEN** setup restores the verified previous state if its own write is still current

#### Scenario: Concurrent edit

- **WHEN** the configuration changes between inspection and replacement or rollback
- **THEN** setup stops without overwriting the intervening edit and identifies the affected destination

### Requirement: Nested host startup

The broker SHALL prevent accidental recursive delegation from its own workers when they discover a parent registration.

#### Scenario: Child imports registration

- **WHEN** a supervised omp or dsh child automatically loads acporter through its host configuration
- **THEN** it cannot start another broker session through that registration while independent parent calls still work
