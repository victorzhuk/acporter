# Spec Delta — acp-source-profiles

## ADDED Requirements

### Requirement: Binding env in the launch environment

The released worker SHALL receive the selected binding's literal env after source env and before state env.
The daemon SHALL keep literals out of manager-client environments, command arguments and diagnostics.
It SHALL preserve the current environment for launches without binding env. Only trusted registry bindings can supply these settings.

#### Scenario: Binding env order

- **WHEN** a launch carries a source env, a binding env, and a state env
- **THEN** the worker receives all three after the existing release and isolation checks
- **AND** spaces, dollar signs, quotes and Unicode reach the worker literally

#### Scenario: No binding env

- **WHEN** the selected binding has no env table
- **THEN** the child environment equals today's environment set

#### Scenario: Concurrent agents on one source

- **WHEN** two agents bind different literal values to the same worker variable and raw spawn selects the same source
- **THEN** each worker receives its own value, and the raw worker receives no binding value
- **AND** the daemon and manager clients retain their original environment

#### Scenario: Caller attempts a launch override

- **WHEN** an MCP caller supplies binding `env` or `body` to `acp_spawn`
- **THEN** the bridge rejects the unsupported argument before contacting the daemon
- **AND** extra fields on a direct IPC spawn cannot override the trusted binding

#### Scenario: Incomplete worker release

- **WHEN** a release containing binding env is truncated, malformed, oversized or cancelled before completion
- **THEN** the gate launches no source and the supervisor reclaims the unit and private state
- **AND** a complete release consumes only its payload and leaves subsequent ACP bytes for the worker
