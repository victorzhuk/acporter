# acp-source-profiles Specification

## Purpose

Operators can register compatible local ACP executables and select them by name for a session.

## Requirements

### Requirement: Named executable profiles

The daemon SHALL resolve built-in and user-defined sources through the same TOML profile model.

#### Scenario: Fourth source

- **WHEN** the registry is loaded with a fourth compatible ACP v1 stdio executable and that source is selected by name
- **THEN** the resolved launch settings start the specified executable with the literal argument vector without a rebuild

#### Scenario: Shipped profiles

- **WHEN** a caller selects agy, omp, dsh, or droid with its documented prerequisites available
- **THEN** the selected command starts in ACP mode and accepts session initialization

#### Scenario: Droid source

- **WHEN** a caller selects droid by name
- **THEN** the daemon starts `droid exec --output-format acp` with the literal argument vector and the source confirms protocol version 1

### Requirement: Trusted launch settings

The daemon MUST accept launch settings only from the trusted user registry and packaged defaults. It SHALL accept agent definitions only from the trusted user registry. It SHALL preserve argument boundaries and restrict inherited environment variables. It SHALL accept fleet definitions only from the trusted user registry.

#### Scenario: Unregistered source

- **WHEN** a caller submits a command line, unknown source name, or per-call executable override
- **THEN** the request fails before any process starts

#### Scenario: Argument fidelity

- **WHEN** a profile argument contains spaces or shell metacharacters
- **THEN** the child receives the literal argument as one value

#### Scenario: State and credentials

- **WHEN** two sessions run concurrently with a profile that requests isolated state and its required authentication inputs are available
- **THEN** both can authenticate using only approved inputs, and writes to one session's private state are absent from the other's

#### Scenario: Invalid registry

- **WHEN** the registry is malformed or writable by another user
- **THEN** startup fails with a diagnostic that omits secret values

#### Scenario: Agent bounds

- **WHEN** a registry defines more than 64 agents, more than 8 bindings for one agent, or more than 8 selections in one binding
- **THEN** startup rejects the registry before any worker starts

#### Scenario: Local agents without sources

- **WHEN** the trusted user registry defines agents without a `[sources]` table
- **THEN** the daemon parses agents and validates references after merging user overrides with packaged profiles

#### Scenario: Packaged agents or premature fleets

- **WHEN** a packaged profile defines an agent or fleet
- **THEN** startup rejects the definition

#### Scenario: Trusted local fleet

- **WHEN** the trusted user registry defines a valid fleet
- **THEN** startup accepts the fleet definition

#### Scenario: Invalid source name

- **WHEN** a registered source name contains a newline or control character
- **THEN** startup rejects the name before publication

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

### Requirement: Effective executable and controller alias resolution

The session crate SHALL resolve `systemd-run` and `systemctl` independently across `PATH`, verify executable bits using effective-user `access(X_OK)`, preserve the built-in `tern -> omp` alias unless explicitly overridden, exclude disabled agents from `IdentityApproval`, and honor TOML `[budgets]` when `ACPORTER_REVIEW_*` env vars are empty or invalid.

#### Scenario: Manager tools in different PATH directories

- **WHEN** `systemd-run` and `systemctl` reside in distinct directories on `PATH`
- **THEN** `Manager::connect` locates both executables successfully

#### Scenario: Foreign-owned executable without access

- **WHEN** a candidate executable has mode `0700` owned by another user
- **THEN** `launch::is_executable` and `manager::is_executable_file` reject it via `access(X_OK)` and continue searching `PATH`

#### Scenario: Built-in tern alias survives partial controllers config

- **WHEN** `[controllers.aliases]` configures an unrelated alias without overriding `tern`
- **THEN** `peer::host_name_with` still maps `tern` to `omp`

#### Scenario: Empty or invalid budget env does not suppress TOML

- **WHEN** `ACPORTER_REVIEW_MAX_ROUNDS=""` or `ACPORTER_REVIEW_WINDOW_SECS="0"` is set alongside `[budgets]` in TOML
- **THEN** `Limits::apply_registry` applies the TOML `[budgets]` values

#### Scenario: Sub-second stop timeout preserves deadline

- **WHEN** `Limits::stop_timeout` is a non-zero sub-second `Duration` (such as `500 ms`)
- **THEN** `Manager::start` emits `TimeoutStopSec=500ms` instead of truncating to `0s` (infinite)

#### Scenario: Disabled agents do not approve labels

- **WHEN** an agent sets `disabled = true`
- **THEN** `IdentityApproval::from_registry` omits that agent's binding labels
