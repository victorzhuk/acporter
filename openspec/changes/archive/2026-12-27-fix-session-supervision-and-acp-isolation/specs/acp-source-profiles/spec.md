# Spec Delta

## ADDED Requirements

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
