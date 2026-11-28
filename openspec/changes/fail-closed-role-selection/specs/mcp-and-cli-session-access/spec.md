## ADDED Requirements

### Requirement: Confirmed spawn role

The CLI and MCP bridge SHALL accept an optional non-empty spawn role. A role-bearing spawn SHALL fail before the first prompt unless the daemon supports role selection and the source confirms the requested setting. The broker SHALL NOT retry without the role.

#### Scenario: Legacy daemon

- **WHEN** a caller explicitly requests a role and the connected daemon does not advertise role support
- **THEN** the caller receives a failure and the client sends no spawn request
- **AND** an ordinary spawn can still use that daemon

#### Scenario: Confirmed source selection

- **WHEN** the source advertises the role directly or through an `@meta` model option and confirms the selected value for the corresponding config ID
- **THEN** the broker sends the initial prompt and returns the ordinary spawn result

#### Scenario: Unavailable or unconfirmed selection

- **WHEN** the source does not advertise the requested role or does not confirm the selected value
- **THEN** spawn fails, the worker is reclaimed, and the source receives no prompt

#### Scenario: No role requested

- **WHEN** a caller omits the role
- **THEN** the broker sends the initial prompt without changing the source's configuration
