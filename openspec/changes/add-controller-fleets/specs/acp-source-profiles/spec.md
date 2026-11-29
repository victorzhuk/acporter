## MODIFIED Requirements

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
