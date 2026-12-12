# mcp-and-cli-session-access Delta Specification

## MODIFIED Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. MCP SHALL enforce schemas for `acp_spawn`, `acp_send`, `acp_close`, and `acp_status`. Status SHALL report `model` per `native-telemetry`'s Published worker identity requirement. Legacy peers MAY omit `model`. Status SHALL report catalog `agent` or `null`. Spawn SHALL accept an agent or a source. The operations SHALL add no handle fields. Other session results SHALL remain unchanged except `turnTelemetry`.

#### Scenario: First terminal result

- **WHEN** spawn completes its first prompt
- **THEN** the CLI or MCP caller receives the handle, assembled answer, and ACP stop reason

#### Scenario: Concurrent progress

- **WHEN** two independent turns interleave ACP updates
- **THEN** each caller receives only its own progress and terminal outcome

#### Scenario: Failed operation

- **WHEN** a valid tool invocation targets an expired handle
- **THEN** the caller receives an operation failure, with a nonzero CLI exit or a failed MCP tool result

#### Scenario: Confirmed model in status

- **WHEN** a session confirms a model selection with a valid, locally approved label
- **THEN** `acp_status` and CLI status report the same published label as the worker snapshot row

#### Scenario: Default model in status

- **WHEN** a raw-source session uses an advertised default model with a valid, locally approved label
- **THEN** `acp_status` and CLI status report that label and `agent: null`

#### Scenario: Unapproved model in status

- **WHEN** the startup model is absent or every candidate fails local approval or label validation
- **THEN** `acp_status` and CLI status report `model` as `null` and omit the rejected candidates from their output

#### Scenario: Agent spawn

- **WHEN** a caller supplies an agent and prompt without a source
- **THEN** the daemon selects an eligible binding and returns the first terminal result

#### Scenario: Agent with role refused

- **WHEN** an `acp_spawn` request supplies both `agent` and `role`
- **THEN** the bridge returns `invalid_arguments` before contacting the daemon

#### Scenario: Missing source and agent

- **WHEN** an `acp_spawn` request supplies neither `source` nor `agent`
- **THEN** the bridge returns `invalid_arguments` before contacting the daemon

#### Scenario: Invalid agent spawn fields

- **WHEN** a request supplies an empty, duplicate, or conflicting field
- **THEN** the boundary rejects the request before daemon contact or worker startup

#### Scenario: Legacy daemon without agent support

- **WHEN** a caller sends an agent spawn through a client connected to a daemon without boolean true agent support
- **THEN** the client refuses the request before writing the spawn frame
