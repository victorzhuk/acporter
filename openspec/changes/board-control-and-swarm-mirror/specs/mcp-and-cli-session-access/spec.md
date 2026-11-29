## MODIFIED Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. The MCP bridge SHALL expose the corresponding acp_spawn, acp_send, acp_close, and acp_status tools with validated input schemas. `acp_spawn.role` SHALL select only a source-advertised role or `@meta` model, never a Codex `mode`.

#### Scenario: First terminal result

- **WHEN** spawn completes its first prompt
- **THEN** the CLI or MCP caller receives the handle, assembled answer, and ACP stop reason

#### Scenario: Concurrent progress

- **WHEN** two independent turns interleave ACP updates
- **THEN** each caller receives only its own progress and terminal outcome

#### Scenario: Failed operation

- **WHEN** a valid tool invocation targets an expired handle
- **THEN** the caller receives an operation failure, with a nonzero CLI exit or a failed MCP tool result

#### Scenario: Mode is not a role

- **WHEN** the caller supplies a Codex mode as `acp_spawn.role`
- **THEN** the broker refuses the value before sending the first prompt
