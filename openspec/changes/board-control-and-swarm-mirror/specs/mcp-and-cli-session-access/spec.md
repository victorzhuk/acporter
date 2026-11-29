## MODIFIED Requirements

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without access to the daemon, a parent host, or a terminal. Invalid invocation SHALL return a command-specific diagnostic when the command is known. Command help SHALL include `board`, `swarm`, and `swarm-setup`. The mirror's existing command-specific `--json` form SHALL NOT introduce a global alias.

#### Scenario: Root and command help

- **WHEN** the operator invokes `-h`, `--help`, `help`, `help COMMAND`, or `COMMAND -h` or `COMMAND --help` without extra operands
- **THEN** the CLI exits 0 with no stderr and prints the applicable synopsis on stdout

#### Scenario: Invalid invocation

- **WHEN** the operator omits the command, names an unknown command or help topic, or supplies invalid arguments
- **THEN** the CLI exits 2 with no stdout and gives a one-line diagnostic on stderr without raw terminal control characters

#### Scenario: Flag-looking data

- **WHEN** a prompt operand equals `--help` or a forwarded gate argument equals `--help` or `--json`
- **THEN** the CLI preserves that operand as data

#### Scenario: Board and mirror command help

- **WHEN** an operator requests help for `board`, `swarm`, or `swarm-setup` without a daemon, parent host, or terminal
- **THEN** the CLI prints the applicable synopsis on stdout and exits 0 without stderr
- **AND** the existing `swarm --json` form remains command-specific and does not create a global alias

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. The MCP bridge SHALL expose the corresponding acp_spawn, acp_send, acp_close, and acp_status tools with validated input schemas. Status SHALL add `model`: a confirmed model display name on the bounded safe local list, or null if unconfirmed or unapproved. Legacy peers MAY omit it. No new handle fields SHALL appear. Other session results SHALL remain unchanged.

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

- **WHEN** a session confirmed a model selection whose display name is on the safe local approved model list
- **THEN** `acp_status` and CLI status report that name

#### Scenario: Unapproved model in status

- **WHEN** a confirmed model name is an unapproved path or no model is confirmed
- **THEN** status reports `model` as null and does not disclose the name

### Requirement: Confirmed spawn role

The CLI and MCP bridge SHALL accept an optional non-empty spawn role. A role-bearing spawn SHALL fail before the first prompt unless the daemon supports role selection and the source confirms the requested setting. The broker SHALL NOT retry without the role. A role SHALL select only a source-advertised role or an exact advertised model display name in flat options or an `@meta` group. Permission and mode controls SHALL NOT be selected as roles.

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

#### Scenario: Later catalog identity

- **WHEN** a later catalog adds optional agent identity
- **THEN** a raw spawn without role or agent retains its existing behavior

#### Scenario: Flat model selection

- **WHEN** the caller supplies the exact name of a flat `model` option
- **THEN** the broker applies its advertised value and requires source confirmation before sending the first prompt

#### Scenario: Mode and permission are not roles

- **WHEN** the caller supplies a mode or permission control as `acp_spawn.role`
- **THEN** the broker refuses the value before sending the first prompt

### Requirement: CLI result destinations

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged, except for the additive status `model` field.

#### Scenario: Terminal session lifecycle

- **WHEN** an operator spawns, sends, queries status, and closes a session from one workspace on a terminal
- **THEN** spawn displays the full handle and stop reason, and send displays the stop reason without a handle
- **AND** turns display the answer or an explicit empty-answer message
- **AND** status displays source, state, memory bytes, and CPU microseconds without a handle column
- **AND** unavailable readings differ from zero, empty status identifies the workspace as empty, and successful close confirms closure

#### Scenario: Machine output

- **WHEN** stdout is redirected or the operator invokes `acporter --json COMMAND` for spawn, send, status, or close
- **THEN** stdout contains one compact JSON value and one terminating newline with the existing fields and types

#### Scenario: Invalid JSON prefix

- **WHEN** the operator repeats the global prefix or applies it to an unsupported command
- **THEN** the CLI rejects the invocation with exit 2 before attempting the operation

#### Scenario: Mixed daemon status shapes

- **WHEN** terminal, redirected, explicit JSON, and MCP callers query newer and legacy peers
- **THEN** newer status includes the additive string or null `model`, legacy status may omit it, and no new handle field appears
