## MODIFIED Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. MCP SHALL expose the corresponding acp_spawn, acp_send, acp_close, and acp_status tools with validated input schemas. Status SHALL add `model`: a source-confirmed display name on the bounded safe local list, or null. Legacy peers MAY omit it. Status SHALL add catalog `agent` or null. Spawn SHALL accept an agent or a source. No new handle fields SHALL appear. Other session results SHALL remain unchanged.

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

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without access to the daemon, a parent host, or a terminal. Invalid invocation SHALL return a command-specific diagnostic when the command is known. Command help SHALL include `board`, `swarm`, and `swarm-setup`. The mirror's existing command-specific `--json` form SHALL NOT introduce a global alias. Help SHALL include agent catalog and agent spawn syntax.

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

#### Scenario: Agent catalog help

- **WHEN** the operator requests help for `agents` or agent spawning
- **THEN** the CLI prints the applicable offline synopsis

### Requirement: CLI result destinations

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged, except for additive status `model` and `agent` fields. The global `--json` prefix SHALL also select compact JSON for `agents`. The existing mirror command-specific JSON form remains separate.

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

#### Scenario: Catalog JSON output

- **WHEN** the operator invokes `acporter --json agents`
- **THEN** stdout contains the complete catalog as one compact JSON value and a terminating newline

## ADDED Requirements

### Requirement: Advertised agents in the tool list

The bridge SHALL list eligible enabled agents and safe source names. It SHALL omit unqualified read-only bindings, model values, paths, and internal policy. Discovery SHALL have a deadline and not block other requests. It SHALL return the static base list if the catalog is unavailable. Neither dynamic nor fallback lists SHALL be publicly cached. Descriptions SHALL fit 6,000 Unicode characters in complete lines and give the exact omitted count.

#### Scenario: Catalog listed

- **WHEN** the daemon returns a catalog to the session bridge
- **THEN** the spawn tool description lists eligible agent names and descriptions and the safe source names

#### Scenario: Empty catalog

- **WHEN** no eligible agents exist but raw sources are available
- **THEN** discovery advertises the available raw source names

#### Scenario: Daemon unreachable

- **WHEN** the daemon cannot answer the catalog request
- **THEN** the bridge lists the base session tools without a catalog

#### Scenario: Discovery recovery

- **WHEN** the daemon recovers after a discovery timeout
- **THEN** fresh discovery returns current eligible entries instead of a cached fallback

#### Scenario: Unicode listing limit

- **WHEN** the eligible listing exceeds 6,000 characters
- **THEN** the bridge keeps complete Unicode lines and reports the exact number of omitted entries
