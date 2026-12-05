# Spec Delta — mcp-and-cli-session-access

## MODIFIED Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. MCP SHALL enforce input schemas for `acp_spawn`, `acp_send`, `acp_close`, and `acp_status`. Status SHALL report `model` as a confirmed name on the bounded safe local list or null. Legacy peers MAY omit it. Status SHALL add catalog `agent` or null. Spawn SHALL accept an agent or a source. No new handle fields SHALL appear. Other session results SHALL remain unchanged except `turnTelemetry`.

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

### Requirement: CLI result destinations

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged, except for additive `model`, `agent`, and `turnTelemetry` fields. The global `--json` prefix SHALL also select compact JSON for `agents`. The existing mirror command-specific JSON form remains separate. Fleet-scoped `agents` SHALL use the same global prefix.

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

#### Scenario: Fleet catalog JSON output

- **WHEN** the operator invokes `acporter --json agents --fleet NAME`
- **THEN** stdout contains the scoped catalog as one compact JSON value and a terminating newline

#### Scenario: Turn telemetry in JSON results only

- **WHEN** spawn or send completes a turn on redirected stdout, with the global `--json` prefix, or through MCP and IPC
- **THEN** the result carries the additive `turnTelemetry` object
- **AND** the same turn on a terminal prints today's output without turn telemetry

### Requirement: Advertised agents in the tool list

The bridge SHALL list eligible enabled agents and safe source names. It SHALL omit unqualified read-only bindings, model values, paths, and internal policy, including binding body paths and env keys. Discovery SHALL have a deadline and not block other requests. It SHALL return the static base list if the catalog is unavailable. Neither dynamic nor fallback lists SHALL be publicly cached. Descriptions SHALL fit 6,000 Unicode characters in complete lines and give the exact omitted count.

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

#### Scenario: Binding keys stay out of the tool list

- **WHEN** the daemon returns a catalog whose bindings carry `body` and `env` keys
- **THEN** the spawn tool description carries no body path and no env key name

## ADDED Requirements

### Requirement: Turn telemetry in session results

Successful spawn and send results SHALL carry `turnTelemetry`.
Single-handle status SHALL carry the last completed result at `sessions[0].turnTelemetry` if one exists. Terminal output SHALL remain unchanged. IPC, CLI JSON, and both MCP representations SHALL forward the object unchanged. Legacy peers MAY omit it.

#### Scenario: Send result telemetry

- **WHEN** a send completes a turn on a started worker
- **THEN** the CLI JSON and MCP send results carry that turn's `turnTelemetry` object with `spawnMs` null

#### Scenario: Telemetry in status

- **WHEN** status is requested for one handle after a turn ended with a worker stop reason
- **THEN** the result carries that turn's `turnTelemetry` object in both MCP representations and in CLI JSON

#### Scenario: One row in a list

- **WHEN** an unfiltered status request returns exactly one session
- **THEN** the row omits `turnTelemetry`. Only a request with a handle selects the retained object

#### Scenario: Legacy daemon without telemetry

- **WHEN** a client connected to a daemon without turn telemetry spawns, sends, or queries status
- **THEN** results omit `turnTelemetry`, the client accepts them, and every existing field is unchanged
