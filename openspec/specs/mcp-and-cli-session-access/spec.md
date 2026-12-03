# mcp-and-cli-session-access Specification

## Purpose

CLI users and MCP hosts can submit turns, observe progress, and decide permissions through one local session service.

## Requirements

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

### Requirement: MCP revision compatibility

The bridge SHALL support the lifecycle and error envelopes of revisions 2025-11-25 and 2026-07-28 over stdio.

#### Scenario: Handshake client

- **WHEN** a 2025-11-25 client initializes, signals readiness, and lists tools
- **THEN** the negotiated capabilities and tool schemas allow a call

#### Scenario: Per-request version

- **WHEN** a 2026-07-28 client calls server/discover or sends a supported versioned tools/list directly
- **THEN** the bridge answers each request under that revision

#### Scenario: Invalid protocol message

- **WHEN** a caller sends an unknown RPC method with an ID
- **THEN** the bridge returns the JSON-RPC method-not-found error with the matching ID

#### Scenario: Transport fault

- **WHEN** the daemon disconnects during a turn
- **THEN** the waiting caller receives a failure and the bridge never retries the prompt automatically

### Requirement: Daemon identity on local IPC

The daemon SHALL identify its running build version during IPC negotiation so local callers can verify which installed build answered.

#### Scenario: Candidate readiness probe

- **WHEN** a local readiness probe negotiates IPC and requests status
- **THEN** it receives the running daemon's build version independently of the IPC revision, even when no sessions exist

### Requirement: Permission routing

Each permission decision MUST be tied to one pending action and the originating caller. Only an explicit eligible human choice SHALL authorize it.

#### Scenario: Interactive decision

- **WHEN** an ACP worker requests permission during a turn with an interactive CLI or eligible MCP host
- **THEN** the caller sees the action and choices and its selection is returned to that worker once

#### Scenario: Modern continuation

- **WHEN** a 2026-07-28 host answers an input_required result and repeats the continuation
- **THEN** the first valid answer resumes the pending turn and replay cannot dispatch another decision or prompt

#### Scenario: No decision

- **WHEN** the caller declines, cannot display the request, times out, disconnects, or supplies an expired decision
- **THEN** the action receives no authorization and cannot wait indefinitely

#### Scenario: Concurrent decisions

- **WHEN** two eligible responses to the same permission request arrive concurrently
- **THEN** exactly one response can select an option and the worker receives only that decision

#### Scenario: Decision from another caller

- **WHEN** a different caller supplies the pending action's continuation before its expiry
- **THEN** the bridge rejects it and the originating caller can still answer before the deadline

### Requirement: Cancellation and bounded streams

The bridge and daemon SHALL bound input and output and remain responsive to cancellation while a prompt runs.

#### Scenario: Abandoned spawn

- **WHEN** the caller disappears before first-handle handoff completes
- **THEN** the turn is cancelled and its unclaimed worker is reclaimed within the cleanup deadline

#### Scenario: Backpressure

- **WHEN** a slow reader fills its output budget or submits an oversized frame
- **THEN** that connection is terminated or receives a bounded failure while unrelated callers continue

#### Scenario: Follow-up cancelled

- **WHEN** a parent cancels a running follow-up with an outstanding permission request
- **THEN** the pending decision is cancelled and the worker either acknowledges cancellation or is terminated at the deadline

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without the daemon, a parent host, or a terminal. Invalid invocation SHALL return a command-specific diagnostic when the command is known. Help SHALL cover board and mirror commands, agent catalog and spawn, fleet selection, analyst commands, and telemetry registration. The mirror's existing command-specific `--json` form SHALL NOT introduce a global alias.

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

#### Scenario: Fleet selection help

- **WHEN** the operator requests help for fleet selection on `agents`, `spawn`, `stdio-bridge`, or setup
- **THEN** the CLI prints the applicable offline synopsis including the single global `--json` prefix where supported

#### Scenario: Analyst command help

- **WHEN** the operator requests root help or help for `telemetry`, `history`, `events`, `telemetry-bridge`, or telemetry setup
- **THEN** offline help lists the applicable command and its options
- **AND** existing help topics and flag-looking prompt data remain unchanged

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

### Requirement: Analyst CLI result destinations

The CLI SHALL use the existing global JSON prefix contract for telemetry, history and events without changing existing commands.

#### Scenario: Analyst JSON output

- **WHEN** the operator invokes `acporter --json telemetry --all`, `acporter --json history` or `acporter --json events`
- **THEN** stdout contains one compact JSON value followed by a newline
- **AND** analyst results use the safe projection on terminal and redirected stdout

#### Scenario: Analyst invalid invocation

- **WHEN** the operator repeats `--json`, places it after the command, or supplies invalid arguments
- **THEN** the CLI exits 2 before connecting to the daemon

### Requirement: CLI interactive output isolation

The CLI SHALL send progress only to terminal stderr and prompt for permission on the controlling terminal. Terminal display SHALL neutralize control characters in external text and preserve line feeds within answer text.

#### Scenario: Permission with redirected result

- **WHEN** a turn requests permission while the caller has a controlling terminal and redirects stdout
- **THEN** the terminal displays the request, numbered choices, and cancel action separately from stdout
- **AND** the chosen permission ID applies only to the pending action
- **AND** stdout contains only the compact JSON result

#### Scenario: Hostile display text

- **WHEN** an external title, label, or option contains terminal control characters
- **THEN** its displayed text cannot move the cursor or create a new choice line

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
