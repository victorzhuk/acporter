# Spec Delta

## MODIFIED Requirements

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

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged, except for additive status `model` and `agent` fields. The global `--json` prefix SHALL also select compact JSON for `agents`. The existing mirror command-specific JSON form remains separate. Fleet-scoped `agents` SHALL use the same global prefix.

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

## ADDED Requirements

### Requirement: Fleet-scoped bridge discovery

The bridge SHALL scope catalog discovery to its configured fleet. It SHALL distinguish an unknown fleet from an unavailable catalog and SHALL NOT retry unscoped or cache discovery results.

#### Scenario: Fleet narrows advertisement

- **WHEN** a session bridge selects a fleet and the daemon returns its catalog
- **THEN** the spawn tool description lists only agents and sources permitted by that fleet
- **AND** it excludes disabled agents and unqualified read-only bindings

#### Scenario: Unknown fleet response

- **WHEN** the daemon answers a fleet-scoped catalog request with `unknown_fleet`
- **THEN** the bridge returns `unknown_fleet` for that call instead of listing the base tools

#### Scenario: Fleet catalog unavailable

- **WHEN** an offline or unsupported daemon cannot answer a fleet-scoped catalog request
- **THEN** the bridge lists only the static base session tools without a catalog
- **AND** it does not retry unscoped or cache the fallback

#### Scenario: Fleet discovery isolation

- **WHEN** discovery requests catalogs for different fleets or follows daemon recovery
- **THEN** each request uses fresh data and never exposes a cached list from another fleet
