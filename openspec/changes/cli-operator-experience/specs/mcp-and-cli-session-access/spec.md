## ADDED Requirements

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without access to the daemon, a parent host, or a terminal. Invalid invocation SHALL return a command-specific diagnostic when the command is known.

#### Scenario: Root and command help

- **WHEN** the operator invokes `-h`, `--help`, `help`, `help COMMAND`, or `COMMAND -h` or `COMMAND --help` without extra operands
- **THEN** the CLI exits 0 with no stderr and prints the applicable synopsis on stdout

#### Scenario: Invalid invocation

- **WHEN** the operator omits the command, names an unknown command or help topic, or supplies invalid arguments
- **THEN** the CLI exits 2 with no stdout and gives a one-line diagnostic on stderr without raw terminal control characters

#### Scenario: Flag-looking data

- **WHEN** a prompt operand equals `--help` or a forwarded gate argument equals `--help` or `--json`
- **THEN** the CLI preserves that operand as data

### Requirement: CLI result destinations

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged.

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
