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
