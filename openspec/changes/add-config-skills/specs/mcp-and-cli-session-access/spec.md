# Spec Delta

## MODIFIED Requirements

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without the daemon, a parent host, or a terminal. Invalid invocation SHALL return a command-specific diagnostic when the command is known. Help SHALL cover board and mirror commands, agent catalog and spawn, fleet selection, analyst commands, telemetry registration, and offline config check. The mirror's existing command-specific `--json` form SHALL NOT introduce a global alias.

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

#### Scenario: Config check help

- **WHEN** the operator invokes `config -h`, `config --help`, `config check -h`, `config check --help`, `help config`, or `help config check`
- **THEN** the CLI prints the same offline help page on stdout and exits 0 with no stderr
- **AND** the page shows `acporter config check [--file PATH]`, the global JSON form, and the calling-process PATH limitation

## ADDED Requirements

### Requirement: Config check result destinations

The CLI SHALL accept only the global `--json` prefix for configuration checks. It SHALL preserve the predecessor CLI help and result contracts.

#### Scenario: Config JSON output

- **WHEN** the operator invokes `acporter --json config check [--file PATH]`
- **THEN** stdout contains one compact JSON value and one terminating newline
- **AND** a valid check exits 0 and an invalid, untrusted, or explicitly missing file exits 1
- **AND** stderr is empty in both cases

#### Scenario: Config human output

- **WHEN** the operator invokes `acporter config check [--file PATH]`
- **THEN** success writes the agent table, sources, fleets, telemetry export, and warnings to stdout with no stderr
- **AND** failure exits 1 with no stdout and writes `acporter: config check: <text>` on stderr

#### Scenario: Config invalid invocation

- **WHEN** an operator repeats `--json`, places it after the command, or supplies invalid arguments
- **THEN** the CLI exits 2 before connecting and preserves the predecessor usage diagnostic contract
- **AND** a config usage error writes `acporter: invalid arguments. Usage: acporter config check [--file PATH]. See 'acporter config --help'.` on stderr with no stdout
- **AND** the global JSON scope diagnostic lists `config`
