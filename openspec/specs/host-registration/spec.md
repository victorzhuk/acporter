# host-registration Specification

## Purpose

An operator can register and verify the local bridge for an explicitly selected parent host.

## Requirements

### Requirement: Host-aware setup

Setup SHALL support Pi, Codex, omp, dsh, agy, and droid, honor the selected profile, and print the registration of the absolute executable with stdio-bridge as a separate argument. Setup SHALL write no host settings. With `--verify` it SHALL report one enabled registration of that executable and the tools the bridge lists.

#### Scenario: Preview

- **WHEN** the operator runs setup for a host
- **THEN** the output states the command or entry that registers the absolute executable with `stdio-bridge` as a separate argument, the file the host reads, and the verify command, without modifying host settings

#### Scenario: Discovery

- **WHEN** the operator applies the printed registration and runs setup with `--verify` for each supported host
- **THEN** each host reports `registered` with the evidence of its readback and the bridge lists the session tools

#### Scenario: Already registered

- **WHEN** the effective registration already matches in a scope that setup verifies for that host
- **THEN** `--verify` reports `registered` without rewriting the configuration

#### Scenario: Refused registration

- **WHEN** the host holds no registration, a registration of another command, a disabled entry, or a file that is not valid JSON, TOML or YAML
- **THEN** `--verify` exits 1, names the file and the cause on stderr, and writes nothing

#### Scenario: Register a host that is also a source

- **WHEN** the operator registers omp, dsh or agy as a parent host while a trusted ACP source profile exists for that executable
- **THEN** `--verify` reports `registered` and the source still launches with its previously configured command, arguments and state settings

#### Scenario: agy readback

- **WHEN** `agy mcp add acporter <command> stdio-bridge` has run and `agy mcp list` reports the `acporter` row as enabled stdio with the registered command and `stdio-bridge`
- **THEN** `--verify` reports `registered`, and a `disabled` entry or a file that is not strict JSON makes it exit 1 without writing

#### Scenario: Droid effective registration

- **WHEN** the operator applies the P1-proven droid user registration and requests verification
- **THEN** setup verifies the user file, exact executable and arguments, enabled state, the native `connected user stdio` row, and bridge tools
- **AND** setup runs native readback from a neutral directory without writing host settings or launching the caller's project MCP servers

#### Scenario: Droid registration cannot be established

- **WHEN** a project or folder entry defines `acporter`, even with a matching launch
- **THEN** setup refuses verification before running native readback
- **AND** a connected row from a source other than `user` cannot establish registration

#### Scenario: Droid source and host

- **WHEN** the operator registers droid as a parent host with a trusted droid source profile
- **THEN** verification does not change the source command, arguments, or state settings

#### Scenario: Droid readback locale and deadline

- **WHEN** setup invokes droid readback
- **THEN** only that child receives `LC_ALL=C` and `LANG=C`
- **AND** the invocation has a deadline and requires the exact P1-observed state, not a connected-looking prefix

#### Scenario: Droid registration preview

- **WHEN** P1 establishes an accepted delimiter and exact stored launch
- **THEN** preview uses that exact delimiter and launch in the registration command
- **AND** preview names the effective destination and verification command
- **AND** an unproven form is not presented as verified

#### Scenario: Codex timeout preview

- **WHEN** the operator previews Codex setup
- **THEN** the output names `tool_timeout_sec = 1865` in the destination entry
- **AND** a profile preview explains that profile keys overlay base keys and missing keys remain from the base entry

#### Scenario: Codex timeout readback

- **WHEN** the effective Codex entry omits `tool_timeout_sec` or sets it below `1865`
- **THEN** `--verify` exits 1 and states the minimum timeout

### Requirement: Nested host startup

The broker SHALL prevent accidental recursive delegation and deny worker-addressed controls from its own workers.

#### Scenario: Child imports registration

- **WHEN** a supervised omp, dsh or agy child automatically loads acporter through its host configuration
- **THEN** it cannot start another broker session through that registration while independent parent calls still work

#### Scenario: Child requests worker-addressed control

- **WHEN** a broker-owned worker sends interrupt, kill, or message by snapshot worker id
- **THEN** the daemon returns `nested_control` and changes no session
- **AND** independent parent controls still work

#### Scenario: Droid child imports registration

- **WHEN** a droid-shaped nested fixture still inside its broker-owned worker cgroup reaches the same daemon as its parent and requests a spawn
- **THEN** the daemon returns `nested_spawn` without changing state
- **AND** an independent parent request to that endpoint succeeds
- **AND** failure to find the socket is not evidence of nested denial

#### Scenario: Droid child requests worker-addressed control

- **WHEN** a droid-shaped nested fixture still inside its broker-owned worker cgroup reaches that same daemon and requests interrupt, kill, or message by worker id
- **THEN** the daemon returns `nested_control` without changing state
- **AND** existing handle-addressed semantics and the worker environment allowlist remain unchanged
