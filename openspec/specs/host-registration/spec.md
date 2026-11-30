# host-registration Specification

## Purpose

An operator can register and verify the local bridge for an explicitly selected parent host.

## Requirements

### Requirement: Host-aware setup

Setup SHALL support Pi, Codex, omp, dsh, and agy, honor the selected profile, and print the registration of the absolute executable with stdio-bridge as a separate argument. Setup SHALL write no host settings. With `--verify` it SHALL report one enabled registration of that executable and the tools the bridge lists.

#### Scenario: Preview

- **WHEN** the operator runs setup for a host
- **THEN** the output states the command or entry that registers the absolute executable with `stdio-bridge` as a separate argument, the file the host reads, and the verify command, without modifying host settings

#### Scenario: Discovery

- **WHEN** the operator applies the printed registration and runs setup with `--verify` for each supported host
- **THEN** each host reports `registered` with the evidence of its readback and the bridge lists the session tools

#### Scenario: Already registered

- **WHEN** the effective registration already matches, including through supported config imports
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
