# host-registration Specification

## Purpose

An operator can register and verify the local bridge for an explicitly selected parent host.

## Requirements

### Requirement: Host-aware setup

Setup SHALL support Pi, Codex, omp, dsh, agy, and droid, honor the selected profile, and print the registration of the absolute executable with stdio-bridge as a separate argument. Setup SHALL write no host settings. With `--verify` it SHALL report one enabled registration of that executable and the tools the bridge lists. A fleet-bound registration SHALL use the same name and exact argv in preview, classification, native readback, verification, and bridge probe.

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

#### Scenario: Droid effective registration

- **WHEN** the operator applies the P1-proven droid registration and requests verification
- **THEN** setup verifies the effective file, exact executable and arguments, enabled state, exact native list state, and bridge tools
- **AND** setup reports `registered` only when all checks succeed without writing host settings

#### Scenario: Droid registration cannot be established

- **WHEN** an imported or project override shadows a matching entry, or the effective launch cannot be established
- **THEN** setup reports a conflict or unverified result, not `registered`
- **AND** a same-named connected row and a matching shadowed file are insufficient evidence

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

#### Scenario: Fleet registration preview and verification

- **WHEN** setup previews or verifies a fleet-bound registration on any supported host
- **THEN** the launch includes `stdio-bridge --fleet NAME` as three arguments
- **AND** the printed verification command repeats the selected profile and fleet or telemetry mode
- **AND** verification checks the effective registration and scoped catalog without retrying unscoped
- **AND** an unsupported or offline daemon reports its actual failure

#### Scenario: Bare and mismatched registrations

- **WHEN** each supported host has a bare, matching fleet, or mismatched fleet registration
- **THEN** setup classifies the exact effective launch without modifying any host setting
- **AND** a mismatched fleet is a conflict
- **AND** Codex profile overlays and timeout, dsh profile rules, imports, inactive entries, and sibling servers remain intact

#### Scenario: Droid fleet delimiter

- **WHEN** P2 probes the droid fleet registration in a disposable home
- **THEN** it uses the exact P1-tested delimiter and proves the effective entry stores all three bridge arguments
- **AND** setup provides manual JSON instead if proof fails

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

- **WHEN** a droid-shaped nested fixture reaches the same daemon as its parent and requests a spawn, including a fleet-scoped spawn
- **THEN** the daemon returns `nested_spawn` without changing state
- **AND** an independent parent request to that endpoint succeeds
- **AND** failure to find the socket is not evidence of nested denial

#### Scenario: Droid child requests worker-addressed control

- **WHEN** a droid-shaped nested fixture reaches that same daemon and requests interrupt, kill, or message by worker id
- **THEN** the daemon returns `nested_control` without changing state
- **AND** existing handle-addressed semantics and the worker environment allowlist remain unchanged

### Requirement: Bounded subprocess reads

Setup SHALL enforce its 4 MiB bridge line limit during reads and fail when `run_with` stdout exceeds 4 MiB instead of silently truncating. `JsonlTalk` SHALL run probes in an isolated process group (`process_group(0)` + `killpg`). Manager control commands SHALL enforce deadlines and a 4 MiB capture limit per stream.

#### Scenario: Output exceeds its budget

- **WHEN** a helper exceeds the byte limit before ending a line or stream
- **THEN** `run_with` kills the process group and fails with an overflow error within its deadline rather than returning truncated stdout

#### Scenario: Probed bridge leaves a child holding stdout

- **WHEN** `JsonlTalk` finishes or drops after timing out on a probe that spawned a child process
- **THEN** `killpg` stops the process group and avoids leaking the reader thread

### Requirement: Safe shell and JSON registration formatting

Setup preview snippets SHALL POSIX-quote executable paths and arguments across `agy`, `codex`, `pi`, and `droid`, and serialize `omp` JSON `command` and `args` with `serde_json::Value::String`.

#### Scenario: Executable path with spaces or quotes

- **WHEN** `acporter` resides at a path containing spaces, quotes, `$()`, or backslashes
- **THEN** `agy`, `codex`, `pi`, and `droid` previews emit safely quoted shell words and `omp` emits valid escaped JSON

### Requirement: Strict host readback and layer integrity

Host readback and classification SHALL reject duplicate `acporter` rows on `droid` (`--fleet` and bare) and `pi`, attribute `codex` overlay `url` conflicts to the overlay file, recheck inherited `source` bytes after readback, lazy-read lower-precedence `omp` files, reject non-`stdio` `transport`/`url` and duplicate rows in `dsh`/`yaml`, handle empty `FACTORY_HOME_OVERRIDE` and symlinked `droid` destinations, and name `registration.name` in `--telemetry` diagnostics.

#### Scenario: Duplicate droid or pi row shadows registration

- **WHEN** `droid mcp list` or `pi` readback returns two rows for `acporter` on a bare or `--fleet` verification
- **THEN** `--verify` fails instead of accepting the first row

#### Scenario: Unrelated invalid lower-precedence omp file ignored

- **WHEN** `omp` `mcp.json` contains a valid matching `acporter` entry and `~/.codex/config.toml` has unrelated invalid TOML
- **THEN** `acporter setup omp --verify` succeeds without failing on the shadowed file

#### Scenario: dsh non-stdio transport or url rejected

- **WHEN** a `dsh` patch sets `transport: sse` or `url` alongside matching `command` and `args`
- **THEN** `classify` and `readback` reject the entry

#### Scenario: Codex overlay url conflict and inherited source drift

- **WHEN** a Codex profile overlay sets `url` over a valid base entry, or an inherited `source` file changes during readback
- **THEN** Codex blames the overlay file and `verify_registration` fails on the changed `source` bytes

#### Scenario: Telemetry diagnostics name acporter-telemetry

- **WHEN** `setup <host> --telemetry --verify` fails
- **THEN** diagnostics name `acporter-telemetry` and avoid turn-timeout rationale for the read-only telemetry bridge
