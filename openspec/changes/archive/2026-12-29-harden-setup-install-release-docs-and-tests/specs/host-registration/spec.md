# Spec Delta

## ADDED Requirements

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

## MODIFIED Requirements

### Requirement: Bounded subprocess reads

Setup SHALL enforce its 4 MiB bridge line limit during reads and fail when `run_with` stdout exceeds 4 MiB instead of silently truncating. `JsonlTalk` SHALL run probes in an isolated process group (`process_group(0)` + `killpg`). Manager control commands SHALL enforce deadlines and a 4 MiB capture limit per stream.

#### Scenario: Output exceeds its budget

- **WHEN** a helper exceeds the byte limit before ending a line or stream
- **THEN** `run_with` kills the process group and fails with an overflow error within its deadline rather than returning truncated stdout

#### Scenario: Probed bridge leaves a child holding stdout

- **WHEN** `JsonlTalk` finishes or drops after timing out on a probe that spawned a child process
- **THEN** `killpg` stops the process group and avoids leaking the reader thread
