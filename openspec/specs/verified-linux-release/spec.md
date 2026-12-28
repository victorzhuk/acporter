# verified-linux-release Specification

## Purpose

Operators can verify and install a tagged Linux release and inspect reproducible size and timing evidence.

## Requirements

### Requirement: Tagged release integrity

The release SHALL publish a stripped static `x86_64-unknown-linux-musl` executable with verifiable repository and tag provenance. Release workflow tags SHALL match `^v[0-9]{1,9}\.[0-9]{1,9}\.[0-9]{1,9}$`, pin the runner, run `fmt`/`clippy`, and pass `--remap-path-prefix`. `inspect-elf.sh` SHALL run under `LC_ALL=C`, check `readelf` exit status, and execute inside `accept.sh`.

#### Scenario: Verify before replacement

- **WHEN** a downloaded artifact is corrupt, belongs to another release, or lacks required verification evidence
- **THEN** installation fails before changing the binary, unit, or service state

#### Scenario: Static binary

- **WHEN** the release is assembled
- **THEN** evidence identifies the target, exact byte count and absence of a dynamic interpreter or required shared objects

#### Scenario: Static binary evidence recorded in acceptance

- **WHEN** `release/accept.sh` runs on a localized Linux host
- **THEN** it executes `LC_ALL=C` `release/inspect-elf.sh` and records `RELEASE_RECORD | elf |` in `docs/releases/$tag.md`

#### Scenario: Pre-release or maintenance tag cannot hijack latest

- **WHEN** a non-`vX.Y.Z` tag is pushed
- **THEN** the release workflow refuses publication instead of producing an uninstallable release marked `--latest`

### Requirement: Recoverable service install

Installation SHALL back up prior files, keep enablement links unchanged until readiness, and restore exact prior enablement on completed rollback. It SHALL enforce private dirs (`symlink_metadata`, `mode & 0o077 == 0`), open `lock_file` and `unit_file` with `O_NOFOLLOW`, track `canonical_path` in `Installed`, stop `activating`/`deactivating` units, use `SERVICE_STOP` (70 s) in `recover()`, and preserve real `XDG_RUNTIME_DIR` errors.
Host registration SHALL require explicit setup.

#### Scenario: Healthy install

- **WHEN** the verified release is installed for a user with a supported systemd manager
- **THEN** the user service answers an IPC request and host registrations are unchanged

#### Scenario: Candidate install metadata differs from prior unit

- **WHEN** a candidate with an `[Install]` section replaces a static unit before readiness
- **THEN** enablement links stay unchanged even if the manager reports `disabled` instead of `static`

#### Scenario: Non-enabled exit-0 unit state restored cleanly

- **WHEN** the prior unit reported `static`, `enabled-runtime`, or `linked`
- **THEN** `finish_recovery` compares against `prior.enablement.1` instead of demanding literal `"enabled"`

#### Scenario: Symlink swap on newly installed file detected during rollback

- **WHEN** `previous.is_none()` and an operator moves the installed file and puts a symlink in its place before rollback
- **THEN** `Installed.canonical_path` mismatch returns `SetupError::Concurrent` without unlinking the symlink

#### Scenario: Missing or invalid XDG_RUNTIME_DIR reports actual cause

- **WHEN** `endpoint::socket_path` fails during `acporter install`
- **THEN** `state_text` preserves the underlying `reason` instead of blaming `XDG_STATE_HOME`/`HOME`

#### Scenario: Failed upgrade

- **WHEN** the candidate service fails readiness
- **THEN** the installer restores verified prior files and activation state if still current and reports the failure

#### Scenario: Previous daemon answers

- **WHEN** the socket answers status but the responding daemon reports a different build version than the verified candidate
- **THEN** readiness fails and the installer enters the same guarded recovery path as a startup failure

#### Scenario: Changed during recovery

- **WHEN** an operator edits an installed file before rollback
- **THEN** rollback leaves that edit in place and identifies the unresolved recovery step

### Requirement: Performance evidence

The release report SHALL compare stripped size with 3,500,000 bytes and warm IPC with one millisecond under declared conditions. It SHALL distinguish worker startup, local message handling, and provider time.

#### Scenario: Repeatable measurement

- **WHEN** the release benchmark runs on the target architecture
- **THEN** the report gives sample counts, host, payload sizes, concurrency, percentile, size and separate cold and warm observations

#### Scenario: Missed target

- **WHEN** the stripped binary reaches 3,500,000 bytes or the reported warm p95 reaches one millisecond
- **THEN** the report marks the missed target and retains the measured value

#### Scenario: Packaged board and daemon

- **WHEN** a candidate containing the live board is measured
- **THEN** the report identifies that candidate's stripped bytes and warm-status p95 with collection active and its board attached

### Requirement: Executable identity in acceptance

Release acceptance SHALL execute the verified candidate in each scenario that invokes acporter and identify it by SHA-256. Publication SHALL require the default workspace tests to pass.

#### Scenario: The harness checkout advances beyond the tag

- **WHEN** host registration, isolation, or nested scenarios run against a published tag
- **THEN** daemon, client, and bridge invocations use the verified asset and the report requires scenario evidence

### Requirement: Unit stop deadline, release script hygiene, and strict test fixtures

`release/acporter.service` SHALL set `TimeoutStopSec=75` and `ExecReload=/bin/kill -HUP $MAINPID`. `Makefile install` SHALL import `PATH`; `acporter install` SHALL NOT. `docs/release.md` SHALL document the manager `PATH` prerequisite. Release scripts SHALL work under `dash`, validate `$tag`, restrict `curl` to HTTPS/TLS 1.2+, and clean temp files on `EXIT INT TERM`. Workspace tests SHALL pass under umask `0000`, `0002`, and `0022`; `cargo fmt` and `cargo clippy` SHALL pass.

#### Scenario: Systemd stop preserves 60 s worker cleanup

- **WHEN** `systemd --user stop acporter` runs while a worker cleans up
- **THEN** `TimeoutStopSec=75` prevents premature `SIGKILL` during the 60 s shutdown budget

#### Scenario: Release scripts reject malformed tags and work on dash

- **WHEN** `publish.sh` mutates byte 64 under `dash` or `install.sh`/`accept.sh` receives a flag-like tag
- **THEN** `publish.sh` writes exactly 1 byte (`count=1`) and `install.sh`/`accept.sh` exit 2 before calling `curl` or `gh`

#### Scenario: Private test fixtures pass under permissive umask

- **WHEN** `timeout 5m cargo test --locked -j 2 --workspace -- --test-threads=2` runs under `umask 0000`
- **THEN** all 53 previously umask-sensitive fixtures explicitly set `0o600`/`0o700` and pass
