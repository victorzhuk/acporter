# Design

## Context

See `proposal.md` for defect summary. Moving `setup/update.rs` and lock/private-dir helpers out of `setup/` into an `install`-owned module (and unifying JSON host classification across all 6 adapters) is deferred to `modularize-core-monoliths` so this change keeps diffs targeted to security, correctness, release reliability, docs, tests, and lint cleanliness.

## Goals / Non-Goals

**Goals:**
- Close shell/JSON injection, truncation-bypass, symlink/mode, and rollback gaps in `setup/` and `install.rs`.
- Make `release/acporter.service`, `release/*.sh`, `Makefile`, and `.github/workflows/release.yml` reliable on POSIX `dash`, localized hosts, and realistic `systemd` stop timeouts.
- Remove personal paths from public skills and synchronize docs/skills with implemented features.
- Make `cargo test` green under `umask 0000`, `0002`, and `0022` and clear clippy/`rustfmt` drift.

**Non-Goals:**
- Relocating `setup/update.rs` or deduplicating host adapters (tracked in `modularize-core-monoliths`).
- Introducing new external crates or changing runtime IPC wire contracts.

## Decisions

### 1. Shared POSIX quoting and strict readback invariants
- **Choice**: Move `droid.rs::shell_word` into `setup/mod.rs` and reuse across `agy`, `codex`, `pi`, and `droid`; use `Value::String(...).to_string()` in `omp.rs`. Track `overflowed: bool` in `run_with` (killing the process group and returning `Err` once stdout exceeds 4 MiB). Give `JsonlTalk` `.process_group(0)` + `killpg`.
- **Rationale**: Eliminates silent truncation that can hide duplicate/shadowing rows and prevents shell/JSON breakage when paths contain spaces or metacharacters.

### 2. Strict private dirs, `O_NOFOLLOW`, and `Installed.canonical_path`
- **Choice**: Split public parent creation (`~/.local/bin`) from `ensure_private_dir` (which checks `symlink_metadata` and `mode & 0o077 == 0`). Open `lock_file` and `unit_file` with `O_NOFOLLOW` (+ `fstat` + bounded read on `unit_file`). Record `canonical_path` in `setup/update.rs::Installed` so rollback always validates path identity even when `previous.is_none()`.

### 3. Unit `TimeoutStopSec=75`, `PATH` parity, and `install.rs` recovery accuracy
- **Choice**: Add `TimeoutStopSec=75` and `ExecReload=/bin/kill -HUP $MAINPID` to `release/acporter.service` and align `PATH` import between `Makefile` and `install.rs`. Preserve `prior.enablement.1` verbatim in `finish_recovery`, stop `activating`/`deactivating` units cleanly before staging, use `SERVICE_STOP` (70 s) in `recover()`, and surface `reason` directly in `state_text` / dedicated `Runtime` error.

### 4. POSIX `dash`-safe release scripts and `LC_ALL=C` ELF evidence
- **Choice**: Validate `$tag` against `^v[0-9]{1,9}\.[0-9]{1,9}\.[0-9]{1,9}$` across workflow and shell scripts, pass `--proto '=https' --tlsv1.2` to `curl`, trap `EXIT INT TERM`, replace `printf '%b' '\NNN'` with `printf "\\$(printf '%03o' ...)"` + `dd count=1` in `publish.sh`, set `LC_ALL=C` and check `readelf` exit status in `inspect-elf.sh`, and run `inspect-elf.sh` from `accept.sh`.

### 5. Explicit `0o600`/`0o700` in test fixtures
- **Choice**: Add a small `set_mode` helper (or `PermissionsExt::from_mode`) in the 53 umask-sensitive fixtures rather than weakening `Registry` or `body::open` trust checks.
- **Rationale**: Keeps production trust boundaries strict while making tests deterministic regardless of operator/CI umask.

## Risks / Trade-offs

- [Restricting `release.yml` tags to `vX.Y.Z`] -> Pre-release publishing requires matching `install.rs::parse_tag` if ever needed later; prevents accidental uninstallable immutable releases today.
- [`Makefile` `test`/`properties` timeouts] -> Use `timeout 5m` (or configurable `TIMEOUT`) so hung tests terminate cleanly in CI and local runs.
- [Large `rustfmt` diff] -> Keep `cargo fmt --all` in a separate task/commit at the end of Change 6 after functional fixes settle.
