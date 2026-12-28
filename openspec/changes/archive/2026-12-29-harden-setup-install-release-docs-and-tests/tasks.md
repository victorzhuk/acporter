# Tasks

## 1. Host Setup Safety, Quoting, and Readback Integrity

- [x] 1.1 Move `shell_word` from `droid.rs` to `crates/acporter/src/setup/mod.rs` and apply it in `agy.rs`, `codex.rs`, `pi.rs`, and `droid.rs`; JSON-escape `command`/`args` via `serde_json::Value::String` in `omp.rs`; parameterize `--telemetry` diagnostics by `registration.name` and drop turn-timeout text for read-only telemetry; verify with unit tests using paths containing spaces, quotes, and backslashes.
- [x] 1.2 Make `setup/process.rs::run_with` fail on >4 MiB stdout instead of silently truncating and isolate `JsonlTalk` in `.process_group(0)` + `killpg`; verify with overflow and descendant-holding-stdout tests.
- [x] 1.3 Reject duplicate `acporter` rows in `droid.rs::listed_row` (`--fleet` and bare) and `pi.rs::readback`, handle empty `FACTORY_HOME_OVERRIDE=""` and canonical/inode `destination` comparison in `droid.rs` and `pi.rs`, verify bare `transport` in `pi.rs`, include `"url"` in `codex.rs` `setter_of`, snapshot/compare inherited `source` bytes in `verify_registration`, lazy-read lower-precedence files in `omp.rs`, and validate `transport`/`url` plus duplicate `serverName` rows in `dsh.rs`/`yaml.rs`; verify with `crates/acporter/tests/setup.rs` and setup unit tests.
- [x] 1.4 Enforce `symlink_metadata` + `mode & 0o077 == 0` in `ensure_private_dir` for private state/backup dirs (`setup/mod.rs`), open `lock_file` with `O_NOFOLLOW`, and store `canonical_path` in `setup/update.rs::Installed` checked during `rollback()`; verify with symlink-swap and loose-permission tests.

## 2. Service Unit, Installer, and Release Pipeline

- [x] 2.1 Add `TimeoutStopSec=75` and `ExecReload=/bin/kill -HUP $MAINPID` to `release/acporter.service`, align `PATH` import between `crates/acporter/src/install.rs` and `Makefile`, require absolute `XDG_CONFIG_HOME`, quote paths in `Makefile` `install`, and add bounded timeouts to `make test` and `make properties`; verify `Makefile` dry-run and unit syntax.
- [x] 2.2 Fix `install.rs` to compare restored enablement against `prior.enablement.1`, stop `activating`/`deactivating` units before staging, use `SERVICE_STOP` (70 s) in `recover()`, preserve `reason` / dedicated `Runtime` error for `XDG_RUNTIME_DIR` failures in `state_text`, and open `unit_file` with `O_NOFOLLOW` + `fstat` + bounded read; verify with `crates/acporter/tests/install.rs` and `install.rs` unit tests.
- [x] 2.3 Fix `release/publish.sh:88` POSIX/`dash` octal escape (`count=1`), restrict `.github/workflows/release.yml` tags to `^v[0-9]{1,9}\.[0-9]{1,9}\.[0-9]{1,9}$` with pinned runner, `--remap-path-prefix`, and fmt/clippy CI gate, set `LC_ALL=C` + `readelf` exit check in `release/inspect-elf.sh` called from `release/accept.sh`, and validate `$tag` + `--proto '=https' --tlsv1.2` + `EXIT INT TERM` traps in `release/install.sh` and `release/accept.sh`; verify with `dash -n` and tag-rejection tests in `crates/acporter/tests/release.rs`.

## 3. Public Skills and Documentation Sync

- [x] 3.1 Replace hardcoded `/home/zhuk/Projects/own/agents/dsh/acp/...` paths in `skills/acporter-configure/SKILL.md` with generic placeholders and verify `rg '/home/zhuk' skills/` returns zero matches.
- [x] 3.2 Update `skills/acporter-configure/{SKILL.md,references/config-schema.md}`, `docs/{agents,live-board,native-telemetry,skills,host-registration}.md`, and `README.md` for `conf.d/*.toml`, `--drop-in-dir`, `acporter reload`, `[limits]`, `[budgets]`, `[controllers]` (`droid`, `tern`, `zcode`), `[backends.omp-mesh]`, `[sources.<name>.{disabled,read_only}]`, `fallback_on`, fleet `mesh`/`mesh_scope`, and full MCP tool sets (using core agent names instead of retired `z-*` examples); verify doc links and flags against `acporter help`.

## 4. Test Fixtures, Clippy, and Formatting

- [x] 4.1 Explicitly set `0o600`/`0o700` on private temp files/dirs in the 53 umask-sensitive fixtures (`crates/acporter/src/{daemon/mod,telemetry/mod}.rs`, `crates/session/src/{body,launch}.rs`, `crates/session/tests/{launch,registry}.rs`, `crates/acporter/tests/cli.rs`) and verify `umask 0000 && timeout 5m cargo test --locked -j 2 --workspace -- --test-threads=2` passes with zero failures.
- [x] 4.2 Fix remaining `cargo clippy --locked -j 2 --workspace --all-targets` warnings, run `cargo fmt --all`, and verify `cargo fmt --all -- --check`, `cargo clippy --locked -j 2 --workspace --all-targets -- -D warnings`, and `umask 0022 && timeout 5m cargo test --locked -j 2 --workspace -- --test-threads=2` all pass cleanly.
