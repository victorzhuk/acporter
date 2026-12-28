# Proposal

## Why

Host registration prints unquoted executable paths for `agy`, `codex`, and `pi` and raw unescaped JSON strings for `omp`; `setup/process.rs::run_with` silently truncates stdout at 4 MiB (violating `host-registration` and risking missed duplicate rows); `droid` readback ignores duplicate `acporter` rows on `--fleet` and bare sessions; `ensure_private_dir`, `lock_file`, and `setup/update.rs::Installed` have symlink/mode/rollback gaps; `release/acporter.service` omits `TimeoutStopSec` for 60 s worker shutdown and diverges from `Makefile` on `PATH` import; `install.rs` recovery breaks on non-`"enabled"` exit-0 unit states and drops `XDG_RUNTIME_DIR` error text; `release/publish.sh` has a broken `dash` octal escape; public `skills/acporter-configure/SKILL.md` hardcodes `/home/zhuk/...` personal paths; docs/skills lag behind `conf.d`, `fallback_on`, `[sources.<name>.read_only]`, `acporter reload`, and config tables; and 53 tests fail under `umask 0000` alongside clippy and `rustfmt` drift.

## What Changes

- **Host setup safety and readback**: Move `shell_word` into `setup/mod.rs` and POSIX-quote executable paths in `agy`, `codex`, `pi`, and `droid`; JSON-escape `command`/`args` via `serde_json::Value::String` in `omp.rs`. Fail `setup/process.rs::run_with` when stdout exceeds 4 MiB instead of silently truncating. Isolate `JsonlTalk` in `.process_group(0)` + `killpg`. Reject duplicate `acporter` rows in `droid.rs::listed_row` for `--fleet` and bare session, handle empty `FACTORY_HOME_OVERRIDE=""`, and compare canonical/inode paths in `refuse_project_override`. Include `"url"` in `codex.rs` `setter_of` and snapshot/compare effective `source` file bytes in `verify_registration` when `source != destination`. Lazy-read lower-precedence files in `omp.rs`. Validate `transport`/`url` and reject duplicate `serverName` rows in `dsh.rs`/`yaml.rs`. Check duplicates, canonical `source` path, and bare `transport` in `pi.rs`. Parameterize `--telemetry` diagnostics by `registration.name` and drop turn-timeout text for read-only telemetry.
- **Private dirs, locks, and rollback**: Enforce `symlink_metadata` + `mode & 0o077 == 0` in `ensure_private_dir` for private state/backup dirs, open `lock_file` with `O_NOFOLLOW`, and store `canonical_path` in `setup/update.rs::Installed` so rollback detects symlink swaps even when `previous.is_none()`.
- **Service unit, installer, and release scripts**: Add `TimeoutStopSec=75` and `ExecReload=/bin/kill -HUP $MAINPID` to `release/acporter.service` and align `PATH` import contract between `install.rs` and `Makefile`. Fix `install.rs` recovery (`prior.enablement.1` comparison, `activating`/`deactivating` handling, `SERVICE_STOP` (70 s) in `recover()`, explicit `reason`/`Runtime` diagnostic instead of dropping `reason` in `state_text`, and `O_NOFOLLOW` + `fstat` + bounded read in `unit_file`). Fix `release/publish.sh:88` POSIX/`dash` octal escape (`count=1`). Align `.github/workflows/release.yml` tag trigger & `--latest` with `install.rs::parse_tag`, pin runner image, add `--remap-path-prefix`, and add fmt/clippy CI gate. Set `LC_ALL=C` and check `readelf` exit status in `release/inspect-elf.sh`, invoking it from `release/accept.sh` so `docs/releases/$tag.md` records `RELEASE_RECORD | elf |`. Validate `$tag`, add `--proto '=https' --tlsv1.2`, and trap `EXIT INT TERM` in `release/install.sh` and `release/accept.sh`. Require absolute `XDG_CONFIG_HOME`, quote paths, and add timeouts to `Makefile` `test`/`properties`.
- **Public skills, docs, umask tests, and lint hygiene**: Scrub hardcoded personal `/home/zhuk/Projects/own/agents/dsh/acp/...` paths from `skills/acporter-configure/SKILL.md`. Update `skills/acporter-configure/{SKILL.md,references/config-schema.md}`, `docs/{agents,live-board,native-telemetry,skills,host-registration}.md`, and `README.md` for `conf.d/*.toml`, `--drop-in-dir`, `acporter reload`, `[limits]`, `[budgets]`, `[controllers]` (`droid`, `tern`, `zcode`), `[backends.omp-mesh]`, `[sources.<name>.{disabled,read_only}]`, `fallback_on`, fleet `mesh`/`mesh_scope`, and full MCP tool sets. Explicitly set `0o600`/`0o700` in all 53 umask-sensitive test fixtures (`daemon/mod.rs`, `telemetry/mod.rs`, `body.rs`, `launch.rs`, `tests/{launch,registry,cli}.rs`). Clean all workspace `cargo clippy --workspace --all-targets` warnings and `cargo fmt --all -- --check` diffs.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `host-registration`: Add safe shell/JSON formatting, strict host readback/layer integrity, fail-on-overflow `run_with`, and `JsonlTalk` process-group isolation.
- `verified-linux-release`: Add `TimeoutStopSec=75` / `ExecReload` / `PATH` contract, recovery fixes, release script hardening, ELF evidence in `accept.sh`, CI checks, and umask-independent tests + lint hygiene.
- `configuration-skills`: Remove hardcoded personal paths from bundled skills and sync schema/procedure docs with all implemented config tables, `conf.d`, and live reload.

## Impact

- Code: `crates/acporter/src/setup/{mod,agy,codex,droid,dsh,omp,pi,process,update,yaml}.rs`, `crates/acporter/src/install.rs`.
- Release & build: `release/{acporter.service,accept.sh,inspect-elf.sh,install.sh,publish.sh}`, `.github/workflows/release.yml`, `Makefile`.
- Skills & docs: `skills/acporter-configure/{SKILL.md,references/config-schema.md}`, `docs/{agents,live-board,native-telemetry,skills,host-registration}.md`, `README.md`.
- Tests: 53 umask-sensitive test fixtures across `crates/acporter` and `crates/session`, plus clippy/rustfmt cleanup workspace-wide.
- Dependencies: None (`Cargo.lock` unchanged).
