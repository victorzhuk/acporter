# Tasks

Bound each test command with an outer process deadline. Use at most two build jobs and two test threads. Run authenticated probes serially. Timeouts and missing stage evidence block acceptance.

## 1. Registry qualification rules and unit coverage

- [x] 1.1 Replace the tuple-slice `QUALIFIED_READ_ONLY` definition in `crates/session/src/registry.rs` with `QualifiedReadOnly { source, required, allowed_extra, allows_body }` (`codex` requiring `mode = "Read-only"` by `Pick::Name`, allowlisting distinct `model`, `reasoning_effort`, and `fast-mode`, setting `allows_body: true`, and keeping nonempty `env` and unlisted controls disqualified). Verify with `cargo test --locked -j 2 -p session --lib --test registry -- --test-threads=2`.
- [x] 1.2 Update `crates/session/tests/registry.rs`, `crates/session/tests/supervisor.rs` (including `an_excluded_or_unqualified_binding_is_never_inspected`), and `crates/acporter/tests/daemon.rs` to verify qualified multi-selection and `body`-bearing read-only bindings as well as rejection of duplicate IDs, nonempty `env`, `Pick::Value("Read-only")`, and `collaboration_mode`. Verify the worker receives the decline decision when it requests approval. Verify with `cargo test --locked -j 2 -p session --test registry -- --test-threads=2`, `cargo test --locked -j 2 -p acporter --lib -- --test-threads=2`, and `crates/acporter/tests/support/manager.sh env CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" cargo test --locked -j 2 -p session --test supervisor -- --ignored --test-threads=1`.

## 2. Live Codex qualification proof (`0.175.0` / `codex-acp 2.9.0`)

- [x] 2.1 Extend `crates/session/tests/read_only.rs` (`bundle` stage) so `codex-readonly-probe` tests both the original mode-only binding and an expanded bundle with `mode = "Read-only"`, `model`, `reasoning_effort`, an advertised `fast-mode` selection, and a temporary trusted `body` file across first and later turns, requiring an observed tool attempt, positive supervisor refusal count, zero client prompts, and an unchanged fixture on each turn. Require the writable control to modify the fixture.
- [x] 2.2 Run `cargo test --locked -j 2 -p session --test read_only -- --ignored` with the authenticated source, operator registry, and reachable user manager. The disposable manager wrapper supplies an empty home and config. Require mount, control, first-turn, and later-turn passes for the applicable runs. Record the profile identity, both versions, selections and body presence. If the adapter specifically rejects append, disable body qualification, update conditional test expectations, and repeat the expanded proof without a body. Any other missing evidence blocks release.

## 3. Documentation and configuration skill updates

- [x] 3.1 Update `docs/agents.md` (`Read-only agents` and `Acceptance record`), `skills/acporter-configure/SKILL.md` (`Read-only qualification`), and `skills/acporter-configure/references/config-schema.md` (`Binding body and environment`) to match the qualified `codex` rules, live-proven `allows_body` state, and updated `READONLY_RECORD`. Verify against `crates/acporter/tests/cli.rs` skill frontmatter checks.

## 4. Integration verification

- [x] 4.1 Run full workspace test suite (`make test JOBS=2`), manager-backed daemon tests (`crates/acporter/tests/support/manager.sh env CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" cargo test --locked -j 2 -p acporter --test daemon --test bridge --test access -- --ignored --test-threads=1`), and `openspec validate qualify-codex-readonly-bundles --strict`, confirming exit 0 with zero failures or skipped assertions.

## Workflow follow-up

- Archive `qualify-codex-readonly-bundles` after verification succeeds, before applying `adopt-concise-agent-catalog`.
- Use the approved deployment procedure in the dependent change to install the qualified build before activating `read_only = true` multi-control `codex` catalog entries in `~/.config/acporter/config.toml`.
