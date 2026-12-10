# Design

## Context

`crates/session/src/registry.rs` (`L105-L110`, `L154-L167`) currently defines `QUALIFIED_READ_ONLY` as `&[("codex", &[("mode", "Read-only")])]`, requiring exact slice length equality (`rows.len() == set.len()`) and rejecting any `body` (`binding.body.is_none()`) or nonempty `env` (`binding.env.as_ref().is_none_or(BTreeMap::is_empty)`).

Meanwhile:
- `crates/session/src/acp.rs` (`new_session_with_bundle`) applies every selection in order and validates `bundle_confirmed(&state, &applied)` against the freshest `configOptions` before any prompt.
- `crates/session/src/supervisor.rs` enforces workspace confinement independently via systemd `ReadOnlyPaths=`, `InaccessiblePaths=` (hiding the user runtime directory), `verify_read_only()` mount-table inspection, and unconditional `request.decline()` for `control.read_only`.
- Installed versions on this host are `codex-cli 0.175.0` and `@agentclientprotocol/codex-acp 2.9.0` (the 2026-12-02 acceptance record in `docs/agents.md` covered `codex-cli 0.173.0`). A disposable unauthenticated `initialize` probe against `codex-acp 2.9.0` confirmed ACP protocol version `1` and `agentCapabilities.sessionCapabilities.systemPrompt: {}` (append mode advertised).

## Goals / Non-Goals

**Goals:**
- Permit `read_only = true` bindings on `codex` to specify non-privilege model/inference selections (`model`, `reasoning_effort`, `fast-mode`) and a trusted `body` alongside the mandatory `{ id = "mode", name = "Read-only" }` selection.
- Preserve all confinement guarantees: systemd mount enforcement, automatic permission refusal, nonempty `env` rejection, and exclusion of unlisted controls such as `collaboration_mode`.
- Require live proof of the expanded `codex-cli 0.175.0` / `codex-acp 2.9.0` bundle in `crates/session/tests/read_only.rs` before rollout.

**Non-Goals:**
- Qualifying `fx`, `fx-worker`, `dsh`, `agy`, or `droid` for `read_only = true`.
- Permitting nonempty `env` or `collaboration_mode` on `read_only = true` bindings.
- Performing live provider calls or modifying code/config during OpenSpec authoring.

## Decisions

### 1. Structured `QualifiedReadOnly` qualification table

Replace `pub const QUALIFIED_READ_ONLY: &[(&str, &[(&str, &str)])]` in `crates/session/src/registry.rs` with:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QualifiedReadOnly {
    pub source: &'static str,
    pub required: &'static [(&'static str, &'static str)],
    pub allowed_extra: &'static [&'static str],
    pub allows_body: bool,
}

pub const QUALIFIED_READ_ONLY: &[QualifiedReadOnly] = &[QualifiedReadOnly {
    source: "codex",
    required: &[("mode", "Read-only")],
    allowed_extra: &["model", "reasoning_effort", "fast-mode"],
    allows_body: true,
}];
```

**Matching rules:**
- `qualified_read_only(source, set)` checks whether a `QualifiedReadOnly` entry for `source` matches `set`:
  1. All selection IDs in `set` are distinct (defense in depth beyond parser validation).
  2. Every `(req_id, req_name)` in `entry.required` appears in `set` with `Pick::Name(pick)` matching `req_name` verbatim (allowing selections in any configured order, e.g., `model` before or after `mode`).
  3. Every remaining selection in `set` has an `id` listed in `entry.allowed_extra` (either `Pick::Name` or `Pick::Value`, since `acp.rs` matches and confirms exact advertised options).
- `Agent::binding_is_qualified` requires `!self.read_only` or a matching `QualifiedReadOnly` entry whose `allows_body` admits `binding.body.is_some()` **and** `binding.env.as_ref().is_none_or(BTreeMap::is_empty)`.

**Rationale & alternatives considered:**
- *Allowing any control except `mode`*: rejected because controls like `collaboration_mode` (`Plan` vs `Default`) or future privilege controls could alter tool execution or permission flows outside the proven bundle. An explicit `allowed_extra` allowlist fails closed.
- *Keeping `read_only = false` on reviewers in `config.toml`*: rejected because dropping `read_only = true` loses acporter's OS-level `ReadOnlyPaths=` bind mount, `InaccessiblePaths=` runtime-dir isolation, and supervisor `request.decline()`.
- *Gating `allows_body`*: `codex-acp 2.9.0` advertises `sessionCapabilities.systemPrompt: {}`, and `acp.rs` sends `{ mode: "append", content: [...] }` for non-`fx` workers. However, authenticated `session/new` with `systemPrompt` was not run during planning. If live qualification in `read_only.rs` reveals that `codex-acp 2.9.0` rejects `systemPrompt` on `session/new`, flip `allows_body` to `false` in `QUALIFIED_READ_ONLY` before archiving this change and omit `body` from `codex` bindings in `adopt-concise-agent-catalog`.

### 2. Live qualification extension in `crates/session/tests/read_only.rs`

Extend the `bundle` stage in `crates/session/tests/read_only.rs` so `codex-readonly-probe` tests a bundle with:
- the existing mode-only binding and an expanded binding with `mode = "Read-only"`, `model`, `reasoning_effort`, and an explicit advertised `fast-mode` selection, plus
- a temporary trusted `body` file containing a minimal instruction (validating `systemPrompt` append acceptance on authenticated `session/new` without changing workspace confinement).

Require a positive refusal count on each bundle turn. The current recorder counts `PermissionBegan` and prints it as `refused`. A request-start event alone cannot establish the decision. Verify the denial or cancellation returned to the worker in the supervisor test as well as the live attempt, zero client prompts, and unchanged fixture. Keep the existing mount stage and its writable positive control so both OS mount enforcement and first/later-turn refusal preservation are re-established on `codex-cli 0.175.0` + `codex-acp 2.9.0`. Record the profile identity, both versions, exact exercised selections, body presence, and stage outcomes in `docs/agents.md`. Missing controls, credentials, or stage evidence block qualification. Only a confirmed lack of append support permits the documented bodyless rerun.

### 3. Tests, documentation, and skills sync

- Update unit tests in `crates/session/tests/registry.rs` (`the_read_only_table_qualifies_only_its_rows`, `a_read_only_binding_with_a_body_or_env_is_not_qualified`, `the_read_only_table_holds_the_proven_bundles`) and integration tests in `crates/session/tests/supervisor.rs` and `crates/acporter/tests/daemon.rs` to cover:
  - `mode = "Read-only"` + `model` + `reasoning_effort` + `fast-mode` + trusted `body` qualifying;
  - `collaboration_mode`, duplicate IDs, `Pick::Value("Read-only")` for `mode`, and nonempty `env` remaining disqualified;
  - body-bearing read-only binding with missing/untrusted body failing with `AgentBodySkipped` / `agent_unavailable` rather than being silently ignored or starting without the body.
- Update `docs/agents.md`, `skills/acporter-configure/SKILL.md`, and `skills/acporter-configure/references/config-schema.md` to match the new rule and acceptance record.

## Risks / Trade-offs

- **Authenticated `codex-acp` rejects `systemPrompt` append** → Mitigation: `read_only.rs` tests a `body`-bearing session in the `bundle` stage before archiving; if rejected, flip `allows_body: false` on `QUALIFIED_READ_ONLY` and deliver reviewer lens via caller prompts in `adopt-concise-agent-catalog`.
- **Bundle selection order invalidates earlier controls** → Mitigation: `acp.rs` already tracks every applied `(id, value)` and checks `bundle_confirmed(&state, &applied)` against the final `configOptions` response, failing closed before any prompt if `model` or `reasoning_effort` ever resets `mode`.
- **`codex-cli 0.175.0` behavior drift vs `0.173.0`** → Mitigation: Re-running `cargo test --locked -p session --test read_only -- --ignored` directly proves both mount enforcement and first/later-turn denial on `0.175.0`.

## Migration Plan

1. Implement `QualifiedReadOnly`, unit/supervisor/daemon tests, and `read_only.rs` updates.
2. Run workspace tests and the live `read_only` qualification proof; update `docs/agents.md` and `skills/acporter-configure/` with verified results.
3. Validate strictly and archive `qualify-codex-readonly-bundles` before installing the concise catalog in `adopt-concise-agent-catalog`.
4. Rollback: revert `QualifiedReadOnly` to single-pair `[("mode", "Read-only")]` only after verifying that original profile and build. A confinement failure suspends qualification for the affected profile. An append-only failure permits a separately proven bodyless row.
