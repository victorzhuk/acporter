# Proposal

## Why

Read-only catalog agents currently reject any binding carrying model, reasoning-effort, or fast-mode selections or a role `body` because `QUALIFIED_READ_ONLY` admits only the single `{ id = "mode", name = "Read-only" }` selection and rejects all bodies. As a result, operator reviewer roles (`review-arch`, `review-design`, `review-code`, `review-common`) cannot run as enforced `read_only = true` agents on `codex` with separate models, reasoning efforts, and review-lens instructions.

## What Changes

- Extend qualified read-only binding rules in `crates/session/src/registry.rs` so the proven `codex` `Read-only` bundle requires `{ id = "mode", name = "Read-only" }`, allows distinct non-privilege controls (`model`, `reasoning_effort`, `fast-mode`), and permits a trusted role `body` when covered by live qualification proof.
- Keep nonempty binding `env` tables and unlisted controls (such as `collaboration_mode`) strictly disqualifying for `read_only = true` agents.
- Update `crates/session/tests/read_only.rs` to qualify `codex` `Read-only` alongside `model`, `reasoning_effort`, `fast-mode`, and a trusted `body` on the installed Codex CLI (`0.175.0`) and `@agentclientprotocol/codex-acp` (`2.9.0`) bundle.
- Update `docs/agents.md`, `skills/acporter-configure/SKILL.md`, and `skills/acporter-configure/references/config-schema.md` to document the qualified extra controls, optional body rule, and fresh acceptance record.

## Capabilities

### New Capabilities

### Modified Capabilities

- `agent-catalog`: Qualified read-only bindings admit allowlisted non-privilege selections (`model`, `reasoning_effort`, `fast-mode`) and a live-proven `body` alongside the mandatory `mode = "Read-only"` selection while continuing to reject nonempty `env` and unlisted controls.
- `configuration-skills`: Configuration guidance and schema reference reflect the expanded qualified Codex `Read-only` bundle and require live qualification coverage before rollout.

## Impact

- Affected files: `crates/session/src/registry.rs`, `crates/session/tests/registry.rs`, `crates/session/tests/supervisor.rs`, `crates/session/tests/read_only.rs`, `crates/acporter/tests/daemon.rs`, `docs/agents.md`, `skills/acporter-configure/SKILL.md`, and `skills/acporter-configure/references/config-schema.md`.
- No new crate dependencies, IPC protocol changes, or MCP schema changes.
- Prerequisite for `adopt-concise-agent-catalog`; archive `qualify-codex-readonly-bundles` first.
