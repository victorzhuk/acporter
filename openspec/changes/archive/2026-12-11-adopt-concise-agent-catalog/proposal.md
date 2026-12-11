# Proposal

## Why

The current operator `acporter` configuration has drifted from the active `omp` model policy and exposes a bloated 21-agent inventory: zero `codex` reviewers are configured, all 12 read-only roles are absent, `debugger` on both `dsh` and `fx` runs MiniMax M3.1 Flash instead of Alibaba Token Plan `deepseek-v4.1-flash-1017:high`, `[sources.fx]` is hidden from `[fleets.codex]` and `[fleets.droid]`, `wf-*` workflow workers leak into the `default` fleet, and 13 stack-split `z-*` roles clutter interactive catalogs.

## What Changes

- Replace the 13 `z-*` writable `dsh` catalog entries with a concise 8-agent `@meta`-style core catalog while keeping `[sources.dsh]` intact for raw-source invocations:
  - **4 `read_only = true` `codex` reviewers** (`review-arch`, `review-design`, `review-code`, `review-common`) with separated models (`gpt-6.2-astra` and `gpt-6.2-sol`), reasoning efforts (`high` and `medium`), and dedicated review lenses delivered by trusted bodies when qualified, otherwise by caller prompts.
  - **4 `fx-worker` agents** (`coder` on `zai/glm-5.3-flash:high`, `debugger` on `qwen/deepseek-v4.1-flash-1017:high`, `architect` on `zai/glm-5.4:high`, `scout` on `zai/glm-5.3-flash:low`) backed by a general `[sources.fx-worker]` launcher free of `dsh-ctl` manifest coupling and `dshctl-handoff` output contracts.
- Add `[fleets.core]` for interactive hosts (`agy`, `omp`, `dsh` `acp` profile), update `[fleets.droid]` and `[fleets.codex]` to admit `[sources.fx-worker]` and their permitted core subsets, and keep `[sources.fx]`, `wf-*`, and `[fleets.dsh-ctl]` untouched inside `# dsh-ctl:begin..end`.
- Update the operator seed guidance in `skills/acporter-configure/SKILL.md` and record the companion `/home/zhuk/Projects/own/agents` deliverables (`fx-worker` general launcher, `fx-providers.json` `qwen` + `zai` fixes, neutral role bodies) and `dsh-swarm-subagents` host skill alignment.

## Capabilities

### New Capabilities

### Modified Capabilities

- `configuration-skills`: Document and enforce the concise 8-agent core operator seed, fleet isolation across `core`/`codex`/`droid`/`dsh-ctl`, and retirement of the 13 legacy `z-*` catalog entries.

## Impact

- Depends on `qualify-codex-readonly-bundles` in `acporter` (must pass live qualification and archive before catalog rollout) and companion changes in `/home/zhuk/Projects/own/agents` (general `fx-worker` launcher, `fx-providers.json` `qwen` route + `zai` `reasoning_effort` fix, neutral role bodies).
- No Rust code changes in `acporter`; affects `skills/acporter-configure/SKILL.md`, operator `~/.config/acporter/config.toml`, host MCP registrations (`agy`, `omp`, `dsh`, `droid`, `codex`), and `~/.gemini/config/plugins/acporter-dsh-swarm/skills/dsh-swarm-subagents/SKILL.md`.
- Archive order: `qualify-codex-readonly-bundles`, then `adopt-concise-agent-catalog`.
