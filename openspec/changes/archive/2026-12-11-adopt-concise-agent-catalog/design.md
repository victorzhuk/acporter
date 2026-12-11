# Design

## Context

See `proposal.md` for motivation. Today's `~/.config/acporter/config.toml` binds 13 writable `z-*` agents to `[sources.dsh]` (plus `[sources.codex]` with zero agents) and embeds an operator-managed `# dsh-ctl:begin..end` block defining `[sources.fx]`, 8 `wf-*` agents, and `[fleets.dsh-ctl]`. Meanwhile `[fleets.codex]` and `[fleets.droid]` filter sources without admitting `fx`, and `agy`, `omp`, and `dsh` run on `default`, exposing `wf-*` workflow workers (which enforce `dshctl-handoff` JSON output) alongside `z-*` entries.

This design builds on `qualify-codex-readonly-bundles` (which enables `model`, `reasoning_effort`, `fast-mode`, and a live-proven `body` on `read_only = true` `codex` bindings) and defines the operator registry, fleet layout, and companion `/home/zhuk/Projects/own/agents` deliverables.

## Goals / Non-Goals

**Goals:**
- Provide an 8-agent core catalog mirroring `dsh` `@meta` clarity: 4 separated `codex` reviewers (`read_only = true`) and 4 general `fx-worker` agents (`coder`, `debugger`, `architect`, `scout`) matching active `omp` model/effort policy.
- Isolate `dsh-ctl` (`[sources.fx]`, `wf-*`, `[fleets.dsh-ctl]`) from interactive controllers via `[fleets.core]`, updated `[fleets.droid]`, and updated `[fleets.codex]`.
- Keep `[sources.dsh]` registered for raw `source = "dsh"` invocations while removing the 13 redundant `z-*` catalog rows.

**Non-Goals:**
- Changing Rust code in `acporter` (handled by `qualify-codex-readonly-bundles`).
- Modifying `dsh-ctl` workflow schemas, `_handoff.md`, or `wf-*` routes in `roles.yml`.
- Making `architect` or `scout` OS-confined `read_only = true` on `fx` (unqualified on `fx`).

## Decisions

### 1. Concise 8-Agent Core Matrix

| Agent | Source / Provider | Model | Effort | Mode / Confinement | Replaces / Scope |
| --- | --- | --- | --- | --- | --- |
| `review-arch` | `codex` | `gpt-6.2-astra` | `high` | `read_only = true`, `mode = "Read-only"` | Structural seams, layer boundaries, contracts, migrations, rollback, threat boundaries (`z-review-arch`, structural `z-review-sec`). |
| `review-design` | `codex` | `gpt-6.2-astra` | `medium` | `read_only = true`, `mode = "Read-only"` | UI/UX hierarchy, states, accessibility, brief conformance (`omp` `reviewer-design`, `z-review-ux`). |
| `review-code` | `codex` | `gpt-6.2-sol` | `high` | `read_only = true`, `mode = "Read-only"` | Behavioral correctness, invariants, concurrency, perf, security defects, test adequacy (`omp` `reviewer-code` / `reviewer-qa`, `z-review-quality`, `z-review-perf`, `z-review-qa`, code `z-review-sec`). |
| `review-common` | `codex` | `gpt-6.2-sol` | `medium` | `read_only = true`, `mode = "Read-only"` | General acceptance, scope completeness, compatibility, docs/contract sanity (`z-review-general`, lighter/faster than `review-code`). |
| `coder` | `fx-worker` / `zai` | `glm-5.3-flash` | `high` | `read_only = false`, `mode = "full-access"` | Cross-stack implementation & TDD tests (`z-coder`, `z-go-coder`, `z-rust-coder`, `z-ts-coder`, `z-qa-test-writer`, `z-qa-go-test-writer`). |
| `debugger` | `fx-worker` / `qwen` | `deepseek-v4.1-flash-1017` | `high` | `read_only = false`, `mode = "full-access"` | Root-cause bug isolation & QA failure triage (`omp` `debuger`, `z-debugger`, `z-qa-debugger`, `z-qa-tester`). |
| `architect` | `fx-worker` / `zai` | `glm-5.4` | `high` | `read_only = false`, `mode = "full-access"` | Planning, deep designs, ADRs, OpenSpec, test plans (`omp` `plan`, `z-architect`, `z-qa-analyst`; read-only discipline in role `body`). |
| `scout` | `fx-worker` / `zai` | `glm-5.3-flash` | `low` | `read_only = false`, `mode = "full-access"` | Fast codebase recon & doc lookup (`z-researcher`, `z-scout`, `z-market`; read-only discipline in role `body`). |

**Optional 9th slot (omitted by default):** `writer` (`fx-worker` → `codex/gpt-6.2-sol:medium` or `qwen/qwen4-max:high`) can be added later if delegated docs/prose (`z-docs`, `z-writer`, `z-victor-voice-writer`) are desired in `acporter`.

**`scout` model trade-off:**
- Chosen: `zai/glm-5.3-flash:low`.
- Alternatives considered: `codex/gpt-6-luna:medium` (matches `omp` `scout`, rejected to preserve Codex weekly quota for the 4 reviewers) and `qwen3.8-flash:low` (rejected because historical `omp` wire captures showed Qwen OpenAI-compat dropping effort). `glm-5.3-flash:low` offers near-zero reasoning overhead, 1M context, and multimodal support without spending Codex quota.

**Codex selector & body contingency:** Exact advertised `model` and `reasoning_effort` option IDs/names/values on installed `codex-acp 2.9.0` will be read during implementation before editing `config.toml`. If `qualify-codex-readonly-bundles` flips `allows_body` to `false` during live proof, `review-*` entries omit `body` and callers pass the review lens in the prompt.

### 2. Separate `[sources.fx-worker]` vs `[sources.fx]`

- Keep `[sources.fx]`, `wf-*`, and `[fleets.dsh-ctl]` untouched inside `# dsh-ctl:begin..end`. `scripts/role-manifest.mjs install` owns that block and refuses if an unmanaged `[sources.fx]` exists outside it; additionally, `fx-worker.py` currently mandates `DSH_CTL_ROLE` / `DSH_CTL_ROUTE` tied to `dsh-ctl/roles.yml` and `_handoff.md`'s `dshctl-handoff` JSON output.
- Register `[sources.fx-worker]` in `config.toml` (`state_env = "FX_HOME"`, `env = []`) invoking a clean general launcher mode in the companion `agents` repository (e.g., `dsh/acp/fx-worker.py --general` or sibling `dsh/acp/fx-general-worker.py`). That launcher reuses private `0700` `FX_HOME` validation, single-route credential loading from `~/.config/dsh-ctl/credentials.json` (`0600`), and `fx-providers.json` without `roles.yml`, pinned workflow skills, or `_handoff.md`. Binding `env` passes `{ FX_WORKER_ROUTE = "<provider>" }` and `set` applies `provider`, `model`, `effort`, and `mode = "full-access"`.

### 3. `fx` Modes and Provider Wire Fixes

- **Why `mode = "full-access"` on all `fx` workers:** Probing `fx 0.0.18` `config schema` and `fx acp` showed `fx` exposes only `auto`, `ask`, and `full-access` (no read-only mode). `auto` calls Vercel AI Gateway's `review_model` (which fails without Gateway credentials), while `ask` stalls or triggers supervisor permission prompts. Therefore all 4 `fx-worker` roles select `mode = "full-access"`, and `architect`/`scout` receive no-edit instructions in their role bodies and retain workspace write access.
- **Companion `fx-providers.json` fixes (in `agents` repo):**
  - Add `qwen`: `protocol: "openai-chat-completions"`, `base_url: "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1"`, `auth: { type: "bearer", env: "QWEN_TOKEN_PLAN_API_KEY" }`, with `deepseek-v4.1-flash-1017` `reasoning_efforts` mapping `low`, `high`, `max` to `{"enable_thinking": true, "reasoning_effort": "<level>"}`.
  - Fix existing `zai` `model_metadata`: include `"reasoning_effort": "low"` / `"high"` alongside `"thinking": {"type": "enabled"}` for `glm-5.3-flash` and `glm-5.4` (Z.AI defaults to `max` when `reasoning_effort` is omitted).
  - Pre-check confirmed `fx 0.0.18` parses both `qwen` and `zai` `settings.json` schemas and advertises `provider`, `model`, `mode`, `effort`. Verify the outgoing model and reasoning fields for each of the four deployed model/effort pairs. Record only those fields and the route. Verify both general and managed launcher paths because they share the provider file.

### 4. Fleet Isolation and Legacy `z-*` Retirement

| Fleet | Host Registrations | Permitted Agents | Permitted Sources | Purpose |
| --- | --- | --- | --- | --- |
| `core` | `agy`, `omp`, `dsh` (`acp` profile) | 8 core agents | `codex`, `fx-worker`, `dsh`, `agy`, `omp` | Interactive swarm/subagent sessions free of `wf-*` |
| `droid` | `~/.factory/mcp.json` | 8 core agents | `codex`, `fx-worker`, `dsh`, `agy`, `omp` | Droid controller (no `droid` self-recursion, admits `fx-worker`) |
| `codex` | `~/.codex/config.toml` | `coder`, `debugger`, `architect`, `scout` | `fx-worker`, `dsh`, `droid`, `agy`, `omp` | Codex controller (no `codex` self-recursion, admits `fx-worker`) |
| `dsh-ctl` | `dsh-ctl` bridge client | `wf-*` (unchanged) | `fx` (unchanged) | Automated workflow runner |

- Remove the 13 legacy `z-*` `[[agent]]` tables from `~/.config/acporter/config.toml` while preserving `[sources.dsh]` so `acporter spawn --role <z-role> dsh ...` remains available on demand.
- Update `skills/acporter-configure/SKILL.md` seed section to match the 8-agent core catalog and fleet topology, and update `~/.gemini/config/plugins/acporter-dsh-swarm/skills/dsh-swarm-subagents/SKILL.md` so `agy` dispatches catalog `agent` names (`coder`, `debugger`, `architect`, `scout`, `review-*`) instead of raw `source: "dsh"` + legacy `z-*`.

## Risks / Trade-offs

- **Unverified `qwen` wire transmission on `fx` OpenAI-compat route** → Mitigation: run one minimal `Say ok.` capture through `fx` before rollout (per `z-llm-config`), verifying `deepseek-v4.1-flash-1017` accepts `enable_thinking: true` + `reasoning_effort: "high"` on Alibaba Token Plan.
- **`QWEN_TOKEN_PLAN_API_KEY` missing from `~/.config/dsh-ctl/credentials.json`** → Mitigation: verify key presence in `0600` credentials store before activating `[sources.fx-worker]`.
- **`codex-acp` selector value vs display name mismatch** → Mitigation: inspect live `session/new` `configOptions` on `codex-acp` before authoring the candidate `config.toml`.
- **Host edit window / active workers during rollout** → Mitigation: follow `skills/acporter-configure/SKILL.md` strictly (offline candidate check, SHA-256 + exact delta approval, `telemetry --all` worker check, private backups, restart, per-fleet `setup --verify` + live selection proof, reverse restore on failure).

## Migration Plan

1. Complete and archive `qualify-codex-readonly-bundles`. Build the candidate before maintenance. If the qualified build needs installation, verify backups of the installed binary and unit, record service state, and check workers immediately before its approved restart. Verify the baseline registry and service on that build before catalog cutover.
2. Land companion `agents` repository deliverables (`fx-worker` general mode, `fx-providers.json` `qwen` + `zai` fixes, neutral role bodies) and run `fx-worker` unit + `Say ok.` wire checks.
3. Update `skills/acporter-configure/SKILL.md`, then execute the `acporter-configure` rollout procedure for `~/.config/acporter/config.toml` and host registrations (`agy`, `omp`, `dsh` → `--fleet core`; `droid` → `--fleet droid`; `codex` → `--fleet codex`).
4. Run live selection probes for all 8 core agents plus `[fleets.dsh-ctl]` and raw `dsh` sanity checks; verify the approved host skill update with a catalog dispatch from agy.
5. Restore only owned, unchanged registry, registration, and host skill writes in reverse order. Verify coherence before any recovery restart and verify restored service and registrations per `skills/acporter-configure/SKILL.md` steps 11–12.
