# Design

## Context

Registry parsing and trust checks already govern source configuration. Agent catalogs, fleets, and telemetry access are dependencies of this change. Configuration changes take effect after a daemon restart, not through hot reload.

A fleet narrows what one registration advertises and accepts. It is not an authorization boundary. Any same-user caller may omit the fleet.

## Goals / Non-Goals

**Goals:**

- Check a candidate offline before replacing the live registry.
- Preserve the previous registry and restore it if verification fails.
- Provide evidence-based telemetry analysis.

**Non-Goals:**

- Install skills into host directories automatically.
- Change daemon configuration while authoring this package.
- Supply packaged agents or fleets.

## Decisions

### Offline check

Use `acporter --json config check [--file PATH]` for JSON, or omit the global prefix for human output. Never accept a trailing or duplicate JSON alias. Usage errors exit 2 before connection. The check never contacts the daemon, dumps secrets, or prints raw registry contents.

Resolve the live registry from `Registry::user_path`: use absolute XDG first, then absolute HOME. Derive the candidate and backups beside that path. With no resolved path, inspect packaged defaults only and refuse installation. A missing implicit registry checks packaged defaults. A missing explicit file, invalid file, or untrusted file exits 1 with a structured JSON error. Success exits 0 with one compact JSON value and newline on stdout. Apply the daemon's owner and mode trust checks.

Report sources, bindings, fleets, telemetry mode, and missing executable warnings. A missing executable is not proof of read-only qualification. Human fleet output shows `all` for an omitted list and `0` for an explicit empty list. Structured output reports configured counts, using null for omitted lists, and effective eligible agent and source counts after membership filters. Count configured eligibility, not executable availability.

JSON success is `{"ok":true,"sources":[...],"agents":[...],"fleets":[...],"telemetry":{"export":...},"warnings":[...]}`. JSON failure is `{"ok":false,"error":"..."}`. Add only the `config` help extension to the effective predecessor help contract.

### Configure skill

Provide `skills/acporter-configure/SKILL.md` with `name` and `description` frontmatter. Its `references/config-schema.md` describes the registry model from the agent catalog and fleet changes. A configured `name` matches only the exact advertised display name. A configured `value` matches only the exact advertised nonempty value. Selection confirms the complete bundle before the first prompt. Include the following recorded 2026-11-29 control table. Names are advertised options, not universal guarantees.

| Source | Controls and recorded options |
| --- | --- |
| dsh | `role`: `standard` and 25 `z-*` values. `model`: provider groups and `@meta` options `coder`, `architect`, `debugger`, `reviewer`, `designer`, `librarian`, `reviewer-code`, `reviewer-sec`, `code`. `reasoning_effort`: Minimal through Max. |
| codex | `model`. `reasoning_effort`: Low, Medium, High, Xhigh, Max, Ultra. `fast-mode`. `mode`: Read-only, Workspace access, Auto review, Full access. `collaboration_mode`: Default, Plan. |
| agy | `model`: Gemini 4 Hydrogen, Gemini 3.8 Flash, Claude Sonnet 4.6 (Thinking), Claude Opus 4.6 (Thinking), GPT-OSS 120B (Medium). `thought_level`: Low, Medium, High, Extra. `mode`: Default, Accept edits, Auto, Plan. |
| droid | `autonomy_level`: Auto (Off) `normal`, Spec `spec`, Auto Low `auto-low`, Auto Medium `auto-medium`, Auto High `auto-high`, default `auto-medium`. `model`: default `claude-opus-5-5`, including Opus 5.5, Sonnet 5.5, GPT-6.2 Sol, Gemini 4 Hydrogen. `reasoning_effort`: Low, Medium, High, Extra High, Max. |
| omp | `mode`: Default, Plan. `model`. `thinking`: Off, Auto, low through max. |

The skill follows this sequence:

1. Check the live registry with `acporter --json config check`. Resolve the live path through `Registry::user_path`.
2. Interview in at most three rounds of at most five questions each. Cover controllers, fleets, roles, bindings, write policy, models, reasoning, and exclusions.
3. Read original bytes only from trusted paths. Preserve unrelated TOML and fields absent from the check summary. Keep secrets out of questions, previews, diffs, and reports.
4. Create a private candidate exclusively beside the live registry, without following symlinks or overwriting collisions. Check it with `acporter --json config check --file <candidate>`.
5. Present a verified manual preview of registry and registration changes. Require approval and a cooperative exclusive edit window for every automated rewrite. Without either, stop before modification.
6. Read live workers with `acporter --json telemetry --all`. Unknown or offline is not zero. Stop at the validated candidate and report the blocker when the count is unknown. Request confirmation before restart when workers are active.
7. Create private backups exclusively without following symlinks. Record original registry and host entry identities, bytes, and absence. Verify each backup before replacement.
8. Immediately before installation and restart, recheck candidate bytes, original identity, relevant host entries, and live-worker count. Stop on any conflict. Skip installation and restart when there are no differences.
9. Install by same-directory rename and apply approved registrations within the cooperative edit window. Record each owned write. Preserve unrelated settings.
10. Restart with `systemctl --user restart acporter`. Verify `acporter --json agents` and `acporter setup <host> --fleet <fleet> --verify` for each changed registration.
11. On failure, restore owned writes in reverse order only when each still matches its installed value. Restore recorded absence where applicable. Preserve unrelated settings and report conflicts.
12. Restart after recovery only when the resulting configuration is verified coherent. Verify recovery separately. Report unresolved conflicts and never make a blind second restart.

A comparison and rename cannot provide atomic compare-and-swap against arbitrary independent host editors. The cooperative edit window is mandatory.

For a `read_only = true` agent, use only a qualified trusted binding with an exact confirmed control bundle. The worker's canonical workspace and descendants require a verified read-only bind mount in its process-tree mount namespace. Qualification covers provider edit and process tools and excludes write delegation or escalation. Only a proven Codex `Read-only` bundle may initially qualify. Missing proof, changed profiles, failed isolation, or unknown coverage makes the binding unavailable, not advisory. This protects workspace contents, not external paths, provider bookkeeping, or against a malicious same-user operator. Raw `--role` is a separate operator path.

### Analyze skill

Provide `skills/acporter-analyze/SKILL.md` with metadata and `references/checks.md`. Read snapshot via `acp_telemetry` or `acporter --json telemetry --all`. Query minute history within retained ranges. Split event requests into at most 24-hour slices and follow scoped continuations. Respect the 14-day/64-MiB minute and 3-day/64-MiB event ceilings. Never invent evidence outside retained ranges.

For every check name the fields, time range, denominator, and evidence. Label results `observed` or `inferred`, citing instance and sequence or minute. Use `unavailable` when evidence does not support a conclusion. Gaps invalidate causal claims, not unrelated observations. Deduplicate by instance, worker, and turn. Require complete lifecycle evidence or report insufficient coverage. Avoid division by zero.

These thresholds are proposed triage defaults, not production measurements. Compare weighted minute histograms, never averages of percentiles. Permission wait requires at least 20 samples, a nonzero median, and p95 above three times median. Cold readiness compares equal current and previous windows with at least 20 samples each and p95 above twice baseline. Flag nonzero OOM, timeout, capacity rejection, backpressure, coverage or label loss, and gaps. Group recurring findings by rule when at least two exist.

Report single-turn closed sessions as count and share, not proof of waste. An immediate close occurs at most five seconds after start. Churn requires at least three immediate closes for one controller in ten minutes. Rejection share is reject divided by allow plus reject, with at least ten decisions and share at least 0.5.

For each permission finding, combine `permission.buckets` using `permission.bounds` in the requested retained minute window. The denominator is the sum of `permission.count`. For readiness, use `cold.buckets`, `cold.bounds`, and `cold.count` separately for the current and immediately previous equal-duration windows. If coverage cannot support a comparison, report `unavailable`.

Report positive counts from `outcomes.timeout`, `rejections.capacity`, and `backpressure.ipc` or `backpressure.acp` in each requested history window. Count OOM events from `worker_closed` rows with `measure.oom` set. Cite `coverage.labels`, other reported coverage loss, and `kind:"gap"` evidence separately. Do not infer missing counts from a zero-filled older record. Group findings by their `rule` in the requested window.

Match `worker_started` and `worker_closed` by `(instance, worker)`. Use `turn_ended` and its `turn` identifier to count distinct completed turns. The single-turn share denominator is closes with complete lifecycle evidence in the requested retained window. Compute immediate close from the two `at` values and group by the starting `controller` within each ten-minute window. Sum `decisions.reject` over `decisions.allow` plus `decisions.reject` over the selected retained minute window. Do not substitute other decision classes into that denominator.

### Host documentation

Both skills ship in the source repository. `docs/skills.md` explains explicit copying or symlinking into a host's skills directory. `.agents/skills/` is the verified omp location. Do not claim that the existing release binary, unit, or installer deploys skills.

### Operator seed

Apply this seed only as a future task through the configure procedure. Keep the existing `sources.dsh` and `sources.codex` tables verbatim. The dsh table uses `worker.py`, `state_env = "DSH_HOME"`, and `env = ["DEEPSEEK_API_KEY"]`. The codex table uses `codex-acp` and `env = ["CODEX_API_KEY", "OPENAI_API_KEY"]`.

Read each requested role description from its named role file, joining continuation lines with one space. Skip and report a missing role file. Do not recreate it through an alias whose target is absent. Preserve source tables and local source overrides.

The requested roles are `z-architect`, `z-coder`, `z-debugger`, `z-docs`, `z-go-coder`, `z-market`, `z-qa-analyst`, `z-qa-debugger`, `z-qa-go-test-writer`, `z-qa-spec-writer`, `z-qa-test-writer`, `z-qa-tester`, `z-researcher`, `z-review-arch`, `z-review-general`, `z-review-perf`, `z-review-qa`, `z-review-quality`, `z-review-sec`, `z-review-ux`, `z-rust-coder`, `z-scout`, `z-ts-coder`, `z-victor-voice-writer`, and `z-writer`. Read descriptions from `/home/zhuk/.agents/agents/<name>.md`. For writable roles, the first binding is dsh with `{ id = "role", value = "<name>" }`.

Apply `read_only = true` to seed roles and aliases described as read-only. Remove all unqualified bindings, including dsh, agy, and droid bindings and descriptions imported through aliases. Include a Codex binding only after the catalog's disposable edit and process write-denial proof and writable control. The exact supported bundle must be qualified again after a tested build or profile changes. Omit and report any read-only role with no eligible binding. Never advertise an empty or unverified role.

Writable roles retain their intended dsh bindings and may use the following additional ordered bindings:

- `z-coder`, `z-go-coder`, `z-rust-coder`, and `z-ts-coder`: droid `[{ id = "autonomy_level", value = "auto-medium" }, { id = "model", name = "Sonnet 5.5" }, { id = "reasoning_effort", name = "High" }]`.

`reviewer`, `plan-reviewer`, and `architect` are read-only aliases. Each is omitted if its target role is absent or no qualified binding remains. The seed must not use agy `Default` or `Plan`, droid `normal` or `spec`, a prompt, or a successful control RPC as confinement evidence.

Create `[fleets.droid]` with `sources = ["dsh", "codex", "agy", "omp"]` and `[fleets.codex]` with `sources = ["dsh", "droid", "agy", "omp"]`. Omit their agent lists. Keep agy, omp, and dsh registrations on the built-in `default` fleet. Register droid with `--fleet droid` using the form established by probe P2. Set Codex `[mcp_servers.acporter]` args to `["stdio-bridge", "--fleet", "codex"]`. Preserve its `env` and `tool_timeout_sec = 1865`.

## Risks / Trade-offs

- A restart interrupts active work. Unknown worker counts stop the procedure, and active workers require confirmation.
- Recovery restarts only after coherent configuration is verified. Conflicts remain visible.
- Advertised controls can change. Read-only qualification requires renewed proof after a tested build or profile changes.

## Migration Plan

Implement the four prerequisite changes first. Install the source-repository skills explicitly and apply the seed through the documented procedure. Preserve verified backups until verification succeeds. On failure, follow conflict-aware recovery and restart only after verifying coherence.
