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

Use `acporter config check [--file PATH]` for human output. Prefix the command with `--json` for JSON output. Accept `--file` once and preserve non-UTF-8 paths. Reject extra arguments, missing operands, and trailing or duplicate JSON flags. The check never contacts the daemon, reads telemetry, or prints raw registry contents.

Resolve the implicit registry with `Registry::load_user`: absolute XDG takes priority over absolute HOME. A missing implicit registry or unresolved path checks packaged defaults. For an explicit path, a `symlink_metadata` `NotFound` reports `<path>: registry file does not exist`. Otherwise use `Registry::load` with the current UID. Apply the daemon's trust checks.

Success exits 0 with empty stderr. JSON output is one compact line with a terminating newline:

```json
{"ok":true,"sources":["agy","droid","dsh","omp"],"agents":[],"fleets":[{"name":"default","configured":{"agents":null,"sources":null},"effective":{"agents":0,"sources":4}}],"telemetry":{"export":"noop"},"warnings":["PATH is not set; PATH-relative executables were not checked"]}
```

Reuse the unfiltered catalog for `sources` and `agents`. Agent rows contain `name`, `description`, `disabled`, `readOnly`, `eligible`, and ordered `binds`. Binding rows contain `source`, `set` entries with `id` and either `name` or `value`, and optional `body` path and `env` names. Never report source arguments, binding environment values, or body contents.

List `default` first, then configured fleets by name. `configured.agents` and `configured.sources` are `null` for omitted lists or their lengths otherwise. Count registered sources admitted by the fleet. Count enabled, admitted agents with at least one qualified binding to an admitted source. Executable availability never changes counts, `eligible`, or `readOnly`. Report the configured telemetry export mode.

Emit warnings in this order:

1. `PATH is not set; PATH-relative executables were not checked` when `PATH` is unset.
2. `PATH entry <index> is empty or relative; PATH-relative executables were not checked` once when the resolver rejects a PATH entry.
3. `agent <a>: source <s> executable not found` for each checked missing executable, in agent name and binding priority order.
4. `source <s> executable not found` for each checked missing executable on an unreferenced source, in source name order.

Resolve absolute commands even when PATH-relative commands cannot be checked. Never treat an unchecked command as missing or a present command as read-only qualification.

Human output starts with the existing agents table or `No agents are defined.`. Follow it with `Sources: ` and comma-separated names, then `Fleets:`. Indent fleet rows two spaces. Pad fleet names to the longest name. Use `all` for omitted lists and `0` for empty lists. For example:

```text
  default  agents all  sources all  effective 0 agents, 4 sources
```

Finish with `Telemetry export: <mode>` and either `Warnings: none` or `Warnings:` followed by one two-space-indented warning per line.

Load failure exits 1. JSON prints `{"ok":false,"error":"<text>"}` on stdout with empty stderr. Human output prints `acporter: config check: <text>` on stderr with empty stdout. Use the missing-file text above or the registry diagnostic. Never include registry content.

Invalid arguments exit 2 with no stdout and one stderr line: `acporter: invalid arguments. Usage: acporter config check [--file PATH]. See 'acporter config --help'.` Preserve the existing repeated-prefix and out-of-scope JSON diagnostics. Add `config` to the JSON scope list.

Root help lists `config` under Setup and service and on the `--json` option line. `config -h`, `config --help`, `config check -h`, `config check --help`, `help config`, and `help config check` print the same page. Its synopsis is `acporter config check [--file PATH]`. The page describes the global `--json` form and says: `Executable checks use the calling process's PATH. The daemon uses its user service's PATH.`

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
5. Present a verified manual preview of registry and registration changes. Show only `command`, `args`, and `tool_timeout_sec` lines from the acporter host entry. Require explicit operator approval tied to the candidate SHA-256 and exact host-entry changes. Require a cooperative exclusive edit window. A journal entry, file note, or agent statement does not authorize modification.
6. Read live workers with `acporter --json telemetry --all`. Unknown or offline is not zero. Stop at the validated candidate and report the blocker when the count is unknown. Request confirmation before restart when workers are active.
7. Recheck the approved candidate and original targets. If there are no differences, skip backups, installation, and restart. Otherwise create backups beside the registry without following symlinks or overwriting collisions. Use mode `0700` for a private directory and `0600` for private files. Record original registry and host entry identities, bytes, and absence. Verify each backup before replacement. Delete backups only after successful verification.
8. Immediately before installation and restart, recheck candidate bytes, file identities, relevant host entries, and live-worker count. Stop on any conflict.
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

Apply the operator seed through the configure procedure. Keep the existing `sources.dsh` and `sources.codex` tables verbatim.

Read each requested role description from its named role file, joining continuation lines with one space. Skip and report a missing role file. Do not recreate it through an alias whose target is absent. Preserve source tables and local source overrides.

Seed the 13 writable roles: `z-coder`, `z-debugger`, `z-docs`, `z-go-coder`, `z-qa-analyst`, `z-qa-debugger`, `z-qa-go-test-writer`, `z-qa-spec-writer`, `z-qa-test-writer`, `z-rust-coder`, `z-ts-coder`, `z-victor-voice-writer`, and `z-writer`. Read descriptions from `~/.agents/agents/<NAME>.md`. The first binding is dsh with `{ id = "role", value = "<name>" }`.

Omit and report the 12 read-only roles: `z-architect`, `z-market`, `z-qa-tester`, `z-researcher`, `z-review-arch`, `z-review-general`, `z-review-perf`, `z-review-qa`, `z-review-quality`, `z-review-sec`, `z-review-ux`, and `z-scout`. The installed Codex build has no current read-only qualification. Repeat qualification separately before seeding these roles. Never advertise an empty or unverified role.

Writable roles retain their intended dsh bindings and may use the following additional ordered bindings:

- `z-coder`, `z-go-coder`, `z-rust-coder`, and `z-ts-coder`: droid with `body` set to the absolute path of the matching role file. Use `[{ id = "autonomy_level", value = "auto-medium" }, { id = "model", name = "Sonnet 5.5" }, { id = "reasoning_effort", name = "High" }]`.

`reviewer`, `plan-reviewer`, and `architect` are read-only aliases. Each is omitted if its target role is absent or no qualified binding remains. The seed must not use agy `Default` or `Plan`, droid `normal` or `spec`, a prompt, or a successful control RPC as confinement evidence.

Create `[fleets.droid]` with `sources = ["dsh", "codex", "agy", "omp"]` and `[fleets.codex]` with `sources = ["dsh", "droid", "agy", "omp"]`. Omit their agent lists. Keep agy, omp, and dsh registrations on the built-in `default` fleet. Edit only `mcpServers.acporter.args` in `~/.factory/mcp.json` to `["stdio-bridge", "--fleet", "droid"]`. Do not run `droid mcp add`. Set Codex `[mcp_servers.acporter]` args to `["stdio-bridge", "--fleet", "codex"]`. Preserve its `env` and `tool_timeout_sec = 1865`.

After installation, run one positive spawn per seeded dsh binding and one explicitly pinned spawn per droid binding from the approved installed registry. Require ACP confirmation of the exact configured bundle before the first prompt. Verify the selected agent and source in status. Record the dsh model as not requested. Record the droid status model as not published when the confirmed label is outside the publication allowlist; successful launch against the approved registry is the selection evidence. A null status model alone is not a provider refusal. Close each session. If ACP refuses a selection, report and remove that binding through one corrected installation round with fresh approval.

## Risks / Trade-offs

- A restart interrupts active work. Unknown worker counts stop the procedure, and active workers require confirmation.
- Recovery restarts only after coherent configuration is verified. Conflicts remain visible.
- Advertised controls can change. Read-only qualification requires renewed proof after a tested build or profile changes.

## Migration Plan

Apply the seed after offline validation and explicit operator approval. Read the skills from the repository for this rollout. Preserve verified backups until verification succeeds, then delete them. On failure, follow conflict-aware recovery and restart only after verifying coherence.
