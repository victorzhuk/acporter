---
name: acporter-configure
description: Validate and install an acporter registry and fleet registrations with operator approval, private backups, and conflict-aware recovery.
---

# Configure acporter

Use this procedure to change sources, agent bindings, fleets, or session bridge registrations. See the [registry schema](references/config-schema.md). The daemon loads the registry and its sibling `conf.d/*.toml` at startup. For supported registry changes, `acporter reload` rereads both without disrupting active sessions. The daemon keeps its live configuration if it rejects a reload. Telemetry export mode and endpoint changes still require a restart. Reload does not replace the verified rollout and restart procedure below. A fleet limits one registration, not other callers running as the same user.

## Procedure

### 1. Check the baseline

Run `acporter --json config check` on the operator's installed build. Require exit 0 and `ok: true` before continuing. Inspect each warning. Resolve the live path as `Registry::user_path` does: use `$XDG_CONFIG_HOME/acporter/config.toml` when `XDG_CONFIG_HOME` is absolute. Otherwise use `$HOME/.config/acporter/config.toml` when `HOME` is absolute. Ensure the daemon resolves the same live path. If neither variable gives an absolute path, inspect packaged defaults but stop before making a candidate or installing. If the resolved base file is absent, record its absence. The implicit check skips only the base layer. Packaged defaults and trusted sibling drop-ins still apply.

Privately inspect the effective `conf.d/*.toml` beside the live registry. The loader applies these files after the base registry in sorted filename order, even if the base file is absent. Identify drop-ins that affect the proposed sources, agents, or fleets.

### 2. Confirm the scope

Ask at most five questions per round and use at most three rounds. Cover these choices:

| Choice | Confirm |
| --- | --- |
| Controllers | Hosts and profiles to change. |
| Fleets | Allowed agents and sources per controller. |
| Roles and bindings | Role files, source priority, and any source pins. |
| Write policy | Writable or read-only per role. Apply [read-only qualification](#read-only-qualification). |
| Controls and exclusions | Model, reasoning, and other selections. Record denied sources, omitted roles, and aliases. |

Use the [recorded controls](#recorded-controls) only as a starting point. For the standard seed, use the [concise core seed](#concise-core-seed).

### 3. Record originals and prepare changes

Read original bytes only through trusted paths and with authorized, private handling. Registry trust checks ownership and write permissions, not confidentiality. Keep sensitive fields private, including source arguments, binding `env` values, prompt bodies, and host credentials. Do not bypass a restriction on credential files. If private handling is unavailable, stop and leave the live configuration unchanged. Do not change permissions on live originals without separate operator approval.

Record each target path, file identity, bytes, and any absence. For a host file, also record the exact acporter entry and whether that entry exists. Reject symlinks for write targets and staging paths. Check the file type, owner, and permissions before using existing inputs. Confirm the effective host destination and any profile overlays. Use `acporter setup <host> --fleet <fleet>` for registration instructions. Include `--profile <name>` when applicable. Do not execute a generated registration command as part of this procedure.

Record the names, identities, and bytes of the effective drop-ins, or record their absence. Keep these records private. This procedure does not install drop-ins.

Start with the original registry bytes, not the check summary. Preserve unrelated TOML, comments, source overrides, and fields that the summary omits. Start with an empty registry if the original is absent. Prepare targeted host-entry edits that preserve unrelated settings and sibling servers. Do not include secrets in questions, previews, diffs, journals, or reports.

### 4. Create and validate the private candidate

Create a unique candidate file in the live registry directory. Use exclusive creation without following symlinks. Reject path collisions. Use mode `0600` for the file and `0700` for any new private directory. If the registry directory is absent, create it privately only when authorized. Never replace an unrelated file or change its permissions.

Run `acporter --json config check --file "$candidate"`, where `candidate` is the candidate path. The check uses the candidate's sibling `conf.d` by default. To specify a directory explicitly, set `drop_in_dir` to the effective drop-in directory. Run `acporter --json config check --file "$candidate" --drop-in-dir "$drop_in_dir"`. The explicit directory must exist. It replaces the sibling `conf.d` for this check only.

Require exit 0 and `ok: true` for the registry and drop-ins that the daemon will load. On exit 1, record the safe diagnostic and stop before installation. This includes invalid TOML, an untrusted file, and an explicitly missing file or directory. The check never contacts the daemon.

Inspect every warning. A missing executable reports `agent <a>: source <s> executable not found` for each affected binding. A source with no configured binding reports `source <s> executable not found`. Warnings do not change eligibility, read-only status, or fleet counts. An unset or invalid calling-process `PATH` prevents checks of PATH-relative commands. Absolute commands are still checked. Verify the daemon service's PATH separately when relevant. Treat offline success as validation, not proof that a binding can launch or enforce read-only access.

### 5. Preview and obtain approval

Compute SHA-256 from the exact validated candidate bytes. Build the manual registry preview from that candidate and the recorded original. Show intended source names, agent and binding changes, fleet filters, and omissions. Do not show raw file diffs, source arguments, environment values, prompt bodies, or credentials.
Identify any drop-in effects on the proposed catalog without showing private contents.

For each host edit, identify the host, profile, destination, and acporter entry. Verify the exact before and after deltas against the recorded entry. Show only `command`, `args`, and `tool_timeout_sec` lines from that entry. Identify an absent entry or allowed field as absent. Show no other entry fields or sibling servers. If an exact delta contains a secret or needs another field, stop. Do not seek approval on a redacted or incomplete delta.

Ask the operator to approve the candidate SHA-256, the exact host-entry deltas, and a cooperative exclusive edit window for all targets. Require an explicit operator answer before replacing any target. A journal entry, file note, or agent statement is not approval. Stop at the validated candidate if the operator refuses or no window exists. Keep the window through verification and any recovery. A comparison and rename cannot prevent a non-cooperating editor from writing between operations.

### 6. Check live workers

Run `acporter --json telemetry --all`. Count every row in the `workers` array, including idle and starting workers. Do not infer zero from an absent or malformed array, an offline daemon, or a failed command. If the count is unknown, stop at the validated candidate and report why. If the count is positive, obtain explicit confirmation before any replacement that requires a restart. Identify the observed count and the interruption risk. Stop if the operator refuses.

### 7. Detect no changes before creating backups

Confirm that the approved edit window is still open. Recheck the candidate hash, original file identities and bytes or absence, and exact affected host entries. Stop on any conflict. Compare the approved registry bytes and host-entry edits against the verified originals, including absence. If nothing differs, report no changes and stop. Do not create backups, replace targets, or restart.

If anything differs, create and verify private backups before continuing.

Create a unique backup directory beside the live registry with mode `0700`. Create backup files with mode `0600`. Use exclusive creation and no symlink following. Reject collisions. Back up the exact original registry bytes and each changed host entry, with sufficient private backup data to restore the entry. Record original identities, exact bytes, and file or entry absence. Keep any host backup that contains credentials private. Never print it.

Verify the backup bytes against the recorded originals and check each absence record. Compare the backed-up host entry against its recorded original. If any backup fails verification, stop before replacing any target and report the failure. Keep the backups until step 10 or step 12 verifies success.

### 8. Recheck before installation and restart

Immediately before installation, recheck the candidate hash, original file identities and bytes or absence, and the exact affected host entries. Recheck the live worker count with step 6. Stop on any conflict, unknown worker count, expired edit window, or missing confirmation.
Stop before installation if the effective drop-ins do not match those used for candidate validation.

Immediately before restart, recheck the installed registry against the approved candidate hash. Recheck unchanged targets against the recorded originals and changed targets against the exact recorded installed values. Confirm that the effective drop-ins still match those used for candidate validation. Confirm that the edit window is still open. Recheck the worker count. Renew confirmation if the observed active workers differ from those covered by the operator's answer. Do not restart if any gate fails. If a target was already changed, use steps 11 and 12.

### 9. Install only the approved changes

Within the edit window, stage only approved edits. Leave unchanged targets in place. Stage each changed host file privately alongside its destination, preserving unrelated bytes and settings. Before each replacement, recheck the target and record the staged file identity and digest in the private journal. Record the path, entry selector, and original and intended installed hashes or absence. Do not record secret contents.

Replace the changed registry with the validated candidate by same-directory rename. Apply each staged host edit by same-directory rename. Read back each installed file privately and mark each completed write in order. Keep the verified backups for recovery.

On an interruption, resume with recovery, not installation. If a write lacks a completion record, verify its staged file identity and digest against the current target. If both match, treat the write as completed. If the target still matches the recorded original, no restore is needed. Otherwise leave the target unchanged and report the ownership conflict.

### 10. Restart and verify the rollout

After the final checks in step 8, run `systemctl --user restart acporter`. Require `systemctl --user is-active acporter` to report `active`. Repeat `acporter --json config check`. Require `ok: true` and inspect the warnings. Require `acporter --json agents` to show the expected catalog. Check `acporter --json agents --fleet <fleet>` for each changed fleet. Compare intended members, sources, binding order, and eligibility to the candidate.

From the intended host context, run `acporter setup <host> --fleet <fleet> --verify` for each changed fleet registration. Use the same `--profile <name>` when applicable. For a bare registration, omit `--fleet`. Require exit 0 and `"status":"registered"`. These checks verify registration and bridge discovery, not provider selection or actual controller use.

Run [seed selection proof](#seed-selection-proof) when applying the seed. If a write, restart, or required verification fails, use steps 11 and 12. On success, report the verified results. Delete the private backups only after rollout verification succeeds and any agreed recovery window ends.

### 11. Restore owned writes after failure

Within the edit window, walk completed writes in reverse order. Compare each current registry or acporter entry to its recorded installed value immediately before restoring it. Keep any value that differs, report the conflict, and continue checking the other owned writes. Do not overwrite an independent edit.

For an unchanged installed registry, restore the verified original bytes by same-directory rename. If the registry was absent originally, remove the installed file only while its bytes still match the installed candidate. For each matching host entry, restore the original entry from the verified backup or remove the entry if it was absent. Preserve unrelated host settings and entries, including unrelated changes made since installation. Do not replace a whole host file to restore one entry. Report any restore failure and keep its evidence.

If the procedure created a host file, restore its absence only if removal preserves all unrelated settings. Otherwise remove only the owned entry and report the file that remains.

### 12. Verify recovery before and after restart

Before any recovery restart, verify the restored registry and affected entries against the recorded originals, including absence. Require `acporter --json config check` to exit 0 with `ok: true`. Check that restored entries reference valid fleets in that registry. Stop without restart if any conflict or failed restore leaves coherence unverified. Keep the backups and report unresolved paths and entries without their contents.

If no restart was attempted and the original daemon state is verified intact, verify that state without restarting. Otherwise, recheck the edit window and worker gate before a recovery restart. If the count is unknown, stop without restart and report that recovery is unverified. Obtain explicit confirmation if workers are active. Never issue a blind second restart.

Verify recovery separately from the failed rollout. Check daemon activity, the registry, and the unscoped catalog against the baseline. Verify each restored registration with its original fleet and profile. Verify recorded absence by checking the entry is absent, not by requiring `registered`. Report conflicts and failed checks separately. Delete the private backups only after recovery verification succeeds and any agreed recovery window ends.

## Read-only qualification

For `read_only = true`, retain only independently qualified, trusted bindings. Initially only the proven Codex `Read-only` bundle qualifies: `source = "codex"` requiring `{ id = "mode", name = "Read-only" }` (by exact display name, not `value`), admitting any subset of distinct extra controls `model`, `reasoning_effort`, and `fast-mode` (by exact `name` or `value`, in any configured order), and permitting a trusted `body` (`allows_body = true`, where missing or untrusted configured bodies follow normal binding failure handling). Nonempty `env` and unlisted controls (such as `collaboration_mode`) disqualify a read-only binding; an empty `env` does not.

The registry shape alone does not establish qualification. Verify the exact installed build and source profile. The recorded acceptance in the repository's `docs/agents.md` covers `codex-cli 0.175.0`, `@agentclientprotocol/codex-acp 2.9.0`, and trusted source profile `source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY]`. Incomplete stage evidence or a version or profile mismatch withholds qualification pending requalification.

For every launch, require a verified read-only bind mount of the canonical workspace and its descendants. Place it in the worker process tree's mount namespace. Require the daemon to refuse worker approval requests. Require provider controls that exclude write delegation or escalation. Qualification must cover provider edit and process tools. A label, a prompt, or a successful control RPC does not prove confinement. Neither agy `Default` or `Plan` nor droid `normal` or `spec` qualifies.

Remove unqualified bindings. Omit and report each agent or alias with no qualified binding. A changed build or profile, failed isolation, or unknown coverage makes the binding unavailable until requalification. The policy protects the workspace contents, not external paths, provider bookkeeping, or against a malicious same-user operator. Raw `--role` is a separate operator path, not a qualified catalog launch.

## Recorded controls

The `codex` and `fx-worker` rows are from 2026-12-10. The other rows are from 2026-11-29. These historical advertised options do not define seed selections. Reconfirm selections on the installed source.

| Source | Controls and recorded options |
| --- | --- |
| dsh | `role`: `standard` and 25 `z-*` values. `model`: provider groups and `@meta` options `coder`, `architect`, `debugger`, `reviewer`, `designer`, `librarian`, `reviewer-code`, `reviewer-sec`, `code`. `reasoning_effort`: Minimal through Max. |
| codex | `model`: `gpt-6.2-sol` (`6.2 Sol`), `gpt-6.2-astra` (`6.2 Astra`), and legacy models. `reasoning_effort`: `low` (`Low`), `medium` (`Medium`), `high` (`High`), `xhigh` (`Xhigh`), `max` (`Max`), `ultra` (`Ultra`). `fast-mode`: `off` (`Off`), `on` (`On`). `mode`: `Read-only` (`read-only`), `Workspace access` (`workspace-write`), `Auto review` (`agent`), `Full access` (`agent-full-access`). `collaboration_mode`: `Default`, `Plan`. |
| fx-worker | `provider`: staged route (`zai`, `qwen`, etc.). `model`: `glm-5.3-flash`, `glm-5.4`, `deepseek-v4.1-flash-1017`. `effort`: `auto` (`default`), `low`, `high`, `max`. `mode`: `Auto` (`auto`), `Ask` (`ask`), `Full access` (`full-access`). |
| agy | `model`: Gemini 4 Hydrogen, Gemini 3.8 Flash, Claude Sonnet 4.6 (Thinking), Claude Opus 4.6 (Thinking), GPT-OSS 120B (Medium). `thought_level`: Low, Medium, High, Extra. `mode`: Default, Accept edits, Auto, Plan. |
| droid | `autonomy_level`: Auto (Off) `normal`, Spec `spec`, Auto Low `auto-low`, Auto Medium `auto-medium`, Auto High `auto-high`. Default: `auto-medium`. `model`: default `claude-opus-5-5`, including Opus 5.5, Sonnet 5.5, GPT-6.2 Sol, Gemini 4 Hydrogen. `reasoning_effort`: Low, Medium, High, Extra High, Max. |
| omp | `mode`: Default, Plan. `model`. `thinking`: Off, Auto, low through max. |

## Concise core seed

Preserve `[sources.dsh]`, `[sources.codex]`, unrelated TOML, local overrides, `[telemetry]`, and the entire `# dsh-ctl:begin..end` block (`[sources.fx]`, `wf-*`, `[fleets.dsh-ctl]`) byte-for-byte.

Retire the thirteen legacy stack-split `z-*` `[[agent]]` entries on `dsh` (`z-coder`, `z-debugger`, `z-docs`, `z-go-coder`, `z-qa-analyst`, `z-qa-debugger`, `z-qa-go-test-writer`, `z-qa-spec-writer`, `z-qa-test-writer`, `z-rust-coder`, `z-ts-coder`, `z-victor-voice-writer`, `z-writer`) from the catalog. Keep `[sources.dsh]` registered so raw `acporter spawn --role <z-role> dsh ...` launches stay available on demand.

Add `[sources.fx-worker]` outside `# dsh-ctl:begin..end`. Use general launcher mode without the `dsh-ctl` manifest or `dshctl-handoff` output requirements. Replace `<fx-worker-path>` with the absolute path to the general launcher. Replace `<roles-dir>` with the absolute path to the trusted role files.

```toml
[sources.fx-worker]
command = "<fx-worker-path>"
args = ["--general"]
state_env = "FX_HOME"
env = []
```

General `fx-worker` accepts only `zai` or `qwen` via `FX_WORKER_ROUTE`. It requires an existing `0700` user-owned non-symlink `FX_HOME` distinct from `~/.fx`. It stages only the selected provider in private worker settings. It exports only the selected route credential from `~/.config/dsh-ctl/credentials.json` (`0600`). An absent or unknown route, unsafe state, or missing or unsafe credential fails before exec. Verify the model and explicit reasoning fields in the outgoing payload for each deployed pair. This includes `enable_thinking: true` on `qwen` and explicit `reasoning_effort` on `zai`.

Seed these ten core agents. Use the operator subagent matrix for each agent's model and effort and for each worker's route. Do not use the historical options above as seed defaults. For reviewers, set `{ id = "mode", name = "Read-only" }` and the assigned `model` and `reasoning_effort`. For workers, set `FX_WORKER_ROUTE` and `provider` to the assigned route. Set `model` and `effort` from the same matrix row. Set `mode = "full-access"` on all four worker bindings.

| Agent | `read_only` | Source | Lens or role file |
| --- | --- | --- | --- |
| `review-arch` | `true` | `codex` | `<roles-dir>/review-arch.md` |
| `review-design` | `true` | `codex` | `<roles-dir>/review-design.md` |
| `review-code` | `true` | `codex` | `<roles-dir>/review-code.md` |
| `review-common` | `true` | `codex` | `<roles-dir>/review-common.md` |
| `review-code-hard` | `true` | `codex` | `<roles-dir>/review-code.md` |
| `review-common-hard` | `true` | `codex` | `<roles-dir>/review-common.md` |
| `coder` | `false` | `fx-worker` | `<roles-dir>/coder.md` |
| `debugger` | `false` | `fx-worker` | `<roles-dir>/debugger.md` |
| `architect` | `false` | `fx-worker` | `<roles-dir>/architect.md` (body requests no edits) |
| `scout` | `false` | `fx-worker` | `<roles-dir>/scout.md` (body requests no edits) |

Before installation, verify the exact advertised `model` and `reasoning_effort` selectors on the installed `codex-acp` bundle. Verify live `Read-only` confinement per [read-only qualification](#read-only-qualification). If the qualified bundle has `allows_body = true`, each reviewer binding must use its trusted lens file. Use a regular UTF-8 file of at most 65,536 bytes. The daemon user must own the file and resolved parent. Neither may be writable by group or others. If `systemPrompt` append is unsupported, qualify the bodyless binding before use. Omit `body` on that binding. Supply the named lens in each dispatch prompt. `fx-worker` has no qualified read-only mode. The `architect` and `scout` bodies request no edits but do not prevent writes.

Restrict interactive hosts to the ten core agents. Keep `wf-*` and `[sources.fx]` isolated from interactive fleets.

```toml
[fleets.core]
description = "Concise interactive core catalog."
agents = ["review-arch", "review-design", "review-code", "review-common", "review-code-hard", "review-common-hard", "coder", "debugger", "architect", "scout"]
sources = ["codex", "fx-worker", "dsh", "agy", "omp"]

[fleets.droid]
agents = ["review-arch", "review-design", "review-code", "review-common", "review-code-hard", "review-common-hard", "coder", "debugger", "architect", "scout"]
sources = ["codex", "fx-worker", "dsh", "agy", "omp"]

[fleets.codex]
agents = ["coder", "debugger", "architect", "scout"]
sources = ["fx-worker", "dsh", "droid", "agy", "omp"]
```

`[fleets.droid]` admits all ten core agents and `[sources.fx-worker]`. It excludes `wf-*`, `[sources.fx]`, and self-recursive `droid`. `[fleets.codex]` admits exactly the four general workers and includes `[sources.fx-worker]`. It excludes reviewers, `wf-*`, `[sources.fx]`, and self-recursive `codex`.

Apply only these registration edits after checking `FACTORY_HOME_OVERRIDE`, `CODEX_HOME`, `DSH_HOME`, `OMP_PROFILE`, `PI_PROFILE`, `PI_CODING_AGENT_DIR`, and `docs/host-registration.md`:

| Host | Exact edit | Verify command |
| --- | --- | --- |
| agy | Set `mcpServers.acporter.args` in `~/.gemini/config/mcp_config.json` to `["stdio-bridge", "--fleet", "core"]`. | `acporter setup agy --fleet core --verify` |
| omp | Set `mcpServers.acporter.args` in `~/.omp/agent/mcp.json` to `["stdio-bridge", "--fleet", "core"]`. | `acporter setup omp --fleet core --verify` |
| dsh (`acp`) | Set `mcp-acporter` `config.args` in `~/.dsh/profiles/acp/cordis.patch.yml` to `["stdio-bridge", "--fleet", "core"]`. | `acporter setup dsh --profile acp --fleet core --verify` |
| droid | Keep `mcpServers.acporter.args` in `~/.factory/mcp.json` at `["stdio-bridge", "--fleet", "droid"]` without changing sibling JSON; do not run `droid mcp add`. | `acporter setup droid --fleet droid --verify` |
| Codex | Keep `[mcp_servers.acporter]` `args` in `~/.codex/config.toml` at `["stdio-bridge", "--fleet", "codex"]`, preserving `env` and `tool_timeout_sec = 1865`. | `acporter setup codex --fleet codex --verify` |

Update any host skill instructions (such as `agy`'s `dsh-swarm-subagents/SKILL.md`) within the same approved edit window and backup procedure so callers dispatch the concise core `agent` names instead of legacy `z-*` roles.

### Seed selection proof

Run serial probes with an outer deadline in one disposable workspace against the installed registry from steps 9 and 10. Run once per core agent:

```sh
acporter --json spawn --fleet core --agent "$agent" 'Reply with the single word OK. Do not use tools.'
```

Require ACP-confirmed selection completion before the prompt on all ten launches. Check `acporter --json agents --fleet core` for `readOnly`. Require `true` for the six reviewers and `false` for the four general workers. From the same workspace, run `acporter --json status "$handle"` to verify the expected `agent` and `source`. A `null` status model is valid when authenticated ACP selection evidence confirms the expected model. Close every returned handle with `acporter close "$handle"` on success, failure, or interruption.

Compare exact source and agent inventories for `core`, `codex`, `droid`, and `dsh-ctl` via `acporter --json agents --fleet <name>`. Confirm `not_in_fleet` before starting a worker when spawning a reviewer on `--fleet codex` and when spawning a managed `wf-*` agent on `--fleet core`. Verify one raw `dsh` role launch (`acporter --json spawn --fleet core --role <name> dsh ...`) and close the handle.

Verify catalog dispatch from `agy` and `droid` (passing the named lens in the prompt on the bodyless reviewer path when applicable), and confirm `dsh-ctl` managed catalog and workflow launcher still select their recorded bindings. If a controller or analyst check is unavailable, report it as unverified; a CLI spawn or setup check is not equivalent controller evidence.

On any failure, close probe handles and restore only owned unchanged writes in reverse order per steps 11 and 12. Verify recovery separately without a blind second restart, and retain private backups through verified rollout or recovery and the agreed recovery window.
