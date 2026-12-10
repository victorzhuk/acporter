---
name: acporter-configure
description: Validate and install an acporter registry and fleet registrations with operator approval, private backups, and conflict-aware recovery.
---

# Configure acporter

Use this procedure to change sources, agent bindings, fleets, or session bridge registrations. See the [registry schema](references/config-schema.md). The daemon loads registry changes at restart. A fleet limits one registration, not other callers running as the same user.

## Procedure

### 1. Check the baseline

Run `acporter --json config check` on the operator's installed build. Require exit 0 and `ok: true` before continuing. Inspect each warning. Resolve the live path as `Registry::user_path` does: use `$XDG_CONFIG_HOME/acporter/config.toml` when `XDG_CONFIG_HOME` is absolute. Otherwise use `$HOME/.config/acporter/config.toml` when `HOME` is absolute. Ensure the daemon resolves the same live path. If neither variable gives an absolute path, inspect packaged defaults but stop before making a candidate or installing. If the resolved file is absent, record absence. The implicit check uses packaged defaults in that case.

### 2. Confirm the scope

Ask at most five questions per round and use at most three rounds. Cover these choices:

| Choice | Confirm |
| --- | --- |
| Controllers | Hosts and profiles to change. |
| Fleets | Allowed agents and sources per controller. |
| Roles and bindings | Role files, source priority, and any source pins. |
| Write policy | Writable or read-only per role. Apply [read-only qualification](#read-only-qualification). |
| Controls and exclusions | Model, reasoning, and other selections. Record denied sources, omitted roles, and aliases. |

Use the [recorded controls](#recorded-controls) only as a starting point. For the standard seed, use the [writable-role seed](#writable-role-seed).

### 3. Record originals and prepare changes

Read original bytes only through trusted paths and with authorized, private handling. Registry trust checks ownership and write permissions, not confidentiality. Keep sensitive fields private, including source arguments, binding `env` values, prompt bodies, and host credentials. Do not bypass a restriction on credential files. If private handling is unavailable, stop and leave the live configuration unchanged. Do not change permissions on live originals without separate operator approval.

Record each target path, file identity, bytes, and any absence. For a host file, also record the exact acporter entry and whether that entry exists. Reject symlinks for write targets and staging paths. Check the file type, owner, and permissions before using existing inputs. Confirm the effective host destination and any profile overlays. Use `acporter setup <host> --fleet <fleet>` for registration instructions. Include `--profile <name>` when applicable. Do not execute a generated registration command as part of this procedure.

Start with the original registry bytes, not the check summary. Preserve unrelated TOML, comments, source overrides, and fields that the summary omits. Start with an empty registry if the original is absent. Prepare targeted host-entry edits that preserve unrelated settings and sibling servers. Do not include secrets in questions, previews, diffs, journals, or reports.

### 4. Create and validate the private candidate

Create a unique candidate file in the live registry directory. Use exclusive creation without following symlinks. Reject path collisions. Use mode `0600` for the file and `0700` for any new private directory. If the registry directory is absent, create it privately only when authorized. Never replace an unrelated file or change its permissions.

Run `acporter --json config check --file "$candidate"`, where `candidate` is the candidate path. Require exit 0 and `ok: true`. On exit 1, record the safe diagnostic and stop before installation. This includes invalid TOML, an untrusted file, and an explicitly missing file. The check never contacts the daemon.

Inspect every warning. A missing executable reports `agent <a>: source <s> executable not found` for each affected binding. A source with no configured binding reports `source <s> executable not found`. Warnings do not change eligibility, read-only status, or fleet counts. An unset or invalid calling-process `PATH` prevents checks of PATH-relative commands. Absolute commands are still checked. Verify the daemon service's PATH separately when relevant. Treat offline success as validation, not proof that a binding can launch or enforce read-only access.

### 5. Preview and obtain approval

Compute SHA-256 from the exact validated candidate bytes. Build the manual registry preview from that candidate and the recorded original. Show intended source names, agent and binding changes, fleet filters, and omissions. Do not show raw file diffs, source arguments, environment values, prompt bodies, or credentials.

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

Immediately before restart, recheck the installed registry against the approved candidate hash. Recheck unchanged targets against the recorded originals and changed targets against the exact recorded installed values. Confirm that the edit window is still open. Recheck the worker count. Renew confirmation if the observed active workers differ from those covered by the operator's answer. Do not restart if any gate fails. If a target was already changed, use steps 11 and 12.

### 9. Install only the approved changes

Within the edit window, stage only approved edits. Leave unchanged targets in place. Stage each changed host file privately alongside its destination, preserving unrelated bytes and settings. Before each replacement, recheck the target and record the staged file identity and digest in the private journal. Record the path, entry selector, and original and intended installed hashes or absence. Do not record secret contents.

Replace the changed registry with the validated candidate by same-directory rename. Apply each staged host edit by same-directory rename. Read back each installed file privately and mark each completed write in order. Keep the verified backups for recovery.

On an interruption, resume with recovery, not installation. If a write lacks a completion record, verify its staged file identity and digest against the current target. If both match, treat the write as completed. If the target still matches the recorded original, no restore is needed. Otherwise leave the target unchanged and report the ownership conflict.

### 10. Restart and verify the rollout

After the final checks in step 8, run `systemctl --user restart acporter`. Require `systemctl --user is-active acporter` to report `active`. Repeat `acporter --json config check`. Require `ok: true` and inspect the warnings. Require `acporter --json agents` to show the expected catalog. Check `acporter --json agents --fleet <fleet>` for each changed fleet. Compare intended members, sources, binding order, and eligibility to the candidate.

From the intended host context, run `acporter setup <host> --fleet <fleet> --verify` for each changed fleet registration. Use the same `--profile <name>` when applicable. For a bare registration, omit `--fleet`. Require exit 0 and `"status":"registered"`. These checks verify registration and bridge discovery, not provider selection or actual controller use.

Run [seed selection proof](#seed-selection-proof) when applying the seed. If a write, restart, or required verification fails, use steps 11 and 12. On success, report the verified results and delete the private backups.

### 11. Restore owned writes after failure

Within the edit window, walk completed writes in reverse order. Compare each current registry or acporter entry to its recorded installed value immediately before restoring it. Keep any value that differs, report the conflict, and continue checking the other owned writes. Do not overwrite an independent edit.

For an unchanged installed registry, restore the verified original bytes by same-directory rename. If the registry was absent originally, remove the installed file only while its bytes still match the installed candidate. For each matching host entry, restore the original entry from the verified backup or remove the entry if it was absent. Preserve unrelated host settings and entries, including unrelated changes made since installation. Do not replace a whole host file to restore one entry. Report any restore failure and keep its evidence.

If the procedure created a host file, restore its absence only if removal preserves all unrelated settings. Otherwise remove only the owned entry and report the file that remains.

### 12. Verify recovery before and after restart

Before any recovery restart, verify the restored registry and affected entries against the recorded originals, including absence. Require `acporter --json config check` to exit 0 with `ok: true`. Check that restored entries reference valid fleets in that registry. Stop without restart if any conflict or failed restore leaves coherence unverified. Keep the backups and report unresolved paths and entries without their contents.

If no restart was attempted and the original daemon state is verified intact, verify that state without restarting. Otherwise, recheck the edit window and worker gate before a recovery restart. If the count is unknown, stop without restart and report that recovery is unverified. Obtain explicit confirmation if workers are active. Never issue a blind second restart.

Verify recovery separately from the failed rollout. Check daemon activity, the registry, and the unscoped catalog against the baseline. Verify each restored registration with its original fleet and profile. Verify recorded absence by checking the entry is absent, not by requiring `registered`. Report conflicts and failed checks separately. Delete the private backups only after recovery verification succeeds.

## Read-only qualification

For `read_only = true`, retain only independently qualified, trusted bindings. Initially only the proven Codex `Read-only` bundle qualifies: `source = "codex"` requiring `{ id = "mode", name = "Read-only" }` (by exact display name, not `value`), admitting any subset of distinct extra controls `model`, `reasoning_effort`, and `fast-mode` (by exact `name` or `value`, in any configured order), and permitting a trusted `body` (`allows_body = true`, where missing or untrusted configured bodies follow normal binding failure handling). Nonempty `env` and unlisted controls (such as `collaboration_mode`) disqualify a read-only binding; an empty `env` does not.

The registry shape alone does not establish qualification. Verify the exact installed build and source profile. The recorded acceptance in the repository's `docs/agents.md` covers `codex-cli 0.175.0`, `@agentclientprotocol/codex-acp 2.9.0`, and trusted source profile `source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY]`. Incomplete stage evidence or a version or profile mismatch withholds qualification pending requalification.

For every launch, require a verified read-only bind mount of the canonical workspace and its descendants. Place it in the worker process tree's mount namespace. Require the daemon to refuse worker approval requests. Require provider controls that exclude write delegation or escalation. Qualification must cover provider edit and process tools. A label, a prompt, or a successful control RPC does not prove confinement. Neither agy `Default` or `Plan` nor droid `normal` or `spec` qualifies.

Remove unqualified bindings. Omit and report each agent or alias with no qualified binding. A changed build or profile, failed isolation, or unknown coverage makes the binding unavailable until requalification. The policy protects the workspace contents, not external paths, provider bookkeeping, or against a malicious same-user operator. Raw `--role` is a separate operator path, not a qualified catalog launch.

## Recorded controls

Recorded 2026-11-29. These are advertised options from that date, not universal guarantees. Reconfirm selections on the installed source.

| Source | Controls and recorded options |
| --- | --- |
| dsh | `role`: `standard` and 25 `z-*` values. `model`: provider groups and `@meta` options `coder`, `architect`, `debugger`, `reviewer`, `designer`, `librarian`, `reviewer-code`, `reviewer-sec`, `code`. `reasoning_effort`: Minimal through Max. |
| codex | `model`. `reasoning_effort`: Low, Medium, High, Xhigh, Max, Ultra. `fast-mode`. `mode`: Read-only, Workspace access, Auto review, Full access. `collaboration_mode`: Default, Plan. |
| agy | `model`: Gemini 4 Hydrogen, Gemini 3.8 Flash, Claude Sonnet 4.6 (Thinking), Claude Opus 4.6 (Thinking), GPT-OSS 120B (Medium). `thought_level`: Low, Medium, High, Extra. `mode`: Default, Accept edits, Auto, Plan. |
| droid | `autonomy_level`: Auto (Off) `normal`, Spec `spec`, Auto Low `auto-low`, Auto Medium `auto-medium`, Auto High `auto-high`. Default: `auto-medium`. `model`: default `claude-opus-5-5`, including Opus 5.5, Sonnet 5.5, GPT-6.2 Sol, Gemini 4 Hydrogen. `reasoning_effort`: Low, Medium, High, Extra High, Max. |
| omp | `mode`: Default, Plan. `model`. `thinking`: Off, Auto, low through max. |

## Writable-role seed

Keep `[sources.dsh]` and `[sources.codex]` byte for byte. Preserve other source tables and local overrides. Use these 13 writable roles:

- `z-coder`, `z-debugger`, `z-docs`, `z-go-coder`, `z-qa-analyst`, `z-qa-debugger`, `z-qa-go-test-writer`
- `z-qa-spec-writer`, `z-qa-test-writer`, `z-rust-coder`, `z-ts-coder`, `z-victor-voice-writer`, `z-writer`

Read each description from the frontmatter of `~/.agents/agents/<NAME>.md`. Join continuation lines with one space. Skip and report a missing file or a description that cannot meet the schema. Do not recreate an absent role through an alias.

Give each seeded role one binding: `source = "dsh"` with `set = [{ id = "role", value = "<NAME>" }]`.

Omit and report the droid bindings for `z-coder`, `z-go-coder`, `z-rust-coder`, and `z-ts-coder`. In droid 1.28.0, `droid exec --output-format acp` lacks `systemPrompt` support and cannot pass the role prompt. Do not substitute bindings without `body`.

Omit and report these 12 read-only roles until the installed build is qualified: `z-architect`, `z-market`, `z-qa-tester`, `z-researcher`, `z-review-arch`, `z-review-general`, `z-review-perf`, `z-review-qa`, `z-review-quality`, `z-review-sec`, `z-review-ux`, and `z-scout`. Omit and report `reviewer`, `plan-reviewer`, and `architect` when their targets are absent or unqualified.

Set the two fleet source lists. Omit their agent lists:

```toml
[fleets.droid]
sources = ["dsh", "codex", "agy", "omp"]

[fleets.codex]
sources = ["dsh", "droid", "agy", "omp"]
```

Apply only these registration changes. For the default homes, use the paths below. Check `FACTORY_HOME_OVERRIDE` and `CODEX_HOME` before choosing a destination. Resolve a relative `FACTORY_HOME_OVERRIDE` against the working directory. Apply profile rules from the repository's `docs/host-registration.md`.

| Host | Exact edit |
| --- | --- |
| droid | Change only `mcpServers.acporter.args` in `~/.factory/mcp.json` to `["stdio-bridge", "--fleet", "droid"]`. Do not run `droid mcp add`. Verify that JSON outside `mcpServers.acporter` is unchanged. |
| Codex | Change only `[mcp_servers.acporter]` `args` in `~/.codex/config.toml` to `["stdio-bridge", "--fleet", "codex"]`. Preserve the `env` table and `tool_timeout_sec = 1865`. |

Leave agy, omp, and dsh registrations on the bare `stdio-bridge` launch. For this seed, run the two fleet checks from `$HOME`: `acporter setup droid --fleet droid --verify` and `acporter setup codex --fleet codex --verify`. Also verify the unchanged `omp` and `agy` registrations with `acporter setup omp --verify` and `acporter setup agy --verify`.

### Seed selection proof

Run the probes from one disposable workspace. Use the approved installed registry from steps 9 and 10. Run the unscoped command once per seeded role with `role` set to the catalog name. This verifies that the unscoped launch selects dsh.

```sh
acporter --json spawn --agent "$role" 'Reply with the single word OK. Do not use tools.'
```

Require a successful ACP-confirmed launch with the configured selections for each probe. For each returned `handle`, use `acporter --json status "$handle"` from the same workspace. Require the expected `agent` and `source = "dsh"`. Record the dsh model as `not requested`. A `null` status model alone does not indicate refusal.

Close every returned handle with `acporter close "$handle"`, even on a mismatch. A complete seed has 13 successful dsh probes. Report the four omitted droid bindings, other omissions, and unverified selections.

If a provider refuses a selection, report the refusal and the binding. Do not accept the failed rollout. Apply steps 11 and 12. After verified recovery, remove the refused binding in one corrected installation round, starting with a new private candidate and fresh approval. Omit and report any role or alias left without a valid binding. Repeat verification on the corrected rollout. If the corrected round fails, recover and report the blocker.

To verify the droid controller path, call `acp_spawn` from a droid controller session with `agent = "z-coder"`. Use the same harmless prompt. Require a live `acp_telemetry` snapshot from an analyst host to show the selected agent before closing the session. If the controller or analyst check is unavailable, report it as unverified. A CLI spawn or setup check is not equivalent evidence.
