# Tasks

Use an outer deadline for each test or live probe. Run probes serially in a disposable workspace. Cap Rust builds and test runners at two jobs and two threads. Close every returned handle on success, failure, or interruption.

## 1. Companion `agents` repository prerequisites

- [x] 1.1 Add the general launcher in the companion dsh checkout. Test both launch modes with `python3 -B acp/fx-worker.test.py` from that checkout. General mode accepts only `zai` or `qwen` via `FX_WORKER_ROUTE`. It validates private state and stages only the selected connection and credential. Missing or unknown routes, unsafe state, or unavailable credentials must fail before exec. Verify existing workflow manifest, skill, and handoff behavior separately.
- [x] 1.2 Update `/home/zhuk/Projects/own/agents/dsh/packages/dsh-ctl/fx-providers.json` to add the `qwen` OpenAI-compat route (`deepseek-v4.1-flash-1017` with `low`/`high`/`max` sending `enable_thinking: true` + `reasoning_effort`) and fix `zai` `model_metadata` (`glm-5.3-flash`, `glm-5.4`) to send explicit `reasoning_effort`; confirm `QWEN_TOKEN_PLAN_API_KEY` is present in `~/.config/dsh-ctl/credentials.json` (`0600`) and verify each deployed model/effort pair with a minimal prompt. Keep only the route, model, intended reasoning fields, and outcome from each request. Require explicit low and high on the shared flash model.
- [x] 1.3 Create neutral non-handoff role body files in `/home/zhuk/Projects/own/agents/` for `coder`, `debugger`, `architect` (read-only discipline), `scout` (read-only discipline), and the four `review-*` lenses (`review-arch`, `review-design`, `review-code`, `review-common`), using absolute paths to nonempty regular UTF-8 files of at most 65,536 bytes. Verify daemon ownership of each resolved file and parent and reject group- or other-writable permissions on either.

## 2. Live read-only control discovery

- [x] 2.1 Probe `codex-acp` `session/new` `configOptions` in a read-only check to record exact advertised `model` and `reasoning_effort` selection values/names for `gpt-6.2-astra` and `gpt-6.2-sol`, and verify whether `qualify-codex-readonly-bundles` kept `allows_body = true` (omit `body` on `codex` bindings if `allows_body` is `false`).
- [x] 2.2 Probe `[sources.fx-worker]` `initialize` and `session/new` `configOptions` for both `zai` (`glm-5.3-flash`, `glm-5.4`) and `qwen` (`deepseek-v4.1-flash-1017`), confirming advertised `provider`, `model`, `effort`, and `mode = "full-access"`.

## 3. Configuration skill seed update

- [x] 3.1 Update `skills/acporter-configure/SKILL.md` to document the concise eight-agent core seed (`review-arch`, `review-design`, `review-code`, `review-common`, `coder`, `debugger`, `architect`, `scout`), `[sources.fx-worker]`, `[fleets.core]`, updated `[fleets.droid]` and `[fleets.codex]`, preservation of `# dsh-ctl:begin..end`, and retirement of the thirteen `z-*` catalog rows. Verify against `cargo test --locked -j 2 -p acporter --test cli`.

## 4. Operator registry and fleet registration rollout

- [x] 4.1 Confirm the prerequisite archive and qualified build identity. If the running build needs replacement, complete a separately approved binary and unit installation. Verify private backups and worker count before the first restart, and verify service and baseline catalog afterward. Resolve the registry with the daemon’s XDG/HOME rules. Stage a distinct private candidate beside it, preserving unrelated entries, raw dsh, and the managed block byte-for-byte. Replace only the named legacy seed rows. Require `acporter --json config check --file "$candidate"` to exit zero with `ok: true`, then resolve relevant warnings.
- [x] 4.2 Preview candidate SHA-256 and exact host skill and registration deltas (`agy`, `omp`, `dsh` `acp` → `--fleet core`; `droid` → `--fleet droid`; `codex` → `--fleet codex`), obtain explicit operator approval and an exclusive edit window, check `acporter --json telemetry --all` for active workers, create verified `0700`/`0600` backups, install, restart `acporter.service`, and verify `acporter --json agents --fleet <name>` plus `acporter setup <host> --fleet <fleet> --verify` for every changed registration, including `setup dsh --profile acp --fleet core --verify`. Recheck approved hashes, ownership, edit window and worker count before each replacement or restart. Unknown counts block restart. Active workers require explicit confirmation.

## 5. Live selection proof and host skill cleanup

- [x] 5.1 Run `acporter --json spawn --fleet core --agent "$agent" "Reply OK"` for all eight names. Check the scoped catalog for `readOnly` and same-workspace status for agent and source. Match successful ACP confirmation against the approved selectors. Status may redact the model to null. Compare exact source and agent sets for core, Codex, Droid and dsh-ctl. Require `not_in_fleet` for a known reviewer from Codex and a known workflow agent from core. Verify a raw dsh role launch with a prompt, then close each handle.
- [x] 5.2 Apply the approved agy skill delta within the same edit window and backup procedure. Verify catalog dispatch from agy and Droid, including the reviewer lens on the bodyless path. Confirm the dsh-ctl managed catalog and workflow launcher still select their recorded bindings. On failure, close probe handles and restore only owned unchanged writes in reverse order. Verify recovery separately. Retain backups through verification and the agreed recovery window.

## 6. Strict OpenSpec validation

- [x] 6.1 Run `openspec validate adopt-concise-agent-catalog --strict` and `openspec validate --all --strict`, confirming exit 0 with zero failures.

## Workflow follow-up

- Archive `qualify-codex-readonly-bundles` first, then archive `adopt-concise-agent-catalog` after implementation, rollout, and live probes pass.
- Validate all main specs with `openspec validate --all --strict`.
