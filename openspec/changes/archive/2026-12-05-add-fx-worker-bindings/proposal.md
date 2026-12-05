# Proposal

## Why

The `dsh-ctl` controller (agents repo change `add-dsh-ctl-poc`) spawns fx workers through the daemon. The consumer recorded a direct ACP v1 initialize with fx 0.0.18. Three gaps remain in the daemon: bindings cannot carry a role instruction body or per-binding environment, `session/new` never sends the `systemPrompt` that ACP defines for session instructions, and turn results expose no timing or context-usage telemetry for the controller's measurement floor.

## What Changes

- Add two optional binding keys: `body` (absolute path to a role instruction file, shape-checked at parse, read per spawn with a 65,536-byte UTF-8 limit) and `env` (literal table, at most 8 entries, names up to 64 ASCII bytes, values up to 256 Unicode scalars). Existing `[[agent]]` tables parse unchanged.
- Apply literal env only to the released worker after source env and before state env. Validate reserved names against the effective bound source after registry merging. Keep manager controls and raw-source launches independent of binding settings.
- Send `systemPrompt` as `{mode: "append", content: [{type: "text", text}]}` in `session/new` when a binding body is set and the worker advertised the session `systemPrompt` capability. A body that is not runnable marks the binding not runnable before launch: an unpinned request falls through with a logged reason, and a pin or no runnable binding fails with `agent_unavailable`. A started worker without the capability fails with `agent_unavailable` that names the missing capability, with no prompt and no retry. A worker that rejects the body fails with `start_failed`, its numeric RPC code and a fixed diagnostic.
- Add a `turnTelemetry` object to spawn and send results and to single-handle status: timing, worker resources, and ACP context usage with `usageSource` (`acp_context` or `none`). Unavailable measurements are null. Measured zero is valid.
- Pin the ACP version 1 client contract and route every capability read through one lookup keyed by the negotiated version, so future negotiation changes have one place to update capability paths. The design records the v2 migration map. No v2 support ships.
- List body path and env key names (never env values) per binding in `acporter --json agents`. Document both keys, the refusal codes, and the `turnTelemetry` schema.

## Capabilities

### Modified Capabilities

- `agent-catalog` (introduced by the pending `add-agent-catalog` archive). Extend ordered selection to test optional bodies after existing eligibility checks. Add binding shape, collision, file trust, ACP delivery, safe failure and catalog projection requirements. Existing read-only qualification does not cover a body or nonempty binding env.
- `acp-source-profiles`: binding env in the launch environment.
- `supervised-acp-sessions`: the version 1 client contract and version-keyed capability lookup.
- `native-telemetry`: turn timing, resource, and usage attribution.
- `mcp-and-cli-session-access`: turn telemetry in spawn, send, and status results, and binding keys omitted from the tool list.

## Impact

- `session` owns registry validation, launch plans, ACP and per-turn measurements. `acporter` owns the private release gate and the IPC, CLI and MCP projections. Document the contract in `docs/agents.md` and `docs/native-telemetry.md`. Release checks exercise the candidate executable.
- The daemon requests protocol 1 and reads the v1 capability path. The design records which additional boundaries a future v2 client must change. [ACP v1 session setup](https://agentclientprotocol.com/protocol/v1/session-setup#system-prompt).
- Build and verify the upgraded daemon against the existing registry before the consumer installs its managed block. A downgrade requires a compatible registry. Archive `add-agent-catalog`, `add-controller-fleets`, then this change.
- The agents repository owns the fx launcher, credentials, role compilation and fleet installation in `add-dsh-ctl-poc`. Its eight worker roles use the same source with distinct bindings. The controller maps `turnTelemetry.spawnMs` to `spawn_ms`.
- Exclusions cover fx read-only qualification, v2 negotiation, prompt-prefix fallback, post-launch retries, token counters, `fx_session` usage, model-list changes and a packaged fx profile. The workspace needs no new dependency.
