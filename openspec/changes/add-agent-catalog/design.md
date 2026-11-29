# Design

## Context

Recorded 2026-11-29: sources advertise different controls after `session/new` and confirm ACP protocol version 1. The dsh source advertises `role`, `model`, and `reasoning_effort`. Codex advertises `model`, `reasoning_effort`, `fast-mode`, `mode`, and `collaboration_mode`. Agy advertises `model`, `thought_level`, and `mode`. Droid advertises `autonomy_level`, `model`, and `reasoning_effort`. Omp advertises `mode`, `model`, and `thinking`.

The existing role selection applies one source-native control. Workers receive no MCP servers. The registry rejects top-level keys other than `sources` and `telemetry`. The bridge has a static four-tool list. Telemetry has no agent label. `spawn_with_role` has three call sites in `crates/acporter/src/daemon.rs`, `crates/session/src/supervisor.rs`, and `crates/session/tests/supervisor.rs`.

## Goals / Non-Goals

**Goals:** Preserve raw-source operation while allowing a described role to select multiple source controls. Reject invalid definitions before process startup.

**Non-Goals:** Package agents, add worker MCP servers, retry refused selections, or enforce authorization through fleets. A fleet narrows what one registration advertises and accepts. It is not an authorization boundary: any same-user caller may omit the fleet.

## Decisions

### Registry

Store agents only in the trusted user registry. Parse local agents even when `[sources]` is absent. Merge user overrides with packaged profiles before validating source references. Reject packaged agent definitions and `[fleets.*]` until the fleets change. Permit at most 64 agents. Names match `[a-z][a-z0-9-]{0,63}` and are unique. Descriptions contain 1 to 1024 characters without control characters. `disabled` and `read_only` default to false.

```toml
[[agent]]
name = "z-review-general"
description = "Reviews a change for acceptance gaps. Read-only."
disabled = false
read_only = true

[[agent.bind]]
source = "codex"
set = [
  { id = "mode", name = "Read-only" },
  { id = "reasoning_effort", name = "High" },
]
```

This candidate is not runnable or advertised as read-only until the qualification below succeeds. Omit unqualified bindings and any seed role with no eligible binding, including aliases and imported descriptions.

Each agent has 1 to 8 ordered bindings. Each source must exist and may occur once per agent. Each binding has 1 to 8 ordered selections with unique IDs. An ID matches `[A-Za-z][A-Za-z0-9_-]{0,63}`. Each selection has exactly one of `name` or `value`, with 1 to 256 characters and no control characters.

Use `RegistryError::Invalid`. Unknown keys use `Invalid::Setting { key }`. Invalid shapes use `Invalid::Shape { subject, expected }`. Add `Invalid::Bind { agent, source }` with message "agent `<a>` binds source `<s>` that no profile defines". Invalid input stops daemon startup with a diagnostic.

Keep the configured `name` or `value` discriminator in each selection. Catalog rows expose `readOnly` for the agent's `read_only` policy.

### ACP selection

Search the exact control's flat and grouped options. A `name` matches only the exact display name. A `value` matches only the exact nonempty value. Reject duplicate control IDs and ambiguous matches. Send the matched option value. This intentionally replaces value-before-name matching, including collisions between one option's value and another's name. Raw role selection retains its existing precedence and restrictions.

Apply selections in order using the freshest returned control state. Confirm the complete bundle remains effective before the first prompt. Use one absolute startup deadline for the entire bundle. Cancellation, refusal, ambiguity, or later invalidation reclaims the worker without a prompt, permission fallback, or retry. Trusted catalog bundles may select declared mode controls. Raw `role` may not.

For a confirmed `model` selection, retain the matched option's display name, not its value or the configured key. Publish it only when the bounded safe local model list approves it. Otherwise publish null. Source confirmation alone does not establish privacy.

### Read-only qualification and launch

For `read_only = true`, accept only a trusted, tested profile with the exact qualified refusal-preserving bundle. Initially only the Codex `Read-only` bundle can qualify, after a disposable write-denial proof. Names, prompts, omitted MCP servers, permission prompts, a successful config RPC, agy `Default`, and droid `normal` or `spec` do not prove confinement.

Use the existing transient user-unit boundary, `UnitPlan.workspace` and `Manager::start`, to install and verify a read-only bind mount of the canonical workspace and descendants inside the worker mount namespace before launching ACP. Qualification covers actual provider tools and rejects approval or escalation paths that delegate writes outside that namespace. Do not grant an escalation that lifts the restriction. If the mount cannot be enforced, the backend delegates uncontained writes, the profile changes without requalification, or coverage is unknown, omit the binding from runnable discovery and refuse its launch. A failed launch guard uses the isolation failure path. Never degrade on later turns. Ordinary workers retain their existing unit policy.

Prove creation, modification, and deletion denial through built-in edit and process tools, including supported workspace aliases and descendants. Use a writable role on the same fixture and filesystem permissions as a positive control. Scope is workspace contents, not provider auth or session bookkeeping, writes outside the workspace, credential isolation, or protection from a malicious same-user operator.

### Resolution and identity

In `crates/session/src/supervisor.rs`, replace `spawn` and `spawn_with_role` and all three call sites with `Spawn { Source { source: String, role: Option<String> }, Agent { name: String, source: Option<String> } }` and `pub fn spawn(&self, sink, spawn: &Spawn, workspace, prompt, abort, controller) -> Result<Turn, Fault>`.

For an unpinned agent, choose the first eligible binding whose executable passes the same search and executable checks as launch. Skip unavailable bindings only before process start. A pinned source must be a binding and must not fall through. Return `unknown_agent` for an unknown or disabled agent. Return `agent_unavailable` for an unbound or unavailable pin or no runnable binding. Denials start no process and send no prompt. After worker start, never retry another binding.

Add `agent: Option<String>` to status, worker-scoped observations, and starting facts. Status and snapshot worker rows use the selected catalog agent or null. Do not change roster member shape or the existing swarm message `agent` field, which identifies the poster.

### IPC and client

Spawn frames carry optional source, role, and agent fields. Reject missing source without agent, role with agent, and empty, duplicate, or conflicting fields at the boundary.

The unscoped catalog returns full definitions, including disabled agents and `readOnly`, ordered by agent name with bindings in priority order. Return safe source names sorted by name. Reject source names containing newline or control characters at the registry boundary. Reject startup when the complete serialized inventory and response envelope cannot fit the 1-MiB IPC frame, including escaped and multibyte descriptions.

Add `spawnAgent: true` to hello. Only a boolean true enables agent requests. Refuse an agent-bearing spawn before writing it to a legacy daemon.

### MCP and CLI

`acp_spawn` accepts `source`, `prompt`, `role`, and `agent`, with `prompt` required. `validate_arguments` returns `invalid_arguments` before daemon contact when neither source nor agent is supplied or when role and agent are both supplied. Its base description is exactly:

> Start a session in the current workspace and run the first prompt. Pass agent (a catalog role; source is then optional and picks one of its bindings) or source (a raw ACP source profile, optionally with role). Keep the returned {handle, stopReason, answer} for acp_send and acp_close. role selects one source-advertised role or model by exact name and never an approval or sandbox mode. Sessions close after 15 idle minutes.

For `tools/list`, advertise eligible enabled agents by name and description, and safe source names. Never disclose model values, paths, or internal policy. If no eligible agents exist, still advertise available raw sources. Bound the description to 6,000 Unicode characters, preserve complete lines, and give the exact omitted count. Time-bound discovery without blocking other pending requests. An unavailable catalog returns the static base list only. Never publicly cache dynamic or fallback lists. A fresh request after recovery uses current data.

Support `acporter spawn --agent NAME [--source NAME] "prompt"` and preserve raw `SOURCE PROMPT`. Parse each leading option once. Reject empty, duplicate, and conflicting fields. `acporter agents` includes disabled entries. `acporter --json agents` returns complete catalog definitions. Extend existing offline help and result destinations without changing prior scenarios. Only the single global `--json` prefix selects explicit JSON. Preserve flag-looking prompt data and help boundaries.

## Risks / Trade-offs

Source controls differ and can change. Confirmation prevents silently running a different role, but an unavailable control fails the spawn rather than trying another binding. Executable resolution does not guarantee successful initialization. Descriptions are bounded in the bridge while the complete catalog remains available through the CLI.

## Migration Plan

Archive after `cli-operator-experience`, `fail-closed-role-selection`, `board-control-and-swarm-mirror`, and `add-droid-host-and-source`. Then archive catalog, fleets, telemetry, and config skills in that order. Existing raw-source calls continue to work. Remove agent definitions to roll back after callers stop using them.
