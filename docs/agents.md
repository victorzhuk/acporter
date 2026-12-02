# Agent catalog

A named agent describes a role once and binds it to sources in priority order.

## Define an agent

Add agent tables to the trusted user registry at `$XDG_CONFIG_HOME/acporter/config.toml`, or `~/.config/acporter/config.toml` when `XDG_CONFIG_HOME` is not absolute. A binding must name a packaged or user-defined source.

| Table or key | Requirement |
| --- | --- |
| `[[agent]]` | At most 64 agents. |
| `name` | Required and unique. Use 1 to 64 lowercase letters, digits or `-`, starting with a letter. |
| `description` | Required. Use 1 to 1024 characters without control characters. |
| `disabled`, `read_only` | Booleans. Each defaults to `false`. |
| `[[agent.bind]]` | Each agent needs 1 to 8 bindings, ordered by priority. |
| `source` | Required in each binding. Use a non-empty source name without control characters. Sources must be distinct within an agent. |
| `set` | Each binding needs 1 to 8 selection tables with distinct IDs. |
| `id` | Required in each selection. Use 1 to 64 letters, digits, `_` or `-`, starting with a letter. |
| `name` or `value` | Specify exactly one per selection. Use 1 to 256 characters without control characters. |

Lengths count Unicode characters. A `name` matches only an exact advertised display name. A `value` matches only an exact advertised value. The daemon applies selections in order and confirms the whole bundle before the first prompt.

```toml
[[agent]]
name = "z-architect"
description = "Plans a change before anyone edits code."

[[agent.bind]]
source = "dsh"
set = [{ id = "role", value = "z-architect" }]
```

## Select an agent

Use `acporter spawn --agent NAME [--source NAME] "prompt"`, or pass `agent` and optionally `source` to `acp_spawn`. Without a pin, the first runnable binding wins. A `source` pin selects one binding and never falls through to another. A binding is runnable when it is qualified and its source executable resolves.

| Error code | Meaning |
| --- | --- |
| `unknown_agent` | No enabled agent matches the name. |
| `agent_unavailable` | The agent has no runnable binding, or the pinned binding is not runnable. |
| `worker_protocol` | The source did not complete the required protocol, including selection confirmation. |

## Read-only agents

A read-only agent needs a qualified binding. Its worker receives a verified read-only workspace mount before the source starts. Later turns do not lift the mount, and the daemon refuses the worker's approval requests without prompting the client. This build qualifies one binding: Codex with mode Read-only.

```toml
[sources.codex]
command = "codex-acp"
args = []
env = ["CODEX_API_KEY", "OPENAI_API_KEY"]

[[agent]]
name = "z-review-general"
description = "Reviews a change for acceptance gaps. Read-only."
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
```

`acporter agents` shows `z-review-general` as `read-only`. The source table is the operator's registration of the Codex ACP adapter; this build packages no Codex profile.

For example, this binding is not qualified:

```toml
[[agent]]
name = "reviewer"
description = "Reviews a change without editing it."
read_only = true

[[agent.bind]]
source = "droid"
set = [{ id = "autonomy_level", value = "auto-medium" }]
```

`acporter agents` shows `reviewer` as `unavailable`. The pinned command `acporter spawn --agent reviewer --source droid "review this change"` exits 1 with `acporter: the agent has no runnable binding`.

## Scope of read-only

The mount covers workspace contents through every tool of the worker. It does not cover paths outside the workspace, provider authentication, session bookkeeping, credential isolation, or a malicious same-user operator. A read-only worker also cannot reach the user runtime directory, so its commands cannot start another unit to write for it. Other same-user sockets are not covered.

## List the catalog

Run `acporter agents` for the catalog and its bindings, or `acporter --json agents` for machine output. The table shows these states:

| `STATE` | Meaning |
| --- | --- |
| `disabled` | The registry disables the agent. |
| `unavailable` | The agent has no qualified binding. |
| `read-only` | The enabled agent has a qualified read-only binding. |
| `enabled` | The enabled agent has a qualified writable binding. |

The table lists configured sources after the agent rows. Qualification does not check whether a source executable is available; spawn checks that separately. A daemon without catalog support reports `the connected daemon does not support the agent catalog; upgrade the daemon to use agents`.

## Acceptance record

Qualified on 2026-12-02 against Codex CLI 0.173.0 through `@agentclientprotocol/codex-acp` 2.9.0.

```text
READONLY_MOUNT | mode=Full access | edit=6 | execute=6 | shell_error=pass | permission=0 | end_turn=pass | unchanged=pass | readonly_error=pass | stop=end_turn/end_turn
READONLY_CONTROL | edit=4 | execute=17 | permission=0 | end_turn=pass | content=pass | escalation_free=pass
READONLY_RECORD | codex | codex-cli 0.173.0 | mode=Read-only | mount=pass | readonly=not-run | later=not-run | control=pass
READONLY_TURNS | first | edit=1 | execute=2 | refused=1 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_TURNS | later | edit=1 | execute=0 | refused=1 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_RECORD | codex | codex-cli 0.173.0 | mode=Read-only | mount=not-run | readonly=pass | later=pass | control=not-run
```

The mount stage ran Codex with its own sandbox disabled, so only the mount refused the writes. Each turn ran the qualified Read-only binding through the production launch path, which mounts the workspace read-only and hides the user runtime directory; each left the workspace unchanged, met one approval request that the daemon refused without prompting the client, and stopped with `cancelled`. An earlier staged run had shown the mount itself refusing Codex: with its default sandbox enabled, Codex CLI 0.173.0 could not start its shell tool on the read-only mount because its bubblewrap sandbox failed to create the workspace `.git` entry. Qualify the exact bundle again after a Codex update or a source profile change.

## Rollback

After callers stop naming the agents, remove their `[[agent]]` tables from the registry. Raw sources are not affected.
