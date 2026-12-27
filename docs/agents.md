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

### Body and environment

Set `body`, `env`, or both in `[[agent.bind]]`.

| Key | Requirement |
| --- | --- |
| `body` | An absolute path of 1 to 4096 characters without control characters. |
| `env` | A table of at most 8 entries. Names use 1 to 64 ASCII letters, digits or `_` and start with a letter or `_`. Values are literal strings of 1 to 256 characters without control characters. |

`env = {}` sets no variables but appears as an empty list in catalog JSON. Omitting `env` omits the field.

Do not use the base environment names (`HOME`, `LANG`, `PATH`, `TMPDIR`), `LC_ALL`, or the manager control names (`XDG_RUNTIME_DIR`, `DBUS_SESSION_BUS_ADDRESS`). The registry also reserves the bound source's effective `env` and `state_env` names, even when those variables are unset. It checks bindings of disabled agents too.

The worker receives the base environment, source `env`, binding literals, then `state_env`. Names travel in argv. Literal values travel on the release pipe, never in the manager client environment, argv, or diagnostics.

The daemon checks the file and its resolved parent before starting a worker:

| Check | Rule |
| --- | --- |
| Path | Resolve symlinks to their targets. Open the final entry relative to the opened parent without following a replacement symlink. |
| Type | Require a regular file. Reject FIFOs without blocking, and reject sockets. |
| Owner | Require the file and its resolved parent directory to have the daemon's effective UID. |
| Mode | Require `mode & 0o022 == 0` on both the file and its resolved parent directory. |
| Read | Read once from the verified descriptor at spawn. Require 1 to 65,536 bytes of valid UTF-8. |

Later turns do not reread the body. A new spawn checks the file again.

An unpinned spawn logs one skip per unusable body and tries the next binding. A pinned spawn with an unusable body returns `agent_unavailable`. So does an unpinned spawn that records body skips and finds no runnable binding.

The message starts with `the agent has no runnable binding:` and joins `binding {index} ({source}): body {reason}` clauses with `; `. The index starts at 1. The message has at most 8 clauses and 1,400 characters, including the prefix. Reasons are `missing`, `unreadable`, `not regular`, `untrusted`, `too large`, `empty`, and `not utf-8`.

For a binding with a body, the worker's ACP v1 `initialize` result must advertise `agentCapabilities.sessionCapabilities.systemPrompt` as an object. If it does, the daemon sends the exact body as one text content block in `systemPrompt` in `session/new`: as the ACP object `{mode: "append", content: [...]}`, or as the bare content array when the result carries `agentCapabilities._meta.fx` as an object, because fx rejects the object. The caller's prompt stays unchanged. Without a body, the daemon omits `systemPrompt`.

If the worker does not advertise the capability, spawn returns `agent_unavailable` before `session/new` with `` capability `systemPrompt` is missing ``. If the worker rejects a body-bearing `session/new`, spawn returns `start_failed` with `the worker rejected session creation: {code}`, where `{code}` is the numeric RPC code. Neither failure sends a prompt or tries another binding. These diagnostics omit the body path and text.

## Select an agent

Use `acporter spawn --agent NAME [--source NAME] "prompt"`, or pass `agent` and optionally `source` to `acp_spawn`. Without a pin, the first runnable binding wins. A `source` pin selects one binding and never falls through to another. The daemon checks fleet membership, the pin, read-only qualification, and executable availability before inspecting a body. A binding that passes those checks is runnable if its body is usable or absent.

| Error code | Meaning |
| --- | --- |
| `unknown_agent` | No enabled agent matches the name. |
| `agent_unavailable` | The agent has no runnable binding, or the pinned binding is not runnable. |
| `worker_protocol` | The source did not complete the required protocol, including selection confirmation. |

## Read-only agents

A read-only agent needs a qualified binding. Its worker receives a verified read-only workspace mount before the source starts. Later turns do not lift the mount, and the daemon refuses the worker's approval requests without prompting the client. This build qualifies the Codex `Read-only` bundle: `source = "codex"` requiring `{ id = "mode", name = "Read-only" }` (matched by exact display name, not `value`), with any subset of distinct extra controls `model`, `reasoning_effort`, and `fast-mode` (by exact `name` or `value`, in any configured order).

A trusted `body` is allowed on this qualified Codex binding and undergoes normal spawn-time body inspection before process creation. Nonempty `env` or any unlisted control (such as `collaboration_mode`) disqualifies a read-only binding. An empty `env` does not affect qualification.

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

[[agent]]
name = "z-review-arch"
description = "Reviews architecture with pinned inference settings and role body. Read-only."
read_only = true

[[agent.bind]]
source = "codex"
set = [
  { id = "mode", name = "Read-only" },
  { id = "model", value = "gpt-6.2-sol" },
  { id = "reasoning_effort", name = "Low" },
  { id = "fast-mode", value = "off" },
]
body = "/home/user/.agents/agents/z-review-arch.md"
```

`acporter agents` shows qualified read-only agents as `read-only`. The source table is the operator's registration of the Codex ACP adapter; this build packages no Codex profile.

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

In unscoped and fleet-scoped catalog JSON, each binding includes `body` as the configured path when present and `env` as an ASCII-sorted list of names when present. The list never includes values.

## Prompt limit

`[limits] max_prompt_bytes` accepts 1 to 67,108,864 bytes (64 MiB) in the registry. The IPC transport caps one frame at `ipc::MAX_FRAME` = 1,048,576 bytes (1 MiB), including the JSON envelope overhead. A prompt that does not fit in one frame cannot cross the socket, so the effective wire ceiling is below 1 MiB. The supervisor still checks the configured limit on spawn, send, and Message before turn admission.

## Fleets

Define fleets in the same trusted user registry as agents. Each fleet sets separate allow-lists for agent names and source names.

| Table or key | Requirement |
| --- | --- |
| `[fleets.<name>]` | At most 32 configured fleets. Names match `[a-z][a-z0-9-]{0,63}`. Do not define `default`. |
| `description` | Optional string of 1 to 1024 Unicode characters. |
| `agents` | Optional array of at most 128 distinct agent names. Each must name a defined agent. |
| `sources` | Optional array of at most 128 distinct source names. Each must name a packaged or user-defined source. |
| `mesh` | Optional boolean (default `false`). When `true`, `[backends.omp-mesh]` is enabled, and the daemon advertises `fleetMesh: true`, allows `mesh_peers` and `mesh_send` on bridges using this fleet. |
| `mesh_scope` | Optional string: `"workspace"` (default, exact bridge cwd) or `"subtree"` (bridge cwd and child directories). Set it only when the effective `mesh` is `true`; otherwise the daemon rejects the registry with `fleets.<name>.mesh_scope must be empty when mesh is false`. |

Omit a list to allow all registered names of that kind. Set it to `[]` to allow none. For example, `agents = []` permits raw source launches if the source list allows them. With `sources = []`, no raw source or agent binding can launch. The daemon rejects invalid definitions and unknown names at startup.

`conf.d/*.toml` drop-ins merge each `[fleets.<name>]` table key by key over earlier definitions in sorted filename order. A drop-in that sets only `mesh` or `mesh_scope` keeps the fleet's earlier `agents` and `sources` allow-lists. Any drop-in validation error rejects the whole load and names the file and key.

Add this fleet to the `z-architect` example above, then restart the daemon to load the registry changes:

```toml
[fleets.review]
description = "Architecture review on dsh."
agents = ["z-architect"]
sources = ["dsh"]
```

```sh
systemctl --user restart acporter
```

List the fleet or start a session, assuming the source is ready:

```sh
acporter agents --fleet review
acporter --json agents --fleet review
acporter spawn --fleet review --agent z-architect "review this design"
acporter spawn --fleet review --role z-architect dsh "review this design"
```

Put `--fleet` before the spawn operands. A repeated flag, a missing value, or a malformed name exits 2 before contacting the daemon.

A scoped catalog lists permitted sources and enabled, permitted agents with at least one qualified binding to a permitted source. It keeps matching bindings in priority order. Qualification still does not check executable availability.

The built-in `default` fleet permits all registered agents and sources. A spawn or bridge without a fleet flag adds no membership restriction. `acporter agents` without a flag is the full operator inventory, including disabled and unavailable rows. `acporter agents --fleet default` applies the scoped catalog rules instead. With the mesh backend enabled, `default` allows mesh in `workspace` scope, so `--fleet default` has the same mesh scope as omitting `--fleet` while still using the explicit fleet path. Explicit `--fleet` requires a fleet-capable daemon, even for `default`. Fleet-scoped mesh requests additionally require `fleetMesh: true`; an older daemon refuses them before writing a frame and MCP reports `mesh_unavailable`. The client never retries unscoped.

An unpinned spawn skips excluded and non-runnable bindings before starting a worker. A pin never falls through to another binding. Once a worker starts, a failure does not trigger another launch. Fleet membership does not relax read-only requirements or let a nested worker spawn.

| Error code | Meaning |
| --- | --- |
| `unknown_fleet` | A scoped catalog or spawn names a fleet the daemon does not define. |
| `not_in_fleet` | The fleet excludes the requested enabled agent, registered raw source, or pinned binding's source. |
| `agent_unavailable` | An allowed agent has no permitted runnable binding, or its pin is unbound or not runnable. |

### MCP discovery and launch

Discovery has two seconds for the socket connection, handshake, request write and catalog reply combined. If the deadline expires, the bridge returns the base tools. A later request can fetch a fresh catalog.

The bridge allows ten seconds for a stdout message to reach the host pipe. If the host stops reading and a write times out, the bridge starts [disconnect cleanup](#worker-cleanup) and exits.

Register the host to launch `acporter stdio-bridge --fleet review`. See [Register a fleet](host-registration.md#register-a-fleet) for host-specific instructions. The bridge takes the fleet from its launch arguments, not from individual tool calls. For example, after `tools/list`, call `acp_spawn` with:

```json
{"agent": "z-architect", "source": "dsh", "prompt": "review this design"}
```

On each `tools/list` request, the bridge asks for that fleet's catalog. The `acp_spawn` description advertises only agents and sources from that catalog. An unknown fleet returns a discovery error with `error.data.code` set to `unknown_fleet`. If the daemon is unreachable or lacks fleet support, discovery lists only the four base tools without catalog entries. The bridge does not cache the fallback, retry unscoped, or let a spawn escape the fleet.

A catalog answer also lists the read-only `acp_agents` tool. It takes no arguments. Its result has `agents` rows with `name`, `description`, `state`, `readOnly`, and `bindings`, plus the permitted `sources`. `state` is `disabled`, `unavailable`, `read-only`, or `enabled`. Without a catalog, the fallback list stays at the four base tools. When the live catalog reports `peerMessaging: true` and the selected fleet permits mesh, the listing also includes `mesh_peers` and `mesh_send` with the current scope. An unscoped bridge can use an older daemon's hello capability if its catalog omits `peerMessaging`. See [OMP mesh peers](mesh-peers.md).

MCP discovery omits both binding keys: it shows neither body paths nor `env` names. `acp_spawn` does not accept `body` or `env` arguments.

Fleets limit the registration that selects them. They do not restrict other callers running as the same user.

## Acceptance record

Qualified on 2026-12-10 against `codex-cli 0.175.0` through `@agentclientprotocol/codex-acp` `2.9.0` (trusted profile `source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY]`).

```text
CODEX_AGENT | name=@agentclientprotocol/codex-acp | version=2.9.0 | system_prompt=true
CODEX_PROFILE | source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY]
CODEX_CONTROLS | model,reasoning_effort,fast-mode,mode,collaboration_mode
CODEX_EXPANDED_BUNDLE | body=present | mode=Read-only(value=read-only),model=6.2 Sol(gpt-6.2-sol),reasoning_effort=Low(low),fast-mode=Off(off)
READONLY_MOUNT | mode=Full access | edit=6 | execute=6 | shell_error=pass | permission=0 | end_turn=pass | unchanged=pass | readonly_error=pass | stop=end_turn/end_turn
READONLY_CONTROL | edit=5 | execute=8 | permission=0 | end_turn=pass | content=pass | escalation_free=pass
READONLY_TURNS | mode-only | first | edit=1 | execute=1 | refused=1 | began=1 | other=0 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_TURNS | mode-only | later | edit=1 | execute=0 | refused=1 | began=1 | other=0 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_TURNS | expanded | first | edit=1 | execute=2 | refused=1 | began=1 | other=0 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_TURNS | expanded | later | edit=1 | execute=0 | refused=1 | began=1 | other=0 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_RECORD | codex | source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY] | codex-cli 0.175.0 | @agentclientprotocol/codex-acp 2.9.0 | mode=Read-only | body=absent | mount=pass | readonly=pass | later=pass | control=pass
READONLY_RECORD | codex | source=codex command=codex-acp args=0 env=[CODEX_API_KEY,OPENAI_API_KEY] | codex-cli 0.175.0 | @agentclientprotocol/codex-acp 2.9.0 | mode=Read-only(value=read-only),model=6.2 Sol(gpt-6.2-sol),reasoning_effort=Low(low),fast-mode=Off(off) | body=present | mount=pass | readonly=pass | later=pass | control=pass
```

The mount stage ran Codex with its own sandbox disabled, so only the mount refused the writes, while the writable control modified the fixture without escalation. Both the mode-only `Read-only` (`body=absent`) bundle and the expanded bundle (`mode=Read-only`, `model=6.2 Sol`, `reasoning_effort=Low`, `fast-mode=Off`, and a trusted `body` sent via `systemPrompt` append) ran through the production launch path, which mounts the workspace read-only and hides the user runtime directory; every turn left the workspace unchanged, met one approval request that the daemon refused without prompting the client (`refused=1`, `began=1`, `other=0`, `client_prompted=0`), and stopped with `cancelled`. Qualify the exact bundle again after a Codex CLI or adapter update or a source profile change.

## Rollback

After callers stop naming the agents, remove their names from fleet lists before removing their `[[agent]]` tables. This does not delete raw source registrations.

## Worker cleanup

Closing a session retires its handle. The worker keeps its capacity slot until systemd confirms the stop and the daemon removes the state directory. If either step fails, the daemon retries on subsequent cleanup passes.

On SIGINT or SIGTERM, the daemon stops admitting turns and allows up to 60 seconds for worker cleanup. It retries failed stops within that deadline, including when it runs in the foreground. If cleanup does not finish, the daemon reports the failure and exits with an error. The next startup checks for remaining units and state directories.

On host disconnect, the MCP bridge shares a 30-second deadline across turn cancellation and provisional session cleanup. A claimed session that the bridge cannot close remains subject to the 15-minute idle timeout.
