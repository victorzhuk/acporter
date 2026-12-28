# Agent catalog

A named agent describes a role once and binds it to sources in priority order.

## Define an agent

Define agents in the trusted user registry. Use `$XDG_CONFIG_HOME/acporter/config.toml` when `XDG_CONFIG_HOME` is absolute, or `$HOME/.config/acporter/config.toml` when `HOME` is absolute and `XDG_CONFIG_HOME` is unset or relative.

The loader applies packaged profiles first, then `config.toml` if present, then its sibling `conf.d/*.toml` drop-ins in lexicographic filename order. Agent names cannot repeat across files. A later source definition replaces the whole source record. A binding must name a registered source in the merged registry.

Run `acporter config check` to validate the merged registry offline. To check a candidate, use `acporter config check --file PATH`. It uses the candidate's sibling `conf.d` unless you pass `--drop-in-dir DIR` to select an existing trusted directory instead. Executable warnings use your shell's `PATH`, which may differ from the daemon's.

See the [registry schema](../skills/acporter-configure/references/config-schema.md) for trust requirements, source rules, `[limits]` and `[budgets]`.

| Table or key | Requirement |
| --- | --- |
| `[[agent]]` | At most 64 agents. |
| `name` | Required and unique. Use 1 to 64 lowercase letters, digits or `-`, starting with a letter. |
| `description` | Required. Use 1 to 1024 characters without control characters. |
| `disabled`, `read_only` | Booleans. Each defaults to `false`. |
| `fallback_on` | Optional array of `"start_failed"`, `"worker_error"` or `"timeout"`. Defaults to `[]`. |
| `[[agent.bind]]` | Each agent needs 1 to 8 bindings, ordered by priority. |
| `source` | Required in each binding. Use a non-empty source name without control characters. Sources must be distinct within an agent. |
| `set` | Each binding needs 1 to 8 selection tables with distinct IDs. |
| `id` | Required in each selection. Use 1 to 64 letters, digits, `_` or `-`, starting with a letter. |
| `name` or `value` | Specify exactly one per selection. Use 1 to 256 characters without control characters. |

Lengths count Unicode characters. A `name` matches only an exact advertised display name. A `value` matches only an exact advertised value. The daemon applies selections in order and confirms the whole bundle before the first prompt.

This minimal `review-code` example assumes `codex` is registered as shown under [Read-only agents](#read-only-agents). For the full core catalog, follow the [operator seed](../skills/acporter-configure/SKILL.md#concise-core-seed). The operator subagent matrix supplies the model and effort selections.

```toml
[[agent]]
name = "review-code"
description = "Reviews code changes without editing them."
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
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

Use `acporter spawn --agent NAME [--source NAME] "prompt"`, or pass `agent` and optionally `source` to `acp_spawn`. Without a pin, the daemon tries the first runnable binding in priority order. It checks fleet membership, read-only qualification and executable availability before inspecting the body. The body must be usable or absent. A source pin selects only the named binding.

Skipping an unrunnable binding does not require `fallback_on`. The setting lets an unpinned spawn try the next runnable binding for an eligible failure before the daemon commits to the attempt. `start_failed` matches startup faults, `worker_error` matches worker failures and RPC errors, and `timeout` matches timeout faults. Not every failure is eligible. Once the daemon publishes the session start, an update or an approval request, it does not fall back. It never falls back from a pinned spawn or replays a later turn on another binding.

`--role` selects a role advertised by a raw source, not a catalog agent. For example, `acporter spawn --role ROLE dsh "prompt"` requires `dsh` to advertise `ROLE` and does not require a matching `[[agent]]` entry. The core seed preserves the `dsh` source for raw launches without seeding retired stack roles.

| Error code | Meaning |
| --- | --- |
| `unknown_agent` | No enabled agent matches the name. |
| `agent_unavailable` | The agent has no runnable binding, or the pinned binding is not runnable. |
| `worker_protocol` | The source did not complete the required protocol, including selection confirmation. |

## Read-only agents

A read-only agent needs a qualified binding. Its worker receives a verified read-only workspace mount before the source starts. Later turns do not lift the mount, and the daemon refuses the worker's approval requests without prompting the client.

If `[sources.<name>.read_only]` is configured, its selection, body and environment rules take precedence for that source. A binding that fails the configured rule does not fall back to built-in qualification. A matching rule or successful offline check does not prove that the provider honors its read-only mode. Verify the installed bundle using the [read-only qualification procedure](../skills/acporter-configure/SKILL.md#read-only-qualification).

Without a source-specific rule, this build qualifies the Codex `Read-only` bundle: `source = "codex"` requiring `{ id = "mode", name = "Read-only" }` (matched by exact display name, not `value`), with any subset of distinct extra controls `model`, `reasoning_effort`, and `fast-mode` (by exact `name` or `value`, in any configured order).

A trusted `body` is allowed on this qualified Codex binding and undergoes normal spawn-time body inspection before process creation. Nonempty `env` or any unlisted control (such as `collaboration_mode`) disqualifies a read-only binding. An empty `env` does not affect qualification.

This build packages no Codex profile. The source table below is an example registration for the Codex ACP adapter. Keep an existing registration instead of adding it again. The `review-arch` example uses only the mode selection. Use the operator matrix and qualified lens for a full seed binding.

```toml
[sources.codex]
command = "codex-acp"
args = []
env = ["CODEX_API_KEY", "OPENAI_API_KEY"]

[[agent]]
name = "review-arch"
description = "Reviews architecture without editing it."
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
```

`acporter agents` shows qualified read-only agents as `read-only`.

Without a source-specific rule for `droid`, this binding is not qualified:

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

`[limits] max_prompt_bytes` accepts 1 to 67,108,864 bytes (64 MiB). The supervisor checks this limit on spawn, send and Message before turn admission. The IPC transport independently caps each frame at `ipc::MAX_FRAME` = 1,048,576 bytes (1 MiB), including the JSON envelope. A prompt must fit inside that envelope, so the effective wire ceiling is below 1 MiB.

## Fleets

Define fleets in the same registry or drop-ins as agents. Each fleet sets separate allow-lists for agent names and source names.

| Table or key | Requirement |
| --- | --- |
| `[fleets.<name>]` | At most 32 configured fleets. Names match `[a-z][a-z0-9-]{0,63}`. Do not define `default`. |
| `description` | Optional string of 1 to 1024 Unicode characters. |
| `agents` | Optional array of at most 128 distinct agent names. Each must name a defined agent. |
| `sources` | Optional array of at most 128 distinct source names. Each must name a packaged or user-defined source. |
| `mesh` | Optional boolean (default `false`). When `true`, `[backends.omp-mesh]` is enabled, and the daemon advertises `fleetMesh: true`, allows `mesh_peers` and `mesh_send` on bridges using this fleet. |
| `mesh_scope` | Optional string: `"workspace"` (default, exact bridge cwd) or `"subtree"` (bridge cwd and child directories). Set it only when the effective `mesh` is `true`; otherwise the daemon rejects the registry with `fleets.<name>.mesh_scope must be empty when mesh is false`. |

Omit a list to allow all registered names of that kind. Set it to `[]` to allow none. For example, `agents = []` permits raw source launches if the source list allows them. With `sources = []`, no raw source or agent binding can launch. The loader rejects invalid definitions and unknown names.

Each drop-in merges `[fleets.<name>]` key by key over earlier definitions. A list supplied by a later file replaces the earlier list rather than appending to it. A drop-in that sets only `mesh` or `mesh_scope` keeps the fleet's earlier `agents` and `sources` allow-lists. An invalid fleet definition rejects the whole load and reports the file and offending key or member.

Add this fleet to the registry that defines `review-arch` above:

```toml
[fleets.review]
description = "Architecture review on Codex."
agents = ["review-arch"]
sources = ["codex"]
```

Check the merged registry before reloading. A successful reload applies the fleet without restarting active sessions. A rejected reload leaves the live configuration intact.

```sh
acporter config check && acporter reload
```

List the fleet or start a session, assuming the source is ready:

```sh
acporter agents --fleet review
acporter --json agents --fleet review
acporter spawn --fleet review --agent review-arch --source codex "review this design"
```

Put `--fleet` before the spawn operands. A repeated flag, a missing value, or a malformed name exits 2 before contacting the daemon.

A scoped catalog lists permitted sources and enabled, permitted agents with at least one qualified binding to a permitted source. It keeps matching bindings in priority order. Qualification still does not check executable availability.

The built-in `default` fleet permits all registered agents and sources. A spawn or bridge without a fleet flag adds no membership restriction. `acporter agents` without a flag is the full operator inventory, including disabled and unavailable rows. `acporter agents --fleet default` applies the scoped catalog rules instead. With the mesh backend enabled, `default` allows mesh in `workspace` scope, so `--fleet default` has the same mesh scope as omitting `--fleet` while still using the explicit fleet path. Explicit `--fleet` requires a fleet-capable daemon, even for `default`. Fleet-scoped mesh requests additionally require `fleetMesh: true`; an older daemon refuses them before writing a frame and MCP reports `mesh_unavailable`. The client never retries unscoped.

Fleet exclusions apply to both the initial binding and any [fallback](#select-an-agent). Fleet membership does not relax read-only requirements or let a nested worker spawn.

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
{"agent": "review-arch", "source": "codex", "prompt": "review this design"}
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
