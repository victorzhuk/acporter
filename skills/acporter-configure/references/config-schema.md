# Registry schema

The user registry is TOML. `Registry::user_path` uses `$XDG_CONFIG_HOME/acporter/config.toml` if `XDG_CONFIG_HOME` is absolute. Otherwise it uses `$HOME/.config/acporter/config.toml` if `HOME` is absolute. An absent implicit file or unresolved path selects packaged defaults. Installation requires a resolved path.

The loader requires a regular file. The resolved file and its parent must belong to the current UID. Neither may be writable by the group or other users. This is a check on who can write, not who can read. Handle sensitive fields privately even if the registry passes the trust check. The [configure procedure](../SKILL.md#3-record-originals-and-prepare-changes) also rejects symlinks for write targets. It uses private staging files and does not authorize permission changes to live originals.

## Sources and telemetry

Packaged sources are `agy`, `droid`, `dsh`, and `omp`. A `[sources.<name>]` table adds a source or replaces the packaged record of the same name. Preserve local source tables and overrides when changing agents or fleets. Preserve `[telemetry]` unless the operator requests a telemetry change. The offline summary reports only its `export` mode, `noop` by default or `otlp`.

| Source key | Rule |
| --- | --- |
| `command` | Required. Use an executable basename without directory components or an absolute path. |
| `args` | Optional array of argument strings. |
| `env` | Optional array of distinct environment variable names to inherit. Do not list base environment names. |
| `state_env` | Optional name for the state directory variable. Do not use a base environment name or a name listed by `env`. |
| `state_args` | Optional nonempty array of argument strings for passing the state directory. Do not combine with `state_env`. |

## Agents and bindings

Lengths below count Unicode characters unless the rule specifies ASCII. An agent can bind a source at most once. Binding order is priority order. A spawn without a source pin selects the first runnable binding. A pin selects only the named binding and never falls through. Once a worker starts, a failure does not start another binding.

| Table or key | Rule |
| --- | --- |
| `[[agent]]` | At most 64 agents. |
| `name` | Required and unique. Match `[a-z][a-z0-9-]{0,63}`. |
| `description` | Required. Use 1 to 1024 characters without control characters. |
| `disabled`, `read_only` | Optional booleans. Each defaults to `false`. |
| `[[agent.bind]]` | Use 1 to 8 ordered bindings per agent. |
| `source` | Required, nonempty, and free of control characters. Name a packaged or user-defined source. |
| `set` | Use 1 to 8 ordered selections with distinct IDs per binding. |
| `id` | Required in each selection. Match `[A-Za-z][A-Za-z0-9_-]{0,63}`. |
| `name` or `value` | Use exactly one per selection. Use 1 to 256 characters without control characters. |
| `body` | Optional absolute path of 1 to 4096 characters without control characters. |
| `env` | Optional table of at most 8 environment names and literal strings. |

A selection `name` matches only an exact advertised display name. A selection `value` matches only an exact advertised nonempty value. The daemon applies selections in order and requires confirmation of the complete bundle before the first prompt.

```toml
[[agent]]
name = "z-coder"
description = "Implements changes across languages."

[[agent.bind]]
source = "dsh"
set = [{ id = "role", value = "z-coder" }]
```

### Binding body and environment

The daemon checks `body` at each spawn, not during offline validation. The file must contain 1 to 65,536 bytes of valid UTF-8. Its resolved path must name a regular file. Its file and resolved parent must belong to the daemon UID and not be group- or other-writable. The source must advertise `agentCapabilities.sessionCapabilities.systemPrompt` in ACP initialization. The daemon sends the body as a system prompt at session creation. It does not change the caller's prompt.

Each `env` name matches `[A-Za-z_][A-Za-z0-9_]{0,63}`. Each value has 1 to 256 characters without control characters. Do not use `HOME`, `LANG`, `PATH`, `TMPDIR`, `LC_ALL`, `XDG_RUNTIME_DIR`, or `DBUS_SESSION_BUS_ADDRESS`. Do not use a name reserved by the bound source's effective `env` or `state_env`, even when unset. The registry checks these rules for disabled agents too. The worker receives the base environment, source environment, binding literals, then `state_env`.

Offline and CLI catalog JSON show the `body` path and an ASCII-sorted list of `env` names when configured. An explicit `env = {}` appears as an empty list. Omitted keys do not appear. Body contents, environment values, and source arguments do not appear in offline check output. MCP discovery omits both binding keys.

A read-only binding requires a qualified bundle (currently `source = "codex"` with `{ id = "mode", name = "Read-only" }` and optional distinct `model`, `reasoning_effort`, and `fast-mode`), which also permits a trusted `body` (subject to normal spawn-time body inspection). Nonempty `env` or any unlisted control (such as `collaboration_mode`) disqualifies a read-only binding; an empty `env` does not affect qualification. Follow [read-only qualification](../SKILL.md#read-only-qualification) before offering the binding. Neither schema validation nor an executable check proves confinement.

## Fleets

Define up to 32 `[fleets.<name>]` tables. Use names matching `[a-z][a-z0-9-]{0,63}`. Do not define `default`. Each fleet may have a `description` of 1 to 1024 characters and separate `agents` and `sources` lists. Each list accepts up to 128 distinct names. Agent names must exist in the registry. Source names must be packaged or user-defined.

Omit a list to allow all registered names of that kind. Set a list to `[]` to allow none. An empty agent list still permits raw source launches when the source list permits them. An empty source list prevents all launches in that fleet. The built-in `default` admits all registered names.

```toml
[fleets.review]
agents = ["z-coder"]
sources = ["dsh"]
```

`acporter config check` shows `all` for an omitted list and `0` for an empty list. JSON `configured.agents` and `configured.sources` are `null` for omitted lists or their lengths otherwise. Use the [scoped catalog rules](../../../docs/agents.md#fleets) for effective counts. Count registered sources permitted by the fleet. Count enabled, permitted agents with at least one qualified binding to a permitted source. Executable availability does not affect the counts, `eligible`, or `readOnly`.

A `stdio-bridge --fleet <name>` registration uses that fleet for both discovery and launch. A bare registration uses `default`. `acporter --json agents` without a fleet is the full inventory, including disabled or unavailable agents. Adding `--fleet <name>` filters agents and bindings by that fleet. A fleet does not restrict other callers running as the same user.
