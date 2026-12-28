# Registry schema

The user registry is TOML. `Registry::user_path` uses `$XDG_CONFIG_HOME/acporter/config.toml` if `XDG_CONFIG_HOME` is absolute. Otherwise it uses `$HOME/.config/acporter/config.toml` if `HOME` is absolute. An unresolved path selects packaged defaults. Installation requires a resolved path.

The loader applies packaged defaults first, then `config.toml` if present, then its sibling `conf.d/*.toml` in lexicographic filename order. Drop-ins can supply configuration even when the base file is absent. A later source table replaces the whole source record. Agent names cannot repeat across files. Fleets and the other supported tables merge by key, with later values replacing earlier values for the same key. Lists are replaced, not appended.

`acporter config check` validates the merged registry offline. With `--file <PATH>`, it uses the selected file and that file's sibling `conf.d`. Use `--drop-in-dir <DIR>` to replace the sibling directory for this check only. The explicit directory must exist and pass the same trust checks.

`acporter reload` rereads the running daemon's registry and drop-ins without restarting active sessions. A rejected reload leaves the live configuration intact. Changes to the telemetry export mode or endpoint still require a restart.

The loader requires a regular file. The resolved file and its parent must belong to the current UID. Neither may be writable by the group or other users. This is a check on who can write, not who can read. Handle sensitive fields privately even if the registry passes the trust check. The [configure procedure](../SKILL.md#3-record-originals-and-prepare-changes) also rejects symlinks for write targets. It uses private staging files and does not authorize permission changes to live originals.

The drop-in directory and its files must also belong to the current UID and must not be group- or other-writable. The loader rejects symlinks for the drop-in directory and for matching entries. It reads only non-hidden files with UTF-8 names ending in `.toml`.

## Limits, budgets, controllers, and backends

All keys below are optional. Bounds are inclusive.

| Table | Key | Rule |
| --- | --- | --- |
| `[limits]` | `max_sessions`, `max_per_workspace` | Integers from 1 to 256. |
| `[limits]` | `idle_ttl_secs`, `review_idle_ttl_secs`, `turn_timeout_secs` | Integers from 1 to 86,400 seconds. |
| `[limits]` | `start_timeout_secs` | Integer from 1 to 3,600 seconds. |
| `[limits]` | `max_prompt_bytes` | Integer from 1 to 67,108,864 bytes. The [IPC frame limit](../../../docs/agents.md#prompt-limit) is lower. |
| `[budgets]` | `review_max_rounds` | Integer from 1 to 100. |
| `[budgets]` | `review_window_secs` | Integer from 1 to 86,400 seconds. |
| `[budgets]` | `duplicate_open_review` | `"reject"` (default) or `"allow"`. |
| `[controllers]` | `known` | Array of at most 64 host names. Replaces the built-in list when set. |
| `[controllers]` | `aliases` | Map of at most 64 host names to target host names per file. Later entries replace earlier entries with the same alias. |
| `[backends.omp-mesh]` | `enabled` | Boolean. Defaults to `false`. |
| `[backends.omp-mesh]` | `dir` | Absolute directory path of 1 to 4096 characters without control characters. If omitted, use [OMP mesh directory discovery](../../../docs/mesh-peers.md#enable-the-backend). |

Controller names and alias targets must be nonempty and contain no control characters. The loader lowercases names and targets. Attribution recognizes `droid` by default and maps `tern` to `omp` unless an explicit alias overrides it. To recognize `zcode` as itself, include it in `known`. To attribute it to another host, map it with an alias to a recognized target. These settings label controllers, not access rights.

## Sources and telemetry

Packaged sources are `agy`, `droid`, `dsh`, and `omp`. A `[sources.<name>]` table adds a source or replaces an earlier record of the same name. Preserve local source tables and overrides when changing agents or fleets. Preserve `[telemetry]` unless the operator requests a telemetry change. The offline summary reports only its `export` mode, `noop` by default or `otlp`.

| Source key | Rule |
| --- | --- |
| `command` | Required for an enabled source. Use an executable basename without directory components or an absolute path. |
| `args` | Optional array of argument strings. |
| `env` | Optional array of distinct environment variable names to inherit. Do not list base environment names. |
| `state_env` | Optional name for the state directory variable. Do not use a base environment name or a name listed by `env`. |
| `state_args` | Optional nonempty array of argument strings for passing the state directory. Do not combine with `state_env`. |
| `disabled` | Optional boolean. When `true`, it must be the only key and removes the source from the merged registry. |
| `read_only` | Optional qualification rule for bindings of read-only agents. |

Remove or replace references to a disabled source in agent bindings and fleet source lists. The merged registry rejects references to a source that is no longer registered, even in disabled agents. A later file can register the source again with a complete record.

`[sources.<name>.read_only]` takes precedence over built-in qualification rules for that source. It accepts:

| Key | Rule |
| --- | --- |
| `required` | Required array of 1 to 8 selections with distinct IDs. Use the same `id` and exactly one of `name` or `value` as in a binding `set`. Each selection must match the binding exactly, including whether it uses `name` or `value`. |
| `allowed_extra` | Optional array of at most 8 valid selection IDs. Any selection not in `required` must use one of these IDs. Defaults to `[]`. |
| `allows_body` | Boolean. Defaults to `true`. A body still needs to pass the spawn-time checks below. |
| `allow_env` | Boolean. Defaults to `false`. Set to `true` to permit nonempty binding `env` without relaxing the environment rules below. |

## Agents and bindings

Lengths below count Unicode characters unless the rule specifies ASCII. An agent can bind a source at most once. Binding order is priority order. A spawn without a source pin selects the first runnable binding. A pin selects only the named binding and never falls through.

| Table or key | Rule |
| --- | --- |
| `[[agent]]` | At most 64 agents. |
| `name` | Required and unique. Match `[a-z][a-z0-9-]{0,63}`. |
| `description` | Required. Use 1 to 1024 characters without control characters. |
| `disabled`, `read_only` | Optional booleans. Each defaults to `false`. |
| `fallback_on` | Optional array of `"start_failed"`, `"worker_error"`, or `"timeout"`. Defaults to `[]`. |
| `idle_ttl_secs`, `window_secs` | Optional integers from 1 to 86,400 seconds. |
| `max_rounds` | Optional integer from 1 to 100. |
| `[[agent.bind]]` | Use 1 to 8 ordered bindings per agent. |
| `source` | Required, nonempty, and free of control characters. Name a packaged or user-defined source. |
| `set` | Use 1 to 8 ordered selections with distinct IDs per binding. |
| `id` | Required in each selection. Match `[A-Za-z][A-Za-z0-9_-]{0,63}`. |
| `name` or `value` | Use exactly one per selection. Use 1 to 256 characters without control characters. |
| `body` | Optional absolute path of 1 to 4096 characters without control characters. |
| `env` | Optional table of at most 8 environment names and literal strings. |

A selection `name` matches only an exact advertised display name. A selection `value` matches only an exact advertised nonempty value. The daemon applies selections in order and requires confirmation of the complete bundle before the first prompt.

`fallback_on` opts an unpinned spawn into trying the next runnable binding for a listed fault before the daemon publishes the attempt to the caller. `start_failed` matches startup failures, `worker_error` matches worker failures or RPC errors, and `timeout` matches timeout faults. Not every failure can fall back. The daemon does not retry after an attempt is published or replay a later turn on another binding. Skipping an unrunnable binding before launch does not require `fallback_on`.

This minimal `review-code` example assumes `codex` is already registered. Use the [core seed](../SKILL.md#concise-core-seed) for the full binding.

```toml
[[agent]]
name = "review-code"
description = "Reviews code changes without editing the workspace."
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
```

### Binding body and environment

The daemon checks `body` at each spawn, not during offline validation. The file must contain 1 to 65,536 bytes of valid UTF-8. Its resolved path must name a regular file. Its file and resolved parent must belong to the daemon UID and not be group- or other-writable. The source must advertise `agentCapabilities.sessionCapabilities.systemPrompt` in ACP initialization. The daemon sends the body as a system prompt at session creation. It does not change the caller's prompt.

Each `env` name matches `[A-Za-z_][A-Za-z0-9_]{0,63}`. Each value has 1 to 256 characters without control characters. Do not use `HOME`, `LANG`, `PATH`, `TMPDIR`, `LC_ALL`, `XDG_RUNTIME_DIR`, or `DBUS_SESSION_BUS_ADDRESS`. Do not use a name reserved by the bound source's effective `env` or `state_env`, even when unset. The registry checks these rules for disabled agents too. The worker receives the base environment, source environment, binding literals, then `state_env`.

Offline and CLI catalog JSON show the `body` path and an ASCII-sorted list of `env` names when configured. An explicit `env = {}` appears as an empty list. Omitted keys do not appear. Body contents, environment values, and source arguments do not appear in offline check output. MCP discovery omits both binding keys.

Without a source-specific rule, the built-in qualification requires `source = "codex"` with `{ id = "mode", name = "Read-only" }`. It permits distinct `model`, `reasoning_effort`, and `fast-mode` selections and a trusted `body`. Nonempty `env` or any unlisted control (such as `collaboration_mode`) disqualifies the binding. An empty `env` does not affect qualification.

A matching bundle does not prove that the source implements its claimed mode. Neither schema validation nor an executable check proves confinement. Follow [read-only qualification](../SKILL.md#read-only-qualification) before offering the binding. The daemon verifies the read-only workspace mount before starting the source. It does not provide blanket filesystem or credential isolation. See [the scope of read-only](../../../docs/agents.md#scope-of-read-only).

## Fleets

Define up to 32 `[fleets.<name>]` tables. Use names matching `[a-z][a-z0-9-]{0,63}`. Do not define `default`. Each fleet may have a `description` of 1 to 1024 characters and separate `agents` and `sources` lists. Each list accepts up to 128 distinct names. Agent names must exist in the registry. Source names must be packaged or user-defined.

Omit a list to allow all registered names of that kind. Set a list to `[]` to allow none. An empty agent list still permits raw source launches when the source list permits them. An empty source list prevents all launches in that fleet. The built-in `default` admits all registered names.

```toml
[fleets.review]
agents = ["review-code"]
sources = ["codex"]
```

Named fleets default to `mesh = false`. When `mesh = true`, the fleet permits mesh operations only if the OMP mesh backend is enabled and the daemon advertises `fleetMesh: true`. `mesh_scope` accepts `"workspace"` (default, exact bridge working directory) or `"subtree"` (that directory and its descendants). Set it only when the merged fleet has `mesh = true`. To disable mesh again, remove any earlier `mesh_scope` key as well. The built-in `default` fleet permits mesh in `"workspace"` scope when the backend is enabled. See [fleet behavior](../../../docs/agents.md#fleets) and [mesh tool discovery](../../../docs/mesh-peers.md#mcp-tools).

`acporter config check` shows `all` for an omitted list and `0` for an empty list. JSON `configured.agents` and `configured.sources` are `null` for omitted lists or their lengths otherwise. Use the [scoped catalog rules](../../../docs/agents.md#fleets) for effective counts. Count registered sources permitted by the fleet. Count enabled, permitted agents with at least one qualified binding to a permitted source. Executable availability does not affect the counts, `eligible`, or `readOnly`.

A `stdio-bridge --fleet <name>` registration uses that fleet for both discovery and launch. A bare registration uses `default`. `acporter --json agents` without a fleet is the full inventory, including disabled or unavailable agents. Adding `--fleet <name>` filters agents and bindings by that fleet. A fleet does not restrict other callers running as the same user.
