# acporter

A same-user broker for ACP coding agents. A parent agent hands turns to local ACP sources through MCP or the `acporter` CLI. One daemon owns every worker under a memory limit, a workspace scope and a session state.

## Install

- Release: see [prerequisites and verified installation steps](docs/release.md#install). The release installer calls `acporter install`, which does not import `PATH` into the systemd user manager. Before installing, make sure the manager's `PATH` includes the source executables that the daemon must find by name.
- Checkout: install the musl target with `rustup target add x86_64-unknown-linux-musl` if missing, then run `make install`. It builds the binary, installs the user unit, imports `PATH` from the caller into the systemd user manager, and enables and restarts the daemon.

Both paths require a systemd user manager with the memory controller enabled. Run `acporter --help` to check the commands supported by the installed version.

The release binary, systemd user unit, and release installer do not install skills. `make install` does not install them either. Use the [configuration and telemetry analysis skills](docs/skills.md) from a source checkout, or explicitly copy or symlink them into your host's skills directory.

## Make targets

| Target | Runs |
| --- | --- |
| `make build` | stripped static musl binary at `target/x86_64-unknown-linux-musl/release-musl/acporter` |
| `make test` | default workspace tests |
| `make properties` | Ephyra property tests |
| `make install` | `build`, then binary, user unit and daemon |
| `make clean` | `cargo clean` |

## Use

Register a parent host, then verify its registration. For Codex:

```sh
acporter setup codex
# Run the printed Codex command.
acporter setup codex --verify
```

Verification succeeds with `"status":"registered"`. For readiness checks, other hosts, and recovery, see the [host registration runbook](docs/host-registration.md) and `acporter help setup`. Setup prints instructions; it does not write host settings.

Provider calls below are optional and require a ready source. From one working directory:

```sh
acporter spawn omp "describe this crate"
acporter status
# Copy the full Handle from spawn output.
acporter send "<handle>" "list its public API"
acporter close "<handle>"
acporter status
acporter board
```

Use the full handle from the selected spawn result. Run `send` and `close` from the same directory as `spawn`. After the last session closes, terminal `status` shows `No sessions in this workspace.`

`acporter board` follows the launch workspace. Use `acporter board --all` for every workspace on the daemon. The board shows live workers, findings, and broker traffic without session handles. Its inspector shows approved startup identity and per-worker measurements. Filter or sort the Workers table on Main, or select a worker to interrupt, close, or message it when controls are available. Press `q` to quit outside editors (including help and kill confirmation); Ctrl-C quits from anywhere. Bracketed paste during kill confirmation is ignored. See the [board guide](docs/live-board.md) for keys and terminal sizes.

For a direct source launch, pass the role value or exact model name advertised by that source. The source must confirm the selection before the first prompt:

```text
acporter spawn --role <ROLE_OR_MODEL> <SOURCE> <PROMPT>
```

To use a configured catalog agent instead, choose a name from `acporter agents`. For example, if the catalog includes `scout`:

```sh
acporter agents
acporter spawn --agent scout "map this crate's public API"
```

Use a fleet to restrict discovery and new sessions to configured agents and sources:

```text
acporter agents [--fleet <NAME>]
acporter spawn [--fleet <NAME>] [--role ROLE] <SOURCE> <PROMPT>
acporter spawn [--fleet <NAME>] --agent <NAME> [--source <SOURCE>] <PROMPT>
acporter stdio-bridge [--fleet <NAME>]
```

See [Fleets](docs/agents.md#fleets) for configuration and examples. To bind a parent host to a fleet, follow the [host registration runbook](docs/host-registration.md#register-a-fleet).

For scripts, force JSON and capture the handle separately:

```sh
handle=$(acporter --json spawn omp "describe this crate" | jq -er .handle)
acporter --json send "$handle" "list its public API"
acporter --json close "$handle"
```

Sessions belong to the working directory of the call and close after 15 idle minutes. A worker cannot start another session. Packaged source profiles are `agy`, `dsh`, `omp`, and `droid`. Add other sources with `[sources.<name>]` in the user registry. Parent hosts are Codex, agy, Pi, omp, dsh, and droid.

### Check and reload configuration

`acporter config check` validates the user registry offline, including sibling `conf.d/*.toml` drop-ins. Use `--file <PATH>` to check a different registry and `--drop-in-dir <DIR>` to check drop-ins from another directory. `acporter reload` applies valid registry and drop-in changes without interrupting active sessions. If validation fails, the daemon keeps its current configuration. See the [agent catalog and fleet schema](docs/agents.md).

### MCP tools

The session bridge exposes `acp_spawn`, `acp_send`, `acp_close`, and `acp_status`. Successful catalog discovery adds the read-only `acp_agents` tool. It also adds `mesh_peers` and `mesh_send` if the daemon supports mesh and has it enabled. Both a bare registration and a named fleet can expose mesh tools, but a named fleet also requires fleet-scoped mesh support and `mesh = true`. See the [host registration runbook](docs/host-registration.md) and [mesh peer discovery rules](docs/mesh-peers.md#mcp-tools).

For content-free analyst reads, use `acporter telemetry`, `acporter history`, and `acporter events`. Register the separate read-only MCP server with `acporter setup codex --telemetry`. It exposes `acp_telemetry`, `acp_history`, and `acp_events` and does not take a fleet. See [Telemetry access](docs/telemetry-access.md) for scopes, filters, paging, privacy, and other hosts.

## agy swarm board

Set up a local mirror of live acporter workers for an agy conversation:

```sh
acporter swarm-setup --conversation <ID>
```

`<ID>` is an agy conversation ID (list candidates with `agy conversations list`). The command attaches a swarm anchor and configures the sidecar. It refuses an existing local swarm or foreign file without overwriting it. Restart agy if setup updates the board definition while the sidecar is running.

From the parent agy conversation, call `acp_spawn` with source `agy`, role `Gemini 3.8 Flash`, and the worker's task as `prompt`. CLI equivalent:

```sh
acporter spawn --role 'Gemini 3.8 Flash' agy "<task>"
```

This `--role` value selects the model and does not set reasoning effort. `acp_status` and CLI status publish only source-confirmed, locally approved model labels. `Gemini 3.8 Flash` has a legacy approval. Other labels require a matching local catalog binding. Keep the spawn handle for `acp_close`.

In agy CLI 1.5.20, Alt+S invokes `/swarm board`, which rejects the `acporter` backend. Use the mirror directly to view the live roster and lifecycle feed:

```sh
acporter swarm --json --watch <swarm_id>
```

Use the swarm ID printed by setup. The anchor selects the local daemon. Do not copy it to another machine or run `/swarm on` in the anchored conversation. The feed carries lifecycle facts, source names, locally approved model names confirmed by the source, workspace labels, and controller names. It never carries handles, full paths, prompts, or answers.

## More

[Agent catalog](docs/agents.md) · [OMP mesh peers](docs/mesh-peers.md) · [Skills](docs/skills.md) · [Live board](docs/live-board.md) · [Telemetry access](docs/telemetry-access.md) · [Native telemetry](docs/native-telemetry.md) · [Anomaly engines](docs/anomaly-engines.md) · [Source compatibility](docs/source-compatibility.md) · [Release](docs/release.md)
