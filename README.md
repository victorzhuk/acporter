# acporter

A same-user broker for ACP coding agents. A parent agent (Codex, agy, Pi, omp, dsh, droid) hands turns to local ACP sources (`agy`, `dsh`, `omp`, `droid`) through four MCP tools or the `acporter` CLI. One daemon owns every worker under a memory limit, a workspace scope and a session state.

## Install

- Release: follow the [verified installation steps](docs/release.md).
- Checkout: install the musl target with `rustup target add x86_64-unknown-linux-musl` if missing, then run `make install`. It builds the binary, installs the user unit, and enables and restarts the daemon.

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

To select a role or model for a new session, pass the advertised role value or the exact model name. The source must confirm the selection before the first prompt:

```sh
acporter spawn --role z-architect dsh "review the design"
```

A catalog agent selects a role across sources:

```sh
acporter agents
acporter spawn --agent z-review-general "review this change"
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

Sessions belong to the working directory of the call and close after 15 idle minutes. A worker cannot start another session. Sources are the packaged profiles `agy`, `dsh`, `omp`, and `droid`; `[sources.<name>]` in `~/.config/acporter/config.toml` adds more. Parent hosts are Codex, agy, Pi, omp, dsh, and droid. A host registration gives the parent the `acp_spawn`, `acp_send`, `acp_close`, and `acp_status` MCP tools. When the daemon answers the catalog, a host registration also lists the read-only `acp_agents` catalog tool.

For content-free analyst reads, use `acporter telemetry`, `acporter history`, and `acporter events`. Register the separate read-only MCP server with `acporter setup codex --telemetry`. See [Telemetry access](docs/telemetry-access.md) for scopes, filters, paging, privacy, and other hosts.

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
