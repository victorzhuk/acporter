# acporter

A same-user broker for ACP coding agents. A parent agent (Codex, agy, Pi, omp, dsh) hands turns to local ACP sources (`agy`, `dsh`, `omp`) through four MCP tools or the `acporter` CLI. One daemon owns every worker under a memory limit, a workspace scope and a session state.

## Install

- Release: follow the [verified installation steps](docs/release.md).
- Checkout: install the musl target with `rustup target add x86_64-unknown-linux-musl` if missing, then run `make install`. It builds the binary, installs the user unit, and enables and restarts the daemon.

Both paths require a systemd user manager with the memory controller enabled. Run `acporter --help` to check the commands supported by the installed version.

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

Use the full handle from the selected spawn result. Run `send` and `close` from the same directory as `spawn`. After the last session closes, terminal `status` shows `No sessions in this workspace.` The board is a live view; press `q` to quit.

To select a role for a new session, the daemon and the source must support and confirm it; a refused role fails the spawn before the first prompt:

```sh
acporter spawn --role z-architect dsh "review the design"
```

For scripts, force JSON and capture the handle separately:

```sh
handle=$(acporter --json spawn omp "describe this crate" | jq -er .handle)
acporter --json send "$handle" "list its public API"
acporter --json close "$handle"
```

Sessions belong to the working directory of the call and close after 15 idle minutes. A worker cannot start another session. Sources are the packaged profiles `agy`, `dsh`, and `omp`; `[sources.<name>]` in `~/.config/acporter/config.toml` adds more. Parent hosts are Codex, agy, Pi, omp, and dsh. A host registration gives the parent the `acp_spawn`, `acp_send`, `acp_close`, and `acp_status` MCP tools.

## agy swarm board

Mirror live acporter workers into agy's native swarm pane:

```sh
acporter swarm-setup --conversation <ID>
```

`<ID>` is an agy conversation id (list candidates with `agy conversations list`). The command attaches a swarm anchor and configures the sidecar. It refuses an existing local swarm or foreign file without overwriting it. If the command writes or updates the board definition while the Swarm sidecar is running, restart agy. Then open the conversation and press Alt+S (or run `/swarm board`).

The anchor selects the local daemon. Do not copy it to another machine. The feed carries lifecycle facts, source names, workspace labels, and controller names, never handles, full paths, prompts, or answers.

## More

[Live board](docs/live-board.md) · [Native telemetry](docs/native-telemetry.md) · [Anomaly engines](docs/anomaly-engines.md) · [Source compatibility](docs/source-compatibility.md) · [Release](docs/release.md)
