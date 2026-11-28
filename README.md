# acporter

A same-user broker for ACP coding agents. A parent agent (Codex, agy, Pi, omp, dsh) hands turns to local ACP sources (`agy`, `dsh`, `omp`) through four MCP tools or the `acporter` CLI. One daemon owns every worker under a memory limit, a workspace scope and a session state.

## Install

- Release: verify and install a tagged build, see [docs/release.md](docs/release.md).
- Checkout: `make install` builds the static musl binary, installs it to `~/.local/bin`, installs the systemd user unit and restarts the daemon.

Prerequisite: a systemd user manager with the memory controller enabled.

## Make targets

| Target | Runs |
| --- | --- |
| `make build` | stripped static musl binary at `target/x86_64-unknown-linux-musl/release-musl/acporter` |
| `make test` | default workspace tests |
| `make properties` | Ephyra property tests |
| `make install` | `build`, then binary, user unit and daemon |
| `make clean` | `cargo clean` |

## Use

Register each parent once. `acporter setup <host>` prints the registration for that host: the host's own `mcp add` command for agy, Codex and Pi, or the exact entry for omp and dsh. Apply it, then `acporter setup <host> --verify` proves that the host holds the bridge and lists its tools ([docs/host-registration.md](docs/host-registration.md)):

```sh
acporter setup codex              # agy and pi: same form
acporter setup dsh --profile acp  # omp: same form
acporter setup codex --verify
```

The host gets `acp_spawn(source, prompt)`, `acp_send(handle, prompt)`, `acp_close(handle)` and `acp_status(handle?)`. From a shell:

```sh
acporter spawn omp "describe this crate"
acporter status                    # sessions in the working directory
acporter send <handle> "list its public API"
acporter close <handle>
acporter board                     # live workers, traffic, findings
```

Sessions belong to the working directory of the call and close after 15 idle minutes. A worker cannot start another session. Sources are the packaged profiles `agy`, `dsh`, `omp`; `[sources.<name>]` in `~/.config/acporter/config.toml` adds more.

## More

[Live board](docs/live-board.md) · [Native telemetry](docs/native-telemetry.md) · [Anomaly engines](docs/anomaly-engines.md) · [Source compatibility](docs/source-compatibility.md) · [Release](docs/release.md)
