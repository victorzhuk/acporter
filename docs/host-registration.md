# Host registration

## Readiness

Start with the installed executable and user service:

```sh
command -v acporter
acporter --version
systemctl --user is-active acporter
acporter --json status
```

The service should be active. Status reports sessions in the current working directory. Check `acporter --help` for the installed version's commands; older tagged releases may not have the CLI described here.

For a release, follow the [verified installation steps](release.md). From a checkout, install the Rust target if missing, then install the binary and service:

```sh
rustup target add x86_64-unknown-linux-musl
make install
```

`make install` enables and restarts the systemd user service. Both installation paths require a systemd user manager with the memory controller enabled.

## Register and verify

For Codex, print the instructions:

```sh
acporter setup codex
```

Run the printed `codex mcp add` command. It contains the absolute path of the `acporter` executable that produced the instructions and the `stdio-bridge` argument. Check that this is the installed executable you intend to use. Set `tool_timeout_sec = 1865` in the printed destination, then verify:

```sh
acporter setup codex --verify
```

Success is exit 0 and one JSON line containing `"status":"registered"`. The `evidence` field identifies the readback and bridge checks used. Setup prints instructions and does not write the host registration. Verification checks the effective registration, the bridge tool list, and host-specific readback. It does not update the registration, though dsh readback has the side effect described below. Telemetry verification reads the effective file again after the native readback: changed destination bytes or a moved effective source fail the verification.

For the other parent hosts, use `acporter setup <HOST> [--profile <NAME>]`, apply the printed step, and run the same command with `--verify`. See `acporter help setup` and the host details below.

## Troubleshooting

- Missing, disabled, or conflicting registration: read stderr, repair only the acporter entry, and verify again. Keep other server settings.
- Host executable missing: install the named host or correct `PATH`, then repeat verification. omp uses config readback instead of a host executable.
- Stale binary or wrong `PATH`: compare `command -v acporter`, `acporter --version`, and the path printed by setup. Install the intended binary and update only its registration if needed.
- Daemon unreachable: inspect `systemctl --user status acporter` and `journalctl --user -u acporter`, then repair the user service. Retry `acporter --json status`.

Inspect status and logs locally. Do not dump configuration, export the entire environment, print secrets, or blindly overwrite another server.

## agy

The instruction is `agy mcp add acporter <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$HOME/.gemini/config/mcp_config.json`. agy takes no profile.

`agy mcp list` must list `acporter` as an enabled stdio server with the registered command and `stdio-bridge`. Verify checks the bridge tool list independently. Telemetry verification compares the command text exactly as the row prints it, up to the one separator before the subcommand: whitespace inside the command path is kept, and an altered launch or a second row naming the registration is refused. The session readback keeps the looser row-suffix match.

With agy 1.5.20, registration verification passed. A print-mode run with `--output-format=stream-json` recorded successful `acp_spawn`, `acp_status`, and `acp_close` calls in that order. Status reported one worker with the confirmed model `Gemini 3.8 Flash`. No tool-call timeout occurred in that run. `acp_send` and timeout handling were not exercised.

A live mirror watch recorded the Flash worker in `working` and `mentions` states, with six ordered lifecycle posts and removal on close. In the anchored TUI conversation, an agy-origin spawn appeared in the roster with `controller: "agy"` and the same confirmed model. The worker left the roster after `acp_close`. Alt+S invoked `/swarm board`, which rejected the anchor with `unknown board backend "acporter"`. The native terminal pane did not render the roster or feed.

## Pi

The instruction is `pi mcp add acporter -- <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$PI_CODING_AGENT_DIR/mcp.json`, or `$HOME/.pi/agent/mcp.json` when the override is unset.

`pi mcp list --json` starts every enabled Pi server. Only the `acporter` entry determines success: it must connect, list the four tools, and come from the expected user file without an override. Verify reads no project file. A project override reported by Pi blocks verification.

## Codex

The instruction is `codex mcp add acporter -- <acporter> stdio-bridge`, which writes `[mcp_servers.acporter]` to `$CODEX_HOME/config.toml`. The default Codex home is `$HOME/.codex`. With `--profile <name>`, keys in `$CODEX_HOME/<name>.config.toml` overlay the base entry. Keys absent from the profile still come from the base entry.

Set `tool_timeout_sec = 1865` on `[mcp_servers.acporter]` in the destination printed by setup. This covers up to 60 seconds for startup, 1800 seconds for a turn, and five seconds for reply cleanup. `codex mcp get acporter --json` checks the effective command, arguments, enabled status, and minimum timeout with the same profile selection. It does not start the server.

Verify uses native cfg readback and an independent bridge `tools/list` check. It does not prove that Codex can load or call the tools.

In a disposable Codex 0.172.0 `app-server`, the MCP child started without `XDG_RUNTIME_DIR`. The bridge refused a shared fallback and exited before `initialize`. Passing the daemon's private runtime directory as `XDG_RUNTIME_DIR` in `[mcp_servers.acporter.env]` let Codex list all four tools. The thread-scoped bridge inherited the thread workspace. The separate bridge started for global discovery ran in `CODEX_HOME`.

The original live `codex exec` probe completed without an acporter tool call. A later disposable Codex 0.172.0 run called all four tools against one brokered session. Sending, querying status by handle, and closing from a second workspace each returned `unknown_handle`.

A separate brokered run created a native subagent, confirmed by its parent-child thread edge. A separate adapter turn completed through `codex-acp` 2.9.0 with bundled Codex 0.171.0 and appeared in the Codex App Server thread store. The `codex agents` terminal view and permission prompts were not verified.

## omp

omp has no `mcp` command. The instruction is the `mcpServers.acporter` member for `$HOME/.omp/profiles/<name>/agent/mcp.json`, or `$PI_CODING_AGENT_DIR/mcp.json` and `$HOME/.omp/agent/mcp.json` for the default profile. Verify selects the profile from `--profile`, then `OMP_PROFILE`, then `PI_PROFILE` only if `OMP_PROFILE` is unset. It does not support a nonempty `PI_CONFIG_DIR`.

`disabledServers` in that file takes priority. Otherwise verify checks `mcp.json`, `.mcp.json` in the same agent directory, and `$HOME/.codex/config.toml` in that order. The first definition wins. omp cannot list MCP tools headless without a model, so verify reads the effective entry from these files and checks the bridge tool list independently. It does not inspect project files or imports other than Codex.

## dsh

Select an existing profile with `--profile <name>`. The instruction is one `@deepseek-ai/dsh-mcp-client` row for `$DSH_HOME/profiles/<name>/cordis.patch.yml`, with `$HOME/.dsh` as the default home. The home-level `cordis.patch.yml` takes precedence over the profile patch. A file that holds only `[]` is replaced by the row.

`dsh --profile <name> --dump-config` checks that the composed profile contains one matching enabled row. It rewrites `<profile dir>/cordis.yml`, as dsh does at boot. Verify checks the bridge tool list independently.

## droid

The instruction is `droid mcp add acporter <acporter> stdio-bridge`. It writes
`mcpServers.acporter` in `$HOME/.factory/mcp.json`, or
`$FACTORY_HOME_OVERRIDE/.factory/mcp.json` when the override is set. A relative
override resolves against the caller's working directory. droid does not accept
`--profile`.

Verify refuses any project or folder definition named `acporter`, even an exact
match. With a Git root, it checks `.factory/mcp.json` from the working directory
through the nearest Git root. Without one, it checks only the working directory.
In the droid 1.23.0 probe, nearer folder definitions took precedence over the Git
root and user definitions. Files above the Git root and `.mcp.json` imports
were not applied.

Verify rests on three independent proofs. The native readback runs `droid mcp
list` from `/` with the C locale and requires a row naming the registration
`connected user stdio`; the native output names the server, its layer, and its
transport, and never carries the launch command. Telemetry verification refuses
a second row naming the registration, because the native output cannot say
which layer droid applies; the session row keeps its first match. The launch is
file-proven instead: the effective user file must hold the exact command and
arguments, and telemetry verification re-reads that file and re-applies the
project scan after the native readback, refusing a destination whose bytes
changed or whose effective source moved while it ran. The bridge probe runs the
registered command and argument itself and requires the tool list, independently
of droid.

Registration verification passed with droid 1.23.0 in a disposable home and on
the operator installation. An operator `acporter spawn droid` returned an
authentication-required error before producing a handle. No droid process
remained. The worker lifecycle and tool-call timeout behavior were not exercised.

## State

Setup keeps no state and needs no recovery. `acporter install` keeps its own verified backups for the binary and the unit.

## Acceptance record

Recorded on Linux in disposable homes on 2026-11-28, with droid recorded on
2026-11-30. Each row applied the printed registration, then ran
`acporter setup <host> --verify`. Destinations below no longer exist.

```text
SETUP_RECORD | pi | 1.7.0 | /tmp/.tmpNlr1ib/.pi/agent/mcp.json | registered | pi mcp list
SETUP_RECORD | codex | codex-cli 0.172.0 | /tmp/.tmpqEjWul/.codex/config.toml | registered | codex mcp get
SETUP_RECORD | omp | omp/19.2.1 | /tmp/.tmpYkbALv/.omp/agent/mcp.json | registered | config readback, bridge tools/list
SETUP_RECORD | dsh | 0.2.2-rc.5 | /tmp/.tmpY6taA5/.dsh/profiles/acp/cordis.patch.yml | registered | dsh --dump-config, bridge tools/list
SETUP_RECORD | agy | 1.5.19 | /tmp/.tmpZeoynx/.gemini/config/mcp_config.json | registered | agy mcp list, bridge tools/list
SETUP_RECORD | droid | 1.23.0 | /tmp/.tmpzgdPtk/.factory/mcp.json | registered | droid mcp list, bridge tools/list
```
