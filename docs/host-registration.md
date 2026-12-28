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

Success is exit 0 and one JSON line containing `"status":"registered"`. The `evidence` field identifies the readback and bridge checks. Setup prints instructions and does not write the registration. Verification checks the effective registration, bridge tool list, and host readback without updating the registration. The dsh readback does rewrite its composed file, as described below.

After readback, telemetry verification rejects changed destination bytes or a different effective source. Fleet verification rechecks the requested launch and the effective source. When the effective source differs from the destination, verification also rejects changed or missing source bytes.

See the [session bridge tool list](../README.md#mcp-tools), [mesh discovery rules](mesh-peers.md#mcp-tools), and [read-only telemetry tool list](telemetry-access.md#mcp-setup).

For the other parent hosts, use `acporter setup <HOST> [--profile <NAME>]`, apply the printed step, and run the same command with `--verify`. See `acporter help setup` and the host details below.

Native readback commands must exit and close stdout within their deadline. On timeout, verification terminates the command and any helpers in its process group.

## Register a fleet

Define the [fleet](agents.md#fleets) in the user registry or its drop-ins. Run `acporter config check` and review any warnings. If validation succeeds, run `acporter reload`, then check the live catalog with `acporter agents --fleet review`. Reload does not interrupt active sessions. A rejected reload leaves the live configuration intact.

Print the registration for the selected host and profile. For Codex:

```sh
acporter setup codex --fleet review
# Apply the printed registration.
acporter setup codex --fleet review --verify
```

The name stays `acporter`. The launch takes three separate arguments: `stdio-bridge`, `--fleet`, and `review`. Use the absolute executable path that setup prints (`<acporter>` in the examples below). Apply only the printed change to the selected registration. `--telemetry` and `--fleet` cannot be combined. Existing registrations without `--fleet` continue to use the built-in `default` fleet.

Run the printed verify command with the same fleet and profile, if any. Verification checks the effective enabled entry and exact launch. A bare entry or an entry for a different fleet is a conflict (exit 1). After the host executable check where applicable, verification requests the scoped catalog, probes the bridge tool list, then checks the host readback. An unknown fleet, a daemon without fleet support, or an unreachable daemon exits 1 with the underlying error. Verification never retries unscoped.

Success is exit 0 and one JSON line with `"status":"registered"` and `"fleet":"review"`. Verification does not rewrite the registration. The dsh readback still rewrites the composed `cordis.yml` as described below.

### Downgrade to a version without fleets

1. Stop passing `--fleet` in scripts and restore each affected host registration to the bare `stdio-bridge` launch. Remove only the `--fleet` and fleet name arguments. Preserve the executable, profile overlays, timeouts, disabled entries, sibling servers, and unrelated settings.
2. Remove the fleet definitions from the trusted user registry. Leave the source, agent, and telemetry settings in place.
3. Use the bare setup verification command for the same host and profile to check the restored registration. Switch versions only after restoring the registrations and removing the fleet definitions.

Bare launches no longer enforce fleet membership.

## Troubleshooting

- Missing, disabled, or conflicting registration: read stderr, repair only the acporter entry, and verify again. Keep other server settings.
- Host executable missing: install the named host or correct `PATH`, then repeat verification. omp uses config readback instead of a host executable.
- Stale binary or wrong `PATH`: compare `command -v acporter`, `acporter --version`, and the path printed by setup. Install the intended binary and update only its registration if needed.
- Daemon unreachable: inspect `systemctl --user status acporter` and `journalctl --user -u acporter`, then repair the user service. Retry `acporter --json status`.

Inspect status and logs locally. Do not dump configuration, export the entire environment, print secrets, or blindly overwrite another server.

## agy

The instruction is `agy mcp add acporter <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$HOME/.gemini/config/mcp_config.json`. agy takes no profile.

For `review`, setup prints `agy mcp add acporter <acporter> stdio-bridge --fleet review`. Verify with `acporter setup agy --fleet review --verify`.

`agy mcp list` must list `acporter` as an enabled stdio server with the registered launch. Verify checks the bridge tool list independently. Fleet and telemetry verification compare the exact launch text, preserving whitespace inside the executable path. Both refuse an altered launch or a second row naming the registration. Bare session readback keeps the looser row-suffix match.

With agy 1.5.20, registration verification passed. A print-mode run with `--output-format=stream-json` recorded successful `acp_spawn`, `acp_status`, and `acp_close` calls in that order. Status reported one worker with the confirmed model `Gemini 3.8 Flash`. No tool-call timeout occurred in that run. `acp_send` and timeout handling were not exercised.

A live mirror watch recorded the Flash worker in `working` and `mentions` states, with six ordered lifecycle posts and removal on close. In the anchored TUI conversation, an agy-origin spawn appeared in the roster with `controller: "agy"` and the same confirmed model. The worker left the roster after `acp_close`. Alt+S invoked `/swarm board`, which rejected the anchor with `unknown board backend "acporter"`. The native terminal pane did not render the roster or feed.

## Pi

The instruction is `pi mcp add acporter -- <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$PI_CODING_AGENT_DIR/mcp.json`, or `$HOME/.pi/agent/mcp.json` when the override is unset.

For `review`, setup prints `pi mcp add acporter -- <acporter> stdio-bridge --fleet review`. Verify with `acporter setup pi --fleet review --verify`.

`pi mcp list --json` starts every enabled Pi server. Verification requires exactly one row for the registration. It must connect, report the exact stdio launch, list the required tools, and identify the expected user file without an override. Verify reads no project file. A project override reported by Pi blocks verification.

## Codex

The instruction is `codex mcp add acporter -- <acporter> stdio-bridge`, which writes `[mcp_servers.acporter]` to `$CODEX_HOME/config.toml`. The default Codex home is `$HOME/.codex`. With `--profile <name>`, keys in `$CODEX_HOME/<name>.config.toml` overlay the base entry. Keys absent from the profile still come from the base entry.

For `review`, setup prints `codex mcp add acporter -- <acporter> stdio-bridge --fleet review`. Verify with `acporter setup codex --fleet review --verify` and include the same `--profile <NAME>` if selected.

Set `tool_timeout_sec = 1865` on `[mcp_servers.acporter]` in the destination printed by setup. This covers up to 60 seconds for startup, 1800 seconds for a turn, and five seconds for reply cleanup. `codex mcp get acporter --json` checks the effective command, arguments, enabled status, and minimum timeout with the same profile selection. It does not start the server.

Verify uses native config readback and an independent bridge `tools/list` check. If a profile inherits the command from `config.toml`, verification compares that file's bytes before and after readback and rechecks that it still supplies the launch. This does not prove that Codex can load or call the tools.

In a disposable Codex 0.172.0 `app-server`, the MCP child started without `XDG_RUNTIME_DIR`. The bridge refused a shared fallback and exited before `initialize`. Passing the daemon's private runtime directory as `XDG_RUNTIME_DIR` in `[mcp_servers.acporter.env]` let Codex list all four tools. The thread-scoped bridge inherited the thread workspace. The separate bridge started for global discovery ran in `CODEX_HOME`.

The original live `codex exec` probe completed without an acporter tool call. A later disposable Codex 0.172.0 run called all four tools against one brokered session. Sending, querying status by handle, and closing from a second workspace each returned `unknown_handle`.

A separate brokered run created a native subagent, confirmed by its parent-child thread edge. A separate adapter turn completed through `codex-acp` 2.9.0 with bundled Codex 0.171.0 and appeared in the Codex App Server thread store. The `codex agents` terminal view and permission prompts were not verified.

## omp

omp has no `mcp` command. The instruction is the `mcpServers.acporter` member for `$HOME/.omp/profiles/<name>/agent/mcp.json`, or `$PI_CODING_AGENT_DIR/mcp.json` and `$HOME/.omp/agent/mcp.json` for the default profile. Verify selects the profile from `--profile`, then `OMP_PROFILE`, then `PI_PROFILE` only if `OMP_PROFILE` is unset. It does not support a nonempty `PI_CONFIG_DIR`.

For `review`, merge the printed member into `mcpServers` in the printed destination. Create the file and object if absent. Keep the other servers:

```json
"acporter": {
  "command": "<acporter>",
  "args": ["stdio-bridge", "--fleet", "review"]
}
```

Verify with `acporter setup omp --fleet review --verify`. If setup printed a profile, include it as `--profile <NAME>`.

`disabledServers` in `mcp.json` takes priority. Otherwise verify looks for the entry in `mcp.json`, `.mcp.json` in the same agent directory, then `$HOME/.codex/config.toml`. It reads each lower-priority file only if no earlier file defines the entry. A disabled or conflicting entry does not fall through. omp cannot list MCP tools headless without a model, so verify reads the effective entry and checks the bridge tool list independently. It does not inspect project files or imports other than Codex.

## dsh

Select an existing profile with `--profile <name>`. The instruction is one `@deepseek-ai/dsh-mcp-client` row for `$DSH_HOME/profiles/<name>/cordis.patch.yml`, with `$HOME/.dsh` as the default home. The home-level `cordis.patch.yml` takes precedence over the profile patch. A file that holds only `[]` is replaced by the row.

For `review` and an existing profile named `acp`, run `acporter setup dsh --profile acp --fleet review`. Add the printed row after the existing rows in the printed patch file. If the file contains only `[]`, replace that list with the row and keep any leading comments:

```yaml
- insert:
    - id: mcp-acporter
      name: '@deepseek-ai/dsh-mcp-client'
      config:
        serverName: acporter
        transport: stdio
        command: '<acporter>'
        args:
          - stdio-bridge
          - --fleet
          - 'review'
```

Verify with `acporter setup dsh --profile acp --fleet review --verify`.

`dsh --profile <name> --dump-config` must show exactly one row for the registration with the expected command and arguments. The row must be enabled, set `transport: stdio` or omit `transport`, and omit `url`. The command rewrites `<profile dir>/cordis.yml`, as dsh does at boot. Verify checks the bridge tool list independently.

## droid

The instruction is `droid mcp add acporter <acporter> stdio-bridge`. It writes
`mcpServers.acporter` in `$HOME/.factory/mcp.json`, or
`$FACTORY_HOME_OVERRIDE/.factory/mcp.json` when the override is nonempty. An
empty override is treated as unset. A relative override resolves against the
caller's working directory. droid does not accept `--profile`.

For `review`, merge the printed JSON member into `mcpServers` in that destination. Create the file and object if absent. Keep the other servers:

```json
"acporter": {
  "type": "stdio",
  "command": "<acporter>",
  "args": ["stdio-bridge", "--fleet", "review"],
  "disabled": false
}
```

Use the JSON member rather than `droid mcp add` for a fleet. In a disposable home, droid 1.25.0 rejected `--fleet` as an unknown option and stored no entry. To check the fleet registration in a disposable home, merge the member into that home's `.factory/mcp.json` and run `acporter setup droid --fleet review --verify` there.

Verify refuses any project or folder definition named `acporter`, even an exact
match. With a Git root, it checks `.factory/mcp.json` from the working directory
through the nearest Git root. Without one, it checks only the working directory.
In the droid 1.23.0 probe, nearer folder definitions took precedence over the Git
root and user definitions. Files above the Git root and `.mcp.json` imports
were not applied.

Verification runs `droid mcp list` from `/` with the C locale. It requires exactly
one row for the registration, with `connected user stdio`. Duplicate rows fail
verification because the output cannot identify which layer droid applies.

The row omits the launch command. After readback, verification checks the exact
command and arguments in the user file again and repeats the project scan.
Telemetry verification also rejects any change to the user file's bytes.
The bridge probe runs the registered command and checks its tool list independently.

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
