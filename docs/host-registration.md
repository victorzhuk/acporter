# Host registration

`acporter setup <HOST> [--profile <NAME>]` prints what the host needs: the registration of the absolute path of the running `acporter` binary with one argument, `stdio-bridge`, the file the host reads, and the verify command. Setup writes no host file and starts no host. Apply the printed step yourself, or let the host agent run it.

`acporter setup <HOST> [--profile <NAME>] --verify` reads the effective host file, checks the bridge `tools/list`, and uses the host-specific readback. On success it prints one JSON line with `"status":"registered"` and the evidence. A missing, conflicting, disabled, or unusable registration names the file and the cause on stderr and exits 1. Verify does not update the registration.

## agy

The instruction is `agy mcp add acporter <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$HOME/.gemini/config/mcp_config.json`. agy takes no profile.

`agy mcp list` must list `acporter` as an enabled stdio server with the registered command and `stdio-bridge`. Verify checks the bridge tool list independently.

## Pi

The instruction is `pi mcp add acporter -- <acporter> stdio-bridge`, which writes `mcpServers.acporter` in `$PI_CODING_AGENT_DIR/mcp.json`, or `$HOME/.pi/agent/mcp.json` when the override is unset.

`pi mcp list --json` starts every enabled Pi server. Only the `acporter` entry determines success: it must connect, list the four tools, and come from the expected user file without an override. Verify reads no project file. A project override reported by Pi blocks verification.

## Codex

The instruction is `codex mcp add acporter -- <acporter> stdio-bridge`, which writes `[mcp_servers.acporter]` to `$CODEX_HOME/config.toml`. The default Codex home is `$HOME/.codex`. With `--profile <name>` the profile file `$CODEX_HOME/<name>.config.toml` overlays the base keys: an `acporter` entry there replaces the one in the base file.

`codex mcp get acporter --json` with the same profile selection verifies the effective command, arguments, and enabled status. It does not start the server. Codex 0.172.0 `app-server` could not load the bridge tools through `mcpServerStatus/list` in a fresh disposable home. Verify uses native cfg readback and an independent bridge `tools/list` check instead, with or without a profile.

## omp

omp has no `mcp` command. The instruction is the `mcpServers.acporter` member for `$HOME/.omp/profiles/<name>/agent/mcp.json`, or `$PI_CODING_AGENT_DIR/mcp.json` and `$HOME/.omp/agent/mcp.json` for the default profile. Verify selects the profile from `--profile`, then `OMP_PROFILE`, then `PI_PROFILE` only if `OMP_PROFILE` is unset. It does not support a nonempty `PI_CONFIG_DIR`.

`disabledServers` in that file takes priority. Otherwise verify checks `mcp.json`, `.mcp.json` in the same agent directory, and `$HOME/.codex/config.toml` in that order. The first definition wins. omp cannot list MCP tools headless without a model, so verify reads the effective entry from these files and checks the bridge tool list independently. It does not inspect project files or imports other than Codex.

## dsh

Select an existing profile with `--profile <name>`. The instruction is one `@deepseek-ai/dsh-mcp-client` row for `$DSH_HOME/profiles/<name>/cordis.patch.yml`, with `$HOME/.dsh` as the default home. The home-level `cordis.patch.yml` takes precedence over the profile patch. A file that holds only `[]` is replaced by the row.

`dsh --profile <name> --dump-config` checks that the composed profile contains one matching enabled row. It rewrites `<profile dir>/cordis.yml`, as dsh does at boot. Verify checks the bridge tool list independently.

## State

Setup keeps no state and needs no recovery. `acporter install` keeps its own verified backups for the binary and the unit.

## Acceptance record

Recorded 2026-11-28 on Linux in disposable homes. Each row applied the printed registration, then ran `acporter setup <host> --verify`. Destinations below no longer exist.

```text
SETUP_RECORD | pi | 1.7.0 | /tmp/.tmpNlr1ib/.pi/agent/mcp.json | registered | pi mcp list
SETUP_RECORD | codex | codex-cli 0.172.0 | /tmp/.tmpqEjWul/.codex/config.toml | registered | codex mcp get
SETUP_RECORD | omp | omp/19.2.1 | /tmp/.tmpYkbALv/.omp/agent/mcp.json | registered | config readback, bridge tools/list
SETUP_RECORD | dsh | 0.2.2-rc.5 | /tmp/.tmpY6taA5/.dsh/profiles/acp/cordis.patch.yml | registered | dsh --dump-config, bridge tools/list
SETUP_RECORD | agy | 1.5.19 | /tmp/.tmpZeoynx/.gemini/config/mcp_config.json | registered | agy mcp list, bridge tools/list
```
