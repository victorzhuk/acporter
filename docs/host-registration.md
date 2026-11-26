# Host registration

Run `acporter setup <host> --dry-run` to preview the destination and entry without changing files or starting a host. Omit `--dry-run` to register the absolute path of the running `acporter` binary with one argument, `stdio-bridge`. Setup verifies that the bridge lists `acp_spawn`, `acp_send`, `acp_close`, and `acp_status`. Setup does not need a running daemon. It does not change ACP source launch settings.

## Pi

Setup updates `mcpServers.acporter` in `$PI_CODING_AGENT_DIR/mcp.json`, or `$HOME/.pi/agent/mcp.json` when the override is unset. It preserves key order, uses the existing indentation when present, and writes a trailing newline. It refuses setup when `settings.json` disables the built-in MCP extension or the existing entry is disabled or hidden.

`pi mcp list --json` starts every enabled Pi server. Only the `acporter` entry determines success: it must connect, list the four tools, and come from the expected user file without an override. Setup checks no project files before writing. A project override reported by Pi blocks verification.

## Codex

The destination is `$CODEX_HOME/config.toml`, or `$CODEX_HOME/<name>.config.toml` with `--profile <name>`. The default Codex home is `$HOME/.codex`. Profile keys overlay base keys. Setup appends `[mcp_servers.acporter]` to the selected file without rewriting other entries.

`codex mcp get acporter --json` with the same profile selection verifies the effective command, arguments, and enabled status. It does not start the server. Codex 0.172.0 `app-server` could not load the bridge tools through `mcpServerStatus/list` in a fresh disposable home. Setup uses native cfg readback and an independent bridge `tools/list` check instead, with or without a profile.

## omp

Setup selects the profile from `--profile`, then `OMP_PROFILE`, then `PI_PROFILE` only if `OMP_PROFILE` is unset. A blank value or `default` selects the default profile. Named profiles use `$HOME/.omp/profiles/<name>/agent/mcp.json`. The default uses `$PI_CODING_AGENT_DIR/mcp.json`, falling back to `$HOME/.omp/agent/mcp.json`. Setup does not support a nonempty `PI_CONFIG_DIR`.

`disabledServers` in the destination takes priority. Otherwise setup checks `mcp.json`, `.mcp.json` in the same agent directory, and `$HOME/.codex/config.toml` in that order. The first definition wins. A matching Codex import does not require an omp file. A new `mcpServers.acporter` entry uses two-space indentation and no trailing newline.

omp cannot list MCP tools headless without a model. Setup checks the effective entry in the supported files and verifies the bridge tool list independently. It does not inspect project files or imports other than Codex. Those layers can affect discovery in a live omp session and are not covered by this readback.

## dsh

Select an existing profile with `--profile <name>`. Setup inserts an `@deepseek-ai/dsh-mcp-client` row in `$DSH_HOME/profiles/<name>/cordis.patch.yml`. An unset or blank `DSH_HOME` falls back to `$HOME/.dsh`. The home-level `cordis.patch.yml` takes precedence over the profile patch. Setup refuses nonempty flow-style patch lists.

`dsh --profile <name> --dump-config` checks that the composed profile contains one matching enabled row. It rewrites `<profile dir>/cordis.yml`, as dsh does at boot. dsh cannot list MCP tools headless without a model. Setup verifies the bridge tool list independently.

## Recovery

New host files use mode `0600`. Replaced files keep their existing mode. Setup verifies a private backup of the previous state under `$XDG_STATE_HOME/acporter/setup/backups/`, or `$HOME/.local/state/acporter/setup/backups/`. It removes the backup after successful verification or restoration. If a concurrent edit blocks rollback or setup is killed, the backup remains. The setup lock only serializes `acporter setup` runs. Other host writers do not share it.

## Acceptance record

Recorded 2026-11-26 on Linux in disposable homes. Destinations below no longer exist.

```text
SETUP_RECORD | pi | 1.6.1 | /tmp/.tmpGg4TyY/.pi/agent/mcp.json | added | pi mcp list
SETUP_RECORD | codex | codex-cli 0.172.0 | /tmp/.tmpS68IR1/.codex/config.toml | added | codex mcp get
SETUP_RECORD | omp | omp/19.2.1 | /tmp/.tmplbLhzC/.omp/agent/mcp.json | added | config readback, bridge tools/list
SETUP_RECORD | dsh | 0.2.2-rc.5 | /tmp/.tmpCI1r9M/.dsh/profiles/acp/cordis.patch.yml | added | dsh --dump-config, bridge tools/list
```
