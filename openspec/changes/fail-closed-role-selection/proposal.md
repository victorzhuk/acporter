# Fail-closed role selection

## Why

A caller that requests a role needs the worker to use it before the first prompt. Default selection is acceptable only when the caller did not request a role.

## What changes

- Add optional role selection to CLI and MCP spawn.
- Advertise role support in the daemon handshake. Refuse role requests against older daemons before sending a spawn request.
- Require the source to confirm the selected configuration value before sending the first prompt.

## Capabilities

### Modified capabilities

- `mcp-and-cli-session-access`: Add explicit, confirmed role selection to spawn.

## Impact

Existing callers and sources continue to work without a role. The IPC revision and ordinary spawn request stay unchanged. A source must advertise and confirm a supported selection to serve a role request.
