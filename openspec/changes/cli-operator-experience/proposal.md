# CLI operator experience

## Why

`acporter --help` currently reports a usage error. Operators need a command reference and a path from verified installation to a first session. Scripts still need the same data on stdout.

## What Changes

- Add root and per-command help that works offline.
- Present session results as readable text on terminal stdout. Preserve compact JSON when redirected or explicitly requested.
- Keep progress and permission prompts separate from result data.
- Document installation, registration, verification, and first session in the operator runbook.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `mcp-and-cli-session-access`: Add CLI help and terminal presentation contracts.

## Impact

The CLI and operator docs change. MCP, IPC, provider calls, and registration verification keep their existing contracts.
