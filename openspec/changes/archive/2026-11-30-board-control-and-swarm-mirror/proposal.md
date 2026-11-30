## Why

Operators can inspect sessions in the board, but must switch interfaces to message, interrupt, or close a worker. The agy swarm pane does not show brokered workers.

## What Changes

- Add worker-ID controls and controller grouping to the operator board.
- Mirror brokered workers and lifecycle events into the native agy swarm pane.
- Report an explicitly confirmed, locally approved model display label in status and the agy swarm mirror.
- Enable native Codex multi-agent mode and register the Codex ACP adapter on the operator host.
- Preserve the four MCP tools and the handle-free status and observation contracts.

## Capabilities

### New Capabilities

- `swarm-board-mirror`: Serve the agy remote-board protocol and attach the mirror to a conversation.

### Modified Capabilities

- `live-board`: Add scoped session controls and foldable controller groups.
- `mcp-and-cli-session-access`: Report the confirmed model in CLI and MCP status.
- `native-telemetry`: Include the confirmed model in snapshot worker rows.
- `host-registration`: Preserve host setup and deny nested worker-addressed controls.

## Impact

The change adds daemon protocol operations, a hello capability, snapshot attribution, board actions, and two CLI commands. It adds no dependency to the Rust workspace. Host setup changes local Codex, acporter, and agy configuration.

This change depends on `cli-operator-experience` and `fail-closed-role-selection`. Archive it first after those two predecessors, not before them. The complete future archive order is CLI, role selection, board, droid, catalog, fleets, telemetry, and config skills. The predecessors' unchecked pre-archive evidence gates remain required.
