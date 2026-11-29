## Why

Operators can inspect sessions in the board, but must switch interfaces to message, interrupt, or close a worker. The agy swarm pane does not show brokered workers.

## What Changes

- Add worker-ID controls and controller grouping to the operator board.
- Mirror brokered workers and lifecycle events into the native agy swarm pane.
- Enable native Codex multi-agent mode and register the Codex ACP adapter on the operator host.
- Preserve the four MCP tools and the handle-free status and observation contracts.

## Capabilities

### New Capabilities

- `swarm-board-mirror`: Serve the agy remote-board protocol and attach the mirror to a conversation.

### Modified Capabilities

- `live-board`: Add scoped session controls and foldable controller groups.

## Impact

The change adds daemon protocol operations, a hello capability, snapshot attribution, board actions, and two CLI commands. It adds no dependency to the Rust workspace. Host setup changes local Codex, acporter, and agy configuration.
