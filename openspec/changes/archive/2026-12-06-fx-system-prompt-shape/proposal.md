# Proposal

## Why

A body-bearing `session/new` must satisfy two incompatible workers. ACP v1 defines `systemPrompt` as an object with a required `mode`. fx, the pinned worker, rejects that object with `invalid_params` and reads only the bare content array. One shape for every worker fails one family: the object fails fx, and the array breaks every worker that follows the ACP schema.

## What Changes

- Send `systemPrompt` as the ACP object `{mode: "append", content: [{type: "text", text}]}` by default.
- Read `agentCapabilities._meta.fx` from the worker's own `initialize` result. An object value marks the worker as fx, which receives the bare content array.
- Make the peer fixture reject the shape its worker kind does not read.
- Cover both shapes at the ACP boundary and through the supervisor.

## Capabilities

### Modified Capabilities

- `agent-catalog`: the body reaches `session/new` in the shape the selected worker reads.
- `supervised-acp-sessions`: the fx marker read from the version 1 `initialize` result.

## Impact

- `crates/session/src/acp.rs`, `crates/session/src/bin/acp_peer.rs`, `crates/session/tests/acp.rs`, `crates/session/tests/supervisor.rs`, `docs/agents.md`.
- [ACP v1 session setup](https://agentclientprotocol.com/protocol/v1/session-setup#system-prompt) defines the object. fx at commit `6196071b3c1b8bca22614164a5597e4a11c1b2e7` (0.0.18) and at `main` reads the array (`src/acp/client_instructions.zig`) and writes the marker (`src/acp/types.zig`); checked on 2026-12-06.
