# Proposal

## Why

acporter can only talk to workers that it starts. OMP sessions that are already open in other terminals exchange messages through OMP's own daemon, and acporter cannot reach them. Joining that mesh gives hosts and operators a delivery receipt and a reply path without terminal keystroke injection.

## What Changes

- Add an opt-in `omp-mesh` backend that joins the OMP daemon's `agents` room.
- List live OMP peers and send one message to a peer's main agent.
- Wait for the delivery receipt and, optionally, for a correlated reply.
- Report `replied`, `no_reply`, `rejected` or `unconfirmed`. Never resend a message automatically.
- Add CLI commands `peers` and `peer-send`, MCP tools `mesh_peers` and `mesh_send`, and matching client library calls.
- Limit CLI and MCP access to the current workspace. The CLI operator can use `--all`.
- Refuse mesh access from acporter's own workers and hide the tools from named fleets.

Attached peers keep their own lifecycle. acporter does not spawn, close, interrupt, approve or meter them.

Terminal multiplexer control is outside this change. Tern ships the OMP binary, but the mesh belongs to OMP and also works outside Tern.

## Capabilities

### New Capabilities

- `mesh-peer-access`: opt-in discovery and messaging of live sessions that acporter does not own.

### Modified Capabilities

None. `acp_spawn`, `acp_send`, `acp_close` and `acp_status` keep their contracts. The new capability owns the additional client calls, commands and tools.

## Impact

- Depends on `extract-session-backend-seam` and `raise-release-size-budget`.
- `crates/acporter/src/daemon/`: mesh link and backend ownership.
- `crates/acporter-client`: two IPC operations and one hello capability.
- `crates/acporter/src/{cli,help,mcp}.rs`: commands and tools.
- `crates/session/src/registry.rs`: `[backends.omp-mesh]` configuration.
- `docs/` and `README.md`: setup, outcomes, privacy and rollback.
- No new crate. The backend uses blocking Unix sockets, threads and existing JSON support.
- OMP's daemon protocol is internal. This change supports daemon protocol 1 with agent mesh protocol 3, checked against OMP 19.8.14.
