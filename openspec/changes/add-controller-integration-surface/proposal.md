# Proposal

## Why

`wflower` needs three things from `acporter` before its executor can ship. The IPC client, the wire frames, and the endpoint discovery are private modules of the binary-only crate `crates/acporter`, so another program can reach the daemon only through the CLI. A spawn reply carries its handle only after the first turn ends, so a controller cannot persist, cancel, or interrupt a session while its first prompt runs. The agent catalog reaches MCP hosts only as text inside the `acp_spawn` description.

## What Changes

- Extract the IPC client, the wire frames, and the endpoint discovery into the `acporter-client` library crate.
- Advertise an `earlyHandle` capability and write one `session` frame per spawn before the first turn runs.
- Answer a claim with `busy` while the spawn that announced the handle still runs.
- Add the read-only `acp_agents` tool to the catalog-backed tool list of the session bridge.
- Pin the early handle contracts with daemon scenarios through the public crate.

## Capabilities

### New Capabilities

- `session-client-library`: The typed IPC client crate and the `earlyHandle` capability.

### Modified Capabilities

- `mcp-and-cli-session-access`: The `session` frame on spawn, the `busy` claim answer during the first turn, and the `acp_agents` tool.

## Impact

- Builds on the agent catalog and controller fleets already in the main specs.
- New code lives in `crates/acporter-client/`. The change also touches `crates/acporter` (`Cargo.toml`, `main.rs`, `daemon.rs`, `mcp.rs`, `cli.rs`, `tests/daemon.rs`, `tests/bridge.rs`, `tests/support/mod.rs`), `crates/session` (`acp.rs`, `supervisor.rs`), `Cargo.toml`, `Cargo.lock`, `Makefile`, `README.md`, and `docs/agents.md`.
- The IPC revision stays `1`. The client requires an exact revision match, and every addition is gated by a hello capability.
- CLI output, the fallback tool list, and the telemetry bridge do not change.
- The crate stays unpublished. `wflower` consumes it as a git dependency pinned to a revision.
- CI does not run the daemon scenarios. The host run behind the disposable manager is their only execution.
