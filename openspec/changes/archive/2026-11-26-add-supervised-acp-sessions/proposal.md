# Supervised ACP sessions

## Why

A persistent worker can preserve conversation state across turns. The draft leaves ownership, concurrent sends, and worker failure unspecified.

## What Changes

- Launch on demand in the caller’s workspace and reuse the worker by handle.
- Supervise each worker in its own limited systemd unit and clean up its descendants.
- Provide a private socket and bounded admission, status, and shutdown.

## Capabilities

### New Capabilities

- `supervised-acp-sessions` — Workspace-bound sessions, worker lifecycle, and resource isolation.

### Modified Capabilities

## Impact

Depends on `add-acp-source-profiles`. Supplies session operations to `add-mcp-and-cli-session-access`.
