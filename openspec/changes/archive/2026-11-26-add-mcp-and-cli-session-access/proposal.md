# MCP and CLI session access

## Why

An ACP permission request can arrive before a prompt finishes. The draft blocks the bridge while waiting for a single response.

## What Changes

- Expose the same four operations through the CLI and MCP stdio.
- Correlate progress, decisions, cancellation, and terminal outcomes over local IPC.
- Support handshake-based MCP 2025-11-25 and per-request MCP 2026-07-28.

## Capabilities

### New Capabilities

- `mcp-and-cli-session-access` — Caller access to live turns through both public interfaces.

### Modified Capabilities

## Impact

Depends on `add-supervised-acp-sessions`. Defines the tool names and bridge entry point used by host registration.
