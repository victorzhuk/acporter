# Terminal board

## Context

The existing CLI and MCP share a workspace-scoped status operation. The local board also needs history, detector health and a same-user overview.

## Goals / Non-Goals

Provide a keyboard-only operator view in the existing binary. Keep session mutation and approval in their established caller flows.

## Decisions

Consume the native telemetry snapshot and paged history operations over the private Unix socket. Use the current workspace unless the operator selects daemon scope. Bind each outstanding response to its connection and filter selection. Discard late pages after a filter change. On cursor expiry, replace the page from a fresh query and mark unavailable intervals. Bound the refresh rate. Leave MCP status workspace-scoped. The snapshot names each worker's workspace key and label, the configured sources and, at daemon scope, the known workspaces, so the all-workspace view labels its rows without a second operation. An all-workspace board can select a history partition by workspace key without learning its canonical path. Bind cursor pages to the same effective workspace and source.

Use one full-screen Ratatui view. Put connection state, sample age, counts and four labeled directional series for IPC and ACP in the header. Show the two directions together for each link. The central table uses a steady row order and a cursor that follows the display ID across refreshes. Prioritize workers waiting for permission on first open. Show recent findings below the table. Enter opens the selected row or finding, Tab moves focus, h opens workspace/source history, Escape returns and q quits. Show detector, history and export degradation in text when relevant. In --all, show an unambiguous workspace label for rows and findings.

Use color sparingly for state, with text equivalents. On narrow terminals move CPU, memory and traffic detail into the detail view before hiding state or wait age. At unusable dimensions show a resize hint. Escape terminal control characters in all labels. Distinguish zero traffic, missing samples and disconnection. On reconnect, refresh scope and clear stale worker selections before displaying live data. Keep polling independent of input and exit cleanly even when the daemon is offline. [Ratatui backends](https://ratatui.rs/concepts/backends/)

Build the stripped x86-64 musl executable with `release-musl`. This profile inherits `release` and adds size optimization, thin LTO, and symbol stripping. It leaves the ordinary release profile and panic behavior unchanged.

## Risks / Trade-offs

A renderer test can check layout but cannot establish terminal cleanup. Use a real pseudo-terminal for resize, interrupt and error recovery. Measure the stripped release with the terminal backend linked into the same executable.
