# Proposal

## Why

Operators need a safe way to validate configuration before a daemon restart. They also need repeatable procedures to configure agents and analyze telemetry.

## What Changes

- Add an offline registry check with human and JSON output.
- Ship configuration and telemetry analysis skills in the source repository, with explicit host installation.
- Extend offline help and JSON results for configuration checks without replacing predecessor contracts.
- Define a safe procedure for the operator's initial agent and fleet configuration.

## Capabilities

### New Capabilities

- `configuration-skills`: Offline registry validation and bundled procedures for configuration and telemetry analysis.

### Modified Capabilities

- `mcp-and-cli-session-access`: Offline help covers the new commands.

## Impact

This change depends on `add-droid-host-and-source`, `add-agent-catalog`, `add-controller-fleets`, and `add-telemetry-journal-and-analyst-access`. The complete future archive order is `cli-operator-experience`, `fail-closed-role-selection`, `board-control-and-swarm-mirror`, `add-droid-host-and-source`, `add-agent-catalog`, `add-controller-fleets`, `add-telemetry-journal-and-analyst-access`, and `add-config-skills`. This change adds no dependency to the Rust workspace.
