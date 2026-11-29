# Proposal

## Why

Minute aggregates cannot explain individual events or compare agents and controllers. Analysts need private, bounded telemetry through read-only interfaces.

## What Changes

- Add labeled history, counters and a bounded event journal.
- Expose snapshots, history and events through CLI and a read-only MCP bridge.
- Register the telemetry bridge independently from the session bridge.

## Capabilities

### New Capabilities

- `analyst-telemetry-access`: Read live and retained telemetry through CLI and a read-only bridge.

### Modified Capabilities

- `native-telemetry`: Retain labeled aggregates and a private, bounded event journal.
- `mcp-and-cli-session-access`: Extend offline help and global JSON output for analyst commands.

## Impact

This change depends on `add-droid-host-and-source`, `add-agent-catalog` and `add-controller-fleets`. The complete archive order is `cli-operator-experience`, `fail-closed-role-selection`, `board-control-and-swarm-mirror`, `add-droid-host-and-source`, `add-agent-catalog`, `add-controller-fleets`, this change, and `add-config-skills`.
