# Proposal

## Why

Each controller currently sees every configured source. An operator needs to restrict each registration to a chosen set of agents and sources.

## What Changes

- Define named fleets with agent and source allow-lists.
- Filter catalog results and spawn requests by the selected fleet.
- Bind a fleet to a bridge registration or select one on the command line.
- Preserve the unrestricted default when no fleet is selected.

## Capabilities

### New Capabilities

- `controller-fleets`: Fleet definitions, scoped catalogs, spawn resolution, and registration binding.

### Modified Capabilities

- `mcp-and-cli-session-access`: Narrow advertised agents and sources to the bridge fleet.
- `host-registration`: Preserve verified host registration while adding fleet-bound launches.
- `acp-source-profiles`: Accept valid fleet definitions only in the trusted user registry.

## Impact

This change depends on `add-agent-catalog` and `add-droid-host-and-source`. Archive in this order: `cli-operator-experience`, `fail-closed-role-selection`, `board-control-and-swarm-mirror`, `add-droid-host-and-source`, `add-agent-catalog`, this change, `add-telemetry-journal-and-analyst-access`, and `add-config-skills`. The board is first only after the two implemented predecessors. This change adds no dependency to the Rust workspace.
