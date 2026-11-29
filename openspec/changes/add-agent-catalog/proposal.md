# Proposal

## Why

Controllers currently select source-specific models or roles. A named agent lets operators describe a role once across multiple sources.

## What Changes

- Add a trusted catalog of described agents with ordered source bindings and confirmed selection bundles.
- Let MCP and CLI callers spawn agents and inspect catalog entries without removing raw-source spawning.
- Include agent identity in status and workload measurements.
- Reject invalid catalog definitions and unsupported agent requests before starting a worker.
- Enforce workspace read-only isolation for qualified read-only agents without changing raw-source operation.

## Capabilities

### New Capabilities

- `agent-catalog`: Named roles, ordered bindings, confirmed selections, catalog listing, and agent identity.

### Modified Capabilities

- `acp-source-profiles`: Trust and bound agent definitions in the registry.
- `mcp-and-cli-session-access`: Accept agent spawns and advertise the catalog.
- `native-telemetry`: Include agent identity in worker measurements.

## Impact

This change depends on `board-control-and-swarm-mirror` for model publication and the operator surface. It adds no dependency to the Rust workspace. The archive order is `cli-operator-experience`, `fail-closed-role-selection`, `board-control-and-swarm-mirror`, `add-droid-host-and-source`, `add-agent-catalog`, `add-controller-fleets`, `add-telemetry-journal-and-analyst-access`, and `add-config-skills`.
