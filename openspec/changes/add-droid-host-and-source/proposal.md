# Proposal

## Why

Droid cannot be selected as a packaged source or registered as a parent host. Operators need both paths without a custom source definition.

## What Changes

- Ship a droid ACP source profile and identify droid controller processes.
- Add droid setup preview and readback without writing host settings.
- Preserve nested-worker protections when a droid child imports the parent registration.
- Document source prerequisites and host registration.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `host-registration`: Add droid registration, verification, and nested-worker protection.
- `acp-source-profiles`: Ship and initialize the droid ACP source.

## Impact

This change adds no dependency to the Rust workspace. It depends on `board-control-and-swarm-mirror`. Archive changes in this order:

1. `cli-operator-experience`
2. `fail-closed-role-selection`
3. `board-control-and-swarm-mirror`
4. `add-droid-host-and-source`
5. `add-agent-catalog`
6. `add-controller-fleets`
7. `add-telemetry-journal-and-analyst-access`
8. `add-config-skills`
