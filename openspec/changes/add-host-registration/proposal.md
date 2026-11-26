# Parent host registration

## Why

The draft treats Pi and omp as one configuration target and guesses a dsh profile path. A successful write alone cannot establish that a host can discover the bridge.

## What Changes

- Add explicit registration and preview for Pi, Codex, omp, and dsh.
- Verify effective discovery, preserve unrelated settings, and recover safely from failures.
- Prevent accidental recursive launches when a registered host also runs as a child.

## Capabilities

### New Capabilities

- `host-registration` — Repeatable installation of bridge registrations in parent hosts.

### Modified Capabilities

## Impact

Depends on `add-mcp-and-cli-session-access`. Touches operator-selected host configuration during setup.
