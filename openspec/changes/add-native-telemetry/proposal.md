# Native daemon telemetry

## Why

Workspace status exposes a point-in-time worker list. Operators need to see where a turn spent time and compare failures and traffic across runs, including when nobody watched the daemon.

## What Changes

Collect content-free lifecycle, timing, traffic and resource observations. Expose scoped live snapshots, persist minute aggregates and numeric findings, and support noop or OTLP metric export.

## Capabilities

### New Capabilities

- `native-telemetry` covers required local collection, bounded workspace history, and optional Collector delivery.

### Modified Capabilities

None.

## Impact

Depends on `add-mcp-and-cli-session-access` and its supervisor prerequisite. The session library produces lifecycle facts. The executable measures broker I/O and owns telemetry storage, queries and export.
