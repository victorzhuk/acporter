# Live operator board

## Why

A single status listing cannot show whether throughput changed, which worker is waiting, or which failures came from the same source across runs.

## What Changes

Add a keyboard-operated, read-only `acporter board` with current workers, directional traffic, findings and historical trends. Default to the current workspace and support an explicit same-user `--all` view.

## Capabilities

### New Capabilities

- `live-board` covers operator access to live and historical daemon telemetry through the terminal.

### Modified Capabilities

None.

## Impact

Depends on `add-native-telemetry` and `add-anomaly-engines`. The executable gains one subcommand that consumes the scoped telemetry read operations. Include this build in Linux release measurements.
