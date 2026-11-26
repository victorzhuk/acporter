# Anomaly engines

## Why

A quiet worker might be waiting for approval, running a long command, or repeating failed calls. Operators need findings that identify the observed sequence and its evidence.

## What Changes

Ship runtime and retry-loop detectors. Operators can add a trusted local executable through TOML. Isolate each detector and preserve findings for inspection.

## Capabilities

### New Capabilities

- `anomaly-engines` covers built-in detection, executable detector protocol and finding lifecycle.

### Modified Capabilities

None.

## Impact

Depends on `add-native-telemetry`. The daemon owns detector processes and records findings. Existing turn, permission and cancellation contracts govern all session mutations.
