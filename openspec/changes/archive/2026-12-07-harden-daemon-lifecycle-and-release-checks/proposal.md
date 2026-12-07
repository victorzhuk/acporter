## Why

A closing worker can outlive its capacity slot. A second daemon can write telemetry before it discovers the active owner. Several release checks can run a different executable from the one operators install.

## What Changes

- Retain worker ownership through cleanup and retry failed stops.
- Serialize handle handoff with disconnect and expiry. Reject duplicate request IDs before dispatch.
- Validate the serialized catalog and OTLP endpoint offline and during startup. Bound subprocess output while reading.
- Bind release acceptance to the verified executable and run workspace tests before publication.

## Impact

The daemon, session supervisor, offline configuration check, host probes, and release harness change. The IPC revision and persisted record formats remain compatible.
