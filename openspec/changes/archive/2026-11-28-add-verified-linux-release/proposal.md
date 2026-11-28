# Verified Linux releases

## Why

The draft installs code from a mutable branch and changes host settings before proving the service works. Its size and latency promises lack measurement conditions.

## What Changes

- Publish and verify a tagged static Linux x86-64 artifact.
- Install the user service with a bounded health check and rollback.
- Measure binary size, cold readiness, and warm IPC separately.

## Capabilities

### New Capabilities

- `verified-linux-release` — Release provenance, installation recovery, and performance evidence.

### Modified Capabilities

## Impact

Packages the binary and service from the preceding changes. Requires a Linux systemd user manager and effective cgroup limits.
