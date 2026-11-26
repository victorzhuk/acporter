# ACP source profiles

## Why

The draft ties agent selection to three names in the daemon. Operators need to register another compatible executable without recompiling.

## What Changes

- Resolve named local ACP v1 stdio sources from trusted TOML profiles.
- Ship agy, omp, and dsh as ordinary profiles and validate their launch and state settings.

## Capabilities

### New Capabilities

- `acp-source-profiles` — Source registration and resolution for session startup.

### Modified Capabilities

## Impact

Introduces the Cargo workspace and its private `session` library. The profile loader supplies validated launch descriptors to `add-supervised-acp-sessions`.
