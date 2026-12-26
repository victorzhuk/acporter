# Design

## Context

The daemon exposes attached peers through a separate operation. A peer reply can take minutes. The current board allows one control request at a time, which is correct for worker actions but would let a peer reply block an urgent kill.

## Goals / Non-Goals

**Goals:** Show peers without confusing them with workers and preserve the board's stale-target protection.

**Non-Goals:** Merge both session kinds into one table, show peer transcripts, store replies, address subagents or add peer telemetry.

## Decisions

### 1. Use a separate view

Peers lack the worker table's ID, model, turn, permission and resource data. Empty cells would suggest missing measurements instead of a different session kind. A separate view also makes unavailable controls clear.

Alternative: another controller group in Workers. That changes counts, filters and worker-control rules.

### 2. Poll only while visible

The `peers` operation joins OMP on demand. A five-second visible poll keeps the list useful and keeps the 60-second idle leave active after the view closes. Add no peer data to the board snapshot, which has different privacy and access rules.

### 3. Keep a second pending slot

The link keeps worker control and peer message state separately. Each slot has its own binding, request ID and result. Existing worker single-flight behavior does not change.

Leaving the view keeps the pending message active. Its result remains available when the view opens again during the same connection. A disconnect discards the local result and shows that delivery can be uncertain if the request was already written.

### 4. Reuse the message editor and detail layout

The binding contains the peer reference, connection generation and daemon instance. Recheck it before submission. Keep the last reply only in memory, limited by the daemon's 128 KiB reply cap. Discard it when the daemon connection changes or the board exits.

## Risks / Trade-offs

- [Two peers have the same title] -> Add a short reference suffix to duplicate labels.
- [A visible view keeps acporter in the OMP room] -> Show this in the board guide. Leaving the view permits the normal idle leave.
- [The operator reads an OMP status as an ACP state] -> Use the `Attached peers` title and OMP status text without worker measurements.

## Migration Plan

The key stays hidden with an older daemon or a disabled backend. There is no stored state. Roll back by installing the previous binary.
