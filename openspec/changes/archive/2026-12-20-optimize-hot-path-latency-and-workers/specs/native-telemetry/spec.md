# Spec Delta

## ADDED Requirements

### Requirement: Per-worker streaming ACP telemetry

The collector SHALL track activity and ACP traffic per worker without taking its global state mutex per chunk. It SHALL drain counters before rollover, at turn end and close, and for snapshots and exports. IPC SHALL continue through `Collector::traffic`.

#### Scenario: Atomic ACP streaming accounting matches exact counts

- **WHEN** multiple interleaved workers emit rapid ACP chunks concurrently
- **THEN** per-worker `last_activity_ns` and `acp_in_*`/`acp_out_*` bytes and frames accumulate through `AtomicU64` counters without taking the global collector mutex per chunk
- **AND** flushing before `close_minute()`, on `TurnEnded`, on `Closed` (before removing the worker), and on `snapshot()`/`export_batch()` produces exact wire-matching counts
- **AND** `Link::Ipc` frames without a `WorkerId` continue counting through `Collector::traffic`

#### Scenario: Rollover races the last transfer

- **WHEN** sampling, snapshot reads and worker close overlap a final transfer
- **THEN** the complete frame and its bytes land together in exactly one minute under the original worker labels
- **AND** a partial write adds bytes without a complete frame
- **AND** activity never moves backward and retirement leaves no stranded deltas
- **AND** changing snapshot frequency leaves heartbeat, filtered totals and overflow coverage unchanged
