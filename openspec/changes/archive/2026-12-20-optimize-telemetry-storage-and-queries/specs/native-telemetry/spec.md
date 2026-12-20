# Spec Delta

## ADDED Requirements

### Requirement: Window-bounded compact history storage

History SHALL read only overlapping hourly segments using cached starts, gaps and recent findings. `page_next` SHALL check retention on disk. Version 1 records SHALL omit zero defaults and retain `overflow` and populated histogram bounds. Pruning SHALL cover recovery, expiry, hour rollover, watermarks and cap pressure.

#### Scenario: Window-bounded history reads

- **WHEN** a caller queries a 60-minute window over 14 days of retained segments across daemon and multiple workspaces
- **THEN** history reads only hourly segments intersecting the requested minute window via streaming hand-written visitors
- **AND** coverage gaps spanning earlier hours (`offline`, `storage`, `truncated`) and `uncovered`/`zero` classification match a full scan
- **AND** unfiltered daemon pages skip workspace file reads only with complete findings coverage
- **AND** on a cache miss these pages skip workspace lines without the `f ` prefix
- **AND** `page_next` continues checking segment retention on disk and preserves `boundary_rev` and legacy partition order

#### Scenario: Partial cache and filtered reads

- **WHEN** eviction splits a minute, a partition lacks verified coverage or a continuation crosses the cache floor
- **THEN** the reader scans the missing range on disk without duplicating cached findings
- **AND** source, agent or controller filters still read matching workspace counters
- **AND** dense pages retain the frozen revision, skip position, labels and partition-major order of a full scan
- **AND** recovery, failed writes and pruning cannot expose uncommitted, removed or unsafe data

#### Scenario: Compact minute persistence and rollback compatibility

- **WHEN** the daemon persists an idle daemon heartbeat or a sparse active minute record
- **THEN** the writer omits empty histograms, counters, traffic and maps while retaining `v: 1` and `overflow`
- **AND** populated histograms (`count > 0`) retain their `bounds` and `buckets` arrays
- **AND** both current and predecessor version 1 parsers decode the record to the same aggregate values and wire reply

#### Scenario: Rotation-driven history pruning

- **WHEN** the writer appends below the watermark with no expiry, rotation or cap pressure
- **THEN** the writer skips full-directory pruning sweeps
- **AND** recovery, hour rollover, and crossing the written-byte watermark enforce oldest-first eviction
- **AND** before an append would exceed 64 MiB, the writer reclaims space even below the watermark
- **AND** failed eviction cannot free accounted bytes, and insufficient space records loss without blocking turns
- **AND** 14-day retention still runs on expiry without a later successful write

#### Scenario: Bounded query latency and memory

- **WHEN** a caller runs a 60-minute daemon-scope query against a full 14-day retained archive
- **THEN** out-of-window hourly segments are neither deserialized nor held in memory
- **AND** page-budget accounting serializes each candidate row and finding once while preserving encoded frame limits and dense-page continuation
