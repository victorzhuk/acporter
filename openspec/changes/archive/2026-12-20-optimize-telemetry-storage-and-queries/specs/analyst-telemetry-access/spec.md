# Spec Delta

## ADDED Requirements

### Requirement: Bounded-cost journal appends and idle sleep

The writer SHALL track retained segments and bytes in memory without scanning the directory per append. Producer loss SHALL wake it immediately. A healthy idle writer SHALL sleep until retention expiry or the idle ceiling.

#### Scenario: Fast-path append without directory scans

- **WHEN** the writer appends observations within the active hour and below the journal byte cap
- **THEN** the writer updates retained byte accounting in memory without listing or repeatedly inspecting the journal directory per line
- **AND** rotation, retention expiry, cap pressure, and recovery still validate the directory and segments and reject unsafe paths

#### Scenario: Quiet idle writer with immediate drop wakeup

- **WHEN** no producer drops and no pending gaps exist
- **THEN** the idle journal writer sleeps until the next retention boundary or `Caps::idle_ceiling` without polling the filesystem every second
- **AND** a queue-full producer drop wakes the writer immediately to flush its gap envelope at the next available queue slot, before later observations
- **AND** fake-clock tests with a short `idle_ceiling` expire idle segments promptly without waiting for the production ceiling

#### Scenario: Loss during sleep or shutdown

- **WHEN** an oversized observation or a full queue causes loss without later traffic
- **THEN** a healthy writer attempts gap delivery within one second and drains accepted work in order on shutdown
- **AND** unavailable storage retains pending loss for recovery without a busy loop
- **AND** partial writes count actual bytes and rotate before the next append

### Requirement: Bounded replay descriptor reuse

Replay SHALL decode lines with a streaming visitor and skip time ranges only with verified bounds. Emission SHALL independently open each selected segment once and bound concurrent descriptors. It SHALL fail closed on tampering or pruning.

#### Scenario: Descriptor reuse within a replay page

- **WHEN** a replay emits up to 2,000 matching rows across retained hourly segments
- **THEN** replay validates and opens each distinct segment once during emission instead of once per row
- **AND** scan descriptors are not reused for emission so a segment removed, replaced, or turned unsafe between scan and emission still returns `expired_cursor` or `unavailable`
- **AND** replay skips closed segments below `from` only when their verified `max_at_ms < from`, never solely from filename timestamps

#### Scenario: Changed segment and frozen replay

- **WHEN** the segment changes identity, permissions or selected contents between scanning and completing emission
- **THEN** replay fails closed without returning a partial page
- **AND** legitimate appends beyond the frozen prefix remain invisible and do not invalidate the page

#### Scenario: Filtered gaps and rollback

- **WHEN** a closed segment has unknown or stale time bounds, or a clock rollback changes event order
- **THEN** replay scans uncertain ranges and preserves descending order, cursor ties and the original retention floor
- **AND** gaps contribute to coverage before row filtering, including unknown loss
- **AND** replay applies the same controller validation and private field projection as the existing analyst interface
