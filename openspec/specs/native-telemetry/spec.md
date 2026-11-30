# native-telemetry Specification

## Purpose

Operators can observe broker workload during a run and compare workspace and source trends after restart.

## Requirements

### Requirement: Always-on workload measurements

The daemon SHALL collect live measurements from startup: worker state, turn and permission age, last ACP activity, outcomes, session slots, capacity rejections, backpressure, CPU, memory and effective limits. A snapshot worker's `model` SHALL be a bounded safe display label both confirmed by the source and approved by a local model list, or null. Structured null attribution SHALL remain distinct from the board's `unknown` display bucket.

#### Scenario: Unattended work

- **WHEN** a worker waits for permission while the board is closed
- **THEN** the next snapshot distinguishes permission wait from active work and reports sample age and elapsed wait

#### Scenario: Missing resource sample

- **WHEN** a worker accounting read fails
- **THEN** the measurement is unavailable and carries freshness information instead of a fabricated zero

#### Scenario: Worker model in snapshot

- **WHEN** the daemon reports a worker in a snapshot
- **THEN** its row contains the confirmed, locally approved model display name in `model`, or `null` when unavailable

#### Scenario: Model publication policy

- **WHEN** a known multiword model label and an unapproved path are confirmed by their sources
- **THEN** the snapshot publishes the approved label and reports null for the path
- **AND** it never publishes arbitrary tool names, model values, paths, or handles as model labels

### Requirement: Broker traffic and turn timing

The daemon SHALL count workload bytes and frames per link and direction, completed turns per minute, and separate distributions for cold readiness, warm send to first answer chunk, total turn duration and permission wait.

#### Scenario: Observer-independent counts

- **WHEN** the same framed workload runs with and without board polling and export
- **THEN** the four directional counts match the fixture bytes and frames in both runs, including framing delimiters

#### Scenario: Partial timing

- **WHEN** a warm turn finishes without an answer chunk
- **THEN** the turn duration has one sample and the first-answer distribution gains none

#### Scenario: Mixed caller connection

- **WHEN** a connected client interleaves observation queries with a worker turn
- **THEN** only the turn's request, updates and response contribute caller traffic, exactly once

#### Scenario: Historical percentiles

- **WHEN** a query combines minutes with different sample counts
- **THEN** the response uses merged histogram buckets and includes the contributing sample count

### Requirement: Private bounded history

The daemon SHALL persist minute aggregates by canonical workspace and source plus findings with numeric evidence in private XDG state files. The default limits SHALL be 14 days and 64 MiB total, evicting oldest data first.

#### Scenario: Restart and pruning

- **WHEN** the daemon restarts with completed intervals and findings on disk and either retention bound is reached
- **THEN** eligible recent data survives, expired or excess records are pruned oldest first, and missing intervals remain identifiable

#### Scenario: Writer failure

- **WHEN** storage fills or the final record is truncated by a crash
- **THEN** completed records remain readable, the gap is visible and a sibling session can complete a turn

#### Scenario: Scoped history cursor

- **WHEN** a reader reuses a history cursor under a different workspace or filter, after daemon restart, or after its next page expires
- **THEN** the daemon rejects the cursor without returning rows and the reader can start a fresh query

#### Scenario: Payload privacy

- **WHEN** a turn carries recognizable secrets in prompts, output, tool arguments, file paths, stderr or handles
- **THEN** none appear in telemetry snapshots, history, detector input or OTLP payloads

### Requirement: Optional OTLP delivery

The daemon SHALL default telemetry.export to noop and support otlp for asynchronous, bounded aggregate metric delivery to a configured loopback Collector.

#### Scenario: Noop

- **WHEN** work runs with default settings or explicit noop
- **THEN** local telemetry and history advance and the exporter opens no network connection

#### Scenario: Collector delivery

- **WHEN** a real OTLP/HTTP Collector accepts metrics
- **THEN** the Collector receives counters, gauges and duration histograms with bounded attributes and no workspace or worker identity, and export health records success

#### Scenario: Collector failure

- **WHEN** the Collector stalls, rejects a batch or reports partial acceptance
- **THEN** bounded queues and retries preserve turn service and expose failed or rejected delivery without replaying a partially accepted batch
