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

The daemon SHALL persist minute aggregates by canonical workspace, source, agent and controller plus findings with numeric evidence in private XDG state files. The default limits SHALL be 14 days and 64 MiB total, evicting oldest data first. The daemon SHALL also retain a private bounded event journal.

#### Scenario: Restart and pruning

- **WHEN** the daemon restarts with completed intervals and findings on disk and either retention bound is reached
- **THEN** eligible recent data survives, expired or excess records are pruned oldest first, and missing intervals remain identifiable

#### Scenario: Writer failure

- **WHEN** storage fills or the final record is truncated by a crash
- **THEN** completed records remain readable, the gap is visible and a sibling session can complete a turn

#### Scenario: Scoped history cursor

- **WHEN** a reader reuses a history cursor under a different workspace or filter, after daemon restart, or after its next page expires
- **THEN** the daemon rejects the cursor without returning rows and the reader can start a fresh query

#### Scenario: History continuation

- **WHEN** a caller continues a history query with the original normalized scope and filters, without time or limit
- **THEN** the next page uses the original Unix minute range and frozen high-water mark
- **AND** the shared cursor table and byte budget apply without changing the board history presentation
- **AND** a mixed paging request or unknown field is rejected before scanning

#### Scenario: Payload privacy

- **WHEN** a turn carries recognizable secrets in prompts, output, tool arguments, file paths, stderr or handles
- **THEN** none appear in telemetry snapshots, history, detector input or OTLP payloads

#### Scenario: Label filters

- **WHEN** a reader queries history with agent or controller filters
- **THEN** the result includes only matching records and the cursor is bound to those filters

#### Scenario: Label overflow

- **WHEN** a workspace-minute receives more than 63 distinct source, agent and controller tuples
- **THEN** subsequent new tuples use one explicitly marked overflow bucket with all tuple labels null
- **AND** `coverage.labels` increments once per redirected sample and exact-label queries exclude overflow
- **AND** ordinary legacy null attribution remains distinct, totals count each sample once, and no unbounded overflow identity set is retained

#### Scenario: Decision and tool counters

- **WHEN** a minute contains tool calls, permission decisions, prompts, answers, worker starts and worker closes
- **THEN** its record contains counts by tool kind and status and decision outcome, byte counts and worker lifecycle counts

#### Scenario: Journal retention

- **WHEN** the journal approaches either its three-day or 64 MiB bound
- **THEN** the daemon rotates before crossing the byte cap and prunes the oldest eligible closed segments first

#### Scenario: Bounded tuple allocation

- **WHEN** 63, 64 and 65 distinct tuples arrive, followed by a repeat, including 65 distinct sources
- **THEN** at most 63 labeled buckets and one overflow bucket exist for that workspace-minute
- **AND** overflow is allocated only when needed and attributable worker events retain their identity

#### Scenario: Counter semantics

- **WHEN** admitted turns contain a multibyte prompt, partial or empty answers, failed results, or a whole answer chunk crossing the cap
- **THEN** prompt bytes count UTF-8 bytes once and answer bytes count only admitted assembled bytes
- **AND** byte counts are aggregate-only and never claim token usage

#### Scenario: Permission and tool accounting

- **WHEN** an actual permission wait resolves, expires, or is explicitly cancelled
- **THEN** exactly one decision is recorded using the selected option kind captured before ownership transfer
- **AND** expiry wins races, cancellation otherwise maps to cancel, approved and rejected kinds map to allow and reject, and unknown kinds map to other
- **AND** pre-wait cancellation records no decision
- **AND** each distinct terminal tool with a nonzero per-turn key counts once despite duplicate terminal or progress updates
- **AND** key zero increments loss coverage rather than a distinct tool count

#### Scenario: Lifecycle and old records

- **WHEN** a worker starts and closes or a version 1 record lacks later counters
- **THEN** the worker start and close each count once
- **AND** missing identity is null, missing numeric fields are zero, and historically uncollected counters have unavailable coverage
- **AND** zero defaults do not prove no past activity

#### Scenario: Analyst privacy and attribution

- **WHEN** telemetry projects observations for persistence, analyst output, detectors or OTLP
- **THEN** a typed allowlist excludes prompts, answers, tool and permission arguments, credentials, configuration values, handles and raw errors
- **AND** analyst JSON and text expose opaque workspace keys, approved labels and numeric measures without path suffixes
- **AND** the existing private workspace index may retain canonical paths and display labels while local board behavior remains unchanged
- **AND** finding attribution comes from the validated observation, not detector-supplied authority
- **AND** OTLP excludes agent, controller, worker and workspace labels

#### Scenario: Cross-surface identity

- **WHEN** a worker has catalog identity and a confirmed model
- **THEN** worker-scoped observations use the catalog `agent` or null and retain existing starting controller attribution
- **AND** public model labels follow the board's local approved-label policy, including through catalog and swarm
- **AND** an approved multiword label is published while an unapproved path is null
- **AND** structured null remains distinct from the board's `unknown` display bucket
- **AND** roster member shape and the swarm message `agent` identifying its poster remain unchanged

#### Scenario: Detector protocol version 1

- **WHEN** the telemetry collector sends a validated worker observation to a detector
- **THEN** the existing version 1 envelope carries the documented nullable labels without prompt or answer content or per-turn byte counts
- **AND** the detector cannot assign authority or alter the finding's observation-derived attribution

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
