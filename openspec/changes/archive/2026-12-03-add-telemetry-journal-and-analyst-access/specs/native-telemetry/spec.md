## MODIFIED Requirements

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
