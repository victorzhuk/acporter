# native-telemetry Delta Specification

## MODIFIED Requirements

### Requirement: Always-on workload measurements

From startup, the daemon SHALL measure worker state, turn and permission age, last ACP activity and outcomes. It SHALL also measure slots, capacity rejections, backpressure, CPU, memory and effective limits. Snapshot worker rows SHALL use the published worker identity and per-worker counter contracts.

#### Scenario: Unattended work

- **WHEN** a worker waits for permission while the board is closed
- **THEN** the next snapshot distinguishes permission wait from active work and reports sample age and elapsed wait

#### Scenario: Missing resource sample

- **WHEN** a worker accounting read fails
- **THEN** the measurement is unavailable and carries freshness information instead of a fabricated zero

#### Scenario: Worker model in snapshot

- **WHEN** the daemon emits a worker row
- **THEN** its `model` is the published label or null

#### Scenario: Model publication policy

- **WHEN** a source reports an active model
- **THEN** the daemon applies Published worker identity before exposing it
- **AND** structured null attribution remains distinct from display placeholders

#### Scenario: Worker agent in snapshot

- **WHEN** the daemon emits a worker row
- **THEN** its `agent` is the selected catalog name or null for a raw spawn

#### Scenario: Catalog model and agent attribution

- **WHEN** a catalog bundle confirms a model and selects an agent
- **THEN** the row includes the published model label or null and the selected catalog agent name
- **AND** worker observations use the same agent identity without changing the swarm poster field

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
- **AND** the existing private workspace index may retain canonical paths and display labels to support local board workspace labels
- **AND** finding attribution comes from the validated observation, not detector-supplied authority
- **AND** OTLP excludes agent, controller, worker and workspace labels

#### Scenario: Cross-surface identity

- **WHEN** a worker has catalog identity and a confirmed model
- **THEN** worker-scoped observations use the catalog `agent` or null and retain existing starting controller attribution
- **AND** public model labels follow the Published worker identity requirement, including through catalog and swarm
- **AND** an approved multiword label is published while an unapproved path is null
- **AND** structured null remains distinct from the board's `unknown` display bucket
- **AND** roster member shape and the swarm message `agent` identifying its poster remain unchanged

#### Scenario: Detector protocol version 1

- **WHEN** the telemetry collector sends a validated worker observation to a detector
- **THEN** the existing version 1 envelope carries the documented nullable labels without prompt or answer content or per-turn byte counts
- **AND** the detector cannot assign authority or alter the finding's observation-derived attribution

## ADDED Requirements

### Requirement: Worker attribution in local history findings

The collector SHALL retain an optional `workerRef` on new worker-attributed findings. It SHALL contain the daemon `instance` and numeric worker `id`.
The collector SHALL derive attribution from its internal fact or the validated observation cited by a detector.
Local history replies SHALL include this reference when present and count its serialized bytes in the page budget.
The analyst history projection SHALL omit it. General and legacy findings SHALL remain readable without it.

#### Scenario: Findings join to the same worker instance

- **GIVEN** worker IDs can repeat after daemon restart
- **WHEN** local history returns a worker-attributed finding from each daemon instance and a general or legacy finding
- **THEN** only the finding with the selected worker's snapshot `instance` and row `id` qualifies for that worker's inspector
- **AND** general and legacy findings remain available in the Main findings pane

#### Scenario: Detector evidence cannot assign a worker

- **WHEN** a detector cites a validated observation and returns a worker-like number in its evidence
- **THEN** the collector derives `workerRef` only from the cited observation
- **AND** the analyst projection omits `workerRef` and keeps the existing masked workspace

### Requirement: Published worker identity

Public projections SHALL use one local approval policy for `model`, `role`, `provider`, `effort`, and `mode`.
The daemon SHALL publish only safe active labels approved for the exact source, ACP control ID, and name or value pick type.
The existing exact model display name `Gemini 3.8 Flash` SHALL remain approved for compatibility.
Snapshots SHALL retain version 1 and expose nullable identity fields.

#### Scenario: Explicit selection falls back to an approved value

- **WHEN** a catalog binding confirms a value pick and the active option has an unapproved display name
- **THEN** snapshot and status model attribution use the independently approved value
- **AND** a separately approved matching display name takes precedence when present
- **AND** confirmation uses the active `currentValue` in the final reply
- **AND** if the confirming reply omits options, the daemon uses the uniquely matched explicit option whose value it confirmed
- **AND** missing or ambiguous label attribution does not alter the existing startup confirmation and refusal rules

#### Scenario: Advertised default is resolved and locally approved

- **WHEN** a raw session starts with one active model option matched by `currentValue` and the operator approved its name or value for that source
- **THEN** the daemon projects the approved active label
- **AND** controls without a unique advertised option for the nonempty string `currentValue` yield null
- **AND** the daemon uses the final startup reply, which is `session/new` when no selections ran
- **AND** `effort`, `reasoning_effort`, and `thought_level` qualify as effort controls
- **AND** multiple recognized effort controls yield null for `effort`

#### Scenario: Publication rejects unsafe or unapproved metadata

- **WHEN** a source returns a path, control or bidi text, an oversized label, an opaque secret, or a session handle as a candidate
- **THEN** an unsafe candidate or a candidate without local approval is excluded from all public identity fields
- **AND** approval requires an exact local catalog pick for that source, control ID and pick type, except for the legacy model label
- **AND** caller text and source advertisements alone confer no approval
- **AND** each candidate must be nonempty and contain at most 128 Unicode scalars
- **AND** candidates exclude leading and trailing whitespace, control and bidi formatting characters, non-space whitespace, and session handle format (64 lowercase hexadecimal digits)
- **AND** candidates exclude slash, backslash, `..`, leading dot or tilde, and Windows drive prefixes

#### Scenario: Catalog and raw identity use the resolved selection

- **WHEN** one worker starts through a catalog and another confirms a raw `--role` selection
- **THEN** the catalog worker includes its agent and null role
- **AND** the raw worker includes null agent and its approved raw role or null
- **AND** worker observations retain the catalog agent and original controller attribution

#### Scenario: Read-only policy appears only at readiness

- **WHEN** a starting worker has not completed readiness checks
- **THEN** the snapshot reports null `readOnly`
- **AND** after readiness the field is true for verified read-only policy and false for ordinary workers, independent of the mode label

### Requirement: Per-worker snapshot counters

Every live worker row SHALL expose monotonic `uptimeMs`, completed `turns`, nullable `lastTurnMs`, allowlisted `tools` and framed `traffic.acp`.
Analyst snapshots SHALL preserve the approved identity and counters under existing workspace and error masking.
The new fields SHALL stay out of minute records, journal events, detector observations and OTLP.
Existing aggregate measurements and the Turn telemetry boundary SHALL continue to apply.

#### Scenario: Counters follow one worker lifetime

- **GIVEN** two workers in the same scope and a newly starting worker with no traffic or completed turns
- **WHEN** one worker exchanges known startup and prompt frames and ends a successful and a faulted turn
- **THEN** that worker reports its exact framed bytes and frames by direction, two completed turns and the last duration
- **AND** the other worker and observer polling contribute zero to those counts
- **AND** `traffic.acp.in` and `traffic.acp.out` each carry integer `bytes` and `frames` under the daemon's existing direction convention
- **AND** `uptimeMs` measures monotonic elapsed milliseconds since starting
- **AND** each turn end counts once, including fault and cancellation, and `lastTurnMs` measures the latest such turn
- **AND** a replacement worker starts with zero traffic and turns, null `lastTurnMs`, and an empty tool map

#### Scenario: Tool duplicates and progress do not inflate counts

- **WHEN** a tracked tool emits progress, completion and duplicate completion across a minute boundary, then a later turn reuses its key
- **THEN** the first turn increments its terminal kind and status once, and the later turn may count that key once again
- **AND** only the active turn's nonzero tracked keys qualify
- **AND** the worker counts only `completed` and `failed` statuses for `read`, `edit`, `execute`, `other`, and `unknown` kinds
- **AND** `tools` exposes integer counts keyed by `kind.status` for those combinations
- **AND** deduplication state stays within the supervisor's tool-key cap

#### Scenario: Analyst and legacy snapshot compatibility

- **WHEN** a new daemon emits a snapshot or a board reads an older version 1 snapshot
- **THEN** the analyst snapshot preserves approved identity and numeric counters with existing workspace and error masking
- **AND** a board treats absent newer fields as unavailable
- **AND** neither snapshot exposes context usage, cost, handles or per-turn telemetry objects
