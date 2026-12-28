# native-telemetry Specification

## Purpose

Operators can observe broker workload during a run and compare workspace and source trends after restart.

## Requirements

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

### Requirement: Turn telemetry object

A successful spawn or send SHALL return `turnTelemetry` for every worker stop reason, including `cancelled`.
Single-handle status SHALL retain the last such object. The object SHALL carry `spawnMs`, `firstUpdateMs`, `turnMs`, `cpuUsec`, `memoryBytes`, `usageSource`, and `usage`. An unavailable measurement SHALL be null. A measured zero SHALL remain numeric zero. Fault results, listing rows, and status before such a turn SHALL omit it.

#### Scenario: Telemetry in status

- **WHEN** status is requested for one handle after a turn ended with a worker stop reason
- **THEN** the result carries that turn's `turnTelemetry` object

#### Scenario: A send is busy or fails

- **WHEN** a later send is busy or returns a recoverable worker error
- **THEN** status for the handle retains the last completed result
- **AND** successful completion publishes one complete replacement before another send can start
- **AND** a new session starts with no retained turn or cost

#### Scenario: Status before a turn

- **WHEN** status is requested for one handle before any turn ends with a worker stop reason
- **THEN** the result omits `turnTelemetry`

#### Scenario: Cancelled turn

- **WHEN** a turn ends with the worker stop reason `cancelled`
- **THEN** the result carries `turnTelemetry`

#### Scenario: Fault result

- **WHEN** a turn ends in a daemon fault such as a timeout, an abort, an output limit, or a protocol error
- **THEN** the result is today's error frame without `turnTelemetry`

#### Scenario: Unavailable resource sample

- **WHEN** the daemon cannot read the worker CPU time or memory for a turn
- **THEN** that field is null and is never reported as zero

### Requirement: Turn timing and resource measures

A cold turn SHALL report startup-to-ready milliseconds in `spawnMs`. A warm turn SHALL report null there.
`turnMs` SHALL measure admission to completion. `firstUpdateMs` SHALL measure admission to the first message, thought or tool update for the active session, or be null.
All durations SHALL be whole monotonic milliseconds. `cpuUsec` SHALL report unit CPU at cold completion or the warm turn delta.
`memoryBytes` SHALL sample `memory.current` at completion.

#### Scenario: Cold turn timing

- **WHEN** a cold spawn completes its first prompt with agent message updates
- **THEN** `spawnMs`, `firstUpdateMs`, and `turnMs` are present and `turnMs` is at least `firstUpdateMs`

#### Scenario: Warm turn timing

- **WHEN** a send completes a turn on a started worker
- **THEN** `spawnMs` is null and `turnMs` covers that turn alone

#### Scenario: Warm CPU baseline

- **WHEN** warm admission samples 100 microseconds and completion samples 137
- **THEN** the turn reports 37, and equal samples report zero
- **AND** a missing sample or decreasing counter yields null only for CPU

#### Scenario: Turn without agent activity

- **WHEN** a turn emits only `usage_update` and session metadata
- **THEN** `firstUpdateMs` is null and the other timing fields follow the cold or warm rule

### Requirement: Turn telemetry boundary

The daemon SHALL exclude per-turn objects from listings, snapshots, history, journal, analyst, board and OTLP.
Terminal session output and aggregate distributions, including message-only `FirstAnswer`, SHALL retain their existing formats and semantics.
Top-level status SHALL report current memory and cumulative CPU. Generic usage progress SHALL keep its existing shape.

#### Scenario: Telemetry stays out of listing rows and terminal output

- **WHEN** a caller lists handles or runs a session command on a terminal without the global `--json` prefix
- **THEN** no `turnTelemetry` object appears and the output equals today's

#### Scenario: Telemetry is not persisted or exported

- **WHEN** a turn with `turnTelemetry` completes and a caller reads snapshots, history, analyst output, or OTLP payloads
- **THEN** none carries the per-turn `turnTelemetry` object
- **AND** existing usage progress carries only its kind and never the context counts or cost

### Requirement: Turn usage attribution

Only valid updates for the active ACP session between its prompt request and terminal response SHALL count.
The last valid update SHALL supply unsigned 64-bit JSON integers `contextUsed` and `contextSize` from `used` and `size`.
With such an update, `usageSource` SHALL be `acp_context` and `usage` SHALL contain only those counts and `cost`.
Otherwise `usageSource` SHALL be `none` and `usage` null. Session context SHALL NOT populate turn-token fields.

#### Scenario: Reported usage mapped

- **WHEN** a turn receives two valid updates for its session
- **THEN** the result contains the last context counts and the latest reported cumulative cost
- **AND** a reported zero count or zero amount stays zero

#### Scenario: Timing without usage

- **WHEN** a turn carries no valid usage update, even after an earlier turn reported a cost
- **THEN** `usageSource` is `none`, `usage` is null, and timing and resource measurements are independent

#### Scenario: Invalid or foreign update

- **WHEN** an update has missing, negative, fractional or overflowing counts, or a malformed non-null cost
- **THEN** the daemon ignores the whole update and preserves earlier valid data
- **AND** a missing or foreign session ID, a pre-prompt update, or a queued update after the terminal response cannot supply this turn's metrics

### Requirement: Bounded cumulative session cost

The daemon SHALL retain the last valid non-null cost reported during a prompt for the same ACP session.
Before the first such report, `usage.cost` SHALL be null.
A cost SHALL project only a finite numeric `amount` and a nonempty control-free `currency` of at most 64 UTF-8 bytes.
A missing or null v1 cost SHALL preserve the retained value. Monetary and other reported units such as `credits` are valid.

#### Scenario: Omitted or null cost

- **WHEN** a valid update omits cost or supplies null after a previous update of this session reported a cost
- **THEN** the new context counts take effect and the last non-null cost is retained
- **AND** another session never inherits that cost

#### Scenario: Bounded cost projection

- **WHEN** a worker supplies a 65-byte currency string or an oversized metadata field
- **THEN** the oversized currency invalidates the update and extra metadata is never copied into the result
- **AND** a valid 64-byte currency fits the projection, and a malformed update alone never fails the turn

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

### Requirement: Live telemetry configuration reload

Live registry reloads SHALL atomically update the collector's known sources, identity approval table, effective limits, and configured controller names without requiring a daemon restart. Background exporters, endpoints, and detector processes SHALL remain restart-only, and snapshot version 1 `limits` fields SHALL remain unchanged.

#### Scenario: Live reload updates collector identity and sources

- **WHEN** a registry reload or `SIGHUP` adds a source, agent binding, controller name, or limit override
- **THEN** the next snapshot exposes the new source and effective v1 limits, and new worker records use the approved labels supported by each surface
- **AND** `telemetry.export`, `telemetry.endpoint`, and `telemetry.detectors` remain restart-only and snapshot v1 `limits` keys stay unchanged

#### Scenario: Rejected or concurrent reload

- **WHEN** a reload fails validation or races another reload
- **THEN** failed reloads publish nothing and each successful reload publishes one coherent generation across admission and telemetry
- **AND** existing workers retain their starting attribution and historical events remain unchanged

### Requirement: Terminal minute tool accounting and labeled worker traffic

Minute tool counters SHALL record only terminal tool statuses (`completed` and `failed`) without letting `in_progress` updates consume the deduplication slot. Minute history SHALL attach worker `Link::Acp` and resolved `Link::Ipc` traffic to matching `(workspace, source, agent, controller)` buckets within the 63-tuple cap without double-counting totals.

#### Scenario: Minute tool counts track terminal states only

- **WHEN** a tracked tool emits repeated `in_progress` updates followed by `completed` or `failed`
- **THEN** the supervisor coalesces duplicate unchanged status ticks before telemetry emission
- **AND** intermediate `in_progress` updates do not consume the minute deduplication key
- **AND** the minute record increments `<kind>.completed` or `<kind>.failed` once
- **AND** a duplicate terminal event after minute rollover adds nothing, while a new turn may reuse the key
- **AND** key zero contributes only to coverage, and stale turns cannot increment tracked counts

#### Scenario: Labeled history retains worker traffic

- **WHEN** a worker with catalog agent and controller exchanges ACP and IPC traffic during a minute
- **THEN** `Link::Acp` attaches `(agent, controller)` from worker context, active-session IPC resolves labels via `Supervisor::session_labels`, and outbound `Spawn` frames adopt winning labels after fallback in `IpcSink::started`
- **AND** pre-selection inbound `Spawn` request bytes carry `(key, explicit_source, requested_agent, connection_controller)`
- **AND** history filtered by that `agent` or `controller` includes the matching bytes and frames while heartbeats count each byte and frame once

#### Scenario: Traffic under overflow and failed resolution

- **WHEN** traffic introduces a 64th distinct tuple in a workspace-minute
- **THEN** the shared overflow bucket receives the sample once and increments `coverage.labels` once
- **AND** exact filters exclude overflow and unresolved labels
- **AND** a workspace mismatch discloses no session identity, and observation traffic stays outside workload totals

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

### Requirement: Safe history persistence, pagination, and collector accounting

`history.rs` SHALL enforce `O_NOFOLLOW | O_NONBLOCK`, ownership, private mode (`0o077 == 0`), `(dev, ino)` checks, and size/workspace caps on all metadata, truncation, segment, and prune operations. `page_next` SHALL check retention against daemon coverage. Dense-minute paging SHALL never strand empty pages with `cursor: null` or exceed `budget`. Collector loss merges and loop checks SHALL preserve turn, gap, and record boundaries.

#### Scenario: Idle or sparse workspace continuation succeeds

- **WHEN** `page_first` returns a cursor into an earlier hour where `daemon` retains coverage but `w-<key>/` has no segment file
- **THEN** `page_next` validates retention against `daemon` coverage and returns the next page instead of `ExpiredCursor`

#### Scenario: Dense minute near page budget never truncates history

- **WHEN** a dense minute's byte cost lies in `(budget - used, budget]` or a finding's `used + entry_cost > budget`
- **THEN** `fill_page` emits progress with a continuation cursor and `dense_chunk_indices` respects `budget`

#### Scenario: Symlinks, foreign directories, and duplicate minute records handled safely

- **WHEN** `workspaces.json.new` or a truncated segment is replaced with a symlink, an empty foreign directory exists under `root`, or two records share `(minute, bucket)`
- **THEN** `history.rs` refuses symlinks/foreign directories (`is_dir_empty` returns `false` on error) and merges duplicate `(minute, bucket)` bodies while marking `heartbeats` only for `(None, None, None, false)`

#### Scenario: Prune failure backs off and health recovers cleanly

- **WHEN** an expired segment cannot be removed
- **THEN** `next_expiry_wait` backs off instead of polling at 1,000 Hz, and `health.state` returns to `"ok"` after a successful write with empty `self.lost`

#### Scenario: Collector gap ordering, stale tool calls, and offline floor

- **WHEN** a live `observe` subscriber gap hits `Full`, a stale-turn `ToolCall` arrives, a delayed write fails before `loss.from`, or downtime spans >= 14 days
- **THEN** the observation cannot overtake the gap, `loops.tool_call` ignores stale turns, `submit_record` checks `minute + 1 >= loss.from` without duplicate `history_lost`, and `offline` gaps clamp to the 14-day floor

### Requirement: Complete OTLP proto3 and chunked HTTP responses

`export.rs` SHALL serialize proto3 `oneof` `NumberDataPoint.as_int` (field 6) even when zero, serialize `HistogramDataPoint.sum` (field 5) whenever `count > 0`, decode `Transfer-Encoding: chunked` HTTP/1.1 bodies, truncate to `Content-Length`, reject port `0` in `parse_endpoint`, and stop `export_loop` cleanly on collector shutdown.

#### Scenario: Zero gauges and zero-sum histograms stay present on wire

- **WHEN** a gauge value is `0` or a histogram has `count > 0` and `sum == 0.0`
- **THEN** `number_point` writes field 6 and `histogram_point` writes field 5 so OTLP receivers do not drop them as unset

#### Scenario: Chunked 200 OK empty body succeeds without partial error

- **WHEN** an HTTP/1.1 Collector answers `200 OK` with `Transfer-Encoding: chunked` and body `0\r\n\r\n`
- **THEN** `post()` decodes the empty body before `decode_200()` and counts a clean export instead of `partial`

### Requirement: Fallback observation allowlist and safe label ingress

`Fact::Fallback` SHALL carry controller attribution from `supervisor.rs` and record `"fallback"` with `safe_source`/`known_sources`-validated `fromSource` and `toSource` and allowlisted reason codes. `Fact::Starting` SHALL apply `safe_agent` and `safe_controller`. `Row::Zero` SHALL include `"agent"` and `"controller"` keys matching `Row::Data`.

#### Scenario: Fallback observation survives validation and replay

- **WHEN** an unpinned agent falls back between two known sources for an allowlisted reason
- **THEN** the collector writes a sanitized `"fallback"` observation with controller attribution and `events` replay returns it without error
