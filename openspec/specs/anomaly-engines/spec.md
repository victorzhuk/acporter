# anomaly-engines Specification

## Purpose

Operators can identify runtime failures and possible retry loops using measurements collected by the local daemon.

## Requirements

### Requirement: Runtime findings

The daemon SHALL record unexpected worker exits, confirmed OOM kills, and expired startup, turn and permission deadlines as advisory findings with source, scope, time and evidence.

#### Scenario: Expected exit

- **WHEN** a worker exits as part of an ordinary close
- **THEN** the runtime detector records no unexpected-exit finding

#### Scenario: Attribution

- **WHEN** one worker is killed and only a second worker has a verified OOM kill
- **THEN** only the second worker receives the OOM classification

#### Scenario: Expired wait

- **WHEN** a worker awaits a human decision until its permission deadline
- **THEN** the finding identifies the permission deadline and elapsed wait

### Requirement: Possible retry loops

The daemon SHALL flag five consecutive distinct same-kind failed ACP tool calls within one turn and a rolling 60 seconds. It SHALL count terminal outcomes once per call and reset continuity across success, turn boundaries or missing observations.

#### Scenario: Threshold

- **WHEN** five distinct execute calls fail within 60 seconds in one turn
- **THEN** one possible-loop finding includes kind, failure count and observed window

#### Scenario: Streaming command

- **WHEN** a single call reports fifty progress updates and a duplicate terminal failure
- **THEN** it contributes one failure

#### Scenario: Broken sequence

- **WHEN** success, a different kind, a new turn or an observation gap separates two shorter failed runs, or the five failures span over 60 seconds
- **THEN** the detector emits no finding for that sequence

#### Scenario: Silent source

- **WHEN** the agent provides no tool observations
- **THEN** the detector makes no inference about retry behavior

### Requirement: Pluggable advisory engines

The daemon SHALL run configured local detector executables using a versioned, bounded JSON-lines protocol with sanitized observations. `poll_writable` SHALL retry `EINTR` and fail on real poll errors. Finding accounting SHALL advance only after `try_send` succeeds. Restart SHALL reset `last_sent` to zero, and teardown SHALL account undrained queued frames and join owned threads cleanly.

#### Scenario: Operator engine

- **WHEN** a configured executable negotiates the protocol and returns a finding for an observed scope
- **THEN** the daemon validates and retains it with engine attribution and exposes it through scoped history

#### Scenario: SIGHUP does not kill engine stdin writer

- **WHEN** `SIGHUP` interrupts `poll_writable` in `engine.rs`
- **THEN** `poll_writable` returns `None` to retry instead of `Some(false)`, keeping the engine pipe alive

#### Scenario: Throttled finding not double-counted or burned

- **WHEN** the collector finding queue is full when an engine emits a valid finding
- **THEN** `state.findings`, `cited`, and `finding_times` stay unchanged and only `throttled` increments

#### Scenario: Restart resets last_sent and crash accounts queued frames

- **WHEN** an engine crashes with undrained frames in `FrameQueue` and restarts
- **THEN** undrained frames move to dropped/pending loss and the restarted engine's first gap reports `afterSeq: 0`

#### Scenario: Invalid output

- **WHEN** an engine returns an oversized record, unknown scope, unsupported version or session command
- **THEN** the daemon rejects the output and preserves session state and decisions

#### Scenario: Isolated failure

- **WHEN** an engine fills its queue, hangs or repeatedly exits
- **THEN** the daemon exposes degraded coverage, bounds restart frequency and allows sibling engines and turns to progress

#### Scenario: Finding references after loss or restart

- **WHEN** a detector references an observation skipped by its own queue or delivered only to its previous process
- **THEN** the daemon rejects the finding even if the sequence exists in daemon history
