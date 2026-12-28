# Spec Delta

## MODIFIED Requirements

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
