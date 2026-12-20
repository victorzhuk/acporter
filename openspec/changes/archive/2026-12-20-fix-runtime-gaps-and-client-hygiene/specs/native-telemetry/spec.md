# Spec Delta

## ADDED Requirements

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
