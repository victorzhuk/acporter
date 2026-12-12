# swarm-board-mirror Delta Specification

## MODIFIED Requirements

### Requirement: Remote board viewer

`acporter swarm --json --roster-only` SHALL emit an NDJSON roster for each recognized requested ID. `acporter swarm --json --watch` SHALL stream member and lifecycle updates for the requested daemon or workspace scope. The stream SHALL begin with a full document and send ordered deltas when the roster or feed changes. It SHALL resynchronize after reconnect or an observation gap. It SHALL ignore non-EOF stdin input and exit on stdin EOF or stdout failure without leaving an orphan watcher.

#### Scenario: Initial roster

- **WHEN** the sidecar probes a recognized swarm with live workers
- **THEN** it receives a roster containing those workers, their controller labels, and one `acporter` owner label
- **AND** each member's `model` contains its published model label, including an eligible advertised default, or an empty string

#### Scenario: Live updates and resync

- **WHEN** a worker starts, completes a turn, and closes during watch
- **THEN** the feed reports those events in sequence and the closed worker leaves the roster
- **AND** the viewer sends a full document after a reconnect or gap

#### Scenario: Scope resolution

- **WHEN** the sidecar watches a workspace scope or an unknown ID
- **THEN** the viewer includes only workers and events for that workspace, or emits an empty roster until the ID resolves

#### Scenario: Input and watcher cleanup

- **WHEN** watch receives one input byte while stdin remains open and a worker starts
- **THEN** watch remains active and emits the worker delta
- **AND** stdin EOF or broken stdout terminates watch and releases its watcher

### Requirement: Model attribution

The mirror SHALL project the daemon snapshot's `model` field under [Published worker identity](../native-telemetry/spec.md#requirement-published-worker-identity). The mirror SHALL recheck the structural limits, including the handle format, before it copies the label. The mirror SHALL use an empty string for a missing, null, malformed, or rejected field. The member shape SHALL remain unchanged.

#### Scenario: Confirmed selection

- **WHEN** the daemon publishes a locally approved, valid label for a worker's confirmed selection
- **THEN** the roster carries the same label in that member's `model`

#### Scenario: Advertised default

- **WHEN** the daemon publishes a locally approved, valid label for a worker's advertised default
- **THEN** the roster carries the same label in that member's `model`

#### Scenario: Unapproved model

- **WHEN** a worker supplies a model label that fails local approval, or a snapshot field fails structural validation
- **THEN** full roster documents and watch updates use `""` in that member's `model` and omit the rejected label

#### Scenario: Approved multiword model

- **WHEN** the daemon publishes the approved label `Gemini 3.8 Flash` for a worker
- **THEN** the mirror publishes the complete label

#### Scenario: No confirmed selection

- **WHEN** the worker row has a missing or null `model` field
- **THEN** its member carries `""` in `model`

### Requirement: Mirror privacy

Mirror documents SHALL expose only lifecycle facts, source names, controller names, model labels admitted by Model attribution, workspace labels, and display identifiers. They SHALL NOT expose session handles, paths, prompts, answers, or tool titles.

#### Scenario: Turn and tool activity

- **WHEN** a turn with prompt and answer text emits tool activity
- **THEN** the mirror reports lifecycle timing, outcome, and tool kind and status without transcript content
