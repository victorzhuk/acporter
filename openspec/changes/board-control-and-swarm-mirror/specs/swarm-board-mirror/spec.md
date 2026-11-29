## ADDED Requirements

### Requirement: Remote board viewer

`acporter swarm --json --roster-only` SHALL emit an NDJSON roster for each recognized requested ID. `acporter swarm --json --watch` SHALL stream member and lifecycle updates for the requested daemon or workspace scope. The stream SHALL begin with a full document and send ordered deltas when the roster or feed changes. It SHALL resynchronize after reconnect or an observation gap and exit on stdin EOF or stdout failure.

#### Scenario: Initial roster

- **WHEN** the sidecar probes a recognized swarm with live workers
- **THEN** it receives a roster containing those workers, their controller labels, and one `acporter` owner label

#### Scenario: Live updates and resync

- **WHEN** a worker starts, completes a turn, and closes during watch
- **THEN** the feed reports those events in sequence and the closed worker leaves the roster
- **AND** the viewer sends a full document after a reconnect or gap

#### Scenario: Scope resolution

- **WHEN** the sidecar watches a workspace scope or an unknown ID
- **THEN** the viewer includes only workers and events for that workspace, or emits an empty roster until the ID resolves

### Requirement: Local mirror identity

The mirror SHALL represent one local daemon with the owner label `acporter`. It SHALL retain controller attribution in a separate `controller` member field.

#### Scenario: Distinct controllers

- **WHEN** workers originate from distinct controllers
- **THEN** the roster retains each worker's controller and reports the same `acporter` owner for all workers

### Requirement: Conversation setup

`acporter swarm-setup --conversation <ID>` SHALL attach the daemon mirror to an existing agy conversation. It SHALL write the anchor and sidecar configuration only when compatible with existing files. It SHALL refuse a local swarm or foreign configuration without overwriting either.

An anchor selects the local daemon. Do not copy anchors between machines.

#### Scenario: Setup and repeat

- **WHEN** setup runs twice for a valid conversation without a local swarm
- **THEN** the first run writes the anchor and sidecar configuration and the second leaves both unchanged

#### Scenario: Conflict

- **WHEN** a native swarm, foreign anchor, or foreign sidecar configuration exists
- **THEN** setup refuses the change and preserves the existing files

### Requirement: Mirror privacy

Mirror documents SHALL expose only lifecycle facts, source names, controller names, workspace labels, and display identifiers. They SHALL NOT expose session handles, paths, prompts, answers, or tool titles.

#### Scenario: Turn and tool activity

- **WHEN** a turn with prompt and answer text emits tool activity
- **THEN** the mirror reports lifecycle timing, outcome, and tool kind and status without transcript content
