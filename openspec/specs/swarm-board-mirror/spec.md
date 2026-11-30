# swarm-board-mirror Specification

## Purpose

Expose brokered worker status and lifecycle to a local swarm viewer without exposing session content or handles.

## Requirements

### Requirement: Remote board viewer

`acporter swarm --json --roster-only` SHALL emit an NDJSON roster for each recognized requested ID. `acporter swarm --json --watch` SHALL stream member and lifecycle updates for the requested daemon or workspace scope. The stream SHALL begin with a full document and send ordered deltas when the roster or feed changes. It SHALL resynchronize after reconnect or an observation gap. It SHALL ignore non-EOF stdin input and exit on stdin EOF or stdout failure without leaving an orphan watcher.

#### Scenario: Initial roster

- **WHEN** the sidecar probes a recognized swarm with live workers
- **THEN** it receives a roster containing those workers, their controller labels, their confirmed model names, and one `acporter` owner label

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

### Requirement: Local mirror identity

The mirror SHALL represent one local daemon with the owner label `acporter`. It SHALL retain controller attribution in a separate `controller` member field.

#### Scenario: Distinct controllers

- **WHEN** workers originate from distinct controllers
- **THEN** the roster retains each worker's controller and reports the same `acporter` owner for all workers

### Requirement: Model attribution

The mirror SHALL report each worker's explicitly confirmed model display name in the member `model` field only when a local approved model list permits that bounded, safe label. It SHALL use an empty string for unconfirmed or unapproved labels. Source confirmation alone SHALL NOT establish privacy. It SHALL NOT publish arbitrary tool names, model values, paths, or handles.

#### Scenario: Confirmed selection

- **WHEN** a worker confirms a model display name approved by the local safe model list
- **THEN** its member carries that name in `model`

#### Scenario: No confirmed selection

- **WHEN** a worker has no confirmed model selection
- **THEN** its member carries `""` in `model`

#### Scenario: Unapproved model

- **WHEN** a worker confirms an unapproved path as a model label
- **THEN** its member carries `""` in `model` and does not disclose the path

#### Scenario: Approved multiword model

- **WHEN** a worker confirms a known multiword label on the local approved model list
- **THEN** the mirror publishes the complete approved label

### Requirement: Conversation setup

`acporter swarm-setup --conversation <ID>` SHALL attach the daemon mirror to an existing agy conversation. It SHALL write compatible anchor and sidecar files only. It SHALL refuse a local swarm or foreign configuration without overwriting either. On unsupported hosts, setup SHALL report the verified direct-watch path and native limitation. It SHALL NOT claim unconditional Alt+S success.

An anchor selects the local daemon. Do not copy anchors between machines.

#### Scenario: Setup and repeat

- **WHEN** setup runs twice for a valid conversation without a local swarm
- **THEN** the first run writes the anchor and sidecar configuration and the second leaves both unchanged

#### Scenario: Conflict

- **WHEN** a native swarm, foreign anchor, or foreign sidecar configuration exists
- **THEN** setup refuses the change and preserves the existing files

#### Scenario: Unsupported native backend

- **WHEN** a host reports `unknown board backend "acporter"` despite successful direct watch
- **THEN** setup reports the direct-watch path and unsupported native rendering
- **AND** direct watch does not establish a successful native pane

### Requirement: Mirror privacy

Mirror documents SHALL expose only lifecycle facts, source names, controller names, approved confirmed model display names, workspace labels, and display identifiers. They SHALL NOT expose session handles, paths, prompts, answers, or tool titles.

#### Scenario: Turn and tool activity

- **WHEN** a turn with prompt and answer text emits tool activity
- **THEN** the mirror reports lifecycle timing, outcome, and tool kind and status without transcript content
