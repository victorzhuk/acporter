## MODIFIED Requirements

### Requirement: Always-on workload measurements

The daemon SHALL collect live measurements from startup: worker state, turn and permission age, last ACP activity, outcomes, session slots, capacity rejections, backpressure, CPU, memory and effective limits. A snapshot worker's `model` SHALL be a bounded safe display label both confirmed by the source and approved by a local model list, or null. Structured null attribution SHALL remain distinct from the board's `unknown` display bucket. A worker row SHALL also include catalog `agent` or null.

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

#### Scenario: Worker agent in snapshot

- **WHEN** the daemon reports a worker in a snapshot
- **THEN** its row contains the selected agent name in `agent`, or `null` for a raw-source session

#### Scenario: Catalog model and agent attribution

- **WHEN** a catalog bundle confirms a model and selects an agent
- **THEN** the worker row uses the approved matched model display name or null and the catalog agent name
- **AND** worker observations use the same agent identity without changing the swarm poster field
