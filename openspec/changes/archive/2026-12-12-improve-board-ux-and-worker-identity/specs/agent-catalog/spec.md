# agent-catalog Delta Specification

## MODIFIED Requirements

### Requirement: Agent identity in status

Status and worker-scoped measurements SHALL identify the selected agent or indicate that no agent was selected. Roster member shape remains unchanged. The existing swarm message `agent` identifies its poster.

Status and snapshots SHALL use the same `model` under [Published worker identity](../native-telemetry/spec.md#requirement-published-worker-identity).

#### Scenario: Status entry and snapshot row

- **WHEN** a session appears in status or a worker appears in a snapshot
- **THEN** its `agent` field contains the selected agent name or `null` for a raw-source session

#### Scenario: Confirmed catalog model

- **WHEN** the final startup response confirms a catalog model selection by a locally approved value and the advertised display name lacks local approval
- **THEN** status and the worker snapshot row both report the approved value in `model`
- **AND** both report the selected catalog agent in `agent`

#### Scenario: Catalog model has no publishable label

- **WHEN** a catalog selection is confirmed but no candidate qualifies for publication
- **THEN** status and the worker snapshot row both report `model` as `null`
- **AND** both retain the selected catalog agent in `agent`
