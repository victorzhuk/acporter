# Spec Delta

## ADDED Requirements

### Requirement: Event-driven watch stream and lifecycle resynchronization

`acporter swarm --json --watch` SHALL wait for frames and deadlines without polling. It SHALL debounce lifecycle refreshes and request immediate snapshots on connect, reconnect and gaps. Idle reconciliation SHALL use a 30-second interval.

#### Scenario: Event-driven watch with lifecycle-triggered snapshots

- **WHEN** `swarm --watch` runs while the daemon is idle
- **THEN** the viewer blocks waiting for incoming frames or reconciliation timer instead of waking every 50 ms or requesting a full snapshot every second
- **AND** lifecycle observations (`worker_started`, `worker_ready`, `turn_started`, `turn_ended`, `permission_wait`, `permission_decided`, `worker_closed`) trigger a debounced snapshot within `50-100 ms` unless a snapshot is already in flight
- **AND** connect, reconnect, and observation gaps still trigger immediate full-snapshot resynchronization

#### Scenario: Refresh races and blocked watch shutdown

- **WHEN** lifecycle events continue during an outstanding snapshot
- **THEN** the watcher coalesces them into one pending refresh without extending the first event's deadline
- **AND** a gap invalidates older replies and suppresses deltas until a fresh full document
- **AND** stdin EOF or output failure wakes blocked waits and releases the subscription even without daemon traffic
