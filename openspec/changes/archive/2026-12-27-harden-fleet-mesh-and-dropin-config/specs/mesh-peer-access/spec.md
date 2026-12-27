# Spec Delta

## ADDED Requirements

### Requirement: Canonical subtree peer scoping

When `mesh_scope` is `"subtree"`, the daemon SHALL match only peers whose workspace path was canonicalized and sits at or strictly beneath the canonical request workspace. Uncanonicalized paths, parent-directory traversals, and dangling symlinks SHALL NOT match.

#### Scenario: Child directory matches while sibling prefix fails

- **WHEN** a subtree-scoped fleet queries `/ws/app` with peers at `/ws/app`, `/ws/app/sub/repo`, `/ws/app-other`, and `/ws`
- **THEN** `/ws/app` and `/ws/app/sub/repo` match and `/ws/app-other` and `/ws` are excluded

#### Scenario: Uncanonicalized traversal or dangling symlink rejected

- **WHEN** a peer reports `/ws/app/sub/../../outside` with a missing or unreadable target, or `/ws/app/dangling-link`
- **THEN** `build_roster` marks the entry non-canonical and `mesh_scope = "subtree"` excludes it from both `mesh_peers` and `mesh_send`

### Requirement: Reload and shutdown isolation for mesh links

Mesh link retirement during reload or idle expiry SHALL NOT block daemon-wide config reads, resurrect a mesh backend during shutdown, or tear down a link acquired concurrently by a new operation.

#### Scenario: Reload retires mesh outside publish gate

- **WHEN** `acporter reload` disables `[backends.omp-mesh]` or changes its `dir` while `omp-mesh-reader` is slow to exit
- **THEN** `Shared::live()` continues serving ACP requests without blocking on `join_reader()`

#### Scenario: Idle expiry races concurrent send

- **WHEN** `expire_idle` checks an idle link while a new `send` or `peers` enters that epoch
- **THEN** idle check and link removal occur atomically under `self.state` so the active operation is not torn down

#### Scenario: Stop prevents reload resurrection

- **WHEN** `Request::Reload` races `Backends::stop`
- **THEN** `Shared::reload` observes stopping state and never installs a new `OmpMesh`

#### Scenario: Receipt arrival races receipt deadline

- **WHEN** a positive receipt transitions a pending send to `Admitted` just as the receipt timer expires
- **THEN** `timeout_pending` sees the phase mismatch and lets `send` enter its full `wait_secs` reply wait instead of returning `no_reply` at 0 ms

## MODIFIED Requirements

### Requirement: Opt-in mesh backend

The daemon SHALL use the OMP mesh only when the trusted registry enables `[backends.omp-mesh]`, defaulting to disabled. Reload SHALL apply enablement and directory changes without restarting, and live catalog replies SHALL expose current mesh enablement to connected bridges.

#### Scenario: Default configuration

- **WHEN** the registry has no `backends.omp-mesh` table
- **THEN** the daemon opens no OMP connection, omits `peerMessaging` and keeps the existing tool list

#### Scenario: Enabled backend with OMP offline

- **WHEN** the backend is enabled and no OMP daemon is running
- **THEN** acporter starts and serves ACP operations normally
- **AND** a peer operation fails with `mesh_unavailable`

#### Scenario: Invalid configuration

- **WHEN** the table contains an unknown backend, unknown key or wrong value type
- **THEN** configuration check and reload reject it and keep the previous live configuration

#### Scenario: Disabled during a wait

- **WHEN** a reload disables the backend while a message waits
- **THEN** the link closes and the daemon refuses new peer operations on existing connections
- **AND** a started send without a receipt ends as `unconfirmed` with reason `disabled`
- **AND** an admitted send ends as `no_reply` with reason `disabled`

#### Scenario: Runtime directory changes

- **WHEN** a valid reload selects a different OMP directory
- **THEN** the daemon retires the old link and its waits as for disablement
- **AND** the next operation joins the new endpoint on demand without reusing the old roster

#### Scenario: Live bridge observes reload toggle

- **WHEN** `acporter reload` enables or disables `[backends.omp-mesh]` while a `stdio-bridge` stays connected
- **THEN** subsequent `tools/list` replies reflect the current catalog `peerMessaging` state without requiring a bridge restart

### Requirement: Workspace-scoped peer discovery

A peer list request SHALL return live peers in the requested canonical workspace, or its canonical subtree when a fleet sets `mesh_scope = "subtree"`. A peer's workspace SHALL be its runtime directory, else its project directory. Absent workspace returns all peers for unscoped CLI callers.

#### Scenario: Two workspaces

- **WHEN** peers run in workspaces A and B and a caller lists workspace A
- **THEN** the result contains only peers from A

#### Scenario: Peer moved to another directory

- **WHEN** a peer's runtime directory differs from its original project directory
- **THEN** workspace matching uses the runtime directory

#### Scenario: Operator list

- **WHEN** the operator runs `acporter peers --all`
- **THEN** the result includes peers from every workspace with their workspace labels

#### Scenario: Empty workspace

- **WHEN** the mesh is available and no peer matches
- **THEN** the list succeeds with zero peers

#### Scenario: Subtree fleet list

- **WHEN** a caller queries `mesh_peers` or `acporter peers --fleet NAME` on a fleet with `mesh = true` and `mesh_scope = "subtree"`
- **THEN** the result includes live peers in the canonical workspace and canonical subdirectories only

### Requirement: Stable peer addressing

A peer reference SHALL identify one OMP process and session in the latest observed live roster. The daemon SHALL re-resolve it immediately before sending and refuse non-matching references without substituting another peer.

#### Scenario: Process ID reused

- **WHEN** the original peer exits and another session receives the same process ID
- **THEN** a message to the old reference fails with `unknown_peer` and nothing is sent

#### Scenario: Session changed in place

- **WHEN** an OMP process switches to another session after the list
- **THEN** the old reference fails with `unknown_peer`

#### Scenario: Peer left the workspace

- **WHEN** a scoped caller uses the reference of a peer in another workspace
- **THEN** the daemon returns `unknown_peer` without confirming that the peer exists

#### Scenario: Protocol 3 routing limit

- **WHEN** OMP agent mesh protocol 3 routes solely by `toPid` and preserves `sessionId` across session resume
- **THEN** acporter checks only the latest observed live roster before sending and documents that in-flight switches, post-send PID reuse, or identical `(pid, sessionId)` recurrence cannot be prevented

### Requirement: Restricted mesh callers

The daemon SHALL refuse peer operations from its own workers. Named fleets SHALL receive mesh tools only when the fleet sets `mesh = true`. Explicit `default` fleet SHALL match omitted fleet behavior. Callers SHALL NOT message an OMP process that is their own ancestor.

#### Scenario: Nested worker

- **WHEN** a process inside an acporter-owned worker lists or messages peers
- **THEN** the daemon returns `nested_control` and opens no mesh link for that request

#### Scenario: Named fleet

- **WHEN** a session bridge runs with a named fleet that does not set `mesh = true`
- **THEN** its tool list omits `mesh_peers` and `mesh_send`
- **AND** a direct call fails with `mesh_forbidden` without leaking workspace or daemon internals

#### Scenario: Named fleet with mesh opt-in

- **WHEN** a session bridge runs with a named fleet that sets `mesh = true`
- **THEN** its tool list includes `mesh_peers` and `mesh_send` with descriptions matching the fleet's `mesh_scope`

#### Scenario: Message to the calling session

- **WHEN** an OMP session uses its session bridge to message itself
- **THEN** the daemon returns `self_peer` before sending

### Requirement: Mesh command and tool access

The CLI SHALL provide `peers` and `peer-send`, and the client library SHALL provide matching workspace and fleet calls (`peers_for_fleet`, `peer_send_for_fleet`). The bridge SHALL list `mesh_peers` and `mesh_send` only when mesh is enabled and permitted for its fleet. Missing workspaces SHALL fail locally.

#### Scenario: Missing workspace

- **WHEN** the bridge cannot resolve its workspace or a scoped CLI command cannot resolve its working directory
- **THEN** the caller fails locally with `invalid_workspace` before contacting the daemon
- **AND** MCP rejects attempts to supply a workspace or request all workspaces

#### Scenario: Catalog fallback

- **WHEN** hello advertises peer messaging but catalog discovery fails
- **THEN** the bridge returns only the four base session tools

#### Scenario: MCP message

- **WHEN** a host calls `mesh_send` with a valid reference and prompt
- **THEN** the result contains the outcome and the applicable reason or reply fields
- **AND** `rejected` and `unconfirmed` are failed tool results

#### Scenario: CLI exit status

- **WHEN** `acporter peer-send` ends
- **THEN** it exits with zero for `replied` and `no_reply`, and nonzero for `rejected` and `unconfirmed`
- **AND** JSON output includes the outcome for each started send
- **AND** preflight errors exit nonzero without fabricating a delivery outcome

#### Scenario: Older daemon

- **WHEN** a client connects to a daemon without `peerMessaging` or without `fleetMesh` for a fleet-scoped request
- **THEN** it reports that the operation is unsupported and writes no peer frame

#### Scenario: Existing session tools

- **WHEN** a mesh reference is passed to `acp_send` or `acp_close`
- **THEN** the existing unknown-handle behavior applies and no peer receives a message

#### Scenario: Daemon outage on fleet bridge is not masked

- **WHEN** the daemon is offline or times out during `mesh_peers` or `mesh_send` on a named fleet bridge
- **THEN** the bridge returns `daemon_unavailable` or `daemon_timeout` instead of `mesh_forbidden`
- **AND** `Unsupported` maps consistently across `mesh_peers` and `mesh_send`
