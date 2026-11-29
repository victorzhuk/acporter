## REMOVED Requirements

### Requirement: Read-only scoped board

**Reason**: The scoped board now supports explicit operator controls.
**Migration**: Use the same board command. Older daemons retain the read-only view.

## ADDED Requirements

### Requirement: Scoped operator board

`acporter board` SHALL scope to the canonical launch workspace. `acporter board --all` SHALL include all workspaces served by the same user's daemon. The board SHALL offer confirmed kill, interrupt, and message by snapshot worker ID only with `workerControl`. The daemon SHALL enforce workspace scope. The board SHALL NOT display session handles. It SHALL decline message-turn permissions and show a note.

#### Scenario: Workspace boundaries

- **WHEN** two workspaces have live workers, history and findings
- **THEN** the default view exposes only the current workspace in every panel and detail query, and --all distinguishes both

#### Scenario: Separate MCP access

- **WHEN** the operator opens the all-workspace board
- **THEN** MCP status retains its workspace scope and exposes no reusable handles

#### Scenario: Kill confirmation

- **WHEN** the operator requests kill in worker detail
- **THEN** `y` closes that worker and any other key cancels without sending a request

#### Scenario: Interrupt keeps the session

- **WHEN** the operator interrupts a worker during a turn
- **THEN** the turn ends as cancelled and the session remains available

#### Scenario: Message turn outcome

- **WHEN** the operator submits a message from worker detail
- **THEN** the board shows the turn outcome and declines any permission request with a visible note

#### Scenario: Cross-workspace control refused

- **WHEN** a scoped control request names a worker from another workspace
- **THEN** the daemon returns `unknown_worker` without changing that session

#### Scenario: Older daemon hides controls

- **WHEN** the daemon hello omits `workerControl`
- **THEN** the board hides the controls and sends no control requests for their keys

#### Scenario: Handle privacy

- **WHEN** the operator inspects or controls a worker
- **THEN** neither its snapshot row nor the board exposes the session handle

### Requirement: Fresh board controls

Each pending detail action, kill confirmation, editor buffer, and queued command SHALL bind to the current connection generation and fresh snapshot instance. Disconnect SHALL immediately invalidate these controls. A new hello SHALL NOT restore controls before a fresh snapshot. Stale actions SHALL be discarded even if a worker number recurs.

#### Scenario: Reconnect rejects stale kill

- **WHEN** the operator arms kill for instance A worker 9, reconnects to instance B worker 9, and presses `y`
- **THEN** the board sends no control frame
- **AND** a fresh selection of B worker 9 followed by confirmation sends exactly one approved action

#### Scenario: Editor keys

- **WHEN** the operator types `question` in the message editor and submits it
- **THEN** the board sends the full word exactly once
- **AND** printable `q` belongs to the editor, Esc cancels the editor, and Ctrl-C quits

#### Scenario: Stale queued action

- **WHEN** a disconnect occurs with a detail action, editor buffer, or queued command pending
- **THEN** the board discards it and cannot send it after a new hello or snapshot

### Requirement: Controller grouping

The daemon SHALL attribute each worker to a recognized host in the spawning connection's process ancestry and expose it as `workers[].controller` in snapshots. With two or more distinct controller buckets, the board SHALL group workers under foldable headers and support folding each group or all groups. The board SHALL preserve valid cursor and selection state across folds and snapshot refreshes. Unattributed workers SHALL use the `unknown` bucket. A single bucket SHALL render as a flat table.

#### Scenario: Multiple controllers

- **WHEN** workers come from two recognized controllers
- **THEN** each controller has a separate header and its workers appear below it

#### Scenario: Fold and unfold

- **WHEN** the operator folds a selected worker's group and later unfolds it
- **THEN** the fold hides member rows while retaining the count, and unfolding restores rows and selection

#### Scenario: Unknown controller

- **WHEN** attribution is unavailable and other controller groups exist
- **THEN** the board groups the unattributed workers under `unknown` after the named groups

#### Scenario: Single controller

- **WHEN** a snapshot contains only one controller bucket
- **THEN** the board shows no header and fold keys do not change the table

#### Scenario: Safe controller names

- **WHEN** the daemon attributes a controller
- **THEN** its snapshot name contains no process ID, path, or session handle
