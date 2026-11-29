## REMOVED Requirements

### Requirement: Read-only scoped board

**Reason**: The scoped board now supports explicit operator controls.
**Migration**: Use the same board command. Older daemons retain the read-only view.

## ADDED Requirements

### Requirement: Scoped operator board

The board SHALL offer confirmed kill, interrupt, and message commands by snapshot worker ID. It SHALL hide controls unless the daemon advertises `workerControl`. The daemon SHALL restrict scoped requests to the launch workspace. The board SHALL never display session handles. It SHALL decline message-turn permission requests and show a note.

#### Scenario: Workspace boundaries

- **WHEN** two workspaces have live workers, history, and findings
- **THEN** the default view exposes only the launch workspace in every panel and detail query, and `--all` distinguishes both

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
