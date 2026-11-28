# live-board Specification

## Purpose

A local operator can inspect live workers, broker traffic, findings and trends from a single terminal.

## Requirements

### Requirement: Read-only scoped board

The executable SHALL provide acporter board for the canonical launch workspace and acporter board --all for all workspaces served by the same user's daemon. Board identifiers SHALL grant no session control.

#### Scenario: Workspace boundaries

- **WHEN** two workspaces have live workers, history and findings
- **THEN** the default view exposes only the current workspace in every panel and detail query, and --all distinguishes both

#### Scenario: Separate MCP access

- **WHEN** the operator opens the all-workspace board
- **THEN** MCP status retains its workspace scope and exposes no reusable handles

### Requirement: Live views and history

The board SHALL display connection state and sample age, worker counts, per-link directional traffic, completed turns per minute, individual worker state, recent findings and selectable historical trends.

#### Scenario: Worker inspection

- **WHEN** a worker is waiting for permission
- **THEN** its row shows source, state, age, last activity, CPU and memory when available, and selection exposes wait age and last outcome

#### Scenario: Finding inspection

- **WHEN** the operator selects a finding and presses Enter
- **THEN** the detail shows the detector, rule, timestamp and numeric evidence

#### Scenario: Trend inspection

- **WHEN** the operator selects workspace and source history across a daemon restart
- **THEN** the chart preserves retained minute aggregates and distinguishes missing intervals from zero activity

#### Scenario: Late history page

- **WHEN** the operator changes workspace or source while a page request is pending
- **THEN** the board discards results for the previous selection even if they arrive after the new results

### Requirement: Terminal behavior

The board SHALL keep state and wait age legible on narrow screens, convey status in text, and restore the terminal on normal exit, handled interrupt and recoverable failure.

#### Scenario: Offline and reconnect

- **WHEN** the daemon disconnects and later returns
- **THEN** the board marks cached values stale, reconnects with bounded backoff, and replaces expired live rows with a fresh snapshot

#### Scenario: Resize and exit

- **WHEN** the operator resizes a pseudo-terminal to a narrow width, then quits or interrupts the board
- **THEN** state and wait age remain visible at supported widths and the terminal regains its original input mode, screen and cursor
