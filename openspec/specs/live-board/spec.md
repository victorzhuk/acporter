# live-board Specification

## Purpose

A local operator can inspect live workers, broker traffic, findings and trends from a single terminal.

## Requirements

### Requirement: Live views and history

The board SHALL display connection state, sample age, scope worker counts, directional IPC and ACP traffic, and completed turns per minute. It SHALL show workers with resolved role and model, recent findings, and selectable historical trends. Main SHALL use continuous row highlighting and semantic styles with text labels for states and outcomes. Main findings SHALL cover the latest 60-minute window in the launch scope independently of History filters and pagination.

#### Scenario: Worker inspection

- **WHEN** a worker is waiting for permission
- **THEN** its row shows the waiting state and wait age, with role, model, and existing activity and resource columns as pane width permits
- **AND** the inspector exposes resolved identity, current timing, resource sample state, and last outcome

#### Scenario: Worker identity columns

- **WHEN** the Workers pane has space for role and model columns
- **THEN** `ROLE` shows the catalog agent or the published raw role when the agent is absent
- **AND** `MODEL` shows the published model label, with `-` for missing labels

#### Scenario: Finding inspection

- **WHEN** the operator focuses Findings and selects a finding
- **THEN** the inspector can display its detector, rule, severity, UTC timestamp, available attribution, and numeric evidence sorted by key

#### Scenario: Empty findings summary

- **WHEN** Main receives a successful empty findings result for the latest 60-minute window
- **THEN** the findings area shows a one-line summary and focus stays on Workers
- **AND** the findings list expands within available space when results arrive and becomes reachable with Tab or Shift-Tab

#### Scenario: Findings unavailable

- **WHEN** findings are loading or their feed fails
- **THEN** Main labels findings as loading or unavailable
- **AND** any displayed cached findings carry a stale indicator

#### Scenario: Human-readable header traffic

- **WHEN** the board renders header traffic
- **THEN** each directional IPC and ACP byte count uses `B` below 1,024 bytes and `KiB`, `MiB`, or `GiB` at higher magnitudes
- **AND** the header also shows directional frame counts when they fit

#### Scenario: Continuous row selection

- **WHEN** a worker row is selected in the Main table
- **THEN** the highlight spans the full selected row continuously across column spacing without unhighlighted gaps

#### Scenario: Main findings remain current during History inspection

- **WHEN** the operator changes the History workspace or source, or requests an older page, then returns to Main
- **THEN** Main continues to show recent findings for the launch scope
- **AND** Main retains its table filters and sort order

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

### Requirement: Scoped operator board

`acporter board` SHALL scope to the canonical launch workspace. `--all` SHALL include all workspaces served by the same user's daemon. With `workerControl` and a fresh snapshot, Main SHALL offer confirmed kill, interrupt, and message by ID on visible worker rows. The daemon SHALL enforce workspace scope. The board SHALL hide session handles and decline message-turn permissions with a visible note.

#### Scenario: Workspace boundaries

- **WHEN** two workspaces have live workers, history and findings
- **THEN** the default view exposes only the current workspace in every panel and detail query, and `--all` distinguishes both

#### Scenario: Separate MCP access

- **WHEN** the operator opens the all-workspace board
- **THEN** MCP status retains its workspace scope and exposes no reusable handles

#### Scenario: Kill confirmation

- **WHEN** the operator presses `k` on an eligible worker row in Main
- **THEN** the footer names the target worker ID and prompts for confirmation
- **AND** `y` sends one kill request for that worker and any other key cancels without sending a request
- **AND** the cancellation key performs no Main action, except that `q` and Ctrl-C quit

#### Scenario: Interrupt keeps the session

- **WHEN** the operator presses `i` on a selected worker during a turn
- **THEN** the turn ends as cancelled and the session remains available

#### Scenario: Message turn outcome

- **WHEN** the operator presses `m` and submits a nonempty message from the footer editor
- **THEN** the board sends one message request for the worker named in the editor
- **AND** Main shows the target and outcome, even if the inspector is hidden or focus changes
- **AND** if the worker requests permission, Main shows the decline even if the final outcome arrives on the same refresh

#### Scenario: No control target

- **WHEN** the operator presses `k`, `i`, or `m` on a controller header, in an empty table, or while Findings has focus
- **THEN** the board sends no request and starts no confirmation or editor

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

Unsent controls SHALL bind to the target worker ID, connection generation, and daemon instance. The board SHALL revalidate that binding against a fresh snapshot before sending. Disconnect, daemon instance change, or target loss SHALL invalidate unsent controls immediately. A new hello SHALL NOT restore controls before a fresh snapshot.

#### Scenario: Reconnect rejects stale kill

- **WHEN** the operator arms kill for instance A worker 9, reconnects to instance B worker 9, and presses `y`
- **THEN** the board sends no control frame
- **AND** a fresh selection of B worker 9 followed by confirmation sends exactly one approved action

#### Scenario: Editor keys

- **WHEN** the operator types `question` in the message editor and submits it
- **THEN** the board sends the full word exactly once
- **AND** printable characters belong to the editor, including Main shortcut keys such as `q` and `s`
- **AND** Esc cancels the editor, Enter on an empty buffer sends nothing, and Ctrl-C quits

#### Scenario: Refresh cannot retarget pending controls

- **WHEN** a refresh moves the target row while a kill confirmation or editor is open
- **THEN** the footer still names the original worker
- **AND** submission addresses that worker if it remains live in the same instance and connection generation
- **AND** if the worker disappears before submission or send, the board discards the action without sending it for any other worker

#### Scenario: No fresh snapshot

- **WHEN** a new hello arrives, or the latest snapshot request fails or returns invalid data
- **THEN** the board keeps controls disabled and discards unsent actions until a valid snapshot arrives

#### Scenario: Stale queued action

- **WHEN** a disconnect occurs with a control action, editor buffer, or queued command pending
- **THEN** the board discards it and cannot send it after a new hello or snapshot

#### Scenario: Late reply after daemon replacement

- **WHEN** a control reply arrives for a previous daemon instance or connection
- **THEN** it cannot replace the current worker's control notes or activity

### Requirement: Controller grouping

The daemon SHALL attribute each worker to a recognized host in the spawning connection's process ancestry. Snapshots SHALL expose that host in `workers[].controller`. The board SHALL group filtered workers under foldable controller headers when at least two buckets match. It SHALL support folding each group or all groups and preserve valid cursor and selection state. Unattributed workers SHALL appear in the `unknown` bucket. Zero or one matching bucket SHALL render without headers.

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

- **WHEN** only one controller bucket matches the current filters
- **THEN** the board shows no header and fold keys do not change the table

#### Scenario: Filtered controller counts

- **WHEN** a filter selects workers from several controller buckets
- **THEN** each header counts only the workers that match the filters, including folded members

#### Scenario: Safe controller names

- **WHEN** the daemon attributes a controller
- **THEN** its snapshot name contains no process ID, path, or session handle

### Requirement: Split inspector panel

Main SHALL show a live split inspector by default when the content area can fit both the list and the inspector. Auto layout prefers a right pane when width permits and a bottom pane when height permits. The inspector SHALL follow the row under the cursor in the focused list. The board SHALL keep the main lists and inspector contents reachable by keyboard, including at the minimum supported size.

#### Scenario: Default split and live tracking

- **WHEN** the board renders Main on a wide terminal with multiple workers
- **THEN** the inspector opens beside the workers table without requiring Enter
- **AND** moving the cursor immediately displays the selected worker's identity, bundle metadata, timing, resources, ACP traffic, tool counts and matching findings
- **AND** a controller header or empty list shows a neutral inspector state without displaying a hidden worker as the active target

#### Scenario: Show, hide, and flip split

- **WHEN** the operator presses `p` or `v` on Main
- **THEN** `p` toggles the split visibility preference and `v` switches between vertical (right) and horizontal (bottom) preferences
- **AND** the first `v` in Auto selects the opposite of the effective split, or right when Auto has no usable split
- **AND** an unavailable preferred split hides without losing its preference and returns when space permits

#### Scenario: Open a hidden inspector

- **WHEN** the operator presses Enter on a worker or finding while the split is hidden
- **THEN** the board restores the preferred split if it fits, or opens the temporary inspector if it cannot fit

#### Scenario: Narrow terminal fallback

- **WHEN** the terminal is resized to the minimum supported dimensions (`46x10` or `52x10` with `--all`)
- **THEN** the split hides automatically and Main keeps worker rows, `STATE`, `WAIT`, and the active control footer legible
- **AND** Enter on a worker or finding opens a temporary inspector in the content area when no split fits
- **AND** Esc returns to the list and preserves its selection
- **AND** Enter on a controller header still toggles that controller's fold

#### Scenario: Scroll inspector detail

- **WHEN** the inspector contents exceed the available height
- **THEN** Page Up and Page Down scroll the inspector and Up and Down continue to navigate the focused list on Main
- **AND** switching targets resets inspector scroll, while a refresh of the same target preserves its position within bounds

#### Scenario: Per-worker inspector telemetry

- **WHEN** the inspector renders a live worker
- **THEN** it displays that worker's ACP traffic, uptime, completed turns, last turn duration, tool call counts, and resolved identity and bundle metadata
- **AND** it uses an unavailable indicator for fields absent from an older daemon and distinguishes measured zero counts and confirmed false values

#### Scenario: Findings match the inspected worker

- **WHEN** recent findings cite the inspected worker and other workers, including a reused display ID from a previous daemon instance
- **THEN** the inspector lists only findings with trusted attribution to the inspected worker's display ID and current daemon instance
- **AND** findings without this attribution remain available in the main Findings list

### Requirement: Main board filtering and sorting

Main SHALL support cycling workspace (`w`, `--all` only), source (`s`), and state (`f`) filters. It SHALL toggle sort order with `o`, starting in ascending ID order. Main filters SHALL combine conjunctively and apply only to the Workers table. The board SHALL identify active filters and sort mode and preserve cursor identity across filter, sort, fold, and snapshot updates.

#### Scenario: Filter by source and state

- **WHEN** the operator cycles the source filter (`s`) or state filter (`f`) on Main
- **THEN** source cycles from All through the known source names in sorted order and state cycles through All, active, waiting, busy, and idle
- **AND** active includes waiting, busy, and starting, and busy excludes workers waiting for permission
- **AND** only rows matching all active filters enter the table, and header counts and findings continue to reflect the launch scope
- **AND** the table shows an empty-results state when no rows match, and returning all filters to All clears the restriction

#### Scenario: Workspace filter under --all

- **WHEN** the operator presses `w` on Main launched with `--all`
- **THEN** the filter cycles from All through known workspace keys in sorted order and back to All
- **AND** `w` is a no-op on a workspace-scoped board

#### Scenario: Sort toggle

- **WHEN** the operator presses `o` on Main
- **THEN** workers toggle between ascending ID order and priority order within each controller group or the flat table
- **AND** priority ranks workers waiting for permission first, then busy, starting, idle, and unknown states
- **AND** ties sort by most recent activity first, with missing activity last, then by ascending ID

#### Scenario: Filter and fold preserve a valid cursor

- **WHEN** a filter or refresh changes the visible workers
- **THEN** the board retains a visible selected worker by instance and display ID, or retains an existing header by controller name
- **AND** if selection disappears, the first visible waiting worker takes priority, followed by the first visible row
- **AND** an empty table clears selection
- **AND** folding a selected worker parks the cursor on its header
- **AND** unfolding restores the selected worker if it still matches the filters

### Requirement: Valid feed cursor continuation and dirty rendering

Main feed requests with a cursor SHALL omit `from`, `to` and `limit`. The board SHALL skip unchanged frames and adjust idle waits up to one second.

#### Scenario: Multi-page findings feed continuation

- **WHEN** the Main 60-minute findings feed returns a continuation `cursor`
- **THEN** the board sends the next feed request with that `cursor` and preserves scope and filters and omits `from`, `to` and `limit` on the wire
- **AND** pagination continues cleanly up to the feed page cap without causing `invalid_request` or dropping the daemon connection

#### Scenario: Dirty-driven terminal rendering and idle poll pacing

- **WHEN** no terminal event, resize, daemon reply, or displayed whole-second `stale_for`/`sample_age_ms` change occurs during a wake slice
- **THEN** the board skips redrawing the terminal frame
- **AND** `event::poll` waits `min(WAKE, next_due - now)` while requests are in-flight and `min(1s, next_due - now)` while idle
- **AND** key presses, resizes, and replies trigger a redraw before the next blocking wait
- **AND** the first frame renders immediately and an expired, ineligible timer cannot cause a busy loop

### Requirement: Board key help

The board SHALL open a scrollable help view with `?` from Main, History, and Attached peers. It SHALL list all keys by context and identify unavailable controls. Esc or `?` SHALL close help and restore the previous view and selection. Help text and docs SHALL match actual `q` and paste behavior during kill confirmation.

#### Scenario: Help at minimum size

- **WHEN** the operator presses `?` in a 46x10 terminal
- **THEN** all help entries are reachable with Up, Down, Page Up and Page Down

#### Scenario: Help from Attached peers

- **WHEN** the operator presses `?` while viewing Attached peers
- **THEN** Help opens and Esc or `?` restores Attached peers with its selection

#### Scenario: Action keys in help

- **WHEN** help is open and the operator presses `k`, `i` or `m`
- **THEN** the board sends no request and opens no confirmation or editor

#### Scenario: Question mark in text input

- **WHEN** a text editor is open and the operator presses `?`
- **THEN** the character enters the text

#### Scenario: Help during kill confirmation

- **WHEN** a kill confirmation is open and the operator presses `?`
- **THEN** the board cancels the confirmation without opening help

#### Scenario: Consistent kill-confirmation docs

- **WHEN** help, `keys.rs`, `docs/live-board.md`, and `README.md` describe kill confirmation
- **THEN** they consistently state that plain `q` quits outside editors (including kill confirmation) and bracketed paste during kill confirmation is ignored

### Requirement: Contextual footer

The footer SHALL show key hints that apply to the current view, focus and selection. Confirmation prompts, control results and active filters SHALL take precedence over hints. The board SHALL omit whole hints that do not fit. It SHALL show `? help` whenever help is available and no confirmation or editor owns the footer.

#### Scenario: Worker selected

- **WHEN** an eligible worker is selected and width permits
- **THEN** the footer shows the interrupt, message and kill keys

#### Scenario: Findings focused

- **WHEN** Findings has focus
- **THEN** the footer omits worker action keys

#### Scenario: Narrow footer

- **WHEN** hints exceed the footer width
- **THEN** no hint is cut in the middle and `? help` remains visible

### Requirement: Worker text filter

Main SHALL open a text filter with `/`. It SHALL match a case-insensitive substring in worker ID, source, state, role, agent, model, controller and workspace label. The text filter SHALL combine with all other Main filters. It SHALL NOT affect header totals, Findings or History.

#### Scenario: Live filtering

- **WHEN** the operator types in the text filter
- **THEN** the table updates for each edit and shows matching and total worker counts

#### Scenario: Keep or cancel

- **WHEN** the operator presses Enter or Esc in the text filter
- **THEN** Enter keeps the new text and Esc restores the text that applied before editing

#### Scenario: Cancel a filter with no matches

- **WHEN** an edit hides every worker and the operator presses Esc
- **THEN** the previous filter, match count and previously selected worker return if that worker still matches
- **AND** the board sends no worker control

#### Scenario: Shortcut characters

- **WHEN** the operator types `k`, `q` or `/` in the text filter
- **THEN** the characters enter the filter and start no action

#### Scenario: Clear filters

- **WHEN** the operator presses `c` on Main
- **THEN** the board clears text, workspace, source and state filters and preserves sort order and a valid selection

### Requirement: Direct list navigation

Main SHALL use Home and End to select the first and last row in the focused list. `n` SHALL select the next visible worker that waits for permission and wrap at the end. On a finding with an exact live worker reference, `g` SHALL select that worker.

#### Scenario: Next waiting worker

- **WHEN** several visible workers wait and the operator presses `n` repeatedly
- **THEN** selection visits each waiting worker in table order and then wraps

#### Scenario: No waiting worker

- **WHEN** no visible worker waits and the operator presses `n`
- **THEN** selection does not change and the footer reports that no visible worker waits

#### Scenario: Finding worker hidden

- **WHEN** the operator presses `g` for a live worker hidden by a filter or fold
- **THEN** selection does not change and the footer states why the worker is hidden

#### Scenario: Finding from an old daemon instance

- **WHEN** a finding references another daemon instance or a closed worker
- **THEN** `g` selects no worker, even if its display ID is in use

### Requirement: Visible scroll position

The board SHALL show scroll position when a worker list, finding list, inspector or help view exceeds its area. The indicator SHALL NOT hide `STATE`, `WAIT` or a control prompt.

#### Scenario: Overflowing worker list

- **WHEN** the worker list exceeds the visible rows
- **THEN** the pane shows the selected position relative to the full list

#### Scenario: Content fits

- **WHEN** all content fits its pane
- **THEN** the pane shows no scroll indicator

### Requirement: Safe message editing

The message editor SHALL support Left, Right, Home, End, Backspace and Delete at extended grapheme boundaries. It SHALL accept multiline bracketed paste without submitting. Enter SHALL submit the complete text once. The editor SHALL keep the cursor visible, name its target and show line and byte counts.

#### Scenario: Paste during kill confirmation

- **WHEN** a bracketed paste contains `y` while a kill confirmation is active
- **THEN** the board sends no kill request

#### Scenario: Multiline paste

- **WHEN** the operator pastes text that contains line breaks
- **THEN** the editor retains the line breaks and sends nothing until a separate Enter key

#### Scenario: Paste outside an editor

- **WHEN** pasted text contains Main shortcut characters and no editor is open
- **THEN** the board ignores the paste and starts no action

#### Scenario: Control characters in paste

- **WHEN** pasted text contains control characters other than line breaks and tabs
- **THEN** the editor removes them before display or submission

#### Scenario: Wide characters

- **WHEN** the operator edits text with combining or double-width characters
- **THEN** cursor movement and deletion keep valid characters and the visible cursor matches the edit position

### Requirement: Color-independent display

The board SHALL emit no foreground or background color when `NO_COLOR` is present and not empty. Bold and reverse styles MAY remain. State, severity, selection, focus and staleness SHALL remain distinguishable without color. Color output SHALL use terminal palette colors.

#### Scenario: Color disabled

- **WHEN** the board starts with `NO_COLOR=1`
- **THEN** its output contains no color sequence and the selected row and focused pane remain identifiable

#### Scenario: Empty variable

- **WHEN** `NO_COLOR` is set to an empty value
- **THEN** the board uses its normal colors

### Requirement: History value context

Each History series SHALL show its peak and values for the latest displayed minute with units beside its chart when width permits. Missing coverage SHALL remain distinct from zero.

#### Scenario: Missing latest minute

- **WHEN** the latest minute has no coverage
- **THEN** its value shows as unavailable instead of zero

#### Scenario: No covered minutes

- **WHEN** no displayed minute has coverage for a series
- **THEN** both peak and latest show as unavailable

#### Scenario: Narrow History

- **WHEN** peak and latest values do not fit beside a legible chart
- **THEN** the chart remains visible and the board omits these values

### Requirement: Responsive connection attempts

The board SHALL process keys and resize events while it connects or waits for the daemon handshake. A pending attempt SHALL NOT delay quit. A result from an abandoned attempt SHALL NOT change board state.

#### Scenario: Stalled handshake

- **WHEN** the daemon accepts a connection and sends no hello reply
- **THEN** the board handles resize and quit within 250 milliseconds
- **AND** the attempt ends at its existing connection deadline

### Requirement: Terminal recovery after failure

The board SHALL restore terminal input mode, screen, cursor and paste mode after a panic or a failure during any startup step. The failure message SHALL appear on the normal screen.

#### Scenario: Panic while active

- **WHEN** the board panics after it enters the alternate screen
- **THEN** the terminal is usable and the panic message is visible after exit

#### Scenario: Partial startup failure

- **WHEN** raw mode starts and a later startup step fails
- **THEN** the board restores the original input mode and exits with status 1

### Requirement: Attached peer view

The board SHALL open an Attached peers view with `a` when the daemon advertises `peerMessaging`. The view SHALL show available status, workspace label, title, activity age and subagent count. It SHALL follow the board's launch scope. Peers SHALL NOT appear in worker rows or worker totals.

#### Scenario: Scoped peers

- **WHEN** peers run in two workspaces and the board uses its default scope
- **THEN** the view shows only peers in the launch workspace
- **AND** a board started with `--all` shows both workspaces

#### Scenario: Backend unavailable

- **WHEN** the daemon does not advertise `peerMessaging`
- **THEN** the footer omits the peer key and pressing `a` sends no request

#### Scenario: Empty list or initial failure

- **WHEN** the first list succeeds without peers or fails before any rows arrive
- **THEN** the view shows an empty state for success and a readable error for failure
- **AND** neither state permits messaging

#### Scenario: Peer navigation

- **WHEN** the operator selects a peer with Up or Down and a refresh reorders the rows
- **THEN** the selection follows the same reference and duplicate titles have distinct labels
- **AND** a row without a reference cannot open the editor

#### Scenario: Minimum size

- **WHEN** the terminal has the minimum supported size
- **THEN** the view keeps the peer status, a distinguishing label and the message prompt visible

#### Scenario: Return to Main

- **WHEN** the operator presses Esc in the peer view
- **THEN** Main returns with its previous selection, filters and focus

### Requirement: Peer list freshness

The board SHALL request peers when the view opens and every five seconds while it stays open. It SHALL stop requests when the view closes. A failed or disconnected request SHALL mark cached peers stale and disable messaging until a valid list arrives.

#### Scenario: Mesh fails while open

- **WHEN** a peer request fails after an earlier success
- **THEN** the view keeps the last rows with a stale label and a readable error
- **AND** worker data and controls continue to work

#### Scenario: Late refresh

- **WHEN** a list response arrives after the view closes and reopens or the daemon reconnects
- **THEN** the board ignores the old response and requires a fresh list before enabling messages

#### Scenario: View closed

- **WHEN** the operator leaves the peer view with no message pending
- **THEN** the board sends no more peer requests

### Requirement: Peer message control

`m` SHALL open the message editor for a fresh, addressable peer. An unsent message SHALL bind to that peer reference and daemon connection generation. Submission SHALL send at most one request. The view SHALL provide no kill, interrupt or permission action for peers. Post-reconnect snapshots SHALL confirm the new daemon instance without dropping a live matching-generation peer send. `peer_status_lines` SHALL show `peers.error` or `connect_error` alongside `disconnect_warning`.

#### Scenario: Reconnect does not drop live peer send

- **WHEN** the board reconnects to a restarted daemon, receives `Peers` before the first `Snapshot`, and sends a peer message on the new connection generation
- **THEN** the first post-reconnect `Snapshot` adopts the new `instance` (`instance_confirmed = true`) instead of dropping `link.peer_send` and showing a false `UNCONFIRMED_WARNING`

#### Scenario: Disconnect warning does not mask active errors

- **WHEN** `disconnect_warning` is present while `peers.error` or `connect_error` is active
- **THEN** `peer_status_lines` renders both lines so the underlying error remains visible

#### Scenario: Selection changes during editing

- **WHEN** the peer list changes while the editor is open
- **THEN** the message still targets the named peer or is discarded if that peer disappears

#### Scenario: Stale editor

- **WHEN** a refresh fails or the daemon disconnects during editing
- **THEN** the board discards the draft and Enter sends nothing, even after recovery

#### Scenario: Delivery outcomes

- **WHEN** a peer message ends
- **THEN** the board shows whether the peer replied, accepted without reply, refused, or may have received it
- **AND** an `unconfirmed` result warns against an automatic repeat

#### Scenario: Long reply

- **WHEN** a peer returns a multiline reply
- **THEN** the operator can scroll the sanitized reply in the peer detail pane

#### Scenario: Worker keys in peer view

- **WHEN** the operator presses `k` or `i` in the peer view
- **THEN** the board sends no request

### Requirement: Independent peer waits

A pending peer message SHALL NOT block worker controls or board input. The board SHALL allow one pending peer message. Closing the board SHALL stop its wait without claiming to retract the message.

#### Scenario: Kill during peer wait

- **WHEN** a peer message waits for a reply and the operator confirms a worker kill on Main
- **THEN** the board sends the kill request immediately

#### Scenario: Leave during a wait

- **WHEN** the operator returns to Main after sending and the reply arrives on the same connection
- **THEN** the peer view shows the result for the original target when reopened without another send

#### Scenario: Lost connection during a send

- **WHEN** the connection drops after submission but before the board receives the outcome
- **THEN** the board warns that delivery is uncertain, clears cached reply text and never resends

#### Scenario: Second peer message

- **WHEN** one peer message is pending and the operator tries to open another peer message
- **THEN** the board reports that a peer message is pending and sends nothing

### Requirement: Sanitized error display and signal-safe terminal exit

The board SHALL sanitize and bound all daemon and connection error codes and messages before rendering. External `SIGTERM`, `SIGINT`, and `SIGHUP` signals SHALL exit cleanly through `Screen::drop` so terminal state is restored.

#### Scenario: Escape or bidi sequence in error message

- **WHEN** `connect_failed`, `snapshot_refused`, `feed_fault`, or `page_fault` receives ESC, OSC, CSI, `\r`, `\n`, or bidi characters
- **THEN** `clean()` / `clean_bounded()` strips unsafe sequences before any view renders the string

#### Scenario: External termination restores terminal

- **WHEN** `acporter board` receives `SIGTERM`, `SIGINT`, or `SIGHUP` while active
- **THEN** the signal handler trips clean shutdown, `Screen::drop` restores raw mode, alternate screen, bracketed paste, and cursor, and the process exits cleanly

### Requirement: Full frame draining and modal footer isolation

`Link::drain` SHALL drain every queued frame per in-flight `Op` until empty or terminal per wake cycle and handle `op.decide` failures explicitly. Footer shortcut hints SHALL NOT leak inapplicable Main, Peers, or History hints while a confirmation, editor, or text filter is active.

#### Scenario: Burst of 256 updates drains in one cycle

- **WHEN** a `Message` turn queues updates followed by `Permission` and `Ok`
- **THEN** `Link::drain` drains the full queue immediately without waiting 250 ms per frame, declines permissions promptly, and clears `control` on `Ok`

#### Scenario: Modal prompts hide conflicting hints

- **WHEN** kill confirmation (`k`), message editor (`m`), or text filter (`/`) is open
- **THEN** the footer omits inapplicable Main/Peers/History hints (`no_modal(model)`)

### Requirement: Header viewport, minimum height, History errors, and staged feed

`render_workers` SHALL keep controller headers past the viewport scrolled into view. Minimum terminal heights (`46x10`, `52x10`) SHALL preserve at least one worker row when 2 status lines and empty findings coincide. History SHALL display `page_error`, loading, malformed-page errors, and offline/stale status, and guard single-use cursors against duplicate `PageUp`/`Left`. Main feed refreshes SHALL stage multi-page results until completion or cap with per-request deadlines.

#### Scenario: Controller header below viewport remains visible

- **WHEN** `worker_cursor` lands on a controller header at or below `viewport`
- **THEN** `render_workers` computes scroll offset from `worker_cursor` so the header stays visible instead of resetting to row 0

#### Scenario: Minimum height with two status lines and empty findings

- **WHEN** a `46x10` terminal shows two status lines and empty findings
- **THEN** Workers keeps all 4 rows (showing at least one worker row) instead of shrinking to `viewport = 0`

#### Scenario: History error and offline display plus single-use cursor guard

- **WHEN** a History request fails, returns malformed data, disconnects, or the user presses `PageUp`/`Left` twice before reply
- **THEN** History displays the sanitized error or offline/stale indicator and ignores the duplicate navigation while `pending_page` is true

#### Scenario: Multi-page feed refresh preserves visible findings

- **WHEN** a 10 s Main findings refresh starts page 1 while the operator views page 2
- **THEN** pages accumulate in a staging buffer, active continuations take priority over new refreshes, and stalled feed/page requests time out cleanly
