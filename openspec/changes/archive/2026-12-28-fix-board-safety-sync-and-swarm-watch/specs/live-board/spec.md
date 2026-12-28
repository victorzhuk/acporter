# Spec Delta

## ADDED Requirements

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

## MODIFIED Requirements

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
