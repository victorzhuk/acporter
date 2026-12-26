# Spec Delta

## ADDED Requirements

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

`m` SHALL open the message editor for a fresh, addressable peer. An unsent message SHALL bind to that peer reference and daemon connection. Submission SHALL send at most one request. The view SHALL provide no kill, interrupt or permission action for peers.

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
