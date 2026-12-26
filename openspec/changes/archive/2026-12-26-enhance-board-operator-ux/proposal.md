# Proposal

## Why

Operators must remember about twenty board keys because the footer omits several of them and cuts long text. Finding one worker requires cycling through filters. The message editor can only append and delete at the end, and a stalled handshake can block input for two seconds.

## What Changes

- Add a `?` help view and a footer that shows the keys available in the current context.
- Add a `/` text filter, a clear-filters key and visible match counts.
- Add Home, End, next-waiting-worker and finding-to-worker navigation.
- Show scroll position in lists and the inspector.
- Add cursor movement and safe multiline paste to the message editor.
- Show the peak and latest value for each History series.
- Honor `NO_COLOR` and keep every state readable without color.
- Keep input responsive while the board connects.
- Restore the terminal after a panic or partial startup failure.

All existing keys, minimum sizes and control-safety rules stay in place.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `live-board`: add help, search, navigation, editing, accessibility, responsiveness and terminal recovery requirements.

## Impact

- Depends on `restructure-board-modules` and `raise-release-size-budget`.
- `crates/acporter/src/board/`, board tests, `docs/live-board.md` and board help text.
- No IPC change or required dependency. The existing `ratatui` version provides the needed widgets.
- Mouse input, configurable keys and custom themes are outside this change.
