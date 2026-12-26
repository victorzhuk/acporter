# Proposal

## Why

The live board is one 5,979-line file. Its model has about 70 fields that mix daemon data, connection timers, input state and layout. Drawing a frame also changes key-handling state through `Cell` fields. New views and operator features would make this harder to change and test safely.

## What Changes

- Split the board into terminal, daemon link, data, state, update and view modules.
- Group the model by connection, live data, Main view, History view and pending control.
- Compute layout from the model and terminal size, then draw without changing state.
- Define worker columns once for headers, widths and cells.
- Move inline colors and styles to named roles in one module.
- Keep `ratatui` 0.30.2 with its crossterm backend and the current synchronous event loop.

Keys, layout, text, colors, timing, requests and terminal behavior stay the same.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. Observable behavior stays the same, so the change sets `skip_specs: true`.

## Impact

- `crates/acporter/src/board.rs` becomes `crates/acporter/src/board/`.
- Inline tests move with their code. Pseudo-terminal, live and release tests keep their assertions.
- No IPC, CLI, configuration, documentation or dependency change.
- `enhance-board-operator-ux` and `show-mesh-peers-on-board` depend on this change.
