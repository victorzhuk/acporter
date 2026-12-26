# Proposal

## Why

After the mesh backend lands, the operator must leave the board to find or message an OMP peer. A combined view of owned workers and attached peers is useful only if it keeps their different controls clear.

## What Changes

- Add an Attached peers view that opens with `a`.
- Show peer status, workspace, title, activity age and subagent count.
- Send one message to the selected peer and show its delivery outcome.
- Keep peers out of the Workers table, worker counts, kill, interrupt and resource views.
- Request peers only while the view is open.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `live-board`: add the peer view and its message-only control.

## Impact

- Depends on `add-omp-mesh-backend` and `enhance-board-operator-ux`.
- `crates/acporter/src/board/`, board tests and `docs/live-board.md`.
- Uses the existing `peers` and `peer-send` IPC operations. No new daemon operation is needed.
