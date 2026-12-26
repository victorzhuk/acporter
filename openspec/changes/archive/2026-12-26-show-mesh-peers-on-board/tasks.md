# Tasks

Risk depth: existing-service-strict. Prerequisites: `add-omp-mesh-backend` and `enhance-board-operator-ux`.

Use the fake OMP daemon, disposable workspaces and pseudo-terminals. Do not connect to the user's OMP daemon or desktop session.

## 1. Peer View

- [x] 1.1 Add bounded parsing and peer view state in `board/data.rs` and `board/model.rs`. Verify missing optional fields, invalid records, duplicate titles and hostile text.
- [x] 1.2 Add the `a` view, navigation and capability gate. Verify scoped and `--all` lists, empty and failed initial lists, navigation after reorder, unaddressable peers, both minimum sizes, Esc restoration and an older daemon.
- [x] 1.3 Add visible-only refresh. Verify request times with the fake daemon, no polls after leaving, ignored late responses after reopening, and stale rows after a mesh failure while worker updates continue.

## 2. Peer Messages

- [x] 2.1 Bind the message editor to the peer reference, connection generation and daemon instance. Verify list movement, peer loss, failed refresh, disconnect, reconnect and exactly one submission.
- [x] 2.2 Add the independent pending slot. Verify a worker kill sends while a peer reply waits, and a second peer message is refused locally. Leave and reopen the view during a wait. Check result ownership, uncertain delivery after disconnect and no replay.
- [x] 2.3 Render every delivery outcome and scrollable replies. Verify multiline, 128 KiB, truncated and hostile replies. Verify no title or message text enters retained telemetry.
- [x] 2.4 Add the view to shared help, the contextual footer and `docs/live-board.md`. Verify `k` and `i` are absent and send nothing.

## 3. Integration Verification

- [x] 3.1 Build the final musl candidate with `timeout 900 make build JOBS=2` before testing. Run the `board`, `board_live`, `board_release` and mesh end-to-end tests, including ignored cases, with one test thread. Verify that existing worker totals and controls do not change.
- [x] 3.2 Run `timeout 900 make test JOBS=2`, workspace clippy and format checks. Verify success.
- [x] 3.3 Inspect the same candidate with `release/inspect-elf.sh`. Record the size difference and verify the release limit and warm-status limit.
- [x] 3.4 Capture 52x10 and 140x40 pseudo-terminal frames with peers and workers present. Review labels, status and message prompts for clear ownership.
