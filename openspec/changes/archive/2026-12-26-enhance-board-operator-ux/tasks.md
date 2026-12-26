# Tasks

Risk depth: existing-service-strict. Prerequisites: `raise-release-size-budget` and `restructure-board-modules`.

Pseudo-terminal scenarios are the primary gate. They use isolated daemons and pseudo-terminals. Do not open or control a desktop window.

## 1. Terminal and Connection Safety

- [x] 1.1 Add staged terminal cleanup and a panic hook in `board/terminal.rs`. Verify normal exit, Ctrl-C, panic and failure at each startup step in a pseudo-terminal by comparing input mode, screen, cursor and paste mode.
- [x] 1.2 Move connection attempts off the input thread with attempt numbers. Verify resize and quit within 250 milliseconds against a socket that never sends hello, and verify a late result changes no state.

## 2. Help and Footer

- [x] 2.1 Add the shared key table and `?` help view. Verify every handled key appears, all entries are reachable at 46x10 and 52x10, and action keys send no request while help is open.
- [x] 2.2 Build the contextual footer from the same table. Verify worker, header, empty, Findings, History, offline, confirmation and editor states at minimum and wide sizes.
- [x] 2.3 Update `docs/live-board.md` and offline board help. Verify their key lists against the shared table.

## 3. Search and Navigation

- [x] 3.1 Add the text editor primitive with grapheme cursor movement, insertion and deletion. Verify ASCII, combining, emoji and double-width text, including cursor column.
- [x] 3.2 Add `/`, live match counts and `c`. Verify all searched fields, combination with other filters, Enter, Esc after zero matches, restored counts and selection, and shortcut characters through a pseudo-terminal.
- [x] 3.3 Add Home, End, `n` and `g`. Verify wrapping, controller headers, folds, hidden workers, old daemon instances and reused worker IDs.
- [x] 3.4 Add scroll indicators for lists, inspector and help. Verify overflow by one row, exact fit and both minimum sizes. Document the new navigation keys.

## 4. Message Editor

- [x] 4.1 Use the shared editor for messages and enable bracketed paste. Verify multiline paste, a separate submit, hostile characters, ignored paste on Main and during kill confirmation and exactly one request.
- [x] 4.2 Repeat all existing pending-control scenarios with an edited multiline message. Verify refresh, target loss and reconnect never change the target or send stale text. Document paste behavior and its terminal requirement.

## 5. Display

- [x] 5.1 Add named palette roles and `NO_COLOR`. Verify set, empty and absent values, no color bytes when disabled, and distinct selection, focus, stale and severity cues.
- [x] 5.2 Add the waiting count and History peak and latest values. Verify a missing latest minute, a fully uncovered window, measured zero, units and narrow layouts. Update `docs/live-board.md`.
- [x] 5.3 Compare `layout-cache` on and off with 1, 32 and 200 workers. Record size, draw p95 and idle CPU time. Keep the feature only under the rule in design.md.

## 6. Integration Verification

- [x] 6.1 Run `timeout 900 make build JOBS=2` before the release tests. Run the full `board`, `board_live` and `board_release` suites, including ignored cases, with one test thread. Verify every original key and safety assertion still passes.
- [x] 6.2 Run `timeout 900 make test JOBS=2`, workspace clippy and format checks. Verify success.
- [x] 6.3 Run the ELF inspection script on the candidate tested in 6.1. Record the size difference. Verify the release limit and one-millisecond warm-status limit.
- [x] 6.4 Capture 46x10, 80x24 and 140x40 pseudo-terminal frames with color on and off. Review them for hierarchy, clipping and readable state labels.
