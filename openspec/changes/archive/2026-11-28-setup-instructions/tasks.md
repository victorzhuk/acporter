## 1. Setup instructs and verifies

- [x] 1.1 `acporter setup <HOST>` prints the registration and `--verify` proves it for Pi, Codex, omp, dsh and agy. Remove the write path and `--dry-run`.
- [x] 1.2 Cover the instruction, the refused states and the five-host verification in `tests/setup.rs`. Move `tests/nested.rs` and `tests/install.rs` to written fixtures.
- [x] 1.3 Document the flow in `docs/host-registration.md`, `docs/release.md` and the README.

## 2. Developer workflow

- [x] 2.1 Add the Makefile targets build, clean, test, properties and install, and verify each.
- [x] 2.2 Write the README.

`make test` ran the workspace tests and propagated the board resize test failure. The same test failed on the unchanged base revision (`981dab2`). The other Makefile targets passed.

## 3. Property tests

- [x] 3.1 Add `ephyra` as a dev-dependency and properties for IPC framing, varints, range coalescing and civil time.
