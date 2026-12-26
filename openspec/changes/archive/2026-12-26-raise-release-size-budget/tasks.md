# Tasks

Risk depth: MVP-light. This change affects release checks only.

## 1. Limit

- [x] 1.1 Set the limit to 3,500,000 in `release/inspect-elf.sh`, `release/accept.sh`, `crates/acporter/tests/release.rs` and `crates/acporter/tests/board_release.rs`, including record fields and messages. Verify that a search of `release` and `crates/acporter/tests` finds no active `3000000`, `3_000_000` or `3,000,000` limit.
- [x] 1.2 State the current limit in `docs/release.md` and `docs/live-board.md`. Verify that the diff leaves every historical `RELEASE_RECORD` and `BOARD_RECORD` line unchanged.

## 2. Verification

- [x] 2.1 Run `timeout 900 make build JOBS=2` and `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter`. Verify `limit=3500000` and `sizeTarget=met`.
- [x] 2.2 Copy the binary to a disposable path and pad the copies to 3,499,999 and 3,500,000 bytes. Run the inspection script on each and verify `met` and `missed`.
- [x] 2.3 Run the `release` and `board_release` tests, including ignored cases, with one test thread. Use the disposable manager wrapper with `ACP_RELEASE_EXE` set to the absolute path from 2.1. Compare both recorded byte counts with the inspected binary. Require size below 3,500,000 bytes and warm-status p95 below 1,000 microseconds, even if a test only reports a miss.
