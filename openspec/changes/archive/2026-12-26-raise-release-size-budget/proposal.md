# Proposal

## Why

The latest local release build is 2,990,912 bytes against a 3,000,000-byte limit. The planned mesh backend and board work cannot fit in the remaining 9,088 bytes. Size-tuned compiler settings are already active.

## What Changes

- Raise the stripped release binary limit to 3,500,000 bytes.
- Apply the same limit in the release tests, the ELF inspection script and the acceptance report.
- Keep the measured byte count in each report.
- Keep the one-millisecond warm-status limit.
- Keep historical acceptance records as they were measured.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `verified-linux-release`: the size limit in the Performance evidence requirement changes from 3,000,000 to 3,500,000 bytes.

## Impact

- `release/inspect-elf.sh` and `release/accept.sh`
- `crates/acporter/tests/release.rs` and `crates/acporter/tests/board_release.rs`
- `docs/release.md` and `docs/live-board.md`
- No runtime code or dependency change
