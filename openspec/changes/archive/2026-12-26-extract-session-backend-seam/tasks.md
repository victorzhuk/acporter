# Tasks

Risk depth: existing-service-strict. Existing tests are the acceptance contract. Do not change their assertions.

## 1. Baseline

- [x] 1.1 Run `timeout 900 make test JOBS=2` and the ignored `daemon`, `bridge`, `access` and `nested` tests with one test thread and disposable state. Record pass counts and any test that already fails in the change notes.
- [x] 1.2 Run `timeout 900 make build JOBS=2` and `./release/inspect-elf.sh target/x86_64-unknown-linux-musl/release-musl/acporter`. Record the exact byte count in the change notes.

## 2. Module Split

- [x] 2.1 Move `daemon.rs` into `daemon/mod.rs` and `daemon/connection.rs` with their inline tests. Verify with `cargo test --locked -j 2 -p acporter daemon -- --test-threads=2` and a move-aware diff that shows no logic edits.
- [x] 2.2 Move spawn, send, close, status, cancel, worker control, unclaimed-handle claims and the IPC turn sink into `daemon/acp.rs` behind `AcpBackend`. Verify that `connection.rs` does not reference `Supervisor` and that the existing daemon tests pass.

## 3. Backend Ownership

- [x] 3.1 Add `daemon/backends.rs` with the concrete `Backends` owner for startup, reload, nested-worker detection, sampling and stop. Verify the tests for rejected reload, claim expiry and shutdown cleanup pass unchanged. Overlap reload with active work and verify the accepted limits and identity apply together. Check claim and disconnect choose one cleanup owner.
- [x] 3.2 Change `Collector::sample` to accept worker samples. Verify that `telemetry/mod.rs` does not import `Supervisor` and that the telemetry tests pass unchanged. Compare finding collection, resource sampling, clock reads and lock order with the baseline at minute rollover.

## 4. Verification

- [x] 4.1 Repeat the runs from 1.1. Compare scenario names and outcomes with the baseline. Require every selected scenario to pass without skips or assertion edits.
- [x] 4.2 Repeat the build from 1.2. Record the size difference and verify the active release limit is met.
- [x] 4.3 Run `cargo clippy --locked -j 2 --workspace --all-targets` and `cargo fmt --check`. Verify no new finding in the moved code.

## Notes

- Baseline default workspace tests (`umask 0022`, `make test JOBS=2`): 838 passed, 0 failed, 278 ignored (first attempt under sandbox `umask 0000` failed 4 registry-load permission tests with `Untrusted { reason: Writable }`; rerun with `umask 0022` passed cleanly).
- Baseline ignored suites (`manager.sh`, `--ignored --test-threads=1`): `daemon` 67 passed, `bridge` 32 passed (4 filtered out), `access` 20 passed, `nested` 10 passed, 0 failed.
- Baseline release binary (`make build JOBS=2` + `inspect-elf.sh`): `build=0.1.0 bytes=2990912 limit=3500000 sizeTarget=met target=x86_64-unknown-linux-musl`.
- Post-change default workspace tests (`umask 0022`, `make test JOBS=2`): 839 passed, 0 failed, 279 ignored (+1 passed `telemetry::tests::sample_updates_resources_and_closes_minute_on_rollover`, +1 ignored `reload_overlapping_active_work_applies_limits_and_identity_together`; 12 `daemon::tests::*` unit tests moved to `daemon::connection::tests::*` [11] and `daemon::acp::tests::*` [1]).
- Post-change ignored suites (`manager.sh`, `--ignored --test-threads=1`): `daemon` 68 passed (67 baseline + `reload_overlapping_active_work_applies_limits_and_identity_together`), `bridge` 32 passed (4 filtered out), `access` 20 passed, `nested` 10 passed, 0 failed; zero existing test edits.
- Post-change release binary (`make build JOBS=2` + `inspect-elf.sh`): `build=0.1.0 bytes=2995008 limit=3500000 sizeTarget=met target=x86_64-unknown-linux-musl` (+4096 bytes vs baseline).
- Clippy & fmt: zero new Clippy warnings in moved/added code (only pre-existing `connection.rs:1997`, `mod.rs:792`, and untouched `telemetry/mod.rs:917`); `cargo fmt --check` exited 1 due to 47 pre-existing unformatted files across the repo (no diff in `daemon/backends.rs` or new tests; 2 minor line-wrap diffs in `daemon/acp.rs`).
