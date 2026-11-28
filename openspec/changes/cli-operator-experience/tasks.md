# Tasks

## 1. Help and usage

- [x] 1.1 Add offline root and command help. Verify all ten topics and exit codes with a cleared environment.
  Evidence: `crates/acporter/tests/cli.rs` passed 19 tests.
- [x] 1.2 Use local usage errors. Verify flag-like operands and compile the supervisor target that includes the gate.
  Evidence: `crates/acporter/tests/gate.rs` passed 8 tests. `cargo check --locked -j 2 -p session --test supervisor` passed.

## 2. Session presentation

- [x] 2.1 Add terminal text and retain compact JSON. Verify all four commands and the global prefix with the peer fixture.
  Evidence: `crates/acporter/tests/access.rs` passed all 6 tests under the disposable user manager.
- [x] 2.2 Separate progress and permission from stdout. Verify choice routing and safe rendering of external text.
  Evidence: `crates/acporter/src/cli.rs` renderer tests and both permission PTY scenarios passed.
- [x] 2.3 Keep setup instructions copyable. Verify that the disposable registration can be applied and checked without a rewrite.
  Evidence: The test binary's first omp fence applied successfully. Two checks returned `registered` and left the config unchanged.

## 3. Operator runbook

- [x] 3.1 Document installation, readiness, registration, and a first session. Check local links and examples against the test binary.
  Evidence: Local links resolve. The disposable registration check and peer session lifecycle passed with the test binary.
- [x] 3.2 Inspect root and command help on an 80-column terminal. Confirm it needs neither a daemon nor a configured host.
  Evidence: Root help showed all 10 rows without overflow on an 80-column PTY. Root, setup, and spawn help ran with a cleared environment.

## 4. Change validation

- [x] 4.1 Validate this delta in strict mode.
  Evidence: `openspec validate cli-operator-experience --strict --json` returned `valid: true` with no issues.
