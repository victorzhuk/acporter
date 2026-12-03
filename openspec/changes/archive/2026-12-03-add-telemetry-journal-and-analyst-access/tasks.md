# Tasks

## 1. Facts and labels

- [x] 1.1 Extend facts in `crates/session/src/observe.rs` and emitters in `crates/session/src/supervisor.rs`. Project and aggregate in telemetry. Verify admitted UTF-8 prompt bytes, empty and failed results, partial answers and a whole chunk crossing the cap.
- [x] 1.2 Verify catalog-owned agent identity, existing starting controller attribution and board-approved model publication across snapshot, catalog and swarm. Check an approved multiword label and an unapproved path. Preserve roster and swarm poster semantics.
- [x] 1.3 Verify 63, 64 and 65 tuples and a repeat, including 65 sources. Check the reserved all-null overflow bucket, exact totals, legacy null separation, filter exclusion and per-sample label coverage.
- [x] 1.4 Verify actual permission waits, option classes, expiry races, cancellation before and during waits, and unknown kinds. Verify distinct nonzero terminal tool keys, duplicate updates, key zero coverage and once-only worker lifecycle counts.

## 2. History labels and counters

- [x] 2.1 Update history grouping and merging. Verify version 1 records without new fields supply null identities and zero counters with unavailable historical coverage.
- [x] 2.2 Verify agent and controller filters, normalized continuation scope, cursor binding and weighted histogram aggregation. Verify typed allowlist privacy and observation-owned finding attribution.

## 3. Journal store and events

- [x] 3.1 Implement private bounded segments and queue. Verify ownership, modes, symlink and foreign-file rejection, no foreign deletion, startup and idle pruning, active segment byte cap, full disk, clock rollback, truncated-tail rotation and pending-gap flush without later traffic. Verify independent journal health and sibling turns.
- [x] 3.2 Verify event windows, integer validation, limits, half-open boundaries and pre-scan rejection. Verify same-scope page two, foreign operation and filter, expired cursor, pruning, entropy failure, concurrent ties and 2,000 large rows under both framing limits.
- [x] 3.3 Verify instance and sequence identity across daemon restarts with worker 1 in each run. Verify gap envelope, null unknown loss, filtered gap coverage and scoped privacy.
- [x] 3.4 Inject negative markers into primary and error payloads and verify absence from analyst text and JSON, journal bytes, detector stream and OTLP. Verify OTLP excludes agent, controller, worker and workspace labels.

## 4. CLI

- [x] 4.1 Add telemetry, history and events commands, scope flags, filters, global JSON prefix and help. Verify terminal and redirected output, safe projection, existing help topics and flag-looking data. Verify invalid invocations exit 2 before connection.

## 5. Telemetry bridge

- [x] 5.1 Add the separate read-only bridge and reuse necessary protocol code with identity and capability parameters. Verify both MCP revisions, exactly three typed tools and exact annotations, independent server identities, malformed calls, daemon failure, no session dispatch, no mutation and no scoped-to-global fallback.

## 6. Setup registration

- [x] 6.1 Verify the exact registration name and argv through preview, classification, effective readback, verification command and bridge probe on all six hosts. Check native argv where reported. For Droid and omp, prove argv from the effective configuration and recheck it before success. Exercise bare, matching and mismatched registrations and preserve profile overlays, timeouts, imports, inactive entries and siblings. Verify fleet conflict and the selected profile and telemetry mode in the printed command.

## 7. Documentation

- [x] 7.1 Document analyst access in `docs/telemetry-access.md`, update `docs/native-telemetry.md`, `docs/anomaly-engines.md` and README. Verify commands, privacy limits and detector fields against implementation.

## 8. Verification

- [x] 8.1 Update and run focused shape tests in `crates/acporter/tests/telemetry.rs` and `crates/acporter/tests/anomaly.rs`. Verify journal retention and truncation and CLI JSON output.
- [ ] 8.2 Run three live turns across two agents and query snapshot, history and events. Verify attribution and record results.
- [ ] 8.3 Probe prompt result keys once for each source and record whether usage appears. Verify the record does not include prompt or answer content.
- Deferred 2026-12-03: 8.2 and 8.3 were not run. The operator daemon ran the installed binary without telemetry support and its agent catalog listed zero agents. The daemon was not redeployed or restarted, and no source was probed.
- [x] 8.4 Run strict validation for this change and verify all scenarios pass their relevant fixture or live checks.
- [x] 8.5 Run focused downstream board, swarm, daemon, anomaly, telemetry and CLI shape regressions. Verify current native board requirements remain intact.
