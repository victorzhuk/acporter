# Tasks

## 1. Session identity

- [x] 1.1 Resolve confirmed explicit and default ACP selections in both startup paths. Cover grouped options, name and value picks, ambiguous controls, missing final values, failed confirmation and unchanged startup deadlines.
- [x] 1.2 Apply source-specific, control-specific local approval before publishing labels. Cover raw role fallback, effort aliases, the existing approved model and rejected source-only labels. Verify that unsafe identity cannot appear in status, start notifications, snapshots, analyst output or the swarm mirror.
- [x] 1.3 Carry approved identity and verified read-only status through the supervisor and typed observations. Exercise raw and catalog launches, starting and ready rows, legacy peers, and a refused read-only launch.

## 2. Live worker measurements and findings

- [x] 2.1 Accumulate monotonic uptime, terminal turn counts and duration, terminal tool counts and directional ACP traffic per worker. Verify two interleaved workers against independent frame counts. Exercise duplicate, progress, zero-key and late updates, minute rollover and worker closure.
- [x] 2.2 Extend version 1 snapshot serialization and analyst projection. Check field names, allowed tool keys, sparse counters, unavailable versus measured zero, scope isolation and frame limits. Preserve minute metrics, turn telemetry boundaries and export formats.
- [x] 2.3 Carry trusted instance and worker attribution into the existing scoped finding feed. Cover built-in and external findings, historical records without attribution, scope-wide findings and repeated display IDs after restart. Ignore any worker number supplied as evidence.

## 3. Board interaction

- [x] 3.1 Render adaptive ROLE and MODEL columns, collapsible findings, continuous selection, focus styling, text status and directional traffic units. Check rendered cells with and without a split, including both minimum terminal sizes.
- [x] 3.2 Implement split and compact inspection, visibility and orientation preferences, scrolling, live worker and finding selection, and missing-field presentation. Exercise resize in both directions, overflow, history loading, failure and empty results.
- [x] 3.3 Implement Main filters and sorting before grouping. Test duplicate workspace labels, disappearing rows, folded controllers and equal sort keys. Keep scoped header totals, newest findings and History queries independent.
- [x] 3.4 Route kill, interrupt and message to the selected live worker. Exercise confirmation, literal editor keys, permission refusal, busy controls, hidden targets and visible outcomes. Inspect outbound frames for refresh, disconnect, capability loss and reused-ID races.
- [x] 3.5 Update board help, README.md, docs/live-board.md and docs/native-telemetry.md. Document the keymap, supported terminal sizes, compact fallback, identity policy and additive wire fields.

## 4. Acceptance

- [x] 4.1 Run `timeout 900 make test JOBS=2`. Preserve the wrapper's two test threads. Exercise the scripted PTY scenarios for controls, layout and terminal restoration. Record each required scenario and result.
- [x] 4.2 Run the affected ignored live-board, telemetry, access and swarm acceptance scenarios explicitly in the disposable manager. Use two build jobs, one test thread and a 900-second process deadline per suite. Record scope, candidate and skipped or blocked prerequisites. A skip leaves that scenario open.
- [x] 4.3 Run `timeout 900 make build JOBS=2` and inspect the resulting candidate with `release/inspect-elf.sh`. Record exact bytes and require `sizeTarget=met` (strictly below 3,000,000 bytes). Check the candidate's board help and run the board-attached warm-status benchmark on that candidate. Record the sample conditions and require p95 below one millisecond.

### Acceptance evidence

- **4.1:** Final hermetic run exited 0 after the telemetry fixture repairs. All 29 named board PTY cases passed, including frame addressing, stale and malformed snapshots, capability absence, reused IDs, inspector resize and scrolling, both minimum sizes, and restoration on quit, interrupt and terminal failure. See `hermetic-post-fixtures.log` in the local acceptance logs.
- **4.2:** Debug candidate in disposable manager: `board_live` 4/4, `access` 20/20, `swarm` 6/6. Telemetry passed 27 cases on the first run; the three failed cases passed in a targeted rerun after fixture repairs: `one_worker_tracks_starting_readiness_fault_and_success`, `snapshot_scopes_split_workspaces_and_report_samples`, and `two_interleaved_workers_match_independent_wire_counts`. The targeted anomaly restart and daemon cross-workspace control cases each passed. No selected scenario was skipped.
- **4.3:** `release-musl` now uses `opt-level = "z"` and fat LTO. The final build, stripped static ELF inspection and candidate `board --help` passed. Candidate SHA-256 `af493d82787acf97438cedaf1dcfdbcc8b7a2242db25128f79878c79438e47de` measured **2,872,128 bytes** (`sizeTarget=met`). `board_release_size_and_warm_status_p95` passed on that candidate with p95 **54 µs** (200 requests, concurrency 1, 5 ms spacing, 32-byte payload, board attached, noop exporter).
