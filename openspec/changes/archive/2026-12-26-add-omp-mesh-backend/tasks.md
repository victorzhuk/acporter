# Tasks

Risk depth: existing-service-strict. Prerequisites: `raise-release-size-budget` and `extract-session-backend-seam`.

The primary gate is end-to-end behavior through the CLI and session bridge against a fake OMP daemon. All tests use disposable homes, sockets and workspaces. No test connects to the user's OMP daemon.

## 1. Protocol Evidence

- [x] 1.1 Compare the installed OMP version and its mesh source with 19.8.14. Record any wire difference in design.md before writing code. Check whether the same PID and session ID can recur and whether routing binds the session through delivery. Stop if versions differ or the protocol cannot guarantee the specified target. Record the limitation before revising the contract.
- [x] 1.2 Add a fake OMP daemon to `crates/acporter/tests/support/` with literal frames from the pinned source. Verify it supports split and joined frames, reply before receipt, each receipt failure, delayed receipts, peer departure and connection loss.
- [x] 1.3 Add an ignored smoke test that runs two pinned OMP RPC sessions with temporary `HOME`, `OMP_DAEMON_DIR` and workspace directories, with credentials removed. First verify that a raw join receives the roster and that a send receives a receipt. Verify process and socket cleanup after success and failure.

## 2. Configuration and Link

- [x] 2.1 Parse `[backends.omp-mesh]` in `crates/session/src/registry.rs` with `enabled` and optional absolute `dir`. Verify defaults, drop-in override, unknown names, wrong types and rejected reload through `config check` and daemon tests. Document the table.
- [x] 2.2 Implement trusted endpoint checks, hello, version checks, room open, attach and state publication in `crates/acporter/src/daemon/omp_mesh.rs`. Verify with the fake daemon that untrusted paths receive no token, unsupported versions receive no `open`, and no control command except `open` and `attach` is sent.
- [x] 2.3 Add the shared on-demand link, 60-second idle leave and shutdown through `Backends`. Verify one link for concurrent callers, no OMP connection while disabled, no reconnect loop and no remaining thread or socket after stop. Exercise disablement and directory replacement during waits before and after admission. Check old connections and late events.

## 3. Peer Discovery

- [x] 3.1 Add the roster, peer references, sanitization and workspace filtering. Verify the two-workspace, moved session, missing session ID, hostile title, process ID reuse and session switch scenarios.
- [x] 3.2 Add the `peers` IPC operation, the exact-boolean `peerMessaging` capability and the client library call. Verify old-daemon refusal and invalid field handling in both directions. Test escaped replies at the frame limit and one byte over. Verify a subsequent status request succeeds.
- [x] 3.3 Add `acporter peers [--all]`, JSON output, help text and offline help. Verify table and JSON output, an empty list and exit statuses through CLI tests.

## 4. Peer Messages

- [x] 4.1 Implement the delivery state machine, sender correlation, pending limits, prompt limit and reply truncation. Verify every outcome and reason with the fake daemon, including an unknown failure text and a multibyte character at the 128 KiB boundary.
- [x] 4.2 Add inbound receipts for matched, progress, foreign, late, repeated and unsolicited messages. Verify that no unmatched message changes a caller result.
- [x] 4.3 Add the `peer-send` IPC operation with cancellation and client disconnect. Verify zero attempts before dispatch and one attempt after dispatch. A partial write may yield no complete frame. Check for no replay after receipt loss, partial write, rejoin, reload or cancellation. Check that a late receipt cannot replace an early reply.
- [x] 4.4 Refuse nested workers and messages to the caller's own OMP ancestor. Verify both refusals before any mesh send and keep the existing nested-session tests unchanged.
- [x] 4.5 Add `acporter peer-send [--all] [--wait <seconds>] <peer> <prompt>` with help text. Verify outcomes, the wait range, stdout and stderr separation, JSON results and exit statuses.

## 5. MCP Access

- [x] 5.1 Add `mesh_peers` and `mesh_send` for both supported MCP revisions. Verify schemas, missing workspace refusal, rejected scope overrides, workspace scope, result fields and failed results for `rejected` and `unconfirmed`.
- [x] 5.2 List the tools only for an advertised capability and an unscoped fleet. Verify the disabled, older-daemon, offline, catalog fallback and named-fleet lists. Verify existing session tool definitions remain byte-identical.
- [x] 5.3 Write tool descriptions that state when a repeat could duplicate work and that peers are not acporter-owned. Verify the `unconfirmed` result contains the same warning.

## 6. Privacy and Operation

- [x] 6.1 Run a list and message exchange with unique marker values. Verify the markers do not appear in journals, history, OTLP output or daemon logs.
- [x] 6.2 Run ACP spawn and send while the mesh is delayed, malformed and disconnected. Verify ACP results do not change. Verify warm-status p95 stays below one millisecond with 32 pending peer waits.
- [x] 6.3 Add `docs/mesh-peers.md` with setup, commands, tools, outcomes, privacy, OMP version support, recipient limits and rollback. Link it from `README.md`. Verify each command against the fake daemon.

## 7. Integration Verification

- [x] 7.1 Run `timeout 900 make test JOBS=2`, then the affected ignored `daemon`, `bridge`, `access` and `nested` tests with one test thread. Verify all required scenarios run and pass.
- [x] 7.2 Run the isolated OMP smoke test from 1.3 through the finished CLI. Verify a delivery receipt and one correlated reply. The reply step needs a scripted local provider; report the step as blocked if one is unavailable and do not mark this task complete.
- [x] 7.3 Run `timeout 900 make build JOBS=2` and the ELF inspection script. Record the byte difference and verify the release limit is met.
