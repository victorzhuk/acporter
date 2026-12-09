# Tasks

## 1. The client crate

- [x] 1.1 Move `ipc.rs`, `client.rs`, and `endpoint.rs` into `crates/acporter-client/src/`. Add `lib.rs` and `Cargo.toml` as the design states. Make the six `pub(crate)` items `pub`. Verify the workspace compiles and the module unit tests still run.
- [x] 1.2 Point the binary crate at the crate: drop the three `mod` lines, add the root import and the path dependency. Refresh `Cargo.lock` with one unlocked `cargo check -p acporter-client`. Verify the lock diff is one package block and one dependency line, `make test` passes unchanged, and `make properties` lists the property tests.

## 2. The early handle

- [x] 2.1 Add `TurnSink::started` and `SessionStarted` to `crates/session/src/acp.rs`. Call it in `Supervisor::spawn` after the phase turns Busy and before `run_turn`. Verify the first-turn failure paths still release the session.
- [x] 2.2 Add `session_frame` and the `earlyHandle` key to `ipc.rs`. Add `Frame::Started`, its routing, and `Client::early_handle` to `client.rs`. Verify the wire shape, `Started` before `Ok` on a fake daemon, a full queue that keeps `Started`, and the exact-true capability with unit tests.
- [x] 2.3 Add `Op.announced`, `IpcSink::started`, the `busy` claim answer, and the capability in `daemon.rs`. Update every `Frame` match the compiler lists. Verify CLI output does not change.

## 3. The agent catalog tool

- [x] 3.1 Add `AGENTS_TOOL`, its listing, dispatch, and projection to `mcp.rs`. Share the agent state rank with `cli.rs`. Verify a catalog-backed list of five tools with `readOnlyHint`, a fallback list of four, the bridge fleet on the wire, a result without `body`, `env`, `set`, or `value`, and `unknown_fleet` as a tool failure.

## 4. The contracts

- [ ] 4.1 Pin the early handle contracts in `crates/acporter/tests/daemon.rs` through the public crate. Verify with prompt `await-cancel`: `Started` arrives first, status reports `busy`, a claim answers `busy`, a cancel ends the operation with `cancelled`, and status no longer lists the handle.
- [ ] 4.2 Verify with prompt `slow 1500`: `Started` precedes the terminal `Ok`, both carry one handle, a claim after the reply succeeds, and `send` then `close` work.
- [ ] 4.3 Verify an interrupt by the early worker id during the first turn. A worker that answers leaves the session idle and `kill` stops it. A worker that does not answer ends the operation with `cancelled` and leaves no handle.
- [ ] 4.4 Verify a round trip of `agents`, `spawn`, `send`, `close`, `status`, `observe`, `cancel`, `interrupt`, `kill`, and `claim` through the crate.

## 5. Documentation

- [ ] 5.1 Document `acp_agents` in `README.md` and `docs/agents.md`. Document the claim window and the `session` frame in the crate rustdoc. Verify every statement against the code of this change.

## 6. Verification

- [ ] 6.1 Run `timeout 900s make test`. Verify it passes.
- [ ] 6.2 Run the daemon scenarios behind the disposable manager with `timeout 900`. Verify the early handle scenarios pass.
- [ ] 6.3 Run the two bridge scenarios `legacy_handshake_lists_tools_and_calls` and `acp_agents_answers_the_catalog_and_refuses_request_state` behind the disposable manager with `timeout 900`. Verify both pass.
- [ ] 6.4 Run `openspec validate add-controller-integration-surface --type change --strict --no-interactive`. Verify the change is valid.
