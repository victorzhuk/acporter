# Tasks

## 1. Source profile

- [x] 1.1 Add `crates/session/profiles/droid.toml` and include it in `PACKAGED` in `crates/session/src/registry.rs`. Verify the packaged names in a registry unit test.
- [x] 1.2 Add an ignored `live_droid` test in `crates/session/tests/live_sources.rs`. Verify ACP initialization and print the advertised configuration IDs.
- [x] 1.3 Add a droid row to `docs/source-compatibility.md`. Verify the row against the live source test result.

## 2. Controller attribution

- [x] 2.1 Add `droid` to `KNOWN_HOSTS` in `crates/session/src/peer.rs`. Verify attribution in a unit test.

## 3. Host registration

- [x] 3.1 Run bounded probe P1 in both disposable configurations specified in `design.md`. Record the effective paths, exact commands and arguments, delimiter behavior, stored launches, native list layout and exact state. Verify import and project override precedence without touching host authentication or registrations.
- [x] 3.2 Add `crates/acporter/src/setup/droid.rs` and register the host in `crates/acporter/src/setup/mod.rs`. Verify user-only registration, strict JSON classification, disabled entries, neutral readback with a deadline, and rejected profiles.
- [x] 3.3 Set `LC_ALL=C` and `LANG=C` only for the droid readback child. Verify the fake droid receives both values and unrelated children do not.
- [x] 3.4 Add droid to the setup help topic in `crates/acporter/src/help.rs`. Verify the topic names droid and its preview command.
- [x] 3.5 Extend `crates/acporter/tests/setup.rs` with a fake `droid` on `PATH`. Verify absent, present, mismatch, disabled, invalid JSON, missing readback row, and nonzero readback exit.
- [x] 3.6 Verify a droid-shaped nested fixture reaches the parent's daemon and receives `nested_spawn`. Verify worker-addressed controls receive `nested_control`, state is unchanged, and parent calls succeed. Preserve handle-addressed semantics and the worker environment allowlist.

## 4. Documentation

- [x] 4.1 Add a droid section to `docs/host-registration.md`. Verify the commands and destination match probe P1 and setup output.
- [x] 4.2 Add droid to the host and source lists in `README.md`. Verify both lists match the shipped implementation.

## 5. Verification

- [x] 5.1 In a disposable home, register droid and run `setup droid --verify`. Verify it reports `registered`.
- [x] 5.2 Run `setup droid --verify` against the operator registration. Verify it reports `registered` without writing.
- [ ] 5.3 Spawn source `droid`, inspect status, and close the session. Verify no spawned droid process remains.
- [ ] 5.4 Call all four bridge tools from a real droid session. Record whether a long `acp_spawn` call is cut by a droid tool timeout.
- [ ] 5.5 Allow the four tools and record `droid mcp permissions list` output. Verify the four permissions are represented.
- [x] 5.6 Run strict validation for this change. Verify it reports the change is valid.
- [x] 5.7 Refuse project or folder overrides of `acporter` before readback. Verify unrelated project servers do not launch and a same-named row from another source cannot establish the user registration.
- [x] 5.8 Verify P1's accepted delimiter and stored argument vector match preview and file classification. Require readback to report the user source, stdio transport, and exact connected state, not a connected-looking prefix.
- [x] 5.9 Test ACP initialization separately from an authenticated turn. Limit the compatibility row to stages with evidence.

The disposable matrix and installed registration both reported `registered` with `droid mcp list, bridge tools/list`. Installed verification left the registration unchanged.

Droid 1.23.0 passed both ACP initialization calls. Both `session/new` calls returned `-32000 Authentication required` and returned no configuration IDs. The operator spawn returned the same error before giving a handle. No droid process remained. Task 5.3 remains open. The packaged profile does not forward Factory credentials.

Tasks 5.4 and 5.5 remain open. In an interactive droid session, call `acp_spawn`, `acp_status`, `acp_send`, and `acp_close`. Approve each with the persistent choice. Record each tool's result and elapsed time, then run `droid mcp permissions list` and verify all four permissions.

The operator approved archiving with tasks 5.3–5.5 incomplete. This exception closes the change, not the live acceptance checks.
