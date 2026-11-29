# Tasks

## 1. Source profile

- [ ] 1.1 Add `crates/session/profiles/droid.toml` and include it in `PACKAGED` in `crates/session/src/registry.rs`. Verify the packaged names in a registry unit test.
- [ ] 1.2 Add an ignored `live_droid` test in `crates/session/tests/live_sources.rs`. Verify ACP initialization and print the advertised configuration IDs.
- [ ] 1.3 Add a droid row to `docs/source-compatibility.md`. Verify the row against the live source test result.

## 2. Controller attribution

- [ ] 2.1 Add `droid` to `KNOWN_HOSTS` in `crates/session/src/peer.rs`. Verify attribution in a unit test.

## 3. Host registration

- [ ] 3.1 Run bounded probe P1 in both disposable configurations specified in `design.md`. Record the effective paths, exact commands and arguments, delimiter behavior, stored launches, native list layout and exact state. Verify import and project override precedence without touching host authentication or registrations.
- [ ] 3.2 Add `crates/acporter/src/setup/droid.rs` and register the host in `crates/acporter/src/setup/mod.rs`. Verify preview, strict JSON classification, disabled entries, readback deadline, and rejected profiles.
- [ ] 3.3 Set `LC_ALL=C` and `LANG=C` only for the droid readback child. Verify the fake droid receives both values and unrelated children do not.
- [ ] 3.4 Add droid to the setup help topic in `crates/acporter/src/help.rs`. Verify the topic names droid and its preview command.
- [ ] 3.5 Extend `crates/acporter/tests/setup.rs` with a fake `droid` on `PATH`. Verify absent, present, mismatch, disabled, invalid JSON, missing readback row, and nonzero readback exit.
- [ ] 3.6 Verify a droid-shaped nested fixture reaches the parent's daemon and receives `nested_spawn`, including with a fleet. Verify worker-addressed controls receive `nested_control`, state is unchanged, and parent calls succeed. Preserve handle-addressed semantics and the worker environment allowlist.

## 4. Documentation

- [ ] 4.1 Add a droid section to `docs/host-registration.md`. Verify the commands and destination match probe P1 and setup output.
- [ ] 4.2 Add droid to the host and source lists in `README.md`. Verify both lists match the shipped implementation.

## 5. Verification

- [ ] 5.1 In a disposable home, register droid and run `setup droid --verify`. Verify it reports `registered`.
- [ ] 5.2 Run `setup droid --verify` against the operator registration. Verify it reports `registered` without writing.
- [ ] 5.3 Spawn source `droid`, inspect status, and close the session. Verify no spawned droid process remains.
- [ ] 5.4 Call all four bridge tools from a real droid session. Record whether a long `acp_spawn` call is cut by a droid tool timeout.
- [ ] 5.5 Allow the four tools and record `droid mcp permissions list` output. Verify the four permissions are represented.
- [ ] 5.6 Run strict validation for this change. Verify it reports the change is valid.
- [ ] 5.7 Verify a same-named connected row and matching shadowed entry cannot establish the effective launch. Verify an unknown effective launch reports unverified or conflict.
- [ ] 5.8 Verify P1's exact accepted delimiter and stored argument vector match preview, classification, readback and verification. Reject a connected-looking state prefix that is not the exact observed state.
- [ ] 5.9 Test ACP initialization separately from an authenticated turn. Limit the compatibility row to stages with evidence.
