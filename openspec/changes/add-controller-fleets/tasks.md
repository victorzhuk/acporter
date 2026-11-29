# Tasks

## 1. Registry fleets

- [ ] 1.1 Add fleet parsing and validation in `crates/session/src/registry.rs`. Verify bounds, reserved names, duplicate and unknown members, and absent versus empty lists with unit tests.
- [ ] 1.2 Add fleet lookup and membership methods. Verify the built-in default and configured membership with registry tests.

## 2. Resolution and faults

- [ ] 2.1 Enforce agent and source membership before worker startup in `crates/session/src/supervisor.rs`. Verify skipped bindings, pinned sources, unavailable bindings, and no process on denial.
- [ ] 2.2 Add `not_in_fleet` and `unknown_fleet` faults. Verify their codes at the daemon boundary.

## 3. IPC, daemon, client

- [ ] 3.1 Add fleet fields to spawn and catalog requests in `crates/acporter/src/ipc.rs` and `crates/acporter/src/daemon.rs`. Verify excluded bindings are absent from each agent row and permitted bindings retain their order. Verify unknown fleet errors.
- [ ] 3.2 Advertise `fleets` in hello and guard fleet-bearing spawns in `crates/acporter/src/client.rs`. Verify refusal against a legacy daemon before request write.

## 4. Bridge and CLI

- [ ] 4.1 Add `--fleet` parsing and fleet-scoped catalog and spawn requests in `crates/acporter/src/mcp.rs`. Verify malformed flags and filtered descriptions. Verify `unknown_fleet` is forwarded per call while an unavailable catalog leaves the base tools available.
- [ ] 4.2 Add fleet selection to spawn and agents commands in `crates/acporter/src/cli.rs` and `crates/acporter/src/help.rs`. Verify valid and invalid flag forms.

## 5. Setup

- [ ] 5.1 Run P2 in a disposable home and record its entry and result in `design.md`. Verify all three bridge arguments or select the documented manual JSON fallback.
- [ ] 5.2 Add fleet arguments and matching to `Registration` and all six host implementations in `crates/acporter/src/setup/mod.rs`. Verify both registration shapes and fleet mismatches in `crates/acporter/tests/setup.rs`.
- [ ] 5.3 Require a successful fleet catalog during setup verification. Verify unknown fleets and daemon failure exit 1 without altering registration.

## 6. Documentation

- [ ] 6.1 Document fleet configuration and examples in `docs/agents.md`. Verify examples against registry validation and catalog behavior.
- [ ] 6.2 Document registration fleet flags in `docs/host-registration.md`. Verify instructions for each host against setup output.

## 7. Verification

- [ ] 7.1 Run fixture scenarios for every fleet specification scenario. Verify catalog filtering and spawn denials at the daemon and bridge boundaries.
- [ ] 7.2 Verify narrowed bridge descriptions, filtered agent bindings, and legacy-daemon refusal with targeted protocol tests. Verify unknown fleet errors differ from unavailable catalog fallback.
- [ ] 7.3 Run `openspec validate add-controller-fleets --type change --strict --no-interactive`. Verify the change is valid.

## 8. Composition and acceptance

- [ ] 8.1 Verify daemon preflight order for unknown fleet, unknown or disabled agent, and excluded known agent. Verify each pinned-source fault, no fallthrough, and no retry after worker start.
- [ ] 8.2 Verify both `Client::request` and `Client::call` reject scoped catalog and spawn frames without boolean `fleets: true`, including explicit `default`. Verify no unscoped retry.
- [ ] 8.3 Verify unscoped inventory includes disabled rows. Verify scoped catalogs exclude disabled agents, preserve allowed binding order, and omit unqualified read-only bindings.
- [ ] 8.4 Verify read-only agents cannot run without the catalog's qualified refusal-preserving bundle and independently enforced workspace mount. Verify pin, fleet, fallback, and later turns cannot downgrade confinement.
- [ ] 8.5 Verify offline and unsupported MCP discovery returns only static base tools. Verify a capable daemon's `unknown_fleet` remains an error. Verify fresh discovery after recovery and across fleets never reuses cached dynamic or fallback data.
- [ ] 8.6 Verify all six hosts with bare, matching, and mismatched registrations. Compare the same exact name and argv in preview, classification, native readback, verify invocation, and bridge probe. Preserve Codex overlays and timeout, dsh profile rules, effective imports, inactive entries, and sibling servers.
- [ ] 8.7 Verify P2 uses the P1-tested droid delimiter and proves three stored bridge arguments. Otherwise verify the manual JSON instructions. Do not modify operator registrations or auth.
- [ ] 8.8 Verify nested droid fixtures reach the parent's daemon and receive `nested_spawn` for fleet requests and `nested_control` for worker-addressed actions. Verify no state change, successful parent calls, and unchanged handle semantics and worker environment allowlist.
- [ ] 8.9 Verify offline fleet help and `acporter --json agents --fleet NAME`, including the single global prefix, flag-looking prompt data, errors before connection, and preserved predecessor help and result scenarios.
- [ ] 8.10 Verify downgrade restores bare registrations and removes fleet definitions before switching versions while retaining unrelated host settings.
- [ ] 8.11 Verify packaged agent and fleet definitions are rejected. Verify valid trusted local fleets are accepted without weakening source name or agent validation.
