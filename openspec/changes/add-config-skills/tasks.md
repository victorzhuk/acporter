# Tasks

## 1. Config check

- [ ] 1.1 Implement offline `config check` in `crates/acporter/src/config.rs` using `Registry::load` and the existing trust check. Verify valid, invalid, untrusted, and missing-executable cases in `crates/acporter/tests/cli.rs`.
- [ ] 1.2 Wire dispatch, `--file`, JSON output, `global_json`, and the `config` help topic in `crates/acporter/src/main.rs` and `crates/acporter/src/help.rs`. Verify both output forms and diagnostics in `crates/acporter/tests/cli.rs`.

## 2. Skills

- [ ] 2.1 Create `skills/acporter-configure/SKILL.md` and `skills/acporter-configure/references/config-schema.md` with approval, private backups, cooperative edit window, conflict-aware installation, recovery, and enforced read-only policy. Verify every configuration scenario, including concurrent edits and absent originals.
- [ ] 2.2 Create `skills/acporter-analyze/SKILL.md` and `skills/acporter-analyze/references/checks.md` with all checks and evidence labels in the design. Verify snapshot, history, event, and finding instructions.
- [ ] 2.3 Add `crates/acporter/tests/cli.rs` assertions for both skill files and their `name:` and `description:` frontmatter. Run the targeted test.

## 3. Documentation

- [ ] 3.1 Add `docs/skills.md` and update `README.md` for both source-repository skills and explicit copy or symlink installation. Do not claim release binary, unit, or installer deployment.

## 4. Operator configuration

- [ ] 4.1 Preserve existing dsh and codex source tables. Construct the 13-role writable seed. Set `body` to the matching role file on each droid coder binding. Report missing roles, missing alias targets, and all 12 omitted read-only roles. Verify the candidate offline.
- [ ] 4.2 Add the droid and codex fleets and registrations in `design.md`. Edit only the droid JSON `args` member and the Codex `args` line. Verify approval, exclusive edit window, registry and entry backups, conflict protection, active-worker confirmation, restart, and each changed registration. Delete private backups after successful verification.

## 5. Verification

- [ ] 5.1 Run strict validation for `add-config-skills`. Verify that all scenarios pass validation.
- [ ] 5.2 Run `acporter config check` on the live registry. Verify success and inspect every warning.
- [ ] 5.3 Verify unqualified read-only agent pins to dsh, droid, and agy are denied without a prompt. Verify omitted aliases are not advertised.
- [ ] 5.4 Verify every seeded dsh binding and each explicitly pinned droid binding. Require ACP-confirmed launch from the approved registry and verify agent and source in status. Record dsh model as not requested and droid status model as not published when the confirmed label is outside the publication allowlist. Report refused selections and remove refused bindings in one corrected installation round.
- [ ] 5.5 From a droid controller session spawn writable `agent = "z-coder"` through MCP. Verify that `acp_telemetry` from an analyst host shows the agent.
 
## 6. Contract regression

- [ ] 6.1 Verify global prefix forms `acporter --json config check [--file PATH]`, `acporter --json agents [--fleet NAME]`, and `acporter --json telemetry --all`. Reject trailing or duplicate aliases and preserve flag-looking prompt data. Verify help and result scenarios from each predecessor.
- [ ] 6.2 Verify implicit defaults, explicit missing file, invalid and untrusted files, absent resolved path, absolute XDG and HOME fallback, secret-free output, and executable warnings. Verify omitted versus empty fleet counts and effective membership-filtered counts.
- [ ] 6.3 In disposable fixtures verify override path, missing candidate, symlink and collision rejection, failed backup, offline worker count, absent edit window, no differences, and concurrent edits. Verify crash between host edits, failed restart, and failed recovery without touching operator state.
- [ ] 6.4 Verify read-only seed aliases and imported descriptions cannot retain unqualified bindings. Test changed profiles, failed isolation, missing role targets, and a qualified writable control. Never run live qualification during specification authoring.
- [ ] 6.5 Verify analysis thresholds with named fields, windows, sample counts, weighted histograms, deduplicated lifecycles, gaps, zero denominators, retention ceilings, event pagination, and unavailable evidence.
