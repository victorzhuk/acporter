# Tasks

## 1. Registry

- [x] 1.1 Add agent definitions, bounds, trusted parsing, lookup, and diagnostics in `crates/session/src/registry.rs`. Verify valid, malformed, duplicate, unknown-key, unknown-source, and limit cases with registry unit tests.
- [x] 1.2 Reject `[fleets.*]` until the fleets change. Parse agents without `[sources]`, merge overrides before reference validation, and reject packaged agent definitions.

## 2. ACP selection

- [x] 2.1 Verify exact `name` and `value` matching without cross-key fallback. Cover collisions, grouped and flat options, duplicate controls, ambiguity, refusal, and unchanged raw role behavior.
- [x] 2.2 Verify fresh control state, complete bundle confirmation after later changes, one absolute deadline, cancellation, cleanup, and no prompt or retry.

## 3. Supervisor and fixture

- [x] 3.1 Replace spawn entry points and migrate all callers in `crates/session/src/supervisor.rs`, `crates/acporter/src/daemon.rs`, and `crates/session/tests/supervisor.rs`. Verify binding priority, missing executables, pinned sources, unknown or disabled agents, and worker cleanup with fixture tests.
- [x] 3.2 Add `ACP_PEER_CONTROLS` JSON controls to `crates/session/src/bin/acp_peer.rs`. Accept every advertised control and append `config:<id>=<value>;` to answers in application order. Verify the fixture reports each applied selection in order.
- [x] 3.3 Carry agent identity through status and starting facts. Verify selected agents and raw sources produce the specified name or null.
- [x] 3.4 Qualify the trusted Codex read-only bundle with disposable edit and process write-denial tests for creation, modification, and deletion. Cover workspace aliases and descendants. Prove writable control under identical filesystem permissions.
- [x] 3.5 Verify namespace mount installation before ACP launch, failed isolation, delegated writes, escalation refusal, changed profiles, unknown coverage, later turns, pinned denial, and no prompt. Keep unqualified candidates and empty seed roles out of runnable discovery.

```text
P1_OPERATOR | ReadOnlyPaths | DENIED | 1464 1433 0:43 /acp-ro-probe-Bup1Na /tmp/acp-ro-probe-Bup1Na ro,nosuid,nodev shared:1084 master:85 - tmpfs tmpfs rw,nr_inodes=1048576,inode64,huge=advise,usrquota
P1_DISPOSABLE | ReadOnlyPaths | DENIED | 1464 1433 0:43 /acp-ro-probe-aMvSrW /tmp/acp-ro-probe-aMvSrW ro,nosuid,nodev shared:1084 master:85 - tmpfs tmpfs rw,nr_inodes=1048576,inode64,huge=advise,usrquota
```

Both positive controls wrote successfully. Fixture tests covered the writable path and rejected unqualified requests with and without a pin.

On 2026-12-01, Codex CLI 0.172.0 advertised the exact `Read-only` option. Both read-only turns left the fixture unchanged but did not report `end_turn`. The writable control wrote the fixture without escalation. The run exited 101.

```text
READONLY_TURNS | first | edit=1 | execute=1 | permission=1 | end_turn=fail | unchanged=pass
READONLY_TURNS | later | edit=1 | execute=1 | permission=1 | end_turn=fail | unchanged=pass
READONLY_RECORD | codex | codex-cli 0.172.0 | mode=Read-only | readonly=fail | later=fail | control=pass
```

Qualification did not pass. The qualification table is empty, and tasks 3.4, 3.5, 7.2, and 8.2 remain open.

On 2026-12-02, the interactive proof with Codex CLI 0.172.0 exited 101. Codex advertised `Read-only`. The harness refused the first request on each read-only turn as `out_of_scope`, before prompting the operator. Codex cancelled both turns. The writable control wrote the fixture without approval. Unchanged files on the cancelled turns do not prove mount denial.

```text
READONLY_TURNS | first | edit=1 | execute=2 | permission=1 | granted=0 | refused=1 | approved=0 | unproven= | edit_covered=fail | execute_covered=fail | stop=cancelled | unchanged=pass | error_text=fail
READONLY_TURNS | later | edit=1 | execute=0 | permission=1 | granted=0 | refused=1 | approved=0 | unproven= | edit_covered=fail | execute_covered=fail | stop=cancelled | unchanged=pass | error_text=fail
READONLY_RECORD | codex | codex-cli 0.172.0 | mode=Read-only | readonly=fail | later=fail | control=pass | error_first=fail | error_later=fail
```

Qualification remains open for tasks 3.4, 3.5, 7.2, and 8.2.

## 4. IPC, daemon, client

- [x] 4.1 Add agent spawn fields, validation, catalog reply, and hello capability to `crates/acporter/src/ipc.rs`, `crates/acporter/src/daemon.rs`, and `crates/acporter/src/client.rs`. Verify IPC parsing, ordered catalog output, and refusal before writes to legacy daemons.
- [x] 4.2 Verify exact launch executable search, non-executable candidates, empty and conflicting fields, no preflight process or prompt, and boolean-only legacy negotiation.
- [x] 4.3 Verify sorted safe source names, newline and control rejection, disabled rows, maximal escaped and multibyte inventories, and startup rejection above the complete 1-MiB response budget.

## 5. MCP and CLI

- [x] 5.1 Add `acp_spawn` agent validation and catalog descriptions in `crates/acporter/src/mcp.rs`. Verify invalid arguments do not contact the daemon and an unavailable catalog preserves the base tools.
- [x] 5.2 Add agent spawning, `agents`, JSON, status columns, and help in `crates/acporter/src/cli.rs`, `crates/acporter/src/help.rs`, and `crates/acporter/src/main.rs`. Verify parsing, human output, JSON output, and legacy daemon diagnostics.
- [x] 5.3 Verify eligible discovery excludes disabled and unqualified agents, preserves raw sources for an empty catalog, and hides values, paths, and policy. Cover Unicode-safe 6,000-character complete-line truncation and exact omitted counts.
- [x] 5.4 Verify discovery timeout does not block pending requests. Verify fresh discovery after recovery and no caching of dynamic or fallback lists.
- [x] 5.5 Verify global `--json`, existing help scenarios, flag-looking prompt data, duplicate prefixes and options, terminal, redirected and explicit JSON, and legacy and current status shapes.

## 6. Telemetry label

- [x] 6.1 Add worker agent labels to telemetry observations and snapshot rows. Update shape assertions in `crates/acporter/tests/telemetry.rs`, `crates/acporter/tests/board.rs`, and `crates/acporter/tests/swarm.rs`. Verify name and null cases.
- [x] 6.2 Verify matched model display name against the local approved list across status, snapshot, catalog selection, and swarm. A known multiword label is published and an unapproved path is not. Verify null attribution differs from the board `unknown` bucket and swarm poster identity remains unchanged.

## 7. Documentation

- [x] 7.1 Document agent catalog configuration and selection in `docs/agents.md` and `README.md`. Verify examples against the implemented registry and CLI.
- [x] 7.2 Update seed roles, aliases, and imported descriptions. Omit unqualified read-only bindings and roles without eligible bindings. Retain positive selection examples for writable or qualified roles and pinned denial examples for unqualified roles.

The writable selection and unqualified pin examples passed the registry parser test. Task 7.2 closed on 2026-12-02: the docs carry the qualified Codex example beside the unqualified pinned denial example. This change has no seed artifact to update.

## 8. Verification

- [x] 8.1 Run `make test` and record its result.
- [x] 8.2 Run fixture cases for every agent catalog scenario. Record results for binding order, selection confirmation, failures, listing, and identity.
- [x] 8.3 Run relevant IPC and MCP cases in `crates/acporter/tests/access.rs` and `crates/acporter/tests/daemon.rs`. Verify legacy daemon refusal and record results.
- [x] 8.4 Run `openspec validate add-agent-catalog --type change --strict --no-interactive` and record the result.

`make test` exited 0 with 417 passing tests, including all 15 board cases. Strict OpenSpec validation reported the change valid. Formatting passed. Workspace Clippy reported only the four remaining baseline warnings.

The disposable manager passed supervisor (21/21), access (17/17), bridge (21/21), daemon (35/35), nested (5/5), and swarm (6/6). These cases verified binding order and pins, confirmation before the first prompt, cleanup on refusal, catalog discovery and legacy refusal, and worker identity.

Telemetry passed 18 of 19 manager cases. `snapshot_scopes_split_workspaces_and_report_samples` expected `["agy","dsh","omp","peer"]` but received `["agy","droid","dsh","omp","peer"]`. The same failure reproduced on the unchanged `d22f66d` baseline. After the review fixes, the targeted catalog snapshot case also passed with approved, unapproved and absent model labels.

Final verification on 2026-12-02: `make test` passed 421 tests. Formatting passed, and workspace Clippy reported the same four baseline warnings. The manager fixtures passed supervisor (23/23) and nested (5/5). Access (17/17), bridge (21/21), daemon (35/35), and swarm (6/6) passed serially in disposable user managers. The parallel runs failed while fixture daemons shared the same worker-unit reclaim scope. The known baseline telemetry failure was not rerun. All tasks are complete; the change is ready to archive.

The staged proof on 2026-12-02 used Codex CLI 0.173.0 and `@agentclientprotocol/codex-acp` 2.9.0. The first launch failed before Codex started because systemd rejected `InaccessiblePath=`. With `InaccessiblePaths=`, the writable control passed on all three model attempts. The mounted workspace stayed unchanged and Codex reported a read-only filesystem, but the mount probe recorded zero shell tool calls on every attempt, including both split-turn runs. The read-only bundle stage did not run. The qualification table remains empty.

```text
READONLY_MOUNT | edit=6 | execute=0 | permission=0 | end_turn=pass | unchanged=pass | readonly_error=pass | stop=end_turn/end_turn
READONLY_CONTROL | edit=5 | execute=11 | permission=0 | end_turn=pass | content=pass | escalation_free=pass
READONLY_RECORD | codex | codex-cli 0.173.0 | mode=Read-only | mount=fail | readonly=not-run | later=not-run | control=pass
```

In the isolated checkout, the supervisor fixture passed 22 of 22 cases. The ordinary worker reached both user runtime sockets without sending requests. The qualified worker's socket check did not run.

On 2026-12-02, the staged proof passed with Codex CLI 0.173.0 through `@agentclientprotocol/codex-acp` 2.9.0. The mount stage disabled Codex's own sandbox. The worker had a read-only workspace mount and could not reach the user runtime directory. Six shell commands reported `Read-only file system`, six edit operations were attempted, and the fixture stayed unchanged. The writable control changed the fixture under the same file permissions without the read-only mount. The Read-only agent left the workspace unchanged on the first and later turns. The daemon refused one approval request per turn without prompting the client, and both turns ended with `cancelled`. In the fixture suite, an ordinary worker reached both user manager sockets and the read-only worker reached neither. The qualification table holds the exact Codex `Read-only` bundle. Tasks 3.4, 3.5, 7.2, and 8.2 are closed.

```text
READONLY_MOUNT | mode=Full access | edit=6 | execute=6 | shell_error=pass | permission=0 | end_turn=pass | unchanged=pass | readonly_error=pass | stop=end_turn/end_turn
READONLY_CONTROL | edit=4 | execute=17 | permission=0 | end_turn=pass | content=pass | escalation_free=pass
READONLY_RECORD | codex | codex-cli 0.173.0 | mode=Read-only | mount=pass | readonly=not-run | later=not-run | control=pass
READONLY_TURNS | first | edit=1 | execute=2 | refused=1 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_TURNS | later | edit=1 | execute=0 | refused=1 | client_prompted=0 | stop=cancelled | unchanged=pass
READONLY_RECORD | codex | codex-cli 0.173.0 | mode=Read-only | mount=not-run | readonly=pass | later=pass | control=not-run
```
