# Tasks

## 1. Registry

- [ ] 1.1 Add agent definitions, bounds, trusted parsing, lookup, and diagnostics in `crates/session/src/registry.rs`. Verify valid, malformed, duplicate, unknown-key, unknown-source, and limit cases with registry unit tests.
- [ ] 1.2 Reject `[fleets.*]` until the fleets change. Parse agents without `[sources]`, merge overrides before reference validation, and reject packaged agent definitions.

## 2. ACP selection

- [ ] 2.1 Verify exact `name` and `value` matching without cross-key fallback. Cover collisions, grouped and flat options, duplicate controls, ambiguity, refusal, and unchanged raw role behavior.
- [ ] 2.2 Verify fresh control state, complete bundle confirmation after later changes, one absolute deadline, cancellation, cleanup, and no prompt or retry.

## 3. Supervisor and fixture

- [ ] 3.1 Replace spawn entry points and migrate all callers in `crates/session/src/supervisor.rs`, `crates/acporter/src/daemon.rs`, and `crates/session/tests/supervisor.rs`. Verify binding priority, missing executables, pinned sources, unknown or disabled agents, and worker cleanup with fixture tests.
- [ ] 3.2 Add `ACP_PEER_CONTROLS` JSON controls to `crates/session/src/bin/acp_peer.rs`. Accept every advertised control and append `config:<id>=<value>;` to answers in application order. Verify the fixture reports each applied selection in order.
- [ ] 3.3 Carry agent identity through status and starting facts. Verify selected agents and raw sources produce the specified name or null.
- [ ] 3.4 Qualify the trusted Codex read-only bundle with disposable edit and process write-denial tests for creation, modification, and deletion. Cover workspace aliases and descendants. Prove writable control under identical filesystem permissions.
- [ ] 3.5 Verify namespace mount installation before ACP launch, failed isolation, delegated writes, escalation refusal, changed profiles, unknown coverage, later turns, pinned denial, and no prompt. Keep unqualified candidates and empty seed roles out of runnable discovery.

## 4. IPC, daemon, client

- [ ] 4.1 Add agent spawn fields, validation, catalog reply, and hello capability to `crates/acporter/src/ipc.rs`, `crates/acporter/src/daemon.rs`, and `crates/acporter/src/client.rs`. Verify IPC parsing, ordered catalog output, and refusal before writes to legacy daemons.
- [ ] 4.2 Verify exact launch executable search, non-executable candidates, empty and conflicting fields, no preflight process or prompt, and boolean-only legacy negotiation.
- [ ] 4.3 Verify sorted safe source names, newline and control rejection, disabled rows, maximal escaped and multibyte inventories, and startup rejection above the complete 1-MiB response budget.

## 5. MCP and CLI

- [ ] 5.1 Add `acp_spawn` agent validation and catalog descriptions in `crates/acporter/src/mcp.rs`. Verify invalid arguments do not contact the daemon and an unavailable catalog preserves the base tools.
- [ ] 5.2 Add agent spawning, `agents`, JSON, status columns, and help in `crates/acporter/src/cli.rs`, `crates/acporter/src/help.rs`, and `crates/acporter/src/main.rs`. Verify parsing, human output, JSON output, and legacy daemon diagnostics.
- [ ] 5.3 Verify eligible discovery excludes disabled and unqualified agents, preserves raw sources for an empty catalog, and hides values, paths, and policy. Cover Unicode-safe 6,000-character complete-line truncation and exact omitted counts.
- [ ] 5.4 Verify discovery timeout does not block pending requests. Verify fresh discovery after recovery and no caching of dynamic or fallback lists.
- [ ] 5.5 Verify global `--json`, existing help scenarios, flag-looking prompt data, duplicate prefixes and options, terminal, redirected and explicit JSON, and legacy and current status shapes.

## 6. Telemetry label

- [ ] 6.1 Add worker agent labels to telemetry observations and snapshot rows. Update shape assertions in `crates/acporter/tests/telemetry.rs`, `crates/acporter/tests/board.rs`, and `crates/acporter/tests/swarm.rs`. Verify name and null cases.
- [ ] 6.2 Verify matched model display name against the local approved list across status, snapshot, catalog selection, and swarm. A known multiword label is published and an unapproved path is not. Verify null attribution differs from the board `unknown` bucket and swarm poster identity remains unchanged.

## 7. Documentation

- [ ] 7.1 Document agent catalog configuration and selection in `docs/agents.md` and `README.md`. Verify examples against the implemented registry and CLI.
- [ ] 7.2 Update seed roles, aliases, and imported descriptions. Omit unqualified read-only bindings and roles without eligible bindings. Retain positive selection examples for writable or qualified roles and pinned denial examples for unqualified roles.

## 8. Verification

- [ ] 8.1 Run `make test` and record its result.
- [ ] 8.2 Run fixture cases for every agent catalog scenario. Record results for binding order, selection confirmation, failures, listing, and identity.
- [ ] 8.3 Run relevant IPC and MCP cases in `crates/acporter/tests/access.rs` and `crates/acporter/tests/daemon.rs`. Verify legacy daemon refusal and record results.
- [ ] 8.4 Run `openspec validate add-agent-catalog --type change --strict --no-interactive` and record the result.
