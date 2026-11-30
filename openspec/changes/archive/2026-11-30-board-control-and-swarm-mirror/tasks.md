## 1. Operator board

- [x] 1.1 Add worker-addressed daemon controls and snapshot controller attribution.
- [x] 1.2 Add confirmed kill, interrupt, message, and foldable groups to the board.
- [x] 1.3 Update board help and the existing operator documentation.
- [x] 1.4 Verify protocol, workspace boundaries, handle privacy, and PTY behavior. Run the bounded workspace suite and property tests.
- [x] 1.5 Deny worker-addressed controls from nested workers.
- [x] 1.6 Clarify role selection and ACP version failures.

## 2. Swarm mirror

- [x] 2.1 Add the viewer and conversation setup commands with help and documentation.
- [x] 2.2 Verify rosters, watch deltas, privacy, and setup conflicts. Run the bounded workspace suite and property tests.
- [x] 2.3 Correct mirror state, recovery, and setup safety.
- [x] 2.4 Plumb the confirmed model selection through session status, telemetry snapshot, and mirror members; update shape assertions.

## 3. Host integration

- [x] 3.1 Verify an actual native Codex subagent through a brokered session and four real tool calls.
  Evidence: a brokered Codex session created a native `spawn_agent` child, confirmed by the parent-child thread edge. That run used the adapter's bundled Codex 0.171.0. A separate Codex 0.172.0 host run completed all four real acporter MCP tools against one brokered session.
- [x] 3.2 Verify a pinned Codex ACP adapter turn and thread visibility independently of native subagent proof.
  Evidence: a separate brokered turn through `codex-acp` 2.9.0 and bundled Codex 0.171.0 returned `end_turn`. Its thread appeared in the Codex App Server thread store. The `codex agents` terminal view was not verified.
- [x] 3.3 Grant agy the `acp_send` permission and validate its settings.
- [ ] 3.4 Attach the mirror and verify live updates, fleet model display, and agy controller attribution in a supported native agy pane. Direct watch alone cannot close this task. The retained agy 1.5.20 pane reports `unknown board backend "acporter"`.
  Archive exception: native pane verification remains incomplete. The operator approved archiving without this evidence. Recheck on an agy build that supports the `acporter` backend.
- [x] 3.5 Verify second-workspace denial for the real Codex tool calls in 3.1.
  Evidence: Codex 0.172.0 called `acp_send`, `acp_status`, and `acp_close` against the same live session from a second workspace. Each call returned `unknown_handle`. Operations in the owning workspace succeeded before and after the denial check.
- [x] 3.6 Record the agy fleet recipe and verification evidence in the docs.

## 4. Contract composition and regression gates

- [x] 4.1 Preserve the CLI result-destination contract and all four confirmed-role predecessor scenarios. Verify newer and legacy status shapes on terminal, redirected output, explicit JSON, and MCP. Verify that no new handle field appears and other session results remain unchanged.
- [x] 4.2 Verify exact flat and `@meta` model-name selection, source confirmation, rejection of mode and permission controls, and unchanged raw spawn without a role. Verify later catalog identity remains optional.
- [x] 4.3 Verify the approved local model list with a known multiword display label and an unapproved path across status, snapshot, and swarm. Verify null attribution remains distinct from the `unknown` display bucket. Catalog model evidence belongs to `add-agent-catalog` task 6.2.
- [x] 4.4 Verify default and `--all` board scope and reject stale detail actions, kill confirmations, editor buffers, and queued commands after disconnect. Exercise A/9 to B/9 reconnect and require no frame for stale `y` and one frame after fresh selection.
  Evidence: 24 board unit tests and 15 PTY cases passed. They cover scoped views, reconnect with a reused worker ID, and a late control reply after the daemon instance changes.
- [x] 4.5 Verify the editor sends `question` once, Esc cancels, and Ctrl-C quits.
- [x] 4.6 Hold watch stdin open after one byte, create a worker, and verify its delta. Verify EOF and broken stdout release watchers.
- [x] 4.7 Verify setup reports the direct-watch path and unsupported native-host limitation without promising Alt+S success. Retain 3.4 as a separate supported-host gate.
- [x] 4.8 Before archive, obtain revision-matched evidence for the CLI and role predecessor gates. Follow the archive order: CLI, role selection, board, droid, catalog, fleets, telemetry, config skills.
  Evidence: the CLI and role changes are already archived in order. `make test JOBS=2` passed, including 30 ACP cases. The disposable user manager ran all 10 CLI and 14 MCP acceptance cases with no failures or skips. Tested HEAD `a2f61b6` plus source diff SHA-256 `c2982e3948a484f3a630426871a1dd8ab270d856063b8c21ee4953a582aa9976`, unchanged across the run.
- [x] 4.9 Verify offline help for `board`, `swarm`, and `swarm-setup`. Verify the existing command-specific `swarm --json` form does not create a global alias.
