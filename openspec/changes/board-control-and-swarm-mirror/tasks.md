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

- [ ] 3.1 Verify an actual native Codex subagent through a brokered session and four real tool calls.
- [ ] 3.2 Verify a pinned Codex ACP adapter turn and thread visibility independently of native subagent proof.
- [x] 3.3 Grant agy the `acp_send` permission and validate its settings.
- [ ] 3.4 Attach the mirror and verify live updates, fleet model display, and agy controller attribution in a supported native agy pane. Direct watch alone cannot close this task. The retained agy 1.5.20 pane reports `unknown board backend "acporter"`.
- [ ] 3.5 Verify second-workspace denial for the real Codex tool calls in 3.1.
- [x] 3.6 Record the agy fleet recipe and verification evidence in the docs.

## 4. Contract composition and regression gates

- [ ] 4.1 Preserve the CLI result-destination contract and all four confirmed-role predecessor scenarios. Verify newer and legacy status shapes on terminal, redirected output, explicit JSON, and MCP. Verify that no new handle field appears and other session results remain unchanged.
- [ ] 4.2 Verify exact flat and `@meta` model-name selection, source confirmation, rejection of mode and permission controls, and unchanged raw spawn without a role. Verify later catalog identity remains optional.
- [ ] 4.3 Verify the approved local model list with a known multiword display label and an unapproved path across status, snapshot, catalog, and swarm. Verify null attribution remains distinct from the `unknown` display bucket.
- [ ] 4.4 Verify default and `--all` board scope and reject stale detail actions, kill confirmations, editor buffers, and queued commands after disconnect. Exercise A/9 to B/9 reconnect and require no frame for stale `y` and one frame after fresh selection.
- [ ] 4.5 Verify the editor sends `question` once, Esc cancels, and Ctrl-C quits.
- [ ] 4.6 Hold watch stdin open after one byte, create a worker, and verify its delta. Verify EOF and broken stdout release watchers.
- [ ] 4.7 Verify setup reports the direct-watch path and unsupported native-host limitation without promising Alt+S success. Retain 3.4 as a separate supported-host gate.
- [ ] 4.8 Before archive, obtain revision-matched evidence for the CLI and role predecessor gates. Follow the archive order: CLI, role selection, board, droid, catalog, fleets, telemetry, config skills.
- [ ] 4.9 Verify offline help for `board`, `swarm`, and `swarm-setup`. Verify the existing command-specific `swarm --json` form does not create a global alias.
