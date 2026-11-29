## 1. Local access

- [x] 1.1 Add optional CLI and MCP role input. Check ordinary spawn and invalid role input.
- [x] 1.2 Advertise role support in existing IPC negotiation. Verify that a legacy daemon receives no role-bearing spawn.

## 2. Worker startup

- [x] 2.1 Apply and confirm a role before prompting. Verify both advertised config paths with the ACP peer.
- [x] 2.2 Verify unavailable and unconfirmed roles fail without sending a prompt and reclaim the worker.

## 3. Verification

- [x] 3.1 Verify the affected CLI and MCP paths under a disposable user manager.
- [x] 3.2 Validate this change in strict mode.

## 4. Pre-archive evidence gate

- [x] 4.1 Record revision-matched results for the ignored CLI and MCP role cases using the disposable user manager. Capture legacy refusal before a spawn frame, exact confirmation, and worker reclamation without a prompt on failed selection.
  Evidence: `timeout 180s sh crates/acporter/tests/support/manager.sh cargo test --locked -j 2 -p acporter --test access --test bridge -- role --ignored --test-threads=1` passed 2 CLI cases and 1 MCP case. The CLI reclaimed the worker after an unconfirmed selection. The MCP case verified selection before prompting and refused an empty role.
  `timeout 60s cargo test --locked -j 2 -p acporter --bin acporter a_role_spawn_on_an_unsupporting_daemon_writes_no_spawn_frame -- --test-threads=1` passed. The legacy fixture received the ordinary spawn but no role-bearing frame.
  `timeout 60s cargo test --locked -j 2 -p session --test acp -- --test-threads=1` passed all 27 cases. The ACP peer exercised direct role values and `@meta` model names. Unconfirmed selections produced no prompt for either configuration path.
  Tested HEAD `0a6a53fb67a87be27f52747cae343cbeabb2f33a` plus the worktree diff. SHA-256 of `git diff --binary HEAD -- Cargo.toml Cargo.lock crates` matched before and after: `463a05b2de405e964061a5f0b96d92ecf70a6b46aef43132f3e73959f949324d`.
