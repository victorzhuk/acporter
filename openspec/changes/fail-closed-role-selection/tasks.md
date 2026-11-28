## 1. Local access

- [x] 1.1 Add optional CLI and MCP role input. Check ordinary spawn and invalid role input.
- [x] 1.2 Advertise role support in existing IPC negotiation. Verify that a legacy daemon receives no role-bearing spawn.

## 2. Worker startup

- [x] 2.1 Apply and confirm a role before prompting. Verify both advertised config paths with the ACP peer.
- [x] 2.2 Verify unavailable and unconfirmed roles fail without sending a prompt and reclaim the worker.

## 3. Verification

- [x] 3.1 Verify the affected CLI and MCP paths under a disposable user manager.
- [x] 3.2 Validate this change in strict mode.
