# Design

## Decisions

- Expose the optional role as `acporter spawn --role ROLE SOURCE PROMPT` and `acp_spawn` input `role`. Reject an empty role before contacting the daemon.
- Add the optional `spawnRole` boolean to the daemon's IPC hello result. The client accepts only `true` as support. The shared client rejects a role-bearing spawn before writing it to an unsupported daemon. Neither path retries without the role.
- Use the existing ACP startup budget for role selection. Prefer an exact match by value in the advertised `role` config option. Otherwise, match by name in the `model` option's `@meta` group. Only non-empty string values qualify.
- Send `session/set_config_option` with the advertised config ID and value. Require the response to report that ID and value as current. If the selection is unavailable or unconfirmed, release the worker through the existing startup failure path. Do not send the prompt.

## Verification

Use a legacy IPC fixture and a deterministic ACP peer. Exercise CLI and MCP without provider credentials. Check that the legacy daemon receives no role-bearing spawn and that a rejected selection receives no prompt.

Existing checked tasks record historical work. Archive only after recording independent revision-matched evidence for the ignored CLI and MCP role cases.
