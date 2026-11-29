## Context

The board reads snapshots and history. Only the daemon can resolve snapshot worker IDs to session handles. The agy sidecar supports remote boards through an NDJSON CLI protocol. Codex lists ACP adapter threads through its existing App Server thread store.

## Goals and Non-Goals

- Add board controls without exposing handles or changing MCP tools.
- Group live workers by the spawning host. Treat attribution as display metadata, not authority.
- Mirror lifecycle facts without exposing transcripts.
- Do not register brokered workers as native agy conversations or patch provider binaries.

## Decisions

1. Advertise controls through `workerControl`. Resolve each worker ID against the request workspace, then use the existing session paths. The board declines permissions and requires confirmation before kill.
2. Derive a short controller name from peer process ancestry. Expose it only in snapshots. Preserve worker selection by daemon instance and worker ID when groups fold.
3. Use the agy remote-board seam. Serve a snapshot roster and a bounded sequence of lifecycle messages. Send a full document after reconnect or a gap. Refuse conflicting setup files.
4. Enable native Codex multi-agent mode alongside acporter MCP. Reuse the Codex thread store through `codex-acp` if its ACP handshake succeeds.

## Risks and Recovery

- Older daemons omit `workerControl`. The board remains read-only for those daemons.
- Unrecognized host ancestry maps to `unknown`. It does not affect permission checks.
- Provider updates can remove the sidecar configuration. Run setup again without overwriting foreign files.
- Verify backups before host configuration edits. Restore only files that have not changed concurrently.
- If the adapter fails at the ACP handshake, remove its source registration. Keep the native Codex integration.
