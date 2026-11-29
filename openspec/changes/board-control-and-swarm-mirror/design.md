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
5. Accept exact model names from flat options and `@meta` groups under the confirmed role contract. Exclude permission and mode controls. Store only the explicitly confirmed `model` display name. A provider confirmation alone does not approve publication. Publish a bounded, safe label only when a local approved model list permits it. Otherwise use null in status and snapshots and an empty mirror label. Never publish arbitrary tool names, model values, paths, or handles. The board's `unknown` display bucket is not structured telemetry attribution.
6. Bind each detail action, kill confirmation, editor buffer, and queued command to the connection generation and fresh snapshot instance. A disconnect immediately invalidates them. A new hello does not restore control before a fresh snapshot. Discard stale actions even when worker IDs recur. The editor owns printable `q`, Esc cancels, and Ctrl-C quits.
7. The watch stream ignores non-EOF input. EOF or broken stdout ends the stream and releases its watcher. Direct watch proves the protocol path only. The retained agy 1.5.20 pane reports `unknown board backend "acporter"`, so native rendering remains blocked until a supported host proves it. Setup reports the verified direct-watch path and the unsupported-host limitation instead of promising Alt+S success.
8. Archive `cli-operator-experience`, then `fail-closed-role-selection`, then this board change. Continue with droid, catalog, fleets, telemetry, and config skills. The predecessor evidence gates remain open until revision-matched evidence exists.

## Risks and Recovery

- Older daemons omit `workerControl`. The board remains read-only for those daemons.
- Unrecognized host ancestry maps to `unknown`. It does not affect permission checks.
- Provider updates can remove the sidecar configuration. Run setup again without overwriting foreign files.
- Verify backups before host configuration edits. Restore only files that have not changed concurrently.
- If the adapter fails at the ACP handshake, remove its source registration. Keep the native Codex integration.
