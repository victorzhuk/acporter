# OMP mesh peers

acporter can join the local OMP daemon's `agents` room to discover live OMP sessions that acporter did not start and send one message to a peer's main agent. Attached peers keep their own lifecycle. acporter cannot spawn, close, interrupt, approve, or meter them.

## Support and limits

- Supports OMP daemon control protocol `1` with agent mesh protocol `3`, checked against `omp/19.8.14`. Other version pairs are refused with `mesh_incompatible`.
- Protocol `3` routes `send` and `deliver` solely by `toPid` with no `sessionId` or incarnation token, and OMP restores `sessionId` from the session file header on resume. acporter resolves peer references against its latest observed live roster immediately before sending, but cannot prevent an in-flight target switch or identical `(pid, sessionId)` recurrence on resume or switch-back.
- Each OMP recipient accepts at most 20 final messages per 10 minutes from one process until its user types. Because acporter joins with one process ID, callers share that budget.
- Late replies arriving after a wait ends are refused with a failed receipt. acporter keeps no inbox.

## Enable the backend

The backend is disabled by default. Add `[backends.omp-mesh]` to the trusted user registry at `$XDG_CONFIG_HOME/acporter/config.toml` (or `~/.config/acporter/config.toml`) or a `conf.d/*.toml` drop-in:

```toml
[backends.omp-mesh]
enabled = true
# dir = "/absolute/path/to/omp/run/daemon"
```

When `dir` is omitted, acporter checks:

1. `$OMP_DAEMON_DIR` (if absolute)
2. `$XDG_STATE_HOME/omp/run/daemon` (if `$XDG_STATE_HOME` is absolute and `$XDG_STATE_HOME/omp` exists)
3. `$HOME/.omp/run/daemon` (if `$HOME` is absolute)

`OMP_DAEMON_TCP` is ignored. Because the systemd user service may not inherit custom environment variables, set `dir` explicitly for non-default locations.

Verify and reload:

```sh
acporter config check
acporter reload
```

`acporter reload` applies config and drop-in changes to a running daemon. An active bridge reads the catalog again on each `tools/list`, so backend enablement, fleet `mesh`, and `mesh_scope` changes take effect on the same bridge. A host that caches the tool list may need a restart after enabling the backend.

A `[fleets.<name>]` table in `conf.d/*.toml` patches earlier definitions key by key in sorted filename order. A drop-in that sets only `mesh` or `mesh_scope` keeps the fleet's earlier `agents` and `sources` allow-lists. `mesh_scope` requires effective `mesh = true`.

## CLI commands

```sh
acporter peers
acporter peers --all
acporter peers --fleet review
acporter --json peers
acporter peer-send --wait 0 "$peer" "ping"
acporter peer-send --fleet review "$peer" "ping"
acporter --json peer-send --wait 30 "$peer" "report status"
acporter peer-send --all --wait 120 "$peer" "report status"
```

- Without `--all`, commands scope to the current working directory's exact workspace. `--all` matches every workspace and is mutually exclusive with `--fleet`: combining them exits 2 locally before contacting the daemon. A missing working directory fails locally before contacting the daemon.
- `--fleet <NAME>` uses the named fleet's `mesh` access and `mesh_scope`. Default `workspace` scope matches the bridge cwd exactly. `subtree` includes child directories and applies only to a named fleet configured for it with `mesh_scope = "subtree"`. With the backend enabled, the built-in `--fleet default` uses `workspace` scope, the same mesh scope as omitting `--fleet`. A fleet without `mesh = true` fails with `mesh_forbidden`. A daemon that does not advertise `fleetMesh: true` fails a fleet-scoped request before writing a frame with `the connected daemon does not support fleet-scoped mesh peer operations`.
- `--wait` ranges from `0` to `1800` seconds (default `120`). `0` returns right after the delivery receipt.
- Exit status is `0` for `replied` and `no_reply`, and `1` for `rejected`, `unconfirmed`, and preflight errors.
- With `--json`, started sends write their outcome JSON to stdout with empty stderr; preflight errors write to stderr with empty stdout.

## MCP tools

When catalog discovery succeeds, the bridge reads `peerMessaging` and `meshScope` from the live catalog, not only from hello. An unscoped bridge lists two additional tools when the catalog reports `peerMessaging: true` and hello advertised `peerMessaging: true` or `fleetMesh: true`. A named fleet lists them only when hello advertised `fleetMesh: true`, the fleet catalog reports `mesh: true`, and the catalog reports `peerMessaging: true`. A successful catalog that omits `peerMessaging` uses the legacy unscoped hello fallback only when the bridge has no `--fleet`, hello advertised no `fleetMesh`, and hello advertised `peerMessaging: true`; named fleets never use that fallback.

- `mesh_peers` (read-only): list live peers in the bridge workspace's exact directory (or its child subtree when the named fleet sets `mesh_scope = "subtree"`). The description states the active scope.
- `mesh_send`: send one message (`peer`, `prompt`, optional `waitSeconds` `0..=1800`) to a peer in that scope. The description states the active scope.

The bridge asks for the scoped catalog on each `tools/list` request, so a reload that changes backend enablement, `mesh`, or `mesh_scope` updates the tools and scope on the same bridge. Tool calls still carry the launch fleet, so the daemon enforces its current rules.

Named fleets without `mesh = true` omit both tools. Direct calls still forward with the fleet, and the daemon refuses them with `mesh_forbidden`; the daemon also refuses mesh requests when the backend is disabled. An unknown fleet returns `unknown_fleet` from catalog discovery and from calls. A daemon that does not advertise `fleetMesh: true` refuses fleet-scoped mesh requests before writing a frame; MCP reports `mesh_unavailable`. Calls never accept `cwd`, `workspace`, or `all`. On `rejected` and `unconfirmed`, `mesh_send` returns `isError: true` with the full outcome JSON.

If hello advertises `peerMessaging: true` but catalog discovery fails, the bridge falls back to the four base session tools only.

## Outcomes

Preflight errors return an IPC error without a delivery outcome (`mesh_disabled`, `mesh_forbidden`, `mesh_unavailable`, `mesh_untrusted`, `mesh_incompatible`, `unknown_fleet`, `unknown_peer`, `self_peer`, `nested_control`, `busy`, `prompt_too_large`, `response_too_large`, `invalid_workspace`, `cancelled`).

Once the send frame starts writing, the message settles as one of:

| Outcome | Meaning | Reasons |
| --- | --- | --- |
| `replied` | Correlated final reply received (`truncated: true` past 128 KiB UTF-8 boundary) | — |
| `no_reply` | Positive receipt confirmed admission, no final reply returned | `not_requested`, `deadline`, `cancelled`, `peer_left`, `disconnected`, `disabled` |
| `rejected` | Definite refusal before delivery | `not_found`, `refused` |
| `unconfirmed` | Delivery may have succeeded; do not resend automatically | `deadline`, `peer_left`, `disconnected`, `cancelled`, `disabled`, `unknown` |

## Privacy and access boundaries

- Telemetry, journals, history, OTLP exports, and daemon logs never store peer titles, paths, references, session IDs, process IDs, prompts, replies, or tokens. Content-free IPC byte and frame counters count peer traffic under daemon-scope unclassified traffic.
- acporter verifies ownership and permissions on the daemon directory, token file (`O_NOFOLLOW`, regular file, mode `0o077 == 0`), socket, and peer credentials (`SO_PEERCRED`) before sending the token.
- Nested acporter workers are refused with `nested_control` before opening any mesh link. Messages targeting an OMP process in the caller's ancestry are refused with `self_peer`.
- The link joins on demand, publishes minimal presence (`project: "/"`, `title: "acporter"`, `status: "idle"`, no session file, no subagents), and leaves after 60 idle seconds with no active operation or pending wait.

## Rollback

Remove `[backends.omp-mesh]` from your config and drop-ins before downgrading to an older binary, because older versions reject unknown top-level tables. No stored state requires migration.
