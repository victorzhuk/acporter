# Design

## Context

OMP runs one local daemon per runtime directory. Its `agents` module is a switchboard for live interactive and RPC sessions. These facts come from the OMP 19.8.14 source:

- The daemon listens on `daemon.sock` in `$OMP_DAEMON_DIR`, else `$XDG_STATE_HOME/omp/run/daemon` when `$XDG_STATE_HOME/omp` exists, else `~/.omp/run/daemon`. The `token` file authenticates a client.
- Control hello is `{"v":1,"token":"<token>","client":{"pid":<pid>,"build":"<build>","exe":["<exe>"]}}` followed by `\n`; `exe` is a string array. Welcome is `{"v":1,"daemon":{"pid":<pid>,"build":"<build>","startedAt":<ms>},"caps":{"agents":3,...}}`.
- Control `open` is `{"id":"<id>","op":"open","kind":"agents","scope":{"kind":"global"},"key":"room","label":"agent mesh"}`, answered by `{"id":"<id>","ok":true,"result":{"unit":{"id":"..."},"lease":"...","created":<bool>}}`.
- The second socket performs its own hello/welcome, sends `{"id":"<id>","op":"attach","unit":"<unit.id>"}`, waits for `{"id":"<id>","ok":true,"result":{"unit":{...}}}`, and then upgrades to raw newline-delimited JSON room frames (`state`, `roster`, `peer`, `send`, `deliver`, `receipt`).
- The room fails a send at once when no live recipient has the process ID (`"No live omp instance with pid <n>."`). It holds no mailbox.
- A recipient returns a receipt after its local bus accepts or refuses the message. The room gives up after 30 seconds (`"Delivery unconfirmed (timed out)."`). If the recipient disconnects while a send is pending, the room returns `"Instance <pid> left."`.
- A timeout receipt uses the same `failed` outcome as a definite refusal. Only its text differs.
- `RoomUnit` keys members solely by `pid` and routes `send`/`deliver` solely by `toPid`, carrying no `sessionId`, workspace, or incarnation token. `AgentMesh` publishes state asynchronously via `queueMicrotask`.
- `SessionManager` restores `sessionId` from the session file header on resume (`--resume`, `--continue`, `/resume`), so `(pid, sessionId)` can recur across session switch-back or OS PID reuse combined with resuming the same session file.
- The wire format has no reply identifier. A recipient does not have to answer.
- A recipient can answer only a process that is in its roster.
- A recipient accepts at most 20 final messages from one process in 10 minutes, until its user types.

The protocol is internal to OMP and has no stability promise. Confirmed against the installed `omp/19.8.14` bundle (`cli.js`). A live join still must be confirmed by the isolated smoke test in tasks.md.

## Goals / Non-Goals

**Goals:** Reach live OMP sessions through their native receipt path, report uncertain delivery honestly and keep ACP sessions independent of mesh failures.

**Non-Goals:**

- Control terminals or send keystrokes.
- Address subagents, broadcast, forward progress or provide an inbox.
- Keep mesh messages across a daemon restart.
- Connect to a remote OMP daemon.
- Show peers on the board. `show-mesh-peers-on-board` covers it.

## Decisions

### 1. Add a peer backend beside the ACP backend

`Backends` gains `mesh: Option<OmpMesh>`. `OmpMesh` lives in `daemon/omp_mesh.rs` and has three operations: `peers`, `send` and `close`. It does not use `Supervisor`, `Session`, handles, worker IDs or `Observer` facts.

Alternative: represent a peer as a supervisor session. That would create false process, memory and cancellation controls.

### 2. Use separate operations

IPC gains `peers {cwd?}` and `peer-send {cwd?, peer, prompt, waitSeconds?}`. The MCP names start with `mesh_` because these sessions do not use ACP. A caller cannot confuse a peer with a session that it may close.

Alternative: overload `acp_send` with a peer reference. Its result promises an ACP stop reason, which a mesh reply does not have.

### 3. Join on demand

The first peer operation opens a control connection, completes hello and opens the global `agents` room. A second connection attaches to that room. The control connection owns the lease, so both stay open.

The link closes after 60 idle seconds. A joined member holds a room lease in OMP's daemon. Permanent membership would keep that daemon busy for users who are not messaging peers. It would also show acporter in every full peer list.

On disablement or directory change, retire the old link, waits and roster before admitting new operations. Ignore late events from retired links. Recheck enablement on each operation, including connections with an older hello.

A failed join returns to its caller. The next operation can try again after one second. There is no background reconnect loop.

Alternative: permanent membership with backoff. It lowers first-call latency but adds constant presence and more recovery states.

### 4. Publish a minimal member state

A recipient refuses replies to unknown processes, so acporter must publish state. It uses project `/`, title `acporter`, status `idle`, no session file and no subagents. Default OMP lists filter by project, so they do not show this entry. Full lists do.

acporter identifies itself with its real process ID and executable. It never sends `upgrade`, `shutdown`, `stop` or a process launch command.

### 5. Derive the peer reference

Hash the process ID and session ID with the existing 128-bit workspace-key function under a separate prefix. Reuse `fnv1a`; do not add a dependency. The reference is an address, not a credential. The daemon checks workspace scope on every use.

The same live session keeps its reference after acporter rejoins. A different process ID or session ID changes the reference. Because OMP agent mesh protocol 3 routes solely by `toPid` with no `sessionId` or incarnation field, publishes state asynchronously, and restores `sessionId` from the session file header on resume, this check applies strictly to acporter's latest observed live roster before sending: it cannot prevent an in-flight target switch or PID reuse after the send frame leaves, nor distinguish identical `(pid, sessionId)` recurrence on resume or switch-back. Refuse ambiguous targets. Keep a private map from the current roster to process IDs.

### 6. Correlate with the sender identity

OMP accepts a sender name that matches `[A-Za-z0-9_.-]+`. Each send uses `r-<128 random bits in hex>`. The recipient sees `agent://<acporter-pid>/r-...` and replies to that address. The room returns it as the `to` field of a delivery.

Accept the reply only if both the process ID and the `to` field match. Accept it from any agent inside the addressed process because a subagent may answer. Send the prompt unchanged. OMP already tells the recipient how to reply.

Alternative: put a correlation token in the prompt. That changes user text and depends on model compliance.

### 7. Track one delivery state machine

```text
prepared -> sending -> admitted -> replied | no_reply
    |          |-> replied (final reply before receipt)
    |          |-> rejected
    |          |-> unconfirmed
    |-> fault (nothing sent)
```

Change to `sending` before the first byte is written. From then on, only an exact known refusal can produce `rejected`:

- `No live omp instance with pid <n>.`
- text with the `Refused: ` prefix

Everything else that failed is `unconfirmed`, including future text. `injected`, `woken` and `revived` mean admitted. A valid reply also proves admission.

Use 40 seconds for the receipt deadline, which is above the room's 30 seconds. Start the reply wait at admission. Settle each operation once. A late receipt cannot overwrite a reply.
After admission, loss of the peer or link ends the wait as `no_reply`. Before admission, either loss yields `unconfirmed` once writing starts. Reason codes are `not_requested`, `deadline`, `cancelled`, `peer_left`, `disconnected`, `disabled`, `refused`, `not_found` and `unknown`. Return refusal text only after sanitizing it and limiting it to 256 characters.

### 8. Use one reader and bounded waits

One reader thread owns the room input. It updates the roster, settles pending entries and queues receipts. One mutex protects the roster and pending map. Do not hold it during socket writes or caller callbacks. One writer lock keeps frames whole. Caller threads wait on their own channel.

Limit each frame to `ipc::MAX_FRAME`, pending messages to 32 and join time to 5 seconds. Write timeouts are 5 seconds. A failed or partial write closes the link because later frames would be corrupted. Parse required fields and ignore unknown members.

### 9. Verify the local endpoint

Before the token is read, check that the directory and files have the effective user ID and that others cannot write to the directory. The token must be a regular file with no group or other access. Open it without following symlinks. After connecting, check the peer user with `SO_PEERCRED`. Ignore `OMP_DAEMON_TCP`.

Configuration:

```toml
[backends.omp-mesh]
enabled = true
# dir = "/absolute/path/to/omp/run/daemon"
```

An explicit `dir` wins over `OMP_DAEMON_DIR`. When both are unset, acporter checks `$XDG_STATE_HOME/omp/run/daemon` if `$XDG_STATE_HOME/omp` exists, else `$HOME/.omp/run/daemon`, matching OMP 19.8.14. The user service may not inherit environment variables, so the documentation recommends `dir` for custom locations. An environment variable alone cannot enable the backend.

### 10. Limit who can call

Reuse the daemon's nested-worker check for both operations. This blocks a read-only worker from asking a writable OMP session to act. The existing check treats unreadable process ancestry as not nested; keep that documented limit.

Fleet configuration restricts agents and sources and has no peer rule. Named fleets therefore receive no mesh access. Compare target process IDs with the caller's ancestry to refuse self-messages, which would wait on the caller's own turn.

The same-user socket remains the security boundary. Another program of the same user can already read the OMP token.

### 11. Test with a fake OMP daemon

A test peer implements hello, open, attach, roster, delivery, receipt and fault injection on a temporary socket. End-to-end tests run the real acporter daemon, CLI and session bridge against it. Fixtures use wire samples written from the pinned OMP source, not from the client encoder. An ignored smoke test runs two pinned OMP RPC sessions with an isolated home and runtime directory.

## Risks / Trade-offs

- [OMP changes the internal protocol] -> Refuse other version pairs. Update the pin only after source review and the isolated smoke test.
- [OMP changes behavior without a version change] -> Treat unknown failures as unconfirmed and keep the smoke test for each OMP version update.
- [A peer never answers] -> Return `no_reply` after a bounded wait. Do not call it completion.
- [Callers share one recipient budget because acporter has one process ID] -> Return the refusal and document the 20-message limit.
- [A late reply is lost] -> Refuse it with a clear receipt. The caller can use a longer wait. An inbox needs its own retention and privacy design.
- [A host agent influences an interactive session] -> Require opt-in, enforce workspace scope and exclude nested workers and fleets. The receiving session still applies its own permission policy.
- [Two hosts wait on each other] -> Each wait has a deadline. Neither blocks acporter's other work.

## Migration Plan

1. Install the new daemon with the backend disabled.
2. Add the configuration table and reload.
3. Restart MCP hosts that cache their tool list.
4. Run `acporter peers`, then send to a disposable OMP session.

To roll back, remove the table before installing the older binary. Older versions reject unknown top-level tables. No stored state needs migration.
