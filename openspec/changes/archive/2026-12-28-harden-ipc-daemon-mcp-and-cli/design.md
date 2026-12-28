# Design

## Context

See `proposal.md` for defect inventory and dependencies (`harden-fleet-mesh-and-dropin-config`, `fix-session-supervision-and-acp-isolation`). Structural decomposition of `mcp.rs`, `ipc.rs`, and `daemon/connection.rs` is tracked separately in `modularize-core-monoliths`.

## Goals / Non-Goals

**Goals:**
- Prevent signals (`SIGHUP`) from tearing down live connections or corrupting `errno`.
- Isolate slow readers so neither the global `thought-flusher` nor connection reader threads stall unrelated traffic or `cancel`/`decision`.
- Eliminate local DoS, symlink/TOCTOU, unbounded memory, panic-on-spawn, and `process::exit(1)` failure paths across `endpoint.rs`, `acporter-client`, `daemon/`, and `mcp.rs`.
- Align IPC, MCP, CLI, `config check`, and `help.rs` validation and error reporting.

**Non-Goals:**
- Splitting `mcp.rs` or `connection.rs` into submodules (covered by `modularize-core-monoliths`).
- Modifying telemetry storage internals (covered by `fix-telemetry-storage-export-and-engines`).

## Decisions

### 1. Explicit `EINTR` retry + signal masking on worker threads
- **Choice**: Retry `ErrorKind::Interrupted` across all timed socket/stdio/pipe reads and writes (`ipc.rs`, `mcp.rs`, `gate.rs`, `client.rs`), recomputing remaining time from the absolute deadline. Block `SIGTERM`/`SIGINT`/`SIGHUP` via `pthread_sigmask` before spawning daemon threads so signals arrive only on the main `poll` thread. Save/restore `*libc::__errno_location()` in `record_signal`.
- **Rationale**: On Linux, `SA_RESTART` never restarts `read`/`write` on sockets carrying `SO_RCVTIMEO`/`SO_SNDTIMEO`.

### 2. Lock-free `ThoughtFlusher` emission and coalesced background reloads
- **Choice**: Snapshot and clear pending thought text under `op.thought.buf`, drop the lock, then write through a bounded per-connection writer (or short non-blocking write path) so a stalled socket cannot block the global timer thread or `cancel`/`end`. Run `SIGHUP` reloads on a dedicated single worker coalescing pending reload requests via an `AtomicBool` + `Condvar`.
- **Rationale**: Keeps the main `accept`/`SIGTERM` loop and all sibling connections responsive during reloads and slow-client stalls.

### 3. Distinguish zero-byte write timeout from partial write
- **Choice**: Return a structured write outcome from `ipc::write_frame_bounded` indicating whether any byte was written. `Inner::write_frame` calls `fail_all()` only when `wrote_any` is true or the socket failed with a non-timeout error; on zero-byte timeout it restores `WRITE_TIMEOUT` and returns timeout to the single caller.

### 4. Typed capability errors and cross-connection `claim` guard
- **Choice**: Replace bare `io::ErrorKind::Unsupported` in `Client::require` with a typed error distinguishing `spawnRole`, `spawnAgent`, `fleets`, `workerControl`, `peerMessaging`, and `fleetMesh`. Track early-announced sessions in `AcpBackend` (or check `Phase::Starting | Phase::Busy` in `Supervisor::status`/claim) so cross-connection `claim` returns `busy` while the first turn runs.

### 5. MCP envelope ordering, memory bounds, and async cancel
- **Choice**: Run `classify`, legacy `Ready`, and `modern_guard` before checking duplicate keys scoped strictly to `params.arguments`. Enforce `ID_LIMIT` on `id`/`requestId`, store `Arc<str>` once in `Tombstones`, cap/TTL-evict `server.provisional`, and offload `gate.writer` + `op.cancel_bounded` onto a small cancel worker on `notifications/cancelled`. Check `context.modern && context.elicitation` before removing pending continuations in `retry_call`.

### 6. Clean shutdown ordering & offloading heavy connection ops
- **Choice**: Set `endpoint.listener` non-blocking, enforce a 5–10 s `read_frame_bounded` handshake deadline, register active connections in a daemon set so `SIGTERM` severs/joins them, stop `backends` before `thought_flusher`, and unlink `endpoint.socket` before releasing `_lock`. Offload `Reload`/`History`/`Events` from the connection reader thread and replace `cursors.lock().expect(...)` with `lock(&cursors)`.

## Risks / Trade-offs

- [Unlinking socket during shutdown while a new daemon races] -> Lock file `_lock` stays held across unlink, so only the owning daemon removes its own socket.
- [Backgrounding `Reload`/`History`/`Events` on connection threads] -> Bounded by `MAX_IN_FLIGHT` and `thread::Builder::spawn` failure handling (`busy`), keeping `Cancel`/`Decision` instant.
- [Rejecting unknown fields on `ipc::Request::Spawn` breaks undocumented callers] -> Matches `mcp-and-cli-session-access` spec requirements; all documented fields stay accepted.
