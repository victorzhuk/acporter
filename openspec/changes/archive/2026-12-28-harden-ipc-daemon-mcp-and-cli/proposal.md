# Proposal

## Why

Signal delivery (`SIGHUP` reload) currently severs live daemon, client, MCP, and gate connections because sockets with `SO_RCVTIMEO`/`SO_SNDTIMEO` never auto-restart on `EINTR` on Linux. The single global `thought-flusher` thread holds `op.thought.buf` across 10-second blocking writes (enabling cross-connection local DoS), `SIGHUP` reloads block the main `accept`/`SIGTERM` loop, `endpoint.rs` has symlink/umask/blocking-probe gaps, `Inner::write_frame` kills shared connections on zero-byte timeouts, `mcp::claim_spawn` calls `process::exit(1)` on one failed claim, `mcp::Tombstones` allows ~2 GiB memory amplification, and CLI/`help.rs`/`ipc.rs` carry multiple contract mismatches and panics.

## What Changes

- **Signal safety and `EINTR` retry**: Retry `ErrorKind::Interrupted` across `FrameReader::read_chunk`, `FrameReader::skip_line`, `ipc::write_frame_bounded`, `mcp::read_line`/`skip_line`, `gate::released`, and `client::connect_attempt`. Block `SIGTERM`/`SIGINT`/`SIGHUP` on spawned daemon worker/connection threads via `pthread_sigmask`. Save/restore `errno` in `record_signal`, roll back partial `sigaction` installs, install the signal pipe before starting threads/backends, and fix `signal_tests` restore order.
- **`ThoughtFlusher`, accept loop, reload, and shutdown**: Release `op.thought.buf` before socket writes and decouple slow blocking writes from the global timer thread. Run `SIGHUP` reloads on a serialized coalescing background worker. Set `endpoint.listener` non-blocking, set write timeouts before `busy` refusals, bound initial handshakes with `read_frame_bounded` (5–10 s), track/sever/join active connections on shutdown, stop `backends` before `thought_flusher`, unlink `endpoint.socket` while holding `_lock`, and note restart-only telemetry export settings during `Shared::reload`.
- **`endpoint.rs` and `acporter-client` hardening**: Validate `XDG_RUNTIME_DIR` with `symlink_metadata` + `0o7777 == 0o700`, open `acporter.lock` with `O_NOFOLLOW` + verify `is_file()` + `0o600`, probe stale sockets with bounded non-blocking connect, and prevent the umask socket-permission window. Distinguish zero-byte timeout from partial-write corruption in `write_frame_bounded`. Return typed capability errors (`spawnRole`, `spawnAgent`, `fleets`, `workerControl`, `peerMessaging`, `fleetMesh`). Gate `Interrupt`/`Kill`/`Message` on `worker_control`. Delegate `Client::connect`/`from_stream` to `handshake_bounded`. Fix `Request::Events.cwd` non-UTF-8 panic, `Client::drop` (`fail_all()` + real `demux` exit test), `client::route`/`deliver` fail-closed handling, NUL rejection in `connect_addr`, and poison-tolerant locks.
- **Daemon connection, `claim`, and thread safety**: Replace panicking `std::thread::spawn` with `thread::Builder::new().spawn` and RAII `Drop` guards for `ops`, `collector.unsubscribe`, and `mcp::Server::inflight`. Reject cross-connection `claim` during `Phase::Starting`/`Phase::Busy` with `busy` and canonicalize outside `self.unclaimed`. Use poison-tolerant `lock(&cursors)` and offload heavy synchronous queries/reload (`Reload`/`History`/`Events`) from connection reader threads.
- **MCP protocol, continuations, and memory bounds**: Return `tool_failure` instead of `process::exit(1)` in `mcp::claim_spawn`. Move `spawn_arguments_repeat` after JSON-RPC `classify`, legacy `Ready`, and `modern_guard`, scoped to `params.arguments`. Cap/TTL-evict `server.provisional`, bound `id`/`requestId` length (matching `ID_LIMIT`), and store `Arc<str>` once in `Tombstones`. Offload blocking `gate.writer` + `op.cancel_bounded` from the stdin reader thread on `notifications/cancelled`. Check `context.modern && context.elicitation` in `mcp::retry_call` before consuming `continuations.pending`. Close IPC/MCP/CLI wire validation gaps (`spawn` unknown fields, `repeated_key` on all frames, `Request::Events` `to` guard, `waitSeconds: null`, unknown `mesh_send` outcome, `tools/list` `cursor`, fractional IDs, dual `result`+`error`).
- **CLI, `config check`, and `help.rs`**: Call `client.claim` before `print_result` in `cli::emit_turn`. Reject `--json` + `-h`/`--help` with exit 2. Exit 1 on missing explicit `--drop-in-dir`. Validate `--source` without `--agent` after the `spawn` flag loop. Skip `env::current_dir()` on `agents`/`reload`, reject non-UTF-8 `cwd`, use `cli::print_result` for `--version`, fix `--version extra`, and sync `help.rs` synopses and option tables.

Depends on `harden-fleet-mesh-and-dropin-config` (for `fleetMesh` and `Client::peers_for_fleet`) and `fix-session-supervision-and-acp-isolation`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `session-client-library`: Add signal-safe bounded I/O, typed capability errors and zero-byte write timeouts, private endpoint hardening, and real `demux` teardown verification.
- `mcp-and-cli-session-access`: Add daemon signal safety, non-blocking accept, isolated thought flushing, bounded MCP memory and async cancellation, strict JSON-RPC envelope/wire parity, cross-connection `claim` safety, `--json --help` rejection, explicit `--drop-in-dir` checks, and updated `help.rs` contracts.

## Impact

- Code: `crates/acporter-client/src/{client,endpoint,ipc}.rs`, `crates/acporter/src/{main,cli,config,gate,help,mcp}.rs`, `crates/acporter/src/daemon/{mod,acp,connection}.rs`.
- Tests: `crates/acporter/tests/{access,cli,daemon,gate,nested}.rs` plus unit tests in `client.rs`, `ipc.rs`, `endpoint.rs`, `daemon/mod.rs`, `connection.rs`, and `mcp.rs`.
- Dependencies: None (`Cargo.lock` unchanged).
