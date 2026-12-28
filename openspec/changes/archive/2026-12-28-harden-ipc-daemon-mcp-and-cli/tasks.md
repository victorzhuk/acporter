# Tasks

## 1. Signal Safety, `EINTR` Retry, and Endpoint Hardening

- [x] 1.1 Add `ErrorKind::Interrupted` retry loops with deadline recomputation to `FrameReader::read_chunk`, `FrameReader::skip_line`, and `ipc::write_frame_bounded` (`crates/acporter-client/src/ipc.rs`), `mcp::read_line`/`skip_line` (`crates/acporter/src/mcp.rs`), `gate::released` (`crates/acporter/src/gate.rs`), and `client::connect_attempt` (`crates/acporter-client/src/client.rs`); verify with unit/signal tests interrupting reads and writes.
- [x] 1.2 Mask `SIGTERM`/`SIGINT`/`SIGHUP` on spawned daemon threads, save/restore `errno` in `record_signal`, roll back `sigaction` on partial failure, install the signal pipe before starting threads/backends, and fix `signal_tests` restore order in `crates/acporter/src/daemon/mod.rs`; verify with `daemon::signal_tests` and a `SIGHUP` test under live traffic.
- [x] 1.3 Harden `Endpoint::bind` (`crates/acporter-client/src/endpoint.rs`) to validate `XDG_RUNTIME_DIR` with `symlink_metadata` + `0o7777 == 0o700`, open `acporter.lock` with `O_NOFOLLOW` + verify `is_file()` + `0o600`, probe stale sockets with a bounded non-blocking connect, and eliminate the umask socket-permission window; verify with `endpoint.rs` unit tests.

## 2. Client Library Reliability and Capabilities

- [x] 2.1 Distinguish zero-byte timeout from partial-write failure in `ipc::write_frame_bounded` and keep shared `Client` connections alive on zero-byte timeout in `Inner::write_frame` (`crates/acporter-client/src/client.rs`); delegate `Client::connect`/`from_stream` to `handshake_bounded`; verify with client timeout and trickling-handshake tests.
- [x] 2.2 Add typed capability errors in `acporter-client` (`spawnRole`, `spawnAgent`, `fleets`, `workerControl`, `peerMessaging`, `fleetMesh`), gate `Interrupt`/`Kill`/`Message` on `self.worker_control` in `Client::require`, and map each accurately in `crates/acporter/src/mcp.rs`; verify with client and MCP tests against legacy hello frames.
- [x] 2.3 Change `Request::Events.cwd` to `Option<String>` (or reject non-UTF-8 before `frame()`), reject embedded NUL bytes in `connect_addr`, fail closed in `client::route`/`deliver` on missing `id` or unknown shapes, adopt poison-tolerant locks in `client.rs`, call `fail_all()` in `Client::drop`, and fix `dropping_client_wakes_blocked_demux_promptly` to assert actual `demux` thread exit; verify with `cargo test --locked -j 2 -p acporter-client -- --test-threads=2`.

## 3. Daemon Accept Loop, Reload, `ThoughtFlusher`, and `claim`

- [x] 3.1 Release `op.thought.buf` before socket writes and decouple slow 10-second blocking writes from the global `ThoughtFlusher` thread (`crates/acporter/src/daemon/connection.rs`); verify with a slow-client test proving sibling flushes and `cancel`/`end` finish without waiting 10 s.
- [x] 3.2 Run `SIGHUP` reloads on a coalescing background worker, set `endpoint.listener` non-blocking (handling `WouldBlock`), set write timeout before `busy` refusals, enforce a 5–10 s `read_frame_bounded` handshake deadline, track/sever/join active connections on shutdown, stop `backends` before `thought_flusher`, unlink `endpoint.socket` under `_lock`, and note restart-only telemetry export settings on `Shared::reload` (`daemon/mod.rs`, `connection.rs`); verify with daemon lifecycle and slowloris tests.
- [x] 3.3 Replace panicking `std::thread::spawn` with `thread::Builder::new().spawn` (`daemon/mod.rs`, `connection.rs`, `client.rs`, `mcp.rs`) and wrap `connection.ops`, `collector.unsubscribe`, and `mcp::Server::inflight` in RAII `Drop` guards; verify with error-rollback unit tests.
- [x] 3.4 Reject cross-connection `claim` during `Phase::Starting`/`Phase::Busy` with `busy` and canonicalize outside `self.unclaimed` (`daemon/acp.rs`, `connection.rs`), replace `cursors.lock().expect(...)` with `lock(&cursors)`, and offload `Reload`/`History`/`Events` from connection reader threads so `Cancel`/`Decision` stay responsive; verify with concurrency tests in `crates/acporter/tests/daemon.rs`.

## 4. MCP Protocol, Memory Bounds, and Wire Parity

- [x] 4.1 Update `mcp::claim_spawn` (`crates/acporter/src/mcp.rs`) to clean up `provisional` and return `tool_failure` instead of `process::exit(1)`, check `context.modern && context.elicitation` in `retry_call` before consuming `continuations.pending`, and adopt poison-tolerant locks across `mcp.rs`; verify with MCP unit/integration tests.
- [x] 4.2 Bound `id`/`requestId` to `ID_LIMIT`, store `Arc<str>` once in `Tombstones`, cap/TTL-evict `server.provisional`, and execute blocking `gate.writer` + `op.cancel_bounded` off the stdin reader thread on `notifications/cancelled` (`mcp.rs`); verify with memory-bound and blocked-cancel tests.
- [x] 4.3 Run `spawn_arguments_repeat` after JSON-RPC `classify`, legacy `Ready`, and `modern_guard` (scoped to `params.arguments`); add unknown-field allowlists to `spawn` and remaining IPC ops; apply `ipc::repeated_key` across all IPC frames; guard `frame["to"]` inside `if cursor.is_none()` in `ipc.rs`; align `waitSeconds: null`, unknown `mesh_send` outcome `isError`, `tools/list` `cursor`, fractional JSON-RPC IDs, and dual `result`+`error` responses; verify with `ipc.rs` and `mcp.rs` tests.

## 5. CLI, `config check`, and `help.rs`

- [x] 5.1 Call `client.claim` before `print_result` in `cli::emit_turn` (closing the handle on stdout error), validate `pin.is_some() && agent.is_none()` after the `spawn` option loop, skip `env::current_dir()` on `agents`/`reload`, and reject non-UTF-8 `cwd` in `cli.rs` and `mcp.rs`; verify with CLI unit and integration tests.
- [x] 5.2 Reject `--json` combined with `-h`/`--help` (exit 2) in `main.rs` and `config.rs`, exit 1 on missing explicit `--drop-in-dir` in `config.rs`, use `cli::print_result` for `--version` and fix `--version extra` in `main.rs`, and sync `help.rs` for `setup --telemetry`, `spawn --role`/`--agent`, `swarm --json`, `config --drop-in-dir`, and `history`/`events` `--all`/`--workspace`; verify with `crates/acporter/tests/cli.rs`.
- [x] 5.3 Run `umask 0022 && timeout 5m cargo test --locked -j 2 --workspace -- --test-threads=2` (and affected ignored `daemon`/`nested` tests) confirming all pass.
