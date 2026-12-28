# Spec Delta

## ADDED Requirements

### Requirement: Daemon signal safety, non-blocking accept, and isolated thought flushing

The daemon SHALL route `SIGTERM`, `SIGINT`, and `SIGHUP` to its poll thread, preserve `errno` in `record_signal`, roll back partial `sigaction` installs, run `SIGHUP` reloads on a coalescing background worker, accept non-blockingly, bound handshakes to 5–10 s, and flush trailing thoughts without holding `op.thought.buf` across blocking socket writes.

#### Scenario: Slow reader cannot stall unrelated thought flushes or cancel

- **WHEN** one client fills its socket buffer while another turn streams thoughts or receives `cancel`
- **THEN** the global `thought-flusher` thread does not block for 10 seconds on the slow client and `cancel`/`end` finish promptly

#### Scenario: Slowloris handshake and blocking accept mitigated

- **WHEN** 64 clients connect and send zero or trickling bytes, or a peer aborts between `poll` and `accept`
- **THEN** handshakes expire at 5–10 s instead of 300 s and `accept()` ignores `WouldBlock` without blocking `SIGTERM`

#### Scenario: Clean daemon shutdown order

- **WHEN** the daemon receives `SIGTERM`
- **THEN** active connections are severed/joined, `backends` stop before `thought_flusher`, and `endpoint.socket` is unlinked while the endpoint lock is still held

#### Scenario: Thread exhaustion handled without daemon panic

- **WHEN** `thread::Builder::new().spawn` returns `EAGAIN`
- **THEN** admission rolls back `ops`/`connections`/`inflight` via RAII guards and replies `busy` without crashing the daemon

### Requirement: Bounded MCP memory and non-blocking cancellation

`stdio-bridge` SHALL bound `server.provisional`, enforce `ID_LIMIT` on `id` and `requestId`, store `Arc<str>` once in `Tombstones`, check caller eligibility in `retry_call` before consuming pending continuations, and execute blocking cancel writes off the stdin reader thread.

#### Scenario: Large requestId notifications cannot amplify memory

- **WHEN** a client sends 1,024 `notifications/cancelled` frames carrying 1 MiB `requestId` values
- **THEN** the bridge rejects or bounds IDs at `ID_LIMIT` instead of allocating ~2 GiB

#### Scenario: Ineligible retry preserves continuation

- **WHEN** a legacy or non-elicitation caller replays a valid `requestState` before expiry
- **THEN** `retry_call` rejects it without consuming the continuation so the originating caller can still respond

#### Scenario: Cancel notification never starves stdin reads

- **WHEN** `notifications/cancelled` arrives while `gate.writer` is blocked on a concurrent elicitation
- **THEN** the stdin reader marks cancellation and retires continuations immediately while blocking cancel writes run off the reader thread

### Requirement: Strict JSON-RPC envelope and wire parity

`mcp.rs` SHALL validate JSON-RPC envelopes, legacy initialization, and `modern_guard` before checking duplicate keys inside `params.arguments`. `ipc.rs` SHALL reject unknown fields on `spawn` and session ops, run `repeated_key` across all IPC frames, and keep `Request::Events` serialization valid. CLI `spawn` SHALL validate `--source` without `--agent` after option parsing and preserve `cwd` UTF-8 checks.

#### Scenario: Duplicate keys in notification or malformed envelope

- **WHEN** an uninitialized client or notification sends `tools/call` for `acp_spawn` with repeated keys
- **THEN** JSON-RPC envelope, initialization, and `modern_guard` checks execute first and never emit a tool `result` for a notification

#### Scenario: Unknown spawn IPC fields rejected

- **WHEN** a direct IPC `spawn` frame includes unknown fields such as `body` or `env`
- **THEN** `ipc.rs` rejects it before admission

#### Scenario: Reordered CLI spawn flags and non-UTF-8 cwd

- **WHEN** an operator invokes `acporter spawn --source codex --agent review "prompt"` or runs from a non-UTF-8 directory
- **THEN** reordered `--source` + `--agent` succeeds and non-UTF-8 `cwd` fails explicitly instead of substituting `U+FFFD`

## MODIFIED Requirements

### Requirement: Request and handle ownership

The daemon SHALL apply request ID uniqueness to every new operation and serialize disconnect reclamation with handle adoption. A claim, send, or close SHALL return `busy` while the spawn announcing the handle still runs (including across connections). CLI `emit_turn` SHALL claim before writing stdout. `mcp::claim_spawn` SHALL return a tool error instead of exiting the process.

#### Scenario: A pending ID is reused

- **WHEN** a catalog or snapshot request reuses an in-flight turn ID
- **THEN** the daemon sends an uncorrelated invalid request error and closes the connection

#### Scenario: Disconnect races a claim

- **WHEN** a claim and the originating connection’s disconnect concern the same unclaimed handle
- **THEN** the first claimant keeps the session or the claim receives unknown_handle once cleanup owns it

#### Scenario: An unclaimed workspace moves

- **WHEN** the workspace is renamed after a spawn result is delivered and the client disconnects before claiming it
- **THEN** the daemon stops the worker and releases its state after the stop succeeds

#### Scenario: Claim during the first turn

- **WHEN** a claim from the same or another connection names a handle whose first turn still runs
- **THEN** the claim receives `busy` and the session stays with the spawning operation

#### Scenario: Claim after the first turn

- **WHEN** the spawn that announced the handle delivered its terminal result
- **THEN** a claim inside the claim deadline succeeds

#### Scenario: Send during the first turn

- **WHEN** a send or a close names a handle that a spawn on the same connection announced and whose first turn still runs
- **THEN** the call receives `busy` and the session stays with the spawning operation

#### Scenario: A repeated claim

- **WHEN** a connection claims a live handle twice after the terminal spawn result
- **THEN** both claims succeed

#### Scenario: Kill during the first turn

- **WHEN** a kill names the worker of a spawn whose first turn still runs
- **THEN** the kill succeeds and the operation ends with `cancelled`

#### Scenario: CLI claims before printing and MCP survives failed claim

- **WHEN** CLI stdout is backpressured during spawn or one `mcp::claim_spawn` call fails
- **THEN** CLI calls `client.claim` before writing stdout (closing the handle on write error) and MCP removes the provisional handle and returns `tool_failure` instead of exiting

### Requirement: Offline CLI help

The CLI SHALL offer root and command help on stdout without the daemon, a parent host, or a terminal. `--json` combined with `-h` or `--help` SHALL exit 2. Invalid invocation SHALL return a command-specific diagnostic. Help SHALL accurately document `setup --telemetry`, `spawn --role`/`--agent`, `swarm --json`, `config --drop-in-dir`, and `history`/`events` scope flags.

#### Scenario: Root and command help

- **WHEN** the operator invokes `-h`, `--help`, `help`, `help COMMAND`, or `COMMAND -h` or `COMMAND --help` without extra operands
- **THEN** the CLI exits 0 with no stderr and prints the applicable synopsis on stdout

#### Scenario: Global JSON rejects help flags

- **WHEN** the operator invokes `acporter --json spawn --help` or `acporter --json config check --help`
- **THEN** the CLI exits 2 with no stdout and a diagnostic on stderr

#### Scenario: Invalid invocation

- **WHEN** the operator omits the command, names an unknown command or help topic, or supplies invalid arguments
- **THEN** the CLI exits 2 with no stdout and gives a one-line diagnostic on stderr without raw terminal control characters

#### Scenario: Flag-looking data

- **WHEN** a prompt operand equals `--help` or a forwarded gate argument equals `--help` or `--json`
- **THEN** the CLI preserves that operand as data

#### Scenario: Board and mirror command help

- **WHEN** an operator requests help for `board`, `swarm`, or `swarm-setup` without a daemon, parent host, or terminal
- **THEN** the CLI prints the applicable synopsis on stdout and exits 0 without stderr
- **AND** the existing `swarm --json` form remains command-specific and does not create a global alias

#### Scenario: Agent catalog help

- **WHEN** the operator requests help for `agents` or agent spawning
- **THEN** the CLI prints the applicable offline synopsis

#### Scenario: Fleet selection help

- **WHEN** the operator requests help for fleet selection on `agents`, `spawn`, `stdio-bridge`, or setup
- **THEN** the CLI prints the applicable offline synopsis including the single global `--json` prefix where supported

#### Scenario: Analyst command help

- **WHEN** the operator requests root help or help for `telemetry`, `history`, `events`, `telemetry-bridge`, or telemetry setup
- **THEN** offline help lists the applicable command and its options
- **AND** existing help topics and flag-looking prompt data remain unchanged

#### Scenario: Config check help

- **WHEN** the operator invokes `config -h`, `config --help`, `config check -h`, `config check --help`, `help config`, or `help config check`
- **THEN** the CLI prints the same offline help page on stdout and exits 0 with no stderr
- **AND** the page shows `acporter config check [--file PATH] [--drop-in-dir DIR]`, the global JSON form, and the calling-process PATH limitation

### Requirement: Config check result destinations

The CLI SHALL accept only the global `--json` prefix for configuration checks. An explicitly specified missing `--file` or `--drop-in-dir` SHALL exit 1 with a diagnostic instead of succeeding with empty drop-ins.

#### Scenario: Config JSON output

- **WHEN** the operator invokes `acporter --json config check [--file PATH] [--drop-in-dir DIR]`
- **THEN** stdout contains one compact JSON value and one terminating newline
- **AND** a valid check exits 0 and an invalid, untrusted, or explicitly missing file or drop-in directory exits 1
- **AND** stderr is empty in both cases

#### Scenario: Config human output

- **WHEN** the operator invokes `acporter config check [--file PATH] [--drop-in-dir DIR]`
- **THEN** success writes the agent table, sources, fleets, telemetry export, and warnings to stdout with no stderr
- **AND** failure exits 1 with no stdout and writes `acporter: config check: <text>` on stderr

#### Scenario: Config invalid invocation

- **WHEN** an operator repeats `--json`, places it after the command, or supplies invalid arguments
- **THEN** the CLI exits 2 before connecting and preserves the predecessor usage diagnostic contract
- **AND** the global JSON scope diagnostic lists `config`
