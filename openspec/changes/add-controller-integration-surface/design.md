# Design

## Context

`ipc.rs`, `client.rs`, and `endpoint.rs` are private modules of the binary-only crate `crates/acporter`. Integration tests cannot reach them, so the daemon harness carries its own raw socket client. A spawn reply carries the handle only after turn 1 ends: `Supervisor::spawn` builds the session with its handle, worker id, source, agent, and approved model, runs the first prompt, and the daemon then registers the result as unclaimed with a 5 second claim deadline. The session bridge reads the catalog through `Request::Agents` and lists four base tools.

## Goals / Non-Goals

**Goals:**

- One library crate a controller links to speak the private IPC.
- The session identity on the wire before the first turn runs.
- A structured catalog answer for MCP hosts, scoped to the bridge fleet.

**Non-Goals:**

- A new IPC revision or a change to the terminal spawn reply.
- Publishing the crate to a registry.
- A claim that succeeds before the first turn ends.
- Changing CLI output, the fallback tool list, or the telemetry bridge.

## Decisions

### The crate

`crates/acporter-client` takes the three modules unchanged. `lib.rs` declares `pub mod client`, `pub mod endpoint`, and `pub mod ipc`, and re-exports `Decision` and `Permission` from `session`, so a consumer names no second crate. `Cargo.toml` makes it a workspace member with `publish = false` and the imports the three files use: `serde`, `serde_json` with `preserve_order`, `session` by path, `thiserror`, and `libc`. Development needs `tempfile` and `ephyra`. Version lines match `crates/acporter/Cargo.toml`. No external dependency is new.

The six `pub(crate)` items become `pub`: `PAGE_RESERVE`, `page_bytes`, `page_budget`, `window_error`, `connect_bounded`, and `call_bounded`. The binary crate drops its three `mod` lines and imports the modules at its root, so every `crate::client`, `crate::ipc`, and `crate::endpoint` path keeps resolving. `BUILD` stays `env!("CARGO_PKG_VERSION")`: both crates take the workspace version. One unlocked `cargo check -p acporter-client` adds one package block to `Cargo.lock` and one dependency line to the block of the binary crate. Every later command runs with `--locked`. The module unit tests move with their files and keep running under `make test`. The `properties` target of the `Makefile` runs the whole workspace, because the property tests move with `ipc.rs`.

### The session frame

`TurnSink` gains `started(&mut self, session: &SessionStarted)` with a default no-op. `SessionStarted` has `handle`, `worker`, `source`, `agent`, and `model`. `Supervisor::spawn` calls it after the session phase turns Busy and before `run_turn`. At that point the worker session exists, the approved model is recorded, and a cancelled or closed start has already left the function, so the frame never announces a session that is about to vanish.

`ipc::session_frame` writes `{"id":N,"session":{"handle","worker","source","agent","model"}}`. `agent` is a string or null. `model` appears only when the session confirmed an approved model name. `hello_reply` gains the `earlyHandle` key. `REVISION` stays `1`.

The client routes the `session` key to `Frame::Started`. Only `Update` and `Observation` frames yield to the update queue cap, so the demux never drops a `Started` frame, and the daemon writes it before any update of the same operation. `Client::early_handle` is true only for the exact boolean `true`.

The daemon records the handle in `Op.announced` from `IpcSink::started`, then writes the frame. The hello reply advertises the capability.

The raw socket harness of the integration tests reads the socket without the crate. Its reply search skips `session` frames. A scenario that reads a stream accepts the announcement before it reads progress frames or the reply.

### The claim window

A spawn result becomes claimable when the first turn ends and the daemon registers it. `claim` answers `busy` when the registry holds no entry for the handle and an operation on the same connection announced it and has not delivered its result yet. `send` and `close` answer `busy` on the same condition. A `message` by worker id is a send and answers `busy` too. Without that refusal the call runs on a session that the claim deadline or the disconnect of the announcing connection can still reclaim. A kill keeps its path: it tears the session down, runs no turn, and still adopts the entry so the reaper cannot race the teardown. The spawn marks its announcement complete when the registration succeeds, under the registry lock, so a later claim takes the status probe path. The registry check stays the final decision under the registry lock. The announced lookup never holds the connection's operation lock while it takes the registry lock, which is the order every other path keeps. A claim from another connection keeps the status probe answer. The registry entry keeps its 5 second deadline from the registration, which precedes the terminal reply.

A cancel of the spawning operation always takes the first-turn failure path: the observed abort outranks any answer the worker gives, the supervisor releases the session, and the operation ends with `cancelled`. A controller needs no close after a mid-turn cancel. An interrupt is different. It cancels the session turn without marking the operation aborted. A worker that answers within the close grace leaves the session idle and the spawn result carries the handle with the `cancelled` stop reason. A worker that does not answer leaves the first-turn failure path, which releases the session. An interrupt that arrives before the prompt frame of the turn is written waits for that frame: the worker notification follows the prompt and the close grace starts there. The `session` frame must not let an interrupt overtake the prompt that it cancels.

### The agent catalog tool

A separate `AGENTS_TOOL` constant describes `acp_agents`: no fields, read-only. `find_tool` resolves it and `tools_with_spawn` appends it. `TOOLS` and the fallback list stay at four tools.

`tool_call` refuses `requestState` for `acp_agents` as it does for `acp_status`. The dispatch sends `Request::Agents` with the fleet of the bridge through `simple_call`. A daemon fault such as `unknown_fleet` surfaces as a tool failure with its code. An unreachable daemon surfaces as `daemon_unavailable`. A daemon that does not answer in time surfaces as `daemon_timeout`. The tool needs no workspace: `tool_call` dispatches it after the argument and `requestState` validation and before the workspace resolution.

The result projects the daemon catalog: `{agents:[{name,description,state,readOnly,bindings:[source]}],sources}`. It omits `set` entries, body paths, and `env` names. The projection reads typed scalars only. A catalog of an unexpected shape fails closed: the call answers the tool failure `invalid_catalog` and returns no catalog. `state` is `disabled`, `unavailable`, `read-only`, or `enabled`, ranked as `acporter agents`. The rank moves out of the CLI row builder into one `pub(crate) fn` the CLI and the bridge share.

The bridge does not derive read-only qualification again. Under a fleet the daemon catalog already holds qualified bindings only.

### Callers

The `drive` loop of `mcp.rs` joins its ignore arm. The CLI and the swarm mirror already match `Frame` with a wildcard arm. The compiler lists any other exhaustive match.

## Risks / Trade-offs

- A consumer that matches `Frame` exhaustively breaks at compile time when the crate gains `Started`. The crate is new, so no consumer exists.
- A raw socket reader that takes the first frame of a spawn as the reply reads the announcement instead. The binary and the session bridge speak through the crate modules. Only the test harness reads raw frames, and it skips the announcement.
- A controller that claims during the first turn receives `busy` and must claim again after the terminal reply, inside the 5 second window.
- A worker that answers an interrupt inside the close grace keeps its session after a cancelled first turn. The controller then owns a live session it did not see complete.
- CI does not run the daemon scenarios. A regression in the daemon path surfaces only in the host run.

## Migration Plan

Operators need nothing: same binary, same revision, same CLI. Build order is the crate, the frame, the tool, the contracts, and the documentation.
