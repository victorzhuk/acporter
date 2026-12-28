# mcp-and-cli-session-access Specification

## Purpose

CLI users and MCP hosts can submit turns, observe progress, and decide permissions through one local session service.

## Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. MCP SHALL enforce schemas for `acp_spawn`, `acp_send`, `acp_close`, and `acp_status`. Status SHALL report `model` per `native-telemetry`'s Published worker identity requirement. Legacy peers MAY omit `model`. Status SHALL report catalog `agent` or `null`. Spawn SHALL accept an agent or a source. The operations SHALL add no handle fields. Other session results SHALL remain unchanged except `turnTelemetry`.

#### Scenario: First terminal result

- **WHEN** spawn completes its first prompt
- **THEN** the CLI or MCP caller receives the handle, assembled answer, and ACP stop reason

#### Scenario: Concurrent progress

- **WHEN** two independent turns interleave ACP updates
- **THEN** each caller receives only its own progress and terminal outcome

#### Scenario: Failed operation

- **WHEN** a valid tool invocation targets an expired handle
- **THEN** the caller receives an operation failure, with a nonzero CLI exit or a failed MCP tool result

#### Scenario: Confirmed model in status

- **WHEN** a session confirms a model selection with a valid, locally approved label
- **THEN** `acp_status` and CLI status report the same published label as the worker snapshot row

#### Scenario: Default model in status

- **WHEN** a raw-source session uses an advertised default model with a valid, locally approved label
- **THEN** `acp_status` and CLI status report that label and `agent: null`

#### Scenario: Unapproved model in status

- **WHEN** the startup model is absent or every candidate fails local approval or label validation
- **THEN** `acp_status` and CLI status report `model` as `null` and omit the rejected candidates from their output

#### Scenario: Agent spawn

- **WHEN** a caller supplies an agent and prompt without a source
- **THEN** the daemon selects an eligible binding and returns the first terminal result

#### Scenario: Agent with role refused

- **WHEN** an `acp_spawn` request supplies both `agent` and `role`
- **THEN** the bridge returns `invalid_arguments` before contacting the daemon

#### Scenario: Missing source and agent

- **WHEN** an `acp_spawn` request supplies neither `source` nor `agent`
- **THEN** the bridge returns `invalid_arguments` before contacting the daemon

#### Scenario: Invalid agent spawn fields

- **WHEN** a request supplies an empty, duplicate, or conflicting field
- **THEN** the boundary rejects the request before daemon contact or worker startup

#### Scenario: Legacy daemon without agent support

- **WHEN** a caller sends an agent spawn through a client connected to a daemon without boolean true agent support
- **THEN** the client refuses the request before writing the spawn frame

### Requirement: MCP revision compatibility

The bridge SHALL support the lifecycle and error envelopes of revisions 2025-11-25 and 2026-07-28 over stdio.

#### Scenario: Handshake client

- **WHEN** a 2025-11-25 client initializes, signals readiness, and lists tools
- **THEN** the negotiated capabilities and tool schemas allow a call

#### Scenario: Per-request version

- **WHEN** a 2026-07-28 client calls server/discover or sends a supported versioned tools/list directly
- **THEN** the bridge answers each request under that revision

#### Scenario: Invalid protocol message

- **WHEN** a caller sends an unknown RPC method with an ID
- **THEN** the bridge returns the JSON-RPC method-not-found error with the matching ID

#### Scenario: Transport fault

- **WHEN** the daemon disconnects during a turn
- **THEN** the waiting caller receives a failure and the bridge never retries the prompt automatically

### Requirement: Daemon identity on local IPC

The daemon SHALL identify its running build version during IPC negotiation so local callers can verify which installed build answered.

#### Scenario: Candidate readiness probe

- **WHEN** a local readiness probe negotiates IPC and requests status
- **THEN** it receives the running daemon's build version independently of the IPC revision, even when no sessions exist

### Requirement: Permission routing

Each permission decision MUST be tied to one pending action and the originating caller. Only an explicit eligible human choice SHALL authorize it.

#### Scenario: Interactive decision

- **WHEN** an ACP worker requests permission during a turn with an interactive CLI or eligible MCP host
- **THEN** the caller sees the action and choices and its selection is returned to that worker once

#### Scenario: Modern continuation

- **WHEN** a 2026-07-28 host answers an input_required result and repeats the continuation
- **THEN** the first valid answer resumes the pending turn and replay cannot dispatch another decision or prompt

#### Scenario: No decision

- **WHEN** the caller declines, cannot display the request, times out, disconnects, or supplies an expired decision
- **THEN** the action receives no authorization and cannot wait indefinitely

#### Scenario: Concurrent decisions

- **WHEN** two eligible responses to the same permission request arrive concurrently
- **THEN** exactly one response can select an option and the worker receives only that decision

#### Scenario: Decision from another caller

- **WHEN** a different caller supplies the pending action's continuation before its expiry
- **THEN** the bridge rejects it and the originating caller can still answer before the deadline

### Requirement: Cancellation and bounded streams

The bridge and daemon SHALL bound input and output and remain responsive to cancellation while a prompt runs.

#### Scenario: Abandoned spawn

- **WHEN** the caller disappears before first-handle handoff completes
- **THEN** the turn is cancelled and its unclaimed worker is reclaimed within the cleanup deadline

#### Scenario: Backpressure

- **WHEN** a slow reader fills its output budget or submits an oversized frame
- **THEN** that connection is terminated or receives a bounded failure while unrelated callers continue

#### Scenario: Follow-up cancelled

- **WHEN** a parent cancels a running follow-up with an outstanding permission request
- **THEN** the pending decision is cancelled and the worker either acknowledges cancellation or is terminated at the deadline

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

### Requirement: CLI result destinations

The four one-shot session commands SHALL print readable results on terminal stdout and compact JSON on redirected stdout. A global `--json` prefix SHALL select compact JSON on either destination. MCP and IPC results SHALL remain unchanged, except for additive `model`, `agent`, and `turnTelemetry` fields. The global `--json` prefix SHALL also select compact JSON for `agents`. The existing mirror command-specific JSON form remains separate. Fleet-scoped `agents` SHALL use the same global prefix.

#### Scenario: Terminal session lifecycle

- **WHEN** an operator spawns, sends, queries status, and closes a session from one workspace on a terminal
- **THEN** spawn displays the full handle and stop reason, and send displays the stop reason without a handle
- **AND** turns display the answer or an explicit empty-answer message
- **AND** status displays source, state, memory bytes, and CPU microseconds without a handle column
- **AND** unavailable readings differ from zero, empty status identifies the workspace as empty, and successful close confirms closure

#### Scenario: Machine output

- **WHEN** stdout is redirected or the operator invokes `acporter --json COMMAND` for spawn, send, status, or close
- **THEN** stdout contains one compact JSON value and one terminating newline with the existing fields and types

#### Scenario: Invalid JSON prefix

- **WHEN** the operator repeats the global prefix or applies it to an unsupported command
- **THEN** the CLI rejects the invocation with exit 2 before attempting the operation

#### Scenario: Mixed daemon status shapes

- **WHEN** terminal, redirected, explicit JSON, and MCP callers query newer and legacy peers
- **THEN** newer status includes the additive string or null `model`, legacy status may omit it, and no new handle field appears

#### Scenario: Catalog JSON output

- **WHEN** the operator invokes `acporter --json agents`
- **THEN** stdout contains the complete catalog as one compact JSON value and a terminating newline

#### Scenario: Fleet catalog JSON output

- **WHEN** the operator invokes `acporter --json agents --fleet NAME`
- **THEN** stdout contains the scoped catalog as one compact JSON value and a terminating newline

#### Scenario: Turn telemetry in JSON results only

- **WHEN** spawn or send completes a turn on redirected stdout, with the global `--json` prefix, or through MCP and IPC
- **THEN** the result carries the additive `turnTelemetry` object
- **AND** the same turn on a terminal prints today's output without turn telemetry

### Requirement: Analyst CLI result destinations

The CLI SHALL use the existing global JSON prefix contract for telemetry, history and events without changing existing commands.

#### Scenario: Analyst JSON output

- **WHEN** the operator invokes `acporter --json telemetry --all`, `acporter --json history` or `acporter --json events`
- **THEN** stdout contains one compact JSON value followed by a newline
- **AND** analyst results use the safe projection on terminal and redirected stdout

#### Scenario: Analyst invalid invocation

- **WHEN** the operator repeats `--json`, places it after the command, or supplies invalid arguments
- **THEN** the CLI exits 2 before connecting to the daemon

### Requirement: CLI interactive output isolation

The CLI SHALL send progress only to terminal stderr and prompt for permission on the controlling terminal. Terminal display SHALL neutralize control characters in external text and preserve line feeds within answer text.

#### Scenario: Permission with redirected result

- **WHEN** a turn requests permission while the caller has a controlling terminal and redirects stdout
- **THEN** the terminal displays the request, numbered choices, and cancel action separately from stdout
- **AND** the chosen permission ID applies only to the pending action
- **AND** stdout contains only the compact JSON result

#### Scenario: Hostile display text

- **WHEN** an external title, label, or option contains terminal control characters
- **THEN** its displayed text cannot move the cursor or create a new choice line

### Requirement: Confirmed spawn role

The CLI and MCP bridge SHALL accept an optional non-empty spawn role. A role-bearing spawn SHALL fail before the first prompt unless the daemon supports role selection and the source confirms the requested setting. The broker SHALL NOT retry without the role. A role SHALL select only a source-advertised role or an exact advertised model display name in flat options or an `@meta` group. Permission and mode controls SHALL NOT be selected as roles.

#### Scenario: Legacy daemon

- **WHEN** a caller explicitly requests a role and the connected daemon does not advertise role support
- **THEN** the caller receives a failure and the client sends no spawn request
- **AND** an ordinary spawn can still use that daemon

#### Scenario: Confirmed source selection

- **WHEN** the source advertises the role directly or through an `@meta` model option and confirms the selected value for the corresponding config ID
- **THEN** the broker sends the initial prompt and returns the ordinary spawn result

#### Scenario: Unavailable or unconfirmed selection

- **WHEN** the source does not advertise the requested role or does not confirm the selected value
- **THEN** spawn fails, the worker is reclaimed, and the source receives no prompt

#### Scenario: No role requested

- **WHEN** a caller omits the role
- **THEN** the broker sends the initial prompt without changing the source's configuration

#### Scenario: Later catalog identity

- **WHEN** a later catalog adds optional agent identity
- **THEN** a raw spawn without role or agent retains its existing behavior

#### Scenario: Flat model selection

- **WHEN** the caller supplies the exact name of a flat `model` option
- **THEN** the broker applies its advertised value and requires source confirmation before sending the first prompt

#### Scenario: Mode and permission are not roles

- **WHEN** the caller supplies a mode or permission control as `acp_spawn.role`
- **THEN** the broker refuses the value before sending the first prompt

### Requirement: Advertised agents in the tool list

The bridge SHALL list eligible enabled agents and safe source names. It SHALL omit unqualified read-only bindings, model values, paths, and internal policy, including binding body paths and env keys. Discovery SHALL have a deadline and not block other requests. It SHALL return the static base list if the catalog is unavailable. Neither dynamic nor fallback lists SHALL be publicly cached. Descriptions SHALL fit 6,000 Unicode characters in complete lines and give the exact omitted count.

#### Scenario: Catalog listed

- **WHEN** the daemon returns a catalog to the session bridge
- **THEN** the spawn tool description lists eligible agent names and descriptions and the safe source names

#### Scenario: Empty catalog

- **WHEN** no eligible agents exist but raw sources are available
- **THEN** discovery advertises the available raw source names

#### Scenario: Daemon unreachable

- **WHEN** the daemon cannot answer the catalog request
- **THEN** the bridge lists the base session tools without a catalog

#### Scenario: Discovery recovery

- **WHEN** the daemon recovers after a discovery timeout
- **THEN** fresh discovery returns current eligible entries instead of a cached fallback

#### Scenario: Unicode listing limit

- **WHEN** the eligible listing exceeds 6,000 characters
- **THEN** the bridge keeps complete Unicode lines and reports the exact number of omitted entries

#### Scenario: Binding keys stay out of the tool list

- **WHEN** the daemon returns a catalog whose bindings carry `body` and `env` keys
- **THEN** the spawn tool description carries no body path and no env key name

### Requirement: Fleet-scoped bridge discovery

The bridge SHALL scope catalog discovery to its configured fleet. It SHALL distinguish an unknown fleet from an unavailable catalog and SHALL NOT retry unscoped or cache discovery results.

#### Scenario: Fleet narrows advertisement

- **WHEN** a session bridge selects a fleet and the daemon returns its catalog
- **THEN** the spawn tool description lists only agents and sources permitted by that fleet
- **AND** it excludes disabled agents and unqualified read-only bindings

#### Scenario: Unknown fleet response

- **WHEN** the daemon answers a fleet-scoped catalog request with `unknown_fleet`
- **THEN** the bridge returns `unknown_fleet` for that call instead of listing the base tools

#### Scenario: Fleet catalog unavailable

- **WHEN** an offline or unsupported daemon cannot answer a fleet-scoped catalog request
- **THEN** the bridge lists only the static base session tools without a catalog
- **AND** it does not retry unscoped or cache the fallback

#### Scenario: Fleet discovery isolation

- **WHEN** discovery requests catalogs for different fleets or follows daemon recovery
- **THEN** each request uses fresh data and never exposes a cached list from another fleet

### Requirement: Turn telemetry in session results

Successful spawn and send results SHALL carry `turnTelemetry`.
Single-handle status SHALL carry the last completed result at `sessions[0].turnTelemetry` if one exists. Terminal output SHALL remain unchanged. IPC, CLI JSON, and both MCP representations SHALL forward the object unchanged. Legacy peers MAY omit it.

#### Scenario: Send result telemetry

- **WHEN** a send completes a turn on a started worker
- **THEN** the CLI JSON and MCP send results carry that turn's `turnTelemetry` object with `spawnMs` null

#### Scenario: Telemetry in status

- **WHEN** status is requested for one handle after a turn ended with a worker stop reason
- **THEN** the result carries that turn's `turnTelemetry` object in both MCP representations and in CLI JSON

#### Scenario: One row in a list

- **WHEN** an unfiltered status request returns exactly one session
- **THEN** the row omits `turnTelemetry`. Only a request with a handle selects the retained object

#### Scenario: Legacy daemon without telemetry

- **WHEN** a client connected to a daemon without turn telemetry spawns, sends, or queries status
- **THEN** results omit `turnTelemetry`, the client accepts them, and every existing field is unchanged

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

### Requirement: Early session frame

A daemon that advertises `earlyHandle` SHALL write one `session` frame per spawn after the worker session exists and before the first turn runs. The frame SHALL carry `handle`, `worker`, `source`, `agent` as a string or null, and `model` only when the session confirmed it. The terminal spawn result SHALL NOT change.

#### Scenario: Handle before the first turn ends

- **WHEN** a spawn runs its first prompt on a daemon that advertises `earlyHandle`
- **THEN** the caller receives a `session` frame with the handle before any update and before the terminal frame of that operation

#### Scenario: One handle for the whole spawn

- **WHEN** the first turn of a spawn completes
- **THEN** the `session` frame and the terminal spawn result carry the same handle

#### Scenario: Cancelled first turn leaves no session

- **WHEN** a caller cancels the spawning operation during its first turn
- **THEN** the operation ends with `cancelled` and a status query no longer lists the handle

### Requirement: Agent catalog tool

The bridge SHALL expose `acp_agents` without arguments and refuse `requestState` for it. A catalog-backed tool list SHALL carry it after the base session tools and mark it read-only. The fallback list SHALL stay the base session tools. The call SHALL NOT depend on the workspace directory of the bridge.

#### Scenario: Catalog-backed list carries the catalog tool

- **WHEN** the daemon returns a catalog to the session bridge
- **THEN** the tool list carries `acp_agents` after the four base session tools and marks it read-only

#### Scenario: Fallback list stays at the base tools

- **WHEN** the daemon cannot answer the catalog request
- **THEN** the tool list carries no `acp_agents`

#### Scenario: Catalog without a workspace directory

- **WHEN** a host calls `acp_agents` on a bridge whose workspace directory no longer exists
- **THEN** the call answers the catalog and a tool that needs the workspace answers `invalid_workspace`

### Requirement: Agent catalog tool result

The tool SHALL answer with the daemon catalog of the fleet scope of the bridge: per agent `name`, `description`, `state`, `readOnly`, and the source names of its bindings, plus the permitted `sources`. It SHALL omit body paths, `env` names, and selected values. `state` SHALL be `disabled`, `unavailable`, `read-only`, or `enabled`, ranked as `acporter agents` ranks them. A catalog of an unexpected shape SHALL fail with `invalid_catalog`.

#### Scenario: Scoped catalog answer

- **WHEN** a host calls `acp_agents` on a bridge that selected a fleet
- **THEN** the daemon receives the fleet-scoped catalog request and the result lists the agents and sources of that fleet

#### Scenario: Binding keys stay out of the result

- **WHEN** the daemon catalog carries bindings with `body`, `env`, and `set` entries
- **THEN** the result carries no body path, no env name, and no selected value

#### Scenario: Unknown fleet

- **WHEN** the daemon answers the catalog request with `unknown_fleet`
- **THEN** the call fails as a tool failure that carries the `unknown_fleet` code

#### Scenario: Catalog unavailable

- **WHEN** the daemon cannot answer the catalog request
- **THEN** the call fails as a tool failure with `daemon_unavailable` or `daemon_timeout` and returns no catalog

#### Scenario: Unexpected catalog shape

- **WHEN** the daemon answers the catalog request with a catalog whose `agents` or `sources` is missing or is not an array
- **THEN** the call fails as a tool failure with `invalid_catalog` and returns no catalog

### Requirement: Idle continuation sweeper parking

With no pending permission continuations, the bridge SHALL park its expiry sweeper on a condition variable until insertion or shutdown.

#### Scenario: Idle continuation sweeper sleeps until needed

- **WHEN** a `stdio-bridge` process holds no pending modern permission continuations
- **THEN** its expiry sweeper parks on a condition variable with zero periodic 1-second wakeups
- **AND** inserting a continuation wakes the sweeper to retire it at its expiry deadline
- **AND** inserting an earlier deadline wakes a timed wait, and resolving a continuation prevents a second decision at expiry
- **AND** shutdown sets the stop flag and notifies the condition variable so the sweeper thread exits cleanly

### Requirement: Progress opt-out and thought coalescing

On opt-out, the daemon SHALL suppress `ipc::update` frames and preserve startup, permissions, terminal replies and telemetry. Otherwise it SHALL emit the first thought immediately and bound the delay for subsequent chunks.

#### Scenario: Progress opt-out omits unconsumed updates

- **WHEN** an MCP call omits `progressToken` or a CLI turn runs with non-terminal stderr against a daemon advertising `progressOptOut`
- **THEN** the caller sends `"progress": false` on the spawn or send request
- **AND** the daemon suppresses `Thought`, `ToolCall`, and `Other` IPC frames while delivering `Started`, `Permission`, and terminal frames
- **AND** answer assembly, tool tracking, and telemetry counters remain complete

#### Scenario: Leading-edge thought coalescing

- **WHEN** a caller requests progress and a worker emits rapid `Update::Thought` chunks then pauses
- **THEN** the daemon emits the first thought chunk after idle immediately so paused streams never stall buffered text
- **AND** subsequent consecutive chunks coalesce within a bounded `150 ms` or `UPDATE_TEXT_CUT` window
- **AND** any `ToolCall`, `Other`, `Permission`, or non-cancel terminal frame flushes pending thought text immediately, while cancellation drops buffered thought text
- **AND** the oldest buffered character starts a non-resetting timer that flushes even without another callback
- **AND** joining chunks preserves the ordered text of individually capped updates, including multibyte characters
- **AND** no delayed flush can follow cancellation, completion or operation ID reuse

#### Scenario: Escaped spawn names

- **WHEN** a decoded IPC spawn or MCP `acp_spawn` contains duplicate keys, including escaped equivalents in nested arguments
- **THEN** the request fails before admission even when the operation name uses JSON escapes
- **AND** unrelated requests containing spawn text retain their existing parsing behavior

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
