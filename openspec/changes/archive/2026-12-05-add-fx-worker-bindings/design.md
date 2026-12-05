# Design

The consumer contract is in the agents repository at `openspec/changes/add-dsh-ctl-poc/design.md`, under “Role resolution and staging”. Acporter owns worker launch, ACP negotiation and turn results.

## Protocol baseline

The daemon requests and accepts only ACP v1. Replace the separate literals in `acp.rs` with one `PROTOCOL_VERSION` constant shared by `initialize` and `negotiated_version`. An unsupported version or initialize RPC rejection returns `start_failed`. The supervisor reclaims the worker without retrying.

Use a single version-keyed `session_capability(result, version, name)` lookup for session markers. Version 1 reads only `agentCapabilities.sessionCapabilities.<name>`. This daemon does not call `session/load`.

The wire fields below exist in both protocol versions. This client implements the v1 semantics.

- `session/new` `systemPrompt` is `{mode, content: [{type: "text", text}]}`. `append` adds the text to the worker's own instructions. In v1, an advertised object (including `{}`) enables append. Only override needs an extra marker. Send one nonempty text block. [ACP v1 session setup](https://agentclientprotocol.com/protocol/v1/session-setup#system-prompt). An agent that cannot apply the text returns an error and creates no session.
- `usage_update` is `{sessionUpdate: "usage_update", used, size, cost?}`. `used` and `size` are context token counts of the current session. `cost` is `{amount, currency}`, the cumulative session cost ([ACP v1 session usage](https://agentclientprotocol.com/protocol/v1/prompt-turn#session-usage-updates)). v2 treats `cost` as a patch field: omitted keeps the last value, `null` clears it (ACP v2 `migration`).

The capability paths differ: `agentCapabilities.sessionCapabilities.systemPrompt` in v1, `capabilities.session.systemPrompt` in v2. v2 also moves the turn end: `session/prompt` returns `{messageId}` at insertion and the turn ends at an idle `state_update` that carries the `stopReason`.

Acporter accepts up to 65,536 bytes of role text. The consumer compiler sets a lower 6,144-byte core limit.
fx documents a 64 KiB combined-text limit and append-only delivery. Acporter cannot predict acceptance from file size alone.
A worker rejection after successful local validation is a distinct startup error. [fx ACP server](https://fx.sh/docs/using-fx/acp).

### v2 migration map

Scope of a later v2 change, largest first. None of it is built now. [ACP v2 migration guide](https://agentclientprotocol.com/protocol/v2/migration).

1. Turn end (`acp.rs` `prompt`, `exchange`, `drain`; `supervisor.rs` turn). A v2 `session/prompt` result is `{messageId}` at insertion. The turn ends at the idle `state_update`, whose `stopReason` may be absent. Today `prompt` reads `stopReason` from the result (`acp.rs:383-388`) and `exchange` returns at the response (`acp.rs:529`), so enabling v2 negotiation alone would misclassify prompt insertion as turn completion.
2. Update kinds (`acp.rs` `notice`, 748-782). v2 adds `agent_message`, `agent_thought`, and `state_update`, and has no `tool_call`.
3. Config options (`acp.rs` 1047, 1069, 1117, 1130; both `session/set_config_option` callers). v2 names the key `configId`, groups by `groupId`, and requires `type` on `session/set_config_option`.
4. Initialize (`acp.rs` `initialize`, `negotiated_version`, `parse_line` 807-826). v2 request keys are `capabilities` and `info`. The version mismatch is the `-32022` error with `data.supported`, which `parse_line` drops today. A v1 agent behind a v2 client does not see the v1 client capability fields, so a v2 client reconnects with v1 initialization for those workers.
5. Capability root (`acp.rs` `session_capability`). Add the `capabilities.session.<name>` arm.
6. Usage cost. v2 defines an omitted `cost` as unchanged and a `null` `cost` as cleared. This change keeps the last non-null value of the worker session.
7. Permission request (`acp.rs` `answer`). `title` is a top-level param and the tool call sits in `subject.toolCall`.
8. Tests and peer: the version test in `crates/session/src/acp.rs` (974-1010), `tests/acp.rs`, `tests/support/mod.rs`, `tests/launch.rs`, `tests/read_only.rs`, and `bin/acp_peer.rs` pin v1.

## Binding validation and launch (A1–A2)

`Registry::load` merges packaged and user source records after parsing the individual tables.
Validate field shapes first, then compare each binding against its effective source, including disabled agents.
An override replaces the packaged source's env declarations. An unrelated source's declarations do not reserve names for this binding.
Use the base and manager name lists even when a variable is absent on this host.

Cap env names at 64 ASCII bytes, consistent with the registry's selection IDs. Values allow 256 Unicode scalar values.
Keep the distinction between absent env and an explicitly empty table for catalog serialization.
Reject malformed names using the field name and one-based binding index. Never format a TOML value into a diagnostic.

Only a selected catalog worker receives binding literals. Raw sources and concurrent agents sharing the source get their own environments.
The final worker environment combines base, inherited source variables, binding literals, then its private state variable.
Keep `launch::command` usable by existing raw-source callers.

`Manager::start` currently copies every command variable into `systemd-run`'s own environment.
Sending arbitrary binding names through that path would also configure the manager client.
Carry binding literals separately to the existing release gate and apply them to the child after containment succeeds.
For a nonempty overlay, use a length-delimited payload on the private release pipe. Bound its size before allocation.
A 16 KiB UTF-8 JSON payload covers eight maximum-sized pairs, including escaping.
Consume exactly the declared bytes. A truncated, invalid or oversized payload starts no child.
Keep the original `go\n` release for launches without literals. Gate arguments contain names or program arguments only.
MCP schemas still reject caller overrides. Raw IPC extra fields never enter the launch plan.
Bound the release write by the remaining startup deadline and reclaim the unit after an interrupted release.

## Selection and role delivery (A3–A4)

Apply membership, pin, read-only qualification and executable checks before body I/O in `Supervisor::plan`.
A body or nonempty env changes the launch configuration covered by the existing read-only proof.
Use the same qualification predicate for launch and discovery. Ordinary inventory still lists all configured bindings.

Follow configured symlinks to the intended target as registry trust permits. Pin the resolved parent directory, open the leaf relative to it
with no final symlink traversal and nonblocking open, and check both descriptors. Require the current UID and no group/other write bits.
Read once from that file descriptor with a 65,537-byte limit. Preserve whitespace, line endings and valid multibyte text.
Do not reopen the configured path after validation. A new spawn evaluates the current file. Catalog reads and sends perform no file I/O for the body.
The nonblocking open avoids waiting on a FIFO. Local regular-file I/O and path resolution have no hard latency guarantee.
Check cancellation before starting the selected worker.

A failed candidate contributes its configured index and fixed reason to the diagnostic. Keep at most eight clauses and 1,400 Unicode scalars.
Shorten source labels to 64 scalars and replace path-shaped labels with `<source>` in both skips and capability refusals.
Preserve existing error precedence for unknown agents, fleets, excluded pins and unavailable executables.

Keep the negotiated version and append capability local to this worker. In `acp.rs`, derive the capability from the same
successful initialize reply used by `negotiated_version`. A missing marker fails only a body-bearing launch.
Pass the accepted text only to the catalog session creation request. Use the existing absolute startup deadline for all exchanges.
Keep the task prompt intact and confirm the complete ordered bundle before sending it.
Distinguish a body-bearing `session/new` RPC rejection from later config selection failures inside `new_session_with_bundle`.
For that rejection report its numeric code with fixed local text. A worker can echo submitted instructions in its message, data or stderr.
Keep timeout, cancellation, invalid version and bundle refusal mappings. Every post-launch refusal reclaims the unit and private state without fallback.

The scripted peer in `bin/acp_peer.rs` needs opt-in capability, rejection, transcript and notification fixtures.
Use disposable synthetic body text and env values. The default peer transcript stays compatible with existing tests.

## Turn telemetry (A5)

Keep one completed telemetry object per live session. Capture cold launch time from the same instants as `Fact::Ready`.
`Control::begin_turn` marks prompt admission after readiness, or after an idle worker accepts a send.
Latch the first matching activity for this ACP session while its prompt is outstanding.
Measure through the terminal response using a monotonic clock. `Fact::FirstAnswer` continues to use the first message only.

Project cold CPU from the unit's cumulative completion sample. For a warm turn use checked subtraction of its admission and completion readings.
Read `memory.current` at completion. Retain numeric zero when measured. Each unavailable or decreasing CPU sample affects only the CPU field.
Top-level status samples current memory and cumulative CPU independently of the retained turn.

`Agent::notice` currently drops `params.sessionId`. Preserve the ID for turn attribution.
Validate `usage_update` as a unit and project only the bounded fields in the telemetry delta. The 64-byte currency limit is local to this result.
Keep accepting non-monetary units. Preserve the existing generic progress notification without exposing usage details there.
Under v1 a valid missing or null cost retains the last non-null cost observed for that session during a prompt.
Use the current turn's context counts only. Late, foreign or malformed updates cannot replace them.

Publish the result and retained snapshot before the phase permits another send. A busy read sees the previous completed snapshot.
A recoverable RPC error preserves that snapshot. An abort or overflow that wins over a worker response produces only the existing fault.
In `daemon.rs` carry the snapshot through both `Terminal::Turn` branches, `ipc::turn_reply`, and handled status rows.
The CLI and both MCP projections receive the same JSON value. Listing, history, board, analyst and export paths retain their existing fields.

## Catalog and acceptance (A6–A7)

`binding_row` projects the configured path and sorted env names. Share it with the fleet-filtered inventory.
`catalog_overflow` measures the encoded success envelope with its largest request ID, excluding the framing newline.
Accept exactly 1 MiB and reject one encoded byte more. Test escaped and multibyte paths.
Discovery eligibility depends on configuration and qualification. It does not stat a body, start a worker, or imply live capability support.

The consumer's `research.md` records a direct fx 0.0.18 initialize with protocol 1 and a system prompt marker.
That probe used different staging. It cannot establish body delivery, route confirmation or usage through the installed daemon.
Run the deterministic cases with the scripted peer, then use an authenticated worker through a disposable registry or coordinated consumer fixture.
Record versions, public measurements and scenario outcomes. Keep credentials, paths, role text and raw peer errors out of the acceptance record.
A missing live usage update is a valid `none` result but leaves live usage observation open.

Upgrade the daemon against the existing registry before installing bindings that require the new parser.
Verify backups and active workers before any live replacement. Restore the compatible registry before a downgrade.
Stop recovery if it could overwrite concurrent edits. Archive only after implementation, release checks and the live gate.
Apply the catalog, fleets and worker-bindings deltas in that order. Rehearse the merge in an isolated copy first.
