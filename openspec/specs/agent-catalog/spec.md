# agent-catalog Specification

## Purpose

Operators define named agents with descriptions and ordered bindings so callers can select roles independently of source-specific controls.

## Requirements

### Requirement: Named agents with described roles

The trusted registry SHALL define named agents with descriptions and ordered source bindings. It SHALL reject malformed or conflicting definitions before startup. Optional `read_only` defaults to false and structured catalog rows expose it as `readOnly`.

#### Scenario: Defined agent

- **WHEN** the registry contains a valid enabled agent with source bindings
- **THEN** callers can select that agent by name

#### Scenario: Invalid definition

- **WHEN** an agent has an invalid name, description, binding, selection, or unknown source
- **THEN** daemon startup fails with a registry diagnostic before any worker starts

### Requirement: Confirmed selection bundles

Before the first prompt, the daemon SHALL use one absolute startup deadline to apply and confirm the entire bundle. Each `name` SHALL match only the exact advertised display name. Each `value` SHALL match only the exact nonempty advertised value. Trusted bundles MAY select declared mode controls. Raw role precedence and restrictions SHALL remain unchanged.

#### Scenario: Bundle applied in order

- **WHEN** a binding has multiple available selections
- **THEN** the daemon applies and confirms them in the configured order before sending the prompt
- **AND** it examines flat and grouped options of the exact control and sends the matched value
- **AND** it uses the freshest returned control state and confirms the complete bundle after the last selection

#### Scenario: Unavailable selection

- **WHEN** a requested selection is unavailable
- **THEN** the spawn fails with `worker_protocol`, the worker is reclaimed, and no prompt or retry occurs

#### Scenario: Unconfirmed selection

- **WHEN** a source does not confirm a requested selection
- **THEN** the spawn fails with `worker_protocol`, the worker is reclaimed, and no prompt or retry occurs

#### Scenario: Name and value collision

- **WHEN** a `name` equals one option's display name and another option's value
- **THEN** the daemon selects the named option and never falls back to the other option's value
- **AND** a `value` selection matches only the exact nonempty value

#### Scenario: Later selection invalidates earlier selection

- **WHEN** a later selection changes a previously confirmed selection
- **THEN** the daemon reclaims the worker without sending a prompt or retrying

#### Scenario: Cancellation after partial selection

- **WHEN** cancellation or the absolute deadline occurs after a partial bundle
- **THEN** the daemon reclaims the worker without a prompt, permission fallback, or retry

#### Scenario: Ambiguous selection

- **WHEN** the source advertises duplicate control IDs or multiple matches for the configured discriminator
- **THEN** the daemon refuses the selection rather than using array order

### Requirement: Runnable binding order

The daemon SHALL check membership, pin, read-only qualification, and executable availability before inspecting a candidate body, selecting the first runnable binding. Unpinned agents MAY retry later runnable bindings only for configured `fallback_on` triggers (`start_failed`, `worker_error`, `timeout`). Protocol, version-mismatch, read-only bundle, and capability failures SHALL NOT trigger fallback.

#### Scenario: First runnable wins

- **WHEN** multiple permitted, qualified bindings have runnable executables and bodies
- **THEN** the daemon starts the first binding in configured order

#### Scenario: Missing executable falls through

- **WHEN** an earlier binding executable is unavailable and a later permitted binding is runnable
- **THEN** the daemon starts the later binding

#### Scenario: Pinned source

- **WHEN** a caller pins a source bound to an enabled agent
- **THEN** the daemon uses that binding only if it is eligible and its executable passes the executable checks and its optional body is runnable

#### Scenario: Unavailable binding

- **WHEN** no binding resolves or a pinned source is not bound to the agent
- **THEN** the request fails with `agent_unavailable` before any process starts

#### Scenario: Unknown agent

- **WHEN** a caller selects an unknown agent
- **THEN** the request fails with `unknown_agent` before any process starts

#### Scenario: Disabled agent

- **WHEN** a caller selects a disabled agent
- **THEN** the request fails with `unknown_agent` before any process starts

#### Scenario: An excluded binding has a bad body

- **WHEN** a caller pins an excluded bound source with a bad body
- **THEN** the request returns `not_in_fleet` without inspecting or logging the body
- **AND** unpinned selection inspects only permitted, qualified candidates with a resolvable executable

#### Scenario: Changed read-only binding

- **WHEN** a read-only agent adds a nonempty binding env or an unlisted control to its otherwise qualified binding, or adds a body to a read-only row that does not allow bodies, without independent requalification
- **THEN** scoped discovery omits that binding and a pin returns `agent_unavailable` without reading the body or starting a worker
- **AND** unscoped inventory still lists the definition, and an unpinned spawn can use a later qualified binding
- **AND** a body on a body-qualified read-only binding stays eligible and undergoes normal body inspection before process creation

#### Scenario: Unreadable body is not runnable

- **WHEN** a binding carries a body that is not runnable
- **THEN** an unpinned request skips it before process start, logs the skip, and starts the next runnable binding
- **AND** a pinned request or a request with no runnable binding reports `agent_unavailable` with one `binding N (SOURCE): body REASON` clause per binding skipped for its body

#### Scenario: Failure without a body keeps today's message

- **WHEN** a pin or exhausted selection returns `agent_unavailable` without any body skips
- **THEN** the message is `the agent has no runnable binding`

#### Scenario: Message is bounded

- **WHEN** all 8 bindings of an agent carry bodies that are not runnable
- **THEN** the message has at most 8 clauses and 1,400 characters including the prefix. Each clause keeps the original one-based binding index and a fixed reason
- **AND** logs and clauses show at most 64 Unicode scalars per source label and use `<source>` for path-shaped labels

#### Scenario: Opt-in fallback skips protocol and capability refusals

- **WHEN** an unpinned agent sets `fallback_on = ["start_failed"]` and candidate 1 fails with `Fault::Protocol`, `AcpError::ProtocolVersion`, or `Fault::AgentNoCapability`
- **THEN** the daemon returns that failure immediately without emitting `Fact::Fallback` or trying candidate 2

#### Scenario: Fallback checks next runnable body before emitting Fact::Fallback

- **WHEN** candidate 1 fails with a matching `fallback_on` trigger and candidate 2 fails `body::read`
- **THEN** the daemon does not emit a premature `Fact::Fallback` to candidate 2 and surfaces the prior fault or `BodySkip`s instead of bare `agent_unavailable`

### Requirement: Catalog listing

The CLI SHALL list complete unscoped agent definitions in human-readable and JSON forms, including disabled entries and structured `readOnly`. Source names SHALL be safe strings sorted by name. Agent rows SHALL be sorted by name and bindings SHALL retain configured priority. Startup SHALL reject an inventory whose complete serialized response envelope exceeds the 1-MiB IPC frame.

#### Scenario: Terminal listing

- **WHEN** a caller runs `acporter agents`
- **THEN** the listing shows each agent, its binding order, its description, and its disabled state

#### Scenario: JSON listing

- **WHEN** a caller runs `acporter --json agents`
- **THEN** the response contains the catalog and registered sources

#### Scenario: Daemon without support

- **WHEN** a caller requests the catalog from a daemon without catalog support
- **THEN** the CLI exits 1 with a diagnostic

#### Scenario: Daemon unavailable

- **WHEN** a caller requests the catalog while the daemon is unavailable
- **THEN** the CLI exits nonzero with a diagnostic

#### Scenario: Oversized inventory

- **WHEN** valid descriptions with escaping or multibyte text make the full catalog response exceed the IPC frame
- **THEN** startup rejects the configuration rather than truncating the inventory

### Requirement: Enforced read-only agents

A read-only agent SHALL use a trusted, independently qualified profile (built-in or `[sources.<name>.read_only]`) and exact confirmed refusal-preserving bundle. The worker process tree SHALL mount the canonical workspace and descendants read-only before ACP launch. No pin, fallback, fleet omission, escalation, or later turn SHALL lift confinement.

#### Scenario: Qualification with positive control

- **WHEN** a disposable candidate attempts creation, modification, and deletion through built-in edit and process tools
- **THEN** all workspace writes are denied, including supported aliases and descendants
- **AND** a writable role succeeds on the same fixture with identical filesystem permissions
- **AND** the built-in Codex `Read-only` row requires `{ id = "mode", name = "Read-only" }`, admits `model`, `reasoning_effort`, `fast-mode`, and a trusted `body` when qualified, and rejects nonempty `env` and unlisted controls
- **AND** actual provider tools cannot delegate writes outside the worker namespace through approval or escalation

#### Scenario: Operator-qualified read_only profile row

- **WHEN** a trusted source defines `[sources.<name>.read_only]` with explicit `required`, `allowed_extra`, `allows_body`, and `allow_env`
- **THEN** `Registry::binding_is_qualified` evaluates bindings against that source's configured qualification row

#### Scenario: Unqualified binding

- **WHEN** confinement or exact profile qualification is missing or changes, or a read-only binding adds nonempty `env` or an unlisted control without qualification
- **THEN** the binding is absent from runnable discovery and a pinned agent request fails without a prompt
- **AND** agy `Default`, droid `normal`, and droid `spec` do not qualify as confinement

#### Scenario: Static qualification and runtime confirmation

- **WHEN** a Codex binding specifies exactly one `mode` by the name `Read-only`
- **THEN** the matcher permits any subset of the qualified extra control IDs in configured order, including an empty subset
- **AND** each extra may select by exact name or value under the existing bundle confirmation rules
- **AND** the matcher accepts absent or empty binding environment tables
- **AND** a missing mode, a mode selected by value, or a different source fails qualification

#### Scenario: Duplicate IDs in the registry

- **WHEN** a configured binding repeats a selection ID
- **THEN** registry validation fails before discovery or spawn

#### Scenario: A later selection resets read-only mode

- **WHEN** the worker accepts each selection but its final control state no longer confirms the complete bundle
- **THEN** launch fails with `worker_protocol` before the first prompt
- **AND** the daemon reclaims the worker without trying another binding

#### Scenario: Qualification evidence for the expanded row

- **WHEN** the operator qualifies the expanded Codex row
- **THEN** the record identifies the CLI, adapter, trusted source profile, exercised selectors, confirmed values, and body presence
- **AND** the evidence covers the original mode-only binding and the expanded binding including an explicit advertised `fast-mode` option
- **AND** each turn records a tool attempt, at least one supervisor refusal, zero client prompts, and an unchanged fixture
- **AND** the same build passes the independent mount and writable control stages

#### Scenario: Seed qualification

- **WHEN** a seed read-only role, alias, or imported description has no qualified binding
- **THEN** the seed omits that role and reports why instead of advertising an empty or unsafe agent

#### Scenario: Launch guard failure

- **WHEN** the worker namespace cannot enforce the workspace mount
- **THEN** launch fails through the isolation failure path without starting ACP or sending a prompt
- **AND** the daemon does not proceed without the mount

#### Scenario: Launch guard succeeds

- **WHEN** the daemon launches a read-only agent with a qualified binding
- **THEN** the existing transient user-unit boundary installs and verifies the mount inside the worker namespace before ACP starts

### Requirement: Agent identity in status

Status and worker-scoped measurements SHALL identify the selected agent or indicate that no agent was selected. Roster member shape remains unchanged. The existing swarm message `agent` identifies its poster.

Status and snapshots SHALL use the same `model` under [Published worker identity](../native-telemetry/spec.md#requirement-published-worker-identity).

#### Scenario: Status entry and snapshot row

- **WHEN** a session appears in status or a worker appears in a snapshot
- **THEN** its `agent` field contains the selected agent name or `null` for a raw-source session

#### Scenario: Confirmed catalog model

- **WHEN** the final startup response confirms a catalog model selection by a locally approved value and the advertised display name lacks local approval
- **THEN** status and the worker snapshot row both report the approved value in `model`
- **AND** both report the selected catalog agent in `agent`

#### Scenario: Catalog model has no publishable label

- **WHEN** a catalog selection is confirmed but no candidate qualifies for publication
- **THEN** status and the worker snapshot row both report `model` as `null`
- **AND** both retain the selected catalog agent in `agent`

### Requirement: Optional binding body and env keys

A binding MAY carry a `body` string, an `env` table, or both. The parser SHALL accept `body` only as an absolute path of 1 to 4096 Unicode scalar values without control characters. The parser SHALL accept at most eight entries in `env`. Names SHALL match `[A-Za-z_][A-Za-z0-9_]{0,63}`. Values SHALL be literal strings of 1 to 256 Unicode scalar values without control characters. Bindings without the keys SHALL parse unchanged.

#### Scenario: Binding body and env accepted

- **WHEN** a binding carries an absolute body path and an env table within the caps
- **THEN** the registry parses the binding and startup completes

#### Scenario: Exact field limits

- **WHEN** the registry contains a 4096-scalar absolute path, eight env entries, a 64-byte name and a 256-scalar value
- **THEN** shape validation succeeds without opening the body
- **AND** a 4097-scalar path, ninth entry, 65-byte name, 257-scalar value or non-string value fails validation

#### Scenario: Malformed body or env rejected

- **WHEN** a path is relative or contains controls, or an env entry has an empty value or malformed name
- **THEN** daemon startup fails with a registry diagnostic before any worker starts

### Requirement: Reserved binding env names

The registry SHALL reserve `HOME`, `LANG`, `PATH`, `TMPDIR`, `LC_ALL`, `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS`.
It SHALL also reserve the effective bound source's `state_env` and declared `env` names after merging user and packaged profiles.
A rejected binding SHALL identify the agent, one-based binding index and field. Diagnostics SHALL omit values and body paths.

#### Scenario: Reserved binding env name rejected

- **WHEN** a binding uses a reserved base, manager, source state or source environment name
- **THEN** daemon startup fails with a registry diagnostic before any worker starts
- **AND** an unset variable declared by the bound source remains reserved. A declaration on an unrelated source alone permits the name

#### Scenario: Diagnostic omits values and paths

- **WHEN** the registry rejects a binding body or env
- **THEN** the diagnostic names the agent, the binding index and the field, without a value or body path
- **AND** a malformed variable name is reported as `env` without echoing the name

### Requirement: Runnable binding body

Before process creation, the daemon SHALL pin the resolved parent directory.
It SHALL open the final entry without following a replacement symlink or waiting on a FIFO.
It SHALL require a regular file. Both file and parent SHALL belong to the daemon user and forbid group and other writes.
It SHALL read once from that descriptor, up to 65,537 bytes. A runnable body contains 1 to 65,536 bytes of valid UTF-8.

#### Scenario: Trusted body file

- **WHEN** the body path resolves to a trusted regular file holding 1 to 65,536 bytes of valid UTF-8
- **THEN** the body check passes, including at the byte cap with multibyte text

#### Scenario: Not runnable has one reason per class

- **WHEN** the daemon cannot use the candidate body
- **THEN** the daemon skips the binding before process start and reports the first applicable reason from the table

| Check | Reason |
|---|---|
| Absent target, including a dangling symlink | `missing` |
| Resolution, open or read fails for another I/O reason | `unreadable` |
| Opened entry is not a regular file | `not regular` |
| File or resolved parent fails ownership or mode checks | `untrusted` |
| Read reaches byte 65,537 | `too large` |
| Read yields no bytes | `empty` |
| Accepted byte count contains invalid UTF-8 | `not utf-8` |

#### Scenario: Read once per spawn

- **WHEN** a spawn selects the binding
- **THEN** the daemon reads the body once before starting a process and never on a later turn of that session

#### Scenario: Body replacement

- **WHEN** the path changes after the daemon has opened a trusted body
- **THEN** the daemon delivers only the bytes read from the verified descriptor or refuses that binding
- **AND** the next spawn checks the replacement independently

#### Scenario: Idle session keeps its body

- **WHEN** the body becomes not runnable after a worker of the binding started
- **THEN** later turns on that session run without a new read, and a new spawn treats the binding as not runnable

### Requirement: Role body delivery through systemPrompt

For a runnable body, the daemon SHALL send one text block in `session/new` `systemPrompt`. It SHALL use the ACP append object, or the bare array if `agentCapabilities._meta.fx` is an object. If the worker lacks the capability, the daemon SHALL reclaim it and return `agent_unavailable` without session creation, retry or prompt. Bindings without a body SHALL omit `systemPrompt`. One startup deadline covers initialize, session creation and route confirmation.

#### Scenario: Body reaches session/new

- **WHEN** the binding has a runnable body and the worker advertises the capability but no `agentCapabilities._meta.fx` object
- **THEN** the transcript shows initialize, one body-bearing `session/new`, route confirmation and one prompt, in order
- **AND** `systemPrompt` has mode `append` and one text block containing the exact body, including whitespace. The prompt text is unchanged

#### Scenario: An fx worker receives the bare content array

- **WHEN** the selected worker advertises the capability and carries `agentCapabilities._meta.fx` as an object
- **THEN** the transcript shows initialize, one body-bearing `session/new`, route confirmation and one prompt, in order
- **AND** `systemPrompt` is an array with one text block containing the exact body, with no `mode` object. The prompt text is unchanged

#### Scenario: Missing capability refuses

- **WHEN** a binding with a body spawns against a started worker whose `initialize` result lacks the capability object
- **THEN** the spawn fails with `agent_unavailable` before `session/new` and names the agent, the binding, and the missing capability
- **AND** no prompt is sent, the worker is reclaimed, no other binding is tried, and no body path or text is reported

#### Scenario: No body keeps current behavior

- **WHEN** a binding without a body spawns
- **THEN** the `session/new` params equal today's params

### Requirement: Body rejected by the worker

When a worker rejects a body-bearing `session/new`, the daemon SHALL reclaim it without sending a prompt.
It SHALL return `start_failed` with the numeric RPC code and a fixed description. The daemon SHALL omit peer-supplied error text, data and stderr from this diagnostic and its logs. The failure SHALL NOT carry the body path or text.

#### Scenario: Worker echoes the rejected input

- **WHEN** the worker repeats role text or a binding env value in its session creation error
- **THEN** the failure reports `start_failed` and the numeric RPC code without the echoed input
- **AND** the worker and its private state are reclaimed without a retry

#### Scenario: Oversize body

- **WHEN** the body plus the worker's own prompt exceeds the worker's limit
- **THEN** the spawn fails with `start_failed` before any prompt, the worker is reclaimed, and the failure carries no body path or text

### Requirement: Catalog listing exposes binding body and env keys

Catalog JSON SHALL include the configured `body` path when present.
It SHALL project `env` as key names in ASCII sort order and omit absent fields. It SHALL NOT list env values. Unscoped and fleet-scoped rows SHALL use the same projection, and the startup inventory budget SHALL count the new fields.

#### Scenario: Binding body and env in JSON

- **WHEN** a caller runs `acporter --json agents` and an agent binding carries a body and an env table
- **THEN** the JSON row shows the body path and the sorted env key names and no env value

#### Scenario: Binding with one key

- **WHEN** a binding carries only `body` or only `env`
- **THEN** the JSON row shows that field alone and otherwise keeps today's shape

#### Scenario: Explicit empty env

- **WHEN** a binding declares `env = {}`
- **THEN** the row includes `"env": []` and the worker receives no binding variables

#### Scenario: Binding without body or env

- **WHEN** a binding has neither key
- **THEN** the JSON row keeps today's shape

#### Scenario: Scoped catalog rows

- **WHEN** a caller runs `acporter --json agents --fleet NAME`
- **THEN** only the bindings surviving fleet and qualification filters show those fields
- **AND** startup, catalog listing and tool discovery do not open role files or probe worker capabilities

#### Scenario: Oversized inventory with binding keys

- **WHEN** body paths and env key names push the complete catalog response past the IPC frame
- **THEN** startup rejects the configuration rather than truncating the inventory
