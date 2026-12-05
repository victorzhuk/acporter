# Spec Delta — agent-catalog

## ADDED Requirements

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

For a runnable body, the daemon SHALL send one append text block in `session/new` only when the worker advertises `systemPrompt`.
Otherwise it SHALL reclaim the started worker and return `agent_unavailable` without session creation, retry or prompt.
Bindings without a body SHALL omit `systemPrompt`. One absolute startup deadline covers initialize, session creation and route confirmation.

#### Scenario: Body reaches session/new

- **WHEN** the selected worker advertises the capability and the binding has a runnable body
- **THEN** the transcript shows initialize, one body-bearing `session/new`, route confirmation and one prompt, in order
- **AND** `systemPrompt` has mode `append` and one text block containing the exact body, including whitespace. The prompt text is unchanged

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

## MODIFIED Requirements

### Requirement: Runnable binding order

The daemon SHALL check membership, pin, read-only qualification and executable availability before inspecting a candidate body.
It SHALL select the first remaining binding with a runnable or absent body, in configured order.
A pin SHALL try only its bound source. No failure after process start SHALL trigger fallback.
Raw-source spawns SHALL use only source settings.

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

- **WHEN** a read-only agent adds a body or nonempty binding env to its otherwise qualified binding without independent requalification
- **THEN** scoped discovery omits that binding and a pin returns `agent_unavailable` without reading the body or starting a worker
- **AND** unscoped inventory still lists the definition, and an unpinned spawn can use a later qualified binding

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
