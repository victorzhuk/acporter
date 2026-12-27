# Spec Delta

## MODIFIED Requirements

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
