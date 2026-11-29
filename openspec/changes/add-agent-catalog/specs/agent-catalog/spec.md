# Agent catalog

## Purpose

Operators define named agents with descriptions and ordered bindings so callers can select roles independently of source-specific controls.

## ADDED Requirements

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

The daemon SHALL select the first eligible binding whose executable passes the same search and executable checks as launch, unless the caller pins a binding source. It SHALL skip a missing or non-executable candidate only before process start and SHALL NOT retry after process start. A pin SHALL NOT fall through.

#### Scenario: First runnable wins

- **WHEN** multiple agent bindings have resolvable executables
- **THEN** the daemon starts the first binding in configured order

#### Scenario: Missing executable falls through

- **WHEN** an earlier binding executable is unavailable and a later executable resolves
- **THEN** the daemon starts the later binding

#### Scenario: Pinned source

- **WHEN** a caller pins a source bound to an enabled agent
- **THEN** the daemon uses that binding only if it is eligible and its executable passes the launch checks

#### Scenario: Unavailable binding

- **WHEN** no binding resolves or a pinned source is not bound to the agent
- **THEN** the request fails with `agent_unavailable` before any process starts

#### Scenario: Unknown agent

- **WHEN** a caller selects an unknown agent
- **THEN** the request fails with `unknown_agent` before any process starts

#### Scenario: Disabled agent

- **WHEN** a caller selects a disabled agent
- **THEN** the request fails with `unknown_agent` before any process starts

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

A read-only agent SHALL use a trusted, independently qualified profile and exact confirmed refusal-preserving bundle. The worker process tree SHALL use a verified read-only bind mount of the canonical workspace and descendants before ACP launch. No pin, fallback, fleet omission, escalation, or later turn SHALL lift the restriction. Ordinary workers retain their current unit policy.

#### Scenario: Qualification with positive control

- **WHEN** a disposable candidate attempts creation, modification, and deletion through built-in edit and process tools
- **THEN** all workspace writes are denied, including supported aliases and descendants
- **AND** a writable role succeeds on the same fixture with identical filesystem permissions
- **AND** initial qualification applies only to the proven Codex `Read-only` bundle
- **AND** actual provider tools cannot delegate writes outside the worker namespace through approval or escalation
- **AND** qualification does not cover external paths, provider authentication or session bookkeeping, credential isolation, or a malicious same-user operator

#### Scenario: Unqualified binding

- **WHEN** confinement or exact profile qualification is missing or changes
- **THEN** the binding is absent from runnable discovery and a pinned agent request fails without a prompt
- **AND** a name, prompt, absent worker MCP server, permission prompt, or successful config RPC does not qualify a binding
- **AND** agy `Default`, droid `normal`, and droid `spec` do not qualify as confinement

#### Scenario: Seed qualification

- **WHEN** a seed read-only role, alias, or imported description has no qualified binding
- **THEN** the seed omits that role and reports why instead of advertising an empty or unsafe agent

#### Scenario: Launch guard failure

- **WHEN** the worker namespace cannot enforce the workspace mount
- **THEN** launch fails through the isolation failure path without starting ACP or sending a prompt
- **AND** the daemon does not proceed without the mount
- **AND** uncontained delegation, failed isolation, changed profiles without requalification, and unknown coverage prevent runnable advertisement and launch

#### Scenario: Launch guard succeeds

- **WHEN** the daemon launches a read-only agent with a qualified binding
- **THEN** the existing transient user-unit boundary installs and verifies the mount inside the worker namespace before ACP starts

### Requirement: Agent identity in status

Status and worker-scoped measurements SHALL identify the selected agent or indicate that no agent was selected. Roster member shape remains unchanged. The existing swarm message `agent` identifies its poster.

#### Scenario: Status entry and snapshot row

- **WHEN** a session appears in status or a worker appears in a snapshot
- **THEN** its `agent` field contains the selected agent name or `null` for a raw-source session

#### Scenario: Confirmed catalog model

- **WHEN** a catalog model selection is confirmed
- **THEN** `model` uses its matched display name only if the safe local model list approves it
- **AND** an unapproved path or absent confirmed model produces null across status and snapshot
