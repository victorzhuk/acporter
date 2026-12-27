# controller-fleets Specification

## Purpose

Fleets let an operator select which agents and sources one controller registration can advertise and use.

## Requirements

### Requirement: Allow-list fleets
The system SHALL accept named fleets that restrict agents and sources by configured membership.

#### Scenario: Fleet defined
- **WHEN** a valid fleet names registered agents and sources
- **THEN** the registry accepts the fleet and its optional description

#### Scenario: Reserved name
- **WHEN** configuration defines a fleet named `default`
- **THEN** registry loading rejects it as an invalid shape

#### Scenario: Unknown member
- **WHEN** a fleet names an agent or source absent from the registry
- **THEN** registry loading rejects the configuration before daemon startup

#### Scenario: Empty list allows nothing
- **WHEN** a fleet has an empty agent or source list
- **THEN** that list permits no members

#### Scenario: Absent list allows all
- **WHEN** a fleet omits its agent or source list
- **THEN** that list permits all registered members of its kind

#### Scenario: Invalid fleet definition
- **WHEN** a fleet name, description, list, duplicate member, or fleet count violates the registry bounds
- **THEN** registry loading rejects the configuration before daemon startup

### Requirement: Fleet-scoped catalog

The system SHALL return only the agents and sources available to the selected fleet, plus live mesh availability and scope metadata. Startup and reload SHALL validate `ipc::MAX_FRAME` across every fleet catalog.

#### Scenario: Filtered catalog

- **WHEN** a catalog request selects a known fleet
- **THEN** the reply includes its allowed sources and its allowed enabled agents with at least one binding to an allowed source

#### Scenario: Excluded bindings omitted

- **WHEN** a returned agent has bindings to both permitted and excluded sources
- **THEN** the catalog includes only its permitted source bindings in their original order

#### Scenario: Unknown fleet catalog

- **WHEN** a catalog request selects an unknown fleet
- **THEN** the daemon rejects the request with `unknown_fleet`

#### Scenario: Unscoped operator inventory

- **WHEN** an operator requests an unscoped inventory
- **THEN** it includes disabled agent rows
- **AND** discovery does not advertise disabled agents

#### Scenario: Explicit default fleet

- **WHEN** a catalog request explicitly selects `default`
- **THEN** it includes only enabled allowed agents with at least one allowed binding

#### Scenario: Read-only eligibility

- **WHEN** an allowed agent has `read_only = true`
- **THEN** discovery includes it only when an allowed trusted binding satisfies the catalog's qualified control bundle and workspace confinement requirements
- **AND** fleet membership alone does not qualify a binding

#### Scenario: Discovery recovers

- **WHEN** discovery follows an offline or unsupported response and the daemon recovers
- **THEN** a fresh request returns the current scoped catalog without a cached fallback or another fleet's data

#### Scenario: Fleet catalog exposes mesh scope and respects frame cap

- **WHEN** a fleet sets `mesh = true` and `mesh_scope = "subtree"`
- **THEN** its catalog response exposes `"mesh": true`, `"meshScope": "subtree"`, and live `peerMessaging` state
- **AND** startup and reload reject the registry if any fleet catalog (including added mesh fields) exceeds `ipc::MAX_FRAME`

### Requirement: Fleet-scoped spawn
The system SHALL enforce fleet membership before starting a worker.

#### Scenario: Raw source outside fleet
- **WHEN** a spawn requests a raw source outside the selected fleet
- **THEN** the daemon returns `not_in_fleet` before starting a process

#### Scenario: Agent binding skipped
- **WHEN** an allowed unpinned agent has a binding outside the selected fleet or a non-runnable binding
- **THEN** resolution skips that binding before process start and considers later permitted bindings in order

#### Scenario: Agent outside fleet
- **WHEN** a spawn requests a known enabled agent outside the selected fleet
- **THEN** the daemon returns `not_in_fleet` before starting a process

#### Scenario: No permitted binding
- **WHEN** no binding of an allowed unpinned agent is both permitted and runnable
- **THEN** the daemon returns `agent_unavailable` before starting a process

#### Scenario: Ordered preflight faults
- **WHEN** a request names an unknown fleet, an unknown or disabled agent, or an excluded known agent
- **THEN** the daemon resolves those checks in that order before starting a worker
- **AND** it reports `unknown_fleet`, `unknown_agent`, or `not_in_fleet` respectively

#### Scenario: Pinned source
- **WHEN** an agent request pins a source
- **THEN** an unbound source returns `agent_unavailable`
- **AND** an excluded bound source returns `not_in_fleet`
- **AND** an allowed binding with a missing executable returns `agent_unavailable`
- **AND** no denial starts a process or sends a prompt
- **AND** no pin falls through to another binding

#### Scenario: No retry after launch
- **WHEN** the selected worker starts and then fails
- **THEN** the daemon reports the failure without trying another binding

#### Scenario: Read-only agent cannot downgrade
- **WHEN** a read-only agent has no eligible confined binding in the fleet
- **THEN** the daemon returns `agent_unavailable` without a process or prompt
- **AND** it never falls back to a raw source or removes the confinement requirement

#### Scenario: Nested restriction remains
- **WHEN** a nested worker requests a fleet-scoped spawn against its parent's daemon
- **THEN** the daemon returns `nested_spawn` without changing state

#### Scenario: Unknown fleet
- **WHEN** a spawn selects an unknown fleet
- **THEN** the daemon returns `unknown_fleet` before starting a process

#### Scenario: Omitted fleet uses default
- **WHEN** a spawn omits the fleet
- **THEN** the built-in `default` fleet permits all registered agents and sources

#### Scenario: Legacy daemon
- **WHEN** either `Client::request` or `Client::call` sends a scoped catalog or spawn request, including explicit `default`, without boolean `fleets: true` in hello
- **THEN** the client refuses before writing the scoped frame and never retries unscoped

### Requirement: Explicit fleet binding
The system SHALL bind an optional fleet name to a controller bridge registration.

#### Scenario: Bridge flag
- **WHEN** a bridge starts with `--fleet NAME`
- **THEN** it passes that name to catalog and spawn requests without validating it against the daemon at startup

#### Scenario: Invalid bridge flag
- **WHEN** `--fleet` has no value or a malformed fleet name
- **THEN** the bridge exits with a usage error

#### Scenario: Setup prints fleet
- **WHEN** setup receives `--fleet NAME` for a host
- **THEN** its registration instructions include `stdio-bridge --fleet NAME`

#### Scenario: Verify refuses a different fleet
- **WHEN** setup verifies a registration bound to a different fleet than requested
- **THEN** it reports a conflict and exits 1

#### Scenario: Verify requires known fleet
- **WHEN** setup verifies a matching fleet registration but the daemon cannot answer its fleet catalog
- **THEN** verification exits 1 with the actual unsupported, offline, or daemon error

#### Scenario: Registration identity
- **WHEN** setup previews, classifies, reads back, verifies, or probes a registration
- **THEN** each stage uses the same exact registration name and argv
- **AND** the verify command repeats the selected profile and fleet or telemetry mode

#### Scenario: Droid fleet registration proof
- **WHEN** P2 tests a fleet registration in a disposable home
- **THEN** it uses the exact P1-tested delimiter and proves three stored bridge arguments
- **AND** setup prints manual JSON if that proof fails

#### Scenario: Fleet downgrade
- **WHEN** an operator returns to a version without fleets
- **THEN** bare registrations are restored and fleet definitions removed before switching versions
- **AND** unrelated host settings remain unchanged

#### Scenario: Existing registration
- **WHEN** a registration starts the bridge without a fleet flag
- **THEN** it continues to use the built-in default fleet

### Requirement: Command-line fleet selection

The system SHALL allow a caller to select a fleet for command-line catalog, spawn, and mesh peer operations.

#### Scenario: Select a fleet

- **WHEN** a caller uses `acporter agents --fleet NAME`, a leading `--fleet NAME` pair with `acporter spawn`, or `--fleet NAME` with `acporter peers` or `acporter peer-send`
- **THEN** the command requests that fleet's catalog, spawn, or mesh peer operation

#### Scenario: Invalid command-line fleet

- **WHEN** the fleet flag is repeated, missing its value, or contains a malformed name
- **THEN** the command exits with a usage error before contacting the daemon

#### Scenario: Daemon unavailable

- **WHEN** a fleet-scoped command cannot contact the daemon
- **THEN** it reports the daemon failure without starting a worker

#### Scenario: Fleet incompatible with all-workspaces peer flags

- **WHEN** a caller combines `--fleet NAME` with `--all` on `acporter peers` or `acporter peer-send`
- **THEN** the command exits with a usage error before contacting the daemon

### Requirement: Drop-in configuration patch merge

When loading `conf.d/*.toml` drop-ins, the registry SHALL patch-merge `[fleets.<name>]` and `[telemetry]` field-by-field instead of replacing entire tables. Omitted fields SHALL preserve values set by earlier files.

#### Scenario: Drop-in enables mesh without widening allow-lists

- **WHEN** the base registry defines `[fleets.agy]` with `agents = ["coder"]` and `sources = ["dsh"]`, and a drop-in adds `[fleets.agy]` with `mesh = true` and `mesh_scope = "subtree"`
- **THEN** the merged fleet keeps `agents = ["coder"]` and `sources = ["dsh"]` alongside `mesh = true` and `mesh_scope = "subtree"`

#### Scenario: Partial telemetry drop-in preserves earlier settings

- **WHEN** the base registry configures `telemetry.export`, `telemetry.endpoint`, and `telemetry.detectors`, and a drop-in overrides one `[telemetry]` field
- **THEN** the omitted `[telemetry]` fields remain intact

#### Scenario: Drop-in rejects invalid field override

- **WHEN** a drop-in sets an invalid type or unknown key inside `[fleets.<name>]` or `[telemetry]`
- **THEN** registry loading and reload reject the candidate and keep the previous live configuration

### Requirement: Fleet mesh opt-in and scope

A named fleet MAY set `mesh` (default `false`) and `mesh_scope` (`"workspace"` default or `"subtree"`). Explicit `default` SHALL match omitted fleet behavior (`mesh = true`, `mesh_scope = "workspace"` when the mesh backend is enabled).

#### Scenario: Fleet opts into workspace or subtree mesh

- **WHEN** a named fleet sets `mesh = true` with omitted `mesh_scope` or `mesh_scope = "subtree"`
- **THEN** bridges and CLI calls using that fleet receive workspace-scoped or subtree-scoped mesh access respectively while `[backends.omp-mesh]` is enabled

#### Scenario: Named fleet without mesh stays forbidden

- **WHEN** a named fleet omits `mesh` or sets `mesh = false`
- **THEN** mesh discovery and send calls using that fleet fail with `mesh_forbidden` at the daemon

#### Scenario: Explicit default fleet matches omitted fleet

- **WHEN** a caller uses `--fleet default` while `[backends.omp-mesh]` is enabled
- **THEN** `peers` and `peer-send` succeed with `workspace` scope, matching an omitted fleet

#### Scenario: Inert mesh scope without mesh enabled

- **WHEN** a fleet sets `mesh_scope = "subtree"` while `mesh = false`
- **THEN** registry validation rejects or explicitly warns on the inert `mesh_scope` setting

#### Scenario: Config check reports fleet mesh settings

- **WHEN** an operator runs `acporter config check` or `acporter --json config check`
- **THEN** each fleet row reports its effective `mesh` flag and `mesh_scope` mode

### Requirement: Fleet mesh capability negotiation

The daemon SHALL advertise `fleetMesh: true` in `hello`. Clients SHALL send `"fleet"` on `peers` or `peer-send` only when `hello` carries exact boolean `fleetMesh: true`.

#### Scenario: Older daemon lacks fleetMesh

- **WHEN** a client connects to a daemon advertising `fleets: true` and `peerMessaging: true` without `fleetMesh: true`
- **THEN** `Client::require` refuses `Peers { fleet: Some(_) }` and `PeerSend { fleet: Some(_) }` before writing a frame and keeps the connection open

#### Scenario: Supporting daemon accepts fleet field

- **WHEN** a client connects to a daemon advertising `fleetMesh: true`
- **THEN** `peers` and `peer-send` carry `"fleet"` and the daemon enforces fleet mesh policy
