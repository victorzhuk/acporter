# Spec Delta

## MODIFIED Requirements

### Requirement: Request and handle ownership

The daemon SHALL apply request ID uniqueness to every new operation and serialize disconnect reclamation with handle adoption. The daemon SHALL answer a claim, a send, or a close with `busy` while the spawn that announced the handle still runs on that connection. A kill of that worker SHALL succeed.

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

- **WHEN** a claim names a handle that a spawn on the same connection announced and whose first turn still runs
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

## ADDED Requirements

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
