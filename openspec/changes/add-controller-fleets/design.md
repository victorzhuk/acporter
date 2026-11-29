# Design

## Context

The agent catalog supplies named agents and ordered source bindings. The bridge currently accepts no arguments and publishes the same catalog to every controller. Source launches and source-native controls differ across hosts, as recorded 2026-11-29. In particular, droid uses `droid exec --output-format acp`, codex uses `codex-acp`, and agy uses `agy acp`. All confirmed ACP protocol version 1. The catalog is operator configuration, not a packaged set of roles.

## Goals / Non-Goals

**Goals:**

- Apply the same fleet filter to catalog advertisement and worker resolution.
- Preserve registrations without a fleet flag and reject unsupported fleet-bearing spawns.

**Non-Goals:**

- Treat a fleet as an authorization boundary or isolate credentials and sessions.
- Add packaged fleets or change source-native selection controls.

## Decisions

### Registry

Add `[fleets.<name>]` to the user registry. Fleet names match `[a-z][a-z0-9-]{0,63}`. Permit at most 32 configured fleets. Reserve `default` for the built-in fleet and reject its configuration with `Invalid::Shape`. An optional `description` contains 1 through 1024 characters. Optional `agents` and `sources` arrays each contain at most 128 unique names. Each name must identify a defined agent or registered source, respectively. An absent list means all members. An empty list means none. Reject invalid definitions during registry loading.

Add `Fleet { description, agents: Option<Vec<String>>, sources: Option<Vec<String>> }`, `Registry::fleet(&self, name) -> Option<&Fleet>`, `Fleet::allows_agent`, and `Fleet::allows_source`. The built-in `default` permits all agents and sources.

### Resolution and protocol

Resolve an omitted fleet as `default`. At the daemon, reject an unknown fleet first, then an unknown or disabled agent, then a known excluded agent with `not_in_fleet`. Reject a raw excluded source with `not_in_fleet`. For a pinned agent, an unbound source returns `agent_unavailable`, an excluded bound source returns `not_in_fleet`, and an allowed binding with a missing executable returns `agent_unavailable`. Never fall through a pin. An unpinned request skips excluded or non-runnable bindings only before process start. Never retry after the selected worker starts. Existing nested restrictions apply independently of fleet membership.

Read-only catalog agents remain eligible only when their trusted binding has a qualified exact control bundle and an independently enforced read-only workspace mount. Fleet membership cannot qualify a binding or downgrade an agent request to a raw source. A fleet limits one registration, not other same-user callers.

Add `fleet: Option<String>` to `Request::Spawn` and an optional fleet to `catalog`. A scoped catalog, including explicit `default`, contains allowed enabled agents with at least one allowed binding. Retain allowed bindings in their original order. An unscoped operator inventory includes disabled rows. Advertise `fleets: true` in hello. Both `Client::request` and `Client::call` reject scoped catalog and spawn requests before writing unless hello advertises the boolean `true`.

### Bridge and CLI

Accept `acporter stdio-bridge [--fleet NAME]`. Reject a missing or malformed value as a usage error. Pass a valid name through without checking the daemon at startup. Pass it to `catalog` for `tools/list` and to spawn requests. Forward a capable daemon's `unknown_fleet` as an error. An offline or unsupported daemon permits only the static base MCP tool list. Never retry unscoped. Do not cache dynamic or fallback discovery publicly, including across fleets. Fresh discovery after recovery uses current data.

Accept one leading `--fleet NAME` pair in `acporter spawn`. Accept `acporter --json agents --fleet NAME` with the single global `--json` prefix. Validate the name with the agent-name pattern and reject missing, malformed, or repeated flags. Scoped CLI and setup failures report the actual unsupported, offline, or daemon error.

### Registration

Accept `acporter setup <host> [--profile P] [--fleet NAME] [--verify]`. Reuse one exact registration name and argv in preview, classification, native readback, verification invocation and bridge probe. `Registration.args` is `[stdio-bridge]` without a fleet or `[stdio-bridge, --fleet, NAME]` with one. A requested fleet conflicts with a different registered fleet. The printed verify command repeats the selected profile and fleet or telemetry mode. Preserve effective imports, inactive entries, sibling servers, Codex profile overlays and timeout, and dsh profile rules.

Probe P2 in a disposable home with the exact delimiter established by droid P1. Verify that the effective registration stores all three bridge arguments. Record the effective entry and command result. If proof fails, print a manual JSON entry instead. Verification requires the matching native registration and successful scoped catalog. Report the actual daemon or negotiation failure rather than calling every failure an unknown fleet.

## Probe record

P2 is an implementation task. No result is claimed here.

## Risks / Trade-offs

A fleet prevents accidental use through its registration, not deliberate same-user access. A daemon restart is required for configuration changes. A legacy daemon cannot accept a fleet-bearing spawn.

## Migration Plan

Implement after `add-droid-host-and-source` and `add-agent-catalog`. Existing registrations retain the default fleet. Before downgrade, restore bare registrations and remove fleet definitions. Preserve unrelated host settings. If verification fails, retain the existing registration and correct the failure before retrying.
