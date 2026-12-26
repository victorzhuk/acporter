# Design

## Context

`Shared` in `daemon.rs` holds `Arc<Supervisor>`. Connection handling calls it at about fifteen sites for spawn, send, close, status, cancel, worker control and label lookup. Startup, reload, the sweeper, nested-connection detection, telemetry sampling and shutdown call it too.

The supervisor owns processes. Its session record contains a systemd unit, a cgroup, a child process, an ACP connection and a workspace-bound handle. The planned second backend attaches to sessions that somebody else started. It can discover and message them. It cannot spawn, close, interrupt, meter or approve permissions for them.

## Goals / Non-Goals

**Goals:**

- Give each backend one owner for its state, reload and shutdown.
- Keep connection code free of supervisor internals.
- Prove unchanged behavior with the existing tests.

**Non-Goals:**

- Changing `Supervisor`, `acp::Agent`, `Manager` or `Observer`.
- Making ACP drivers replaceable.
- Loading backends dynamically.

## Decisions

### 1. Separate backends by who owns the session

An owned session has a process, limits, a handle and a full lifecycle. An attached peer has an address and can receive a message. The seam keeps these as two kinds of thing.

```text
connection -> Backends -> AcpBackend -> Supervisor -> Manager / acp::Agent
                      \-> (later) attached peers -> external room
```

Alternative: one `Backend` trait with spawn, send, close, kill, sample and discover. Half of the methods would return "unsupported" for each implementation, and callers would still branch on the kind. A handle or a kill request could also reach a session that acporter does not own.

### 2. Use concrete types, not a trait

`Backends` is a struct with a concrete `acp: AcpBackend` field. The mesh change adds a second concrete field. The compiler then points to each lifecycle method that needs an update. Introduce a trait only when two backends share the same operations and one caller must treat them alike. A second engine for owned sessions would be such a case.

Alternative: `Vec<Box<dyn Backend>>`. It adds dispatch and a registration path with no current caller.

### 3. Module layout

- `daemon/mod.rs`: startup, accept loop, signals, reload and shutdown.
- `daemon/connection.rs`: framing, admission, `Op`, permission routing, progress and thought coalescing.
- `daemon/acp.rs`: `AcpBackend`, claims on unclaimed handles, session operations and the IPC turn sink.
- `daemon/backends.rs`: `Backends` with `reload`, `owns_worker`, `sample` and `stop`.

Move code without rewriting it. Keep item names so that `git log -M` and review stay useful. Move each inline test with the code it covers.

### 4. Telemetry receives samples

Preserve the current order. Capture wall time, collect engine findings, read worker samples, then capture the monotonic sample time before locking collector state. Pass the samples in without moving resource reads ahead of finding collection. Keep projection and minute rollover unchanged.

### 5. Keep reload atomic

Reload validates the registry first, then applies limits and publishes the live configuration in the current order. `Backends::reload` replaces only the direct supervisor call. A rejected reload changes no backend.

## Risks / Trade-offs

- [A moved lock changes acquisition order] -> Move whole critical sections and compare lock order in review. Run the concurrent reload, claim and shutdown tests.
- [The refactor hides a behavior change] -> Do not edit assertions in existing tests. Only import paths can change.
- [The binary grows past the release limit] -> Measure before and after. The current build has about 9 KB of headroom, so apply `raise-release-size-budget` first if the measurement requires it.

## Migration Plan

Deploy as an ordinary daemon replacement. There is no state or configuration migration. Roll back by installing the previous binary.
