# mcp-and-cli-session-access Specification

## Purpose

CLI users and MCP hosts can submit turns, observe progress, and decide permissions through one local session service.

## Requirements

### Requirement: Public operations

The CLI SHALL expose spawn, send, close, and status. The MCP bridge SHALL expose the corresponding acp_spawn, acp_send, acp_close, and acp_status tools with validated input schemas.

#### Scenario: First terminal result

- **WHEN** spawn completes its first prompt
- **THEN** the CLI or MCP caller receives the handle, assembled answer, and ACP stop reason

#### Scenario: Concurrent progress

- **WHEN** two independent turns interleave ACP updates
- **THEN** each caller receives only its own progress and terminal outcome

#### Scenario: Failed operation

- **WHEN** a valid tool invocation targets an expired handle
- **THEN** the caller receives an operation failure, with a nonzero CLI exit or a failed MCP tool result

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
