# supervised-acp-sessions Specification

## Purpose

A local caller can reuse a supervised worker in its workspace across multiple completed turns.

## Requirements

### Requirement: Private daemon endpoint

The daemon and its clients SHALL use $XDG_RUNTIME_DIR/acporter.sock within a private directory owned by the current user.

#### Scenario: Unsafe endpoint

- **WHEN** the runtime directory is invalid, or the socket path names an unexpected object
- **THEN** startup fails without removing that object or using a shared fallback

#### Scenario: Second daemon

- **WHEN** another daemon owns the endpoint
- **THEN** the second startup fails and the original daemon continues serving requests

### Requirement: Workspace-bound handoff

The daemon SHALL launch on demand, bind an opaque handle to the canonical workspace, and accept one active turn per session.

#### Scenario: Warm handoff

- **WHEN** a second parent supplies the handle from the same canonical workspace after a turn
- **THEN** the original worker receives the follow-up with its prior ACP session and conversation state

#### Scenario: Wrong workspace

- **WHEN** a caller in another workspace attempts send, close, or handle-scoped status
- **THEN** the request fails without revealing session details or changing the worker

#### Scenario: Busy worker

- **WHEN** a second prompt arrives during a turn
- **THEN** the caller receives busy and a different session can still complete its turn

#### Scenario: Handle privacy

- **WHEN** a caller requests the workspace status listing
- **THEN** the response includes worker state and available CPU and memory measurements and omits reusable handles

### Requirement: Session containment and cleanup

Every worker SHALL run under an effective per-session memory limit. The daemon SHALL bound admission and reclaim owned processes and ephemeral state on failure or shutdown.

#### Scenario: Resource exhaustion

- **WHEN** one worker reaches its hard memory limit
- **THEN** that session fails while the daemon and a sibling complete a status request and a prompt respectively

#### Scenario: Isolation unavailable

- **WHEN** the user manager cannot enforce the requested session limit
- **THEN** spawn fails before running the source outside the limit

#### Scenario: Restart with descendants

- **WHEN** the daemon terminates unexpectedly and restarts with owned workers outstanding
- **THEN** old handles expire and owned units and ephemeral directories are reclaimed before accepting new work

#### Scenario: Close

- **WHEN** a child or descendant ignores graceful shutdown
- **THEN** close escalates within its deadline and leaves no processes in the session unit

#### Scenario: Capacity

- **WHEN** the session limit has been reached
- **THEN** a new spawn receives a capacity error and existing sessions remain usable
