# Spec Delta — supervised-acp-sessions

## ADDED Requirements

### Requirement: ACP version 1 client

The daemon SHALL act as an ACP version 1 client. It SHALL request version 1 in `initialize` and SHALL continue only when the worker answers version 1. Any other answered version SHALL fail the start with `start_failed` and a reason that names the requested and the returned version. An `initialize` RPC rejection SHALL return `start_failed` with its numeric code. Existing timeout and cancellation codes SHALL take precedence. The daemon SHALL send no prompt, retry nothing, and try no other binding.

#### Scenario: Worker answers version 1

- **WHEN** a worker's `initialize` result carries `protocolVersion` 1
- **THEN** negotiation succeeds and the daemon checks any required session capability before `session/new`

#### Scenario: Worker answers another version

- **WHEN** a worker's `initialize` result carries any other `protocolVersion`, or none
- **THEN** the spawn fails with `start_failed` and names the requested and returned version
- **AND** the daemon sends one `initialize` and no prompt

#### Scenario: Worker rejects version 1

- **WHEN** a worker rejects `initialize` with `-32022`
- **THEN** the spawn fails with `start_failed`, no prompt is sent, and no other binding is tried

### Requirement: Capability lookup follows the negotiated version

The daemon SHALL derive a session capability path from the negotiated protocol version and the capability name, reading only the `initialize` result. Under version 1 the path SHALL be `agentCapabilities.sessionCapabilities.<name>`. The `systemPrompt` capability SHALL count as advertised only when the value is an object. Its presence enables append mode without a nested mode flag.

#### Scenario: Version 1 path advertises

- **WHEN** a version 1 worker's `initialize` result carries `agentCapabilities.sessionCapabilities.systemPrompt` as `{}` or `{mode: {...}}`
- **THEN** the daemon counts the capability as advertised

#### Scenario: A second worker has different capabilities

- **WHEN** two workers of one source return different capability objects
- **THEN** the daemon evaluates each initialize result independently and never reuses the first worker's capability

#### Scenario: Capability only under another key

- **WHEN** `systemPrompt` appears only under another key, such as `capabilities.session.systemPrompt`
- **THEN** the daemon counts the capability as absent

#### Scenario: Null or non-object

- **WHEN** the version 1 path holds `null`, `false`, or a non-object
- **THEN** the daemon counts the capability as absent
