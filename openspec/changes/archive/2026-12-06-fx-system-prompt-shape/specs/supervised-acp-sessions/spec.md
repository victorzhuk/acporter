# Spec Delta — supervised-acp-sessions

## ADDED Requirements

### Requirement: The system prompt shape follows the worker

The daemon SHALL read `agentCapabilities._meta.fx` from the worker's own `initialize` result. An object value SHALL mark the worker as fx. For an fx worker, the daemon SHALL send `systemPrompt` as the bare content array. For every other worker, the daemon SHALL send the ACP object `{mode, content}` with mode `append`. A missing, null or non-object value SHALL NOT mark the worker as fx.

#### Scenario: The fx marker selects the bare array

- **WHEN** a version 1 worker's `initialize` result carries `agentCapabilities._meta.fx` as `{"steering": true}` and advertises `systemPrompt`
- **THEN** `session/new` carries `systemPrompt` as an array with one text block

#### Scenario: No fx marker keeps the ACP object

- **WHEN** a version 1 worker advertises `systemPrompt` and its `initialize` result carries no `agentCapabilities._meta.fx` object
- **THEN** `session/new` carries `systemPrompt` as an object with mode `append` and one text block
