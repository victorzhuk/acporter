# Spec Delta — agent-catalog

## MODIFIED Requirements

### Requirement: Role body delivery through systemPrompt

For a runnable body, the daemon SHALL send one text block in `session/new` `systemPrompt`. It SHALL use the ACP append object, or the bare array if `agentCapabilities._meta.fx` is an object. If the worker lacks the capability, the daemon SHALL reclaim it and return `agent_unavailable` without session creation, retry or prompt. Bindings without a body SHALL omit `systemPrompt`. One startup deadline covers initialize, session creation and route confirmation.

#### Scenario: Body reaches session/new

- **WHEN** the binding has a runnable body and the worker advertises the capability but no `agentCapabilities._meta.fx` object
- **THEN** the transcript shows initialize, one body-bearing `session/new`, route confirmation and one prompt, in order
- **AND** `systemPrompt` has mode `append` and one text block containing the exact body, including whitespace. The prompt text is unchanged

#### Scenario: An fx worker receives the bare content array

- **WHEN** the selected worker advertises the capability and carries `agentCapabilities._meta.fx` as an object
- **THEN** the transcript shows initialize, one body-bearing `session/new`, route confirmation and one prompt, in order
- **AND** `systemPrompt` is an array with one text block containing the exact body, with no `mode` object. The prompt text is unchanged

#### Scenario: Missing capability refuses

- **WHEN** a binding with a body spawns against a started worker whose `initialize` result lacks the capability object
- **THEN** the spawn fails with `agent_unavailable` before `session/new` and names the agent, the binding, and the missing capability
- **AND** no prompt is sent, the worker is reclaimed, no other binding is tried, and no body path or text is reported

#### Scenario: No body keeps current behavior

- **WHEN** a binding without a body spawns
- **THEN** the `session/new` params equal today's params
