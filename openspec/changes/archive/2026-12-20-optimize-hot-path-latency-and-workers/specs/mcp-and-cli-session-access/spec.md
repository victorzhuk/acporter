# Spec Delta

## ADDED Requirements

### Requirement: Progress opt-out and thought coalescing

On opt-out, the daemon SHALL suppress `ipc::update` frames and preserve startup, permissions, terminal replies and telemetry. Otherwise it SHALL emit the first thought immediately and bound the delay for subsequent chunks.

#### Scenario: Progress opt-out omits unconsumed updates

- **WHEN** an MCP call omits `progressToken` or a CLI turn runs with non-terminal stderr against a daemon advertising `progressOptOut`
- **THEN** the caller sends `"progress": false` on the spawn or send request
- **AND** the daemon suppresses `Thought`, `ToolCall`, and `Other` IPC frames while delivering `Started`, `Permission`, and terminal frames
- **AND** answer assembly, tool tracking, and telemetry counters remain complete

#### Scenario: Leading-edge thought coalescing

- **WHEN** a caller requests progress and a worker emits rapid `Update::Thought` chunks then pauses
- **THEN** the daemon emits the first thought chunk after idle immediately so paused streams never stall buffered text
- **AND** subsequent consecutive chunks coalesce within a bounded `150 ms` or `UPDATE_TEXT_CUT` window
- **AND** any `ToolCall`, `Other`, `Permission`, or non-cancel terminal frame flushes pending thought text immediately, while cancellation drops buffered thought text
- **AND** the oldest buffered character starts a non-resetting timer that flushes even without another callback
- **AND** joining chunks preserves the ordered text of individually capped updates, including multibyte characters
- **AND** no delayed flush can follow cancellation, completion or operation ID reuse

#### Scenario: Escaped spawn names

- **WHEN** a decoded IPC spawn or MCP `acp_spawn` contains duplicate keys, including escaped equivalents in nested arguments
- **THEN** the request fails before admission even when the operation name uses JSON escapes
- **AND** unrelated requests containing spawn text retain their existing parsing behavior
