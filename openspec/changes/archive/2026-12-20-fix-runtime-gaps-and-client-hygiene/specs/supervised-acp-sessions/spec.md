# Spec Delta

## ADDED Requirements

### Requirement: Configured workspace and prompt limits

The supervisor SHALL enforce `max_per_workspace` only on spawn. It SHALL enforce `max_prompt_bytes` on spawn, send and Message before turn admission. Neither limit SHALL trigger fallback. The review budget SHALL release expired and rolled-back entries.

#### Scenario: Per-workspace session limit

- **WHEN** a workspace reaches its configured `max_per_workspace`
- **THEN** a new spawn in that workspace fails with `capacity` and emits `Fact::Capacity` while another workspace may still spawn within `max_sessions`

#### Scenario: Prompt byte limit

- **WHEN** a `spawn`, `send`, or `Request::Message` prompt exceeds the configured `max_prompt_bytes` in UTF-8 (within `ipc::MAX_FRAME`)
- **THEN** the daemon rejects the request with `prompt_too_large` before `max_sessions`, `body::read`, or `ReviewBudget` on `spawn` and before turn admission on `send`
- **AND** `Fault::PromptTooLarge` does not trigger agent fallback

#### Scenario: Review budget key cleanup

- **WHEN** review-budget timestamps expire or roll back and leave a queue empty
- **THEN** `ReviewBudget` removes the empty key for that workspace, controller and agent even if subsequent admissions use a different key

#### Scenario: Concurrent admission and reload

- **WHEN** two spawns race for one remaining slot through aliases of the same canonical workspace
- **THEN** only one reserves the slot and the loser consumes no review round
- **AND** starting and closing sessions occupy slots until removal
- **AND** lowering the limit preserves existing sessions and permits sends while blocking excess spawns

#### Scenario: Prompt boundary

- **WHEN** a multibyte user prompt exactly meets the configured byte limit
- **THEN** the limit permits the request regardless of any separately loaded agent body
- **AND** one extra byte fails without starting a worker or consuming a round
- **AND** an oversized encoded IPC frame still fails at the transport boundary
