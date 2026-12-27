## MODIFIED Requirements

### Requirement: Concise operator catalog seed

The configuration skill SHALL define the operator core seed that replaces the legacy stack-split `z-*` catalog entries while preserving `[sources.dsh]` and the managed `dsh-ctl` workflow block. The operator subagent matrix SHALL own each agent's model and effort selections, and the seed SHALL NOT pin model identifiers or efforts. Rollout SHALL follow the private-candidate validation, explicit approval, backup, active-worker check, and live selection proof gates.

#### Scenario: Separated read-only Codex reviewers

- **WHEN** the operator seed configures review agents on `codex`
- **THEN** it defines `review-arch`, `review-design`, `review-code`, `review-common`, `review-code-hard`, and `review-common-hard` as `read_only = true` agents bound to `codex` with `{ id = "mode", name = "Read-only" }`
- **AND** each binding selects the `model` and `reasoning_effort` that the operator matrix assigns to that agent
- **AND** `review-code-hard` and `review-common-hard` use the same trusted lens as `review-code` and `review-common`
- **AND** when the qualified row supports bodies, each binding requires its trusted lens file
- **AND** when append is unsupported, the seed omits reviewer bodies and each dispatch supplies its named lens in the prompt
- **AND** exact advertised `model` and `reasoning_effort` selectors and live `Read-only` confinement are verified on the installed `codex-acp` bundle before installation

#### Scenario: General fx worker roles

- **WHEN** the operator seed configures implementation, debugging, architecture, and reconnaissance agents
- **THEN** it binds `coder`, `debugger`, `architect`, and `scout` to the route that the operator matrix assigns, without `dshctl-handoff` output requirements
- **AND** all four roles have `read_only = false`, including `architect` and `scout`, whose bodies request no edits
- **AND** each general `fx-worker` route stages only its selected provider in private worker settings and passes only the selected route credential to the child environment
- **AND** an absent or unknown route fails before provider launch
- **AND** wire evidence confirms the model and explicit effort for each deployed pair

#### Scenario: Fleet isolation and workflow preservation

- **WHEN** the seed configures controller fleets and host registrations
- **THEN** `[fleets.core]` restricts interactive hosts to the core agents and permitted interactive sources, excluding `wf-*` and `[sources.fx]`
- **AND** `[fleets.droid]` and `[fleets.codex]` admit general `fx-worker` sources without admitting `wf-*` or their respective controller source
- **AND** Droid admits all core agents and Codex admits exactly the four general workers
- **AND** `[sources.fx]`, the `wf-*` agents, and `[fleets.dsh-ctl]` inside `# dsh-ctl:begin..end` remain untouched

#### Scenario: Legacy dsh role retirement

- **WHEN** the core seed is installed and verified
- **THEN** the thirteen legacy `z-*` `[[agent]]` entries on `dsh` are removed from the resolved operator registry while `[sources.dsh]` remains registered for raw `source = "dsh"` launches
- **AND** installation preserves unrelated entries and the exact managed block bytes

#### Scenario: Scoped launch verification

- **WHEN** the candidate is active
- **THEN** each core agent launches through `core` in a disposable workspace with its configured selections confirmed before the prompt
- **AND** scoped inventory supplies `readOnly`, and status supplies the selected agent and source
- **AND** a suppressed status model is valid when the authenticated selection evidence confirms the expected model
- **AND** the Codex fleet refuses a reviewer and the core fleet refuses a managed workflow agent before starting a worker

#### Scenario: Incomplete rollout

- **WHEN** a required launch, host dispatch, or registration check fails
- **THEN** the operator closes probe handles and restores owned unchanged writes in reverse order
- **AND** the operator retains backups through verified rollout or recovery and the agreed recovery window
