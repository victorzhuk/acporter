# configuration-skills Specification

## Purpose

Provide offline validation and repeatable operator procedures for configuration and telemetry analysis.

## Requirements

### Requirement: Offline configuration check

The CLI SHALL validate a registry without contacting the daemon or disclosing secrets or raw registry contents. It SHALL enforce registry trust rules. Missing executables SHALL produce warnings, not validation failures or read-only qualification.

#### Scenario: Valid registry

- **WHEN** an operator checks a valid trusted registry
- **THEN** the CLI exits 0 and reports sources, agent bindings, fleet member counts, telemetry mode, and missing executable warnings
- **AND** JSON output includes `ok`, `sources`, `agents`, `fleets`, `telemetry`, and `warnings`
- **AND** binding rows include configured body paths and environment names without environment values, body contents, or source arguments

#### Scenario: Invalid candidate

- **WHEN** an operator checks a candidate with invalid registry content
- **THEN** the CLI exits 1 and reports the registry diagnostic
- **AND** JSON output contains `ok: false` and the diagnostic in `error`

#### Scenario: Untrusted candidate

- **WHEN** a candidate fails the registry owner or mode trust check
- **THEN** the CLI exits 1 and reports the trust diagnostic without contacting the daemon

#### Scenario: Missing executable

- **WHEN** the executable check finds a missing executable on a source referenced by a configured binding
- **THEN** the check succeeds and reports `agent <a>: source <s> executable not found` for each affected binding
- **AND** a checked missing executable on a source without configured bindings reports `source <s> executable not found`
- **AND** the check reports an unset or invalid calling-process PATH before missing-executable warnings and still checks absolute commands
- **AND** executable availability does not change eligibility, read-only status, or fleet counts

#### Scenario: Registry location and defaults

- **WHEN** the check resolves the implicit registry path
- **THEN** it uses `Registry::user_path`, preferring absolute XDG and then absolute HOME
- **AND** a missing implicit registry checks packaged defaults
- **AND** an explicitly missing file returns exit 1 with a structured error for JSON
- **AND** no resolved path permits defaults inspection but prevents installation

#### Scenario: Fleet counts

- **WHEN** a fleet omits a membership list, supplies an empty list, or excludes a source bound to an admitted agent
- **THEN** human output shows `all` for omitted membership and `0` for an empty list
- **AND** structured configured counts use null for omitted lists and zero for empty lists
- **AND** effective source counts include registered, admitted sources
- **AND** effective agent counts include enabled, admitted agents with a qualified binding to an admitted source
- **AND** executable availability does not affect either effective count

### Requirement: Bundled configuration skills

The source repository SHALL provide configuration and telemetry analysis skills. Installation by copy or symlink SHALL be explicit. The existing release binary, unit, and installer SHALL NOT be claimed to deploy them. The procedures SHALL protect active work and identify evidence for each analysis finding.

#### Scenario: Skill metadata

- **WHEN** a host inspects the two bundled skill directories
- **THEN** each contains a `SKILL.md` with `name` and `description` frontmatter

#### Scenario: Configuration procedure

- **WHEN** the configuration skill installs a candidate registry
- **THEN** it validates the private candidate and presents a verified secret-free preview
- **AND** it requires approval and a cooperative exclusive edit window before any automated rewrite
- **AND** the operator approves the candidate SHA-256 and exact host-entry changes
- **AND** it checks active workers and requests confirmation before restart when workers are active
- **AND** it rechecks candidate bytes, original identity, host entries, and worker count immediately before install and restart
- **AND** it restores only owned unchanged writes in reverse order after failure and reports conflicts
 
#### Scenario: Backup verification fails

- **WHEN** the recorded original registry or a changed host entry does not match its backup
- **THEN** the procedure stops before replacement and reports the failure

#### Scenario: Concurrent edit before installation

- **WHEN** the live registry or a changed host entry differs from its recorded original before replacement
- **THEN** the procedure refuses to overwrite that value and reports the conflict

#### Scenario: Concurrent edit before recovery

- **WHEN** an installed registry or registration entry differs from the recorded installed value after verification fails
- **THEN** the procedure leaves that value unchanged and reports the conflict
- **AND** it restores other changed registration entries only if they still match their installed values

#### Scenario: Registry absent before installation

- **WHEN** the registry did not exist before installation and verification fails
- **THEN** the procedure removes the installed candidate only if its contents remain unchanged
- **AND** it preserves a concurrently changed file and reports the conflict

#### Scenario: Registration recovery

- **WHEN** verification fails after host registration changes and an entry still matches its installed value
- **THEN** the procedure restores that entry from its verified backup or restores its recorded absence
- **AND** it preserves unrelated entries

#### Scenario: Read-only agent qualification

- **WHEN** a proposed `read_only = true` agent has an unqualified binding
- **THEN** the procedure removes that binding rather than treating its name, prompt, or control RPC as confinement
- **AND** agy `Default` or `Plan` and droid `normal` or `spec` are not qualification evidence
- **AND** only an independently proven trusted Codex `Read-only` bundle can initially qualify, requiring `{ id = "mode", name = "Read-only" }`, admitting allowlisted `model`, `reasoning_effort`, `fast-mode`, and a trusted `body` when covered by live qualification proof, and disqualifying nonempty `env` or unlisted controls
- **AND** a verified read-only workspace mount and refusal-preserving provider controls are required for every such launch
- **AND** an agent or alias with no qualified binding is omitted and reported

#### Scenario: Qualification scope and change

- **WHEN** a qualified build or profile changes, isolation fails, or coverage is unknown
- **THEN** the binding is not advertised or run as read-only until requalified
- **AND** raw `--role` is not a qualified catalog agent
- **AND** the policy protects the named workspace contents, not external paths, provider bookkeeping, or a malicious same-user operator

#### Scenario: Qualification evidence is incomplete

- **WHEN** a required stage is absent or the installed source profile or versions differ from the qualification record
- **THEN** the operator withholds the expanded row pending qualification on that profile and build
- **AND** a specifically unsupported append permits a bodyless row only after the bodyless proof passes
- **AND** a missing or untrusted configured body follows normal binding failure handling

#### Scenario: Missing role and alias

- **WHEN** a named seed role file is missing
- **THEN** the procedure skips and reports that role
- **AND** it does not retain an alias whose target is absent

#### Scenario: Unavailable worker count or edit window

- **WHEN** the worker count is unknown or offline, or no cooperative exclusive edit window exists
- **THEN** the procedure reports the blocker and stops at the validated candidate without installation or restart

#### Scenario: Private candidate and backups

- **WHEN** the procedure creates a candidate or backup
- **THEN** it derives the path beside `Registry::user_path`, creates it exclusively with private permissions, and rejects symlinks or collisions
- **AND** it preserves original registry bytes, unrelated TOML, and host settings
- **AND** it keeps secrets out of questions, previews, diffs, and reports
- **AND** it uses mode `0700` for private directories and `0600` for private files
- **AND** it deletes backups only after successful verification

#### Scenario: No changes or recovery failure

- **WHEN** the approved candidate and registrations contain no differences
- **THEN** the procedure skips backup creation, installation, and restart
- **AND** after partial failure it restarts only after verifying a coherent configuration, verifies recovery separately, and reports unresolved conflicts without a blind second restart

#### Scenario: Analysis procedure

- **WHEN** the analysis skill investigates telemetry
- **THEN** it reads snapshot and minute history within the real retained range and pages relevant events in slices of at most 24 hours
- **AND** each finding names its fields, time range, denominator, and evidence, and is `observed`, `inferred`, or `unavailable`
- **AND** supported findings cite instance and sequence or minute, and gaps prevent causal claims across the gap
- **AND** lifecycle analysis deduplicates by instance, worker, and turn and reports insufficient coverage when incomplete

#### Scenario: Evidence-based triage

- **WHEN** the skill compares permission waits or cold readiness across history windows
- **THEN** it uses weighted minute histograms, not averages of percentiles
- **AND** permission wait requires at least 20 samples, nonzero median, and p95 greater than three times median
- **AND** cold readiness requires at least 20 samples per equal-duration window and current p95 greater than twice baseline
- **AND** these thresholds are proposed triage defaults, not measured production facts

#### Scenario: Lifecycle and loss findings

- **WHEN** the skill analyzes closed sessions, controller churn, rejection, loss, or gaps
- **THEN** it reports single-turn closes as count and share without asserting waste
- **AND** immediate close is at most five seconds after start and churn is at least three such closes per controller in ten minutes
- **AND** rejection share is reject divided by allow plus reject with at least ten decisions and a share of at least 0.5
- **AND** it flags nonzero OOM, timeout, capacity rejection, backpressure, coverage loss, label loss, and gaps
- **AND** it groups findings by rule when at least two recur and avoids division by zero
- **AND** it never invents evidence beyond the 3-day/64-MiB event or 14-day/64-MiB minute ceilings

### Requirement: Offline startup validation

The offline check SHALL apply the daemon’s serialized catalog budget and active OTLP endpoint rules without running services.

#### Scenario: The endpoint or catalog is invalid

- **WHEN** the selected exporter cannot use its endpoint or the catalog exceeds the IPC limit
- **THEN** the check exits with a validation error and omits the endpoint value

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

### Requirement: Public skill sanitization and schema documentation sync

Bundled skills, `README.md`, and `docs/` SHALL contain no hardcoded personal workstation paths and SHALL accurately document `conf.d/*.toml`, `--drop-in-dir`, `acporter reload`, `[limits]`, `[budgets]`, `[controllers]` (`droid`, `tern`, `zcode`), `[backends.omp-mesh]`, `[sources.<name>.{disabled,read_only}]`, `fallback_on`, fleet `mesh`/`mesh_scope`, and full MCP tool sets.

#### Scenario: No personal paths in bundled skill

- **WHEN** an operator inspects `skills/acporter-configure/SKILL.md`
- **THEN** placeholder paths (`<fx-worker-path>`, `<roles-dir>/...`) appear instead of `/home/zhuk/...`

#### Scenario: Documentation matches implemented config and CLI

- **WHEN** an operator follows `skills/acporter-configure/references/config-schema.md`, `docs/{agents,live-board,native-telemetry,skills,host-registration}.md`, or `README.md`
- **THEN** every documented table, flag, controller name, reload path, and MCP tool count matches current source code and `acporter help`
