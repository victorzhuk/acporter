# Spec Delta — configuration-skills

## MODIFIED Requirements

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
