# Proposal

## Why

The `configuration-skills` requirement "Concise operator catalog seed" pins model identifiers, efforts, and an eight-agent count. The live operator catalog now comes from the operator subagent matrix and has drifted from every pinned value: reviewers run `gpt-6.3-astra`, `review-code` and `review-common` run `gpt-6.2-sol` at medium effort, the general workers use different routes, and the core catalog adds `review-code-hard` and `review-common-hard` for escalation. Each matrix retune makes the spec stale again.

## What Changes

- Modify "Concise operator catalog seed" so the operator matrix owns model and effort selections and the requirement keeps only structural rules: read-only `codex` reviewers, general worker routing, fleet isolation, managed workflow block preservation, legacy retirement, and rollout gates.
- Name the six read-only reviewers, including `review-code-hard` and `review-common-hard`, which reuse the lens of their base reviewer.
- Replace "eight agents" with "core agents" in fleet, retirement, and launch-verification scenarios.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `configuration-skills`: The catalog seed requirement no longer pins models, efforts, or the agent count and adds the two escalation reviewers.

## Impact

- Specs: `openspec/specs/configuration-skills/spec.md` only.
- Out of scope: `skills/acporter-configure/SKILL.md`. The open change `harden-setup-install-release-docs-and-tests` owns that file's sanitization and doc sync.
- Code, config, and dependencies: none.
