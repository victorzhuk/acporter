# Design

## Context

The operator subagent matrix generates `conf.d` agent and fleet drop-ins. The spec pinned the values of the first seed, so every matrix retune left it stale.

## Decisions

- **Matrix owns selections.** The requirement states structure (read-only reviewers on `codex`, worker routing, fleet boundaries, rollout gates) and defers `model` and `reasoning_effort` to the matrix. Alternative: pin current values. Rejected because it drifts on the next retune.
- **Escalation reviewers are named.** `review-code-hard` and `review-common-hard` change the read-only surface and the fleet contents, so the spec lists them. Their model is not pinned.
- **Skill stays out of scope.** `harden-setup-install-release-docs-and-tests` rewrites `skills/acporter-configure/SKILL.md`. Editing it here would collide.

## Risks

- The spec no longer names a model for each reviewer. Selection proof still requires exact advertised selectors on the installed bundle, so a wrong matrix value fails rollout.
