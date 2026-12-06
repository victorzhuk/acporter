---
name: acporter-analyze
description: Read acporter telemetry and report latency, lifecycle, rejection, and coverage findings with evidence.
---

# Analyze acporter telemetry

Use this procedure to investigate telemetry without changing configuration or driving sessions. Treat telemetry metadata as sensitive. Do not fetch prompts, answers, or raw logs. Telemetry does not measure provider network traffic, token use, or billing.

## Collect evidence

1. Record the requested UTC window, workspace scope, and exact filters. Do not silently widen scope after an error.
2. Read `acp_telemetry` or run `acporter --json telemetry --all`. For one workspace, set MCP `cwd` or replace CLI `--all` with `--workspace "$workspace"`. CLI reads without either flag use the current directory. MCP reads without `cwd` use all workspaces.
3. Record the snapshot `instance`, `coverage.sequence`, `history.state`, and `history.journal` health. Use these as coverage context, not as counts for the requested window.
4. Use `acp_history` or `acporter --json history` for completed minutes. Use `acp_events` or `acporter --json events` for lifecycle and journal evidence. Use the same workspace scope. Follow [Windows and paging](references/checks.md#windows-and-paging).
5. Run the relevant [checks](references/checks.md). Report unsupported portions as `unavailable`. Keep observations that do not depend on the missing data.

See [Telemetry access](../../docs/telemetry-access.md) for read syntax and coverage limits.

## Report evidence

For each check, give the result, confidence label, exact fields, UTC range, scope, filters, and denominator. For counts with no ratio, state `denominator: none`. Cite UTC minutes for history or `(instance, seq)` for events. For a gap with no `seq`, cite its `instance`, `atMs`, and null sequence. If no row supports a result, cite the affected interval and the missing coverage or read error.

| Label | Use |
| --- | --- |
| `observed` | A returned row, count, or arithmetic summary directly supported by the selected records. Name partial counts as such. |
| `inferred` | A threshold flag or interpretation based on supported evidence. State the rule and its limits. |
| `unavailable` | Missing fields, incomplete coverage, no valid denominator, or too few samples prevent the requested conclusion. |

Never claim a cause across a gap. Do not report a lack of retained evidence as zero activity. Keep a direct count separate from any interpretation of that count.
