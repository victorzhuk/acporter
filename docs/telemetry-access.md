# Telemetry access

The analyst interface reads a live snapshot, minute history and a content-free event journal from the local daemon. It does not drive sessions. The live [board](live-board.md) is a separate interface. For operator IPC and storage details, see [Native telemetry](native-telemetry.md).

## CLI

```text
acporter telemetry [--all | --workspace <PATH>]
acporter history [--all | --workspace <PATH>] [--source <S>] [--agent <A>] [--controller <C>] [--from <MIN>] [--to <MIN>] [--limit <N>] [--cursor <T>]
acporter events [--all | --workspace <PATH>] [--from <MS>] [--to <MS>] [--source <S>] [--agent <A>] [--controller <C>] [--instance <I>] [--worker <N>] [--kind <K>] [--limit <N>] [--cursor <T>]
acporter telemetry-bridge
```

The first three commands default to the current directory. `--workspace` selects one existing directory and `--all` selects all workspaces. The two flags cannot be combined. Prefix a read with `--json` for one compact JSON reply line. Without it, the commands print human-readable results. Invalid arguments exit 2 before contacting the daemon. Operational failures exit nonzero.

```sh
acporter telemetry
acporter --json history --all --from 29000000 --limit 20
acporter --json events --all --kind fallback
```

History bounds are Unix **minutes**, with an exclusive `--to`. The end defaults to the current minute. If you supply both bounds, `--from` must not exceed `--to`. Equal bounds are valid. The default page covers 60 minutes and the limit is clamped to 1 through 360. Source, agent and controller filters match exact, non-empty labels. Rows combine matching records for each minute. Overflow records do not match an exact filter. Findings with a conflicting label are omitted; findings without that label can still appear.

Event bounds are Unix **milliseconds**, in a half-open interval of at most 24 hours. `--to` defaults to now and `--from` to one hour before the end. Equal bounds produce an empty window. The default limit is 500 and the allowed range is 1 through 2000. Filters match exact, non-empty values. A positive `--worker` requires `--instance`, because worker numbers can repeat after restart.

Each event carries its daemon instance and sequence. Text rows show the instance as `instance=<id>`.

Filter with `--kind fallback` in the CLI or `kind: "fallback"` in `acp_events`. JSON rows report the source change in `fromSource` and `toSource`, the controller in `controller`, and the reason in `outcome`. For example, a startup failure can record `fromSource: "first"`, `toSource: "peer"`, `controller: "omp"` and `outcome: "start_failed"`. These fields contain labels and a fixed reason, not paths or error details.

For the next history or events page, supply the returned `--cursor` and repeat the same scope and filters. Omit `--from`, `--to` and `--limit`. A byte cap can make a page shorter than the requested limit. Cursors are single-use and cannot cross operations, scopes, filters or daemon restarts. A foreign cursor returns `foreign_cursor`; a consumed, evicted or expired cursor returns `expired_cursor`. Retention can expire a continuation. Start a new query after expiry.

## MCP setup

Register the read-only server separately from the session bridge:

```sh
acporter setup codex --telemetry
# Apply the printed registration instructions.
acporter setup codex --telemetry --verify
```

Setup prints instructions and does not write host settings. `--verify` checks the applied registration and telemetry tool list. Supported hosts are `agy`, `codex`, `droid`, `dsh`, `omp` and `pi`. `codex` and `omp` accept `--profile <NAME>`, while `dsh` requires an existing profile. `agy`, `droid` and `pi` do not accept profiles. `--telemetry` and `--fleet` cannot be combined. Fleets apply to the session bridge only.

The registration launches `acporter telemetry-bridge` over stdio as `acporter-telemetry`. It exposes three read-only tools:

| Tool | Optional arguments |
|---|---|
| `acp_telemetry` | `cwd` |
| `acp_history` | `cwd`, `source`, `agent`, `controller`, `from`, `to`, `limit`, `cursor` |
| `acp_events` | `cwd`, `from`, `to`, `source`, `agent`, `controller`, `instance`, `worker`, `kind`, `limit`, `cursor` |

Omit `cwd` for all workspaces, unlike the CLI default. If supplied, `cwd` must be a non-empty string. A scoped failure does not retry globally. An `unknown_workspace` refusal uses a fixed message and omits daemon details. Arguments `from`, `to`, `limit` and `worker` are non-negative integers. Other arguments are strings. Filters and cursors must be non-empty. The time units, limits, worker rule and paging rules above also apply to these tools. `acp_history` rejects `from > to` before contacting the daemon and accepts equal bounds. Unknown arguments and invalid types are rejected. Successful results carry the daemon reply in structured content and text.

## Privacy and coverage

Analyst output uses opaque workspace labels or keys, not paths. Telemetry excludes prompts, answers, permission payloads, tool arguments, session handles and raw tool call IDs. It includes metadata such as approved labels, event kinds, timing and aggregate byte counts. Source labels with path separators or control characters are reported as unattributed. Treat telemetry metadata as sensitive. Telemetry does not measure provider network traffic, token use or billing.

History retains at most 14 days and 64 MiB. Its `data`, `zero` and `gap` rows distinguish activity, known inactivity and unavailable coverage. Older records can report `coverage.counters: "unavailable"`; do not interpret those counters as measured zeros. Label and tool coverage counts identify aggregation loss.

The journal retains at most three days and 64 MiB. Events are newest first. The reply's `retainedFrom` may be null. `coverage.gaps` counts gaps in the window even when a filter hides their rows. `coverage.lost` is null when any gap has an unknown loss count. Queue pressure, write failures and truncated tails can lose events. Check journal health in the snapshot and do not treat absent events as proof that no activity occurred.
