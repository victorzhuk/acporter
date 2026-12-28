# Native telemetry

The daemon measures workload from startup, whether or not a client reads telemetry. It counts IPC and ACP bytes from the daemon's perspective, including newline delimiters. Complete frames count once. Partial transfers count as bytes only. The shared handshake, observation traffic, and export traffic are excluded. Unattributable caller traffic stays at daemon scope. A source outside the registry adds no source label.

Snapshots include worker state, resource samples, rejection and backpressure counts, and latency distributions for cold readiness, warm first answer, turn duration, and permission wait. A failed resource read is unavailable, not zero. Workload telemetry does not retain prompts, answers, permission payloads, tool arguments, session handles, or raw tool call IDs. It does not measure provider network traffic, token use, or billing.

## Private IPC reads

Use the same-user daemon socket after the normal handshake. These operator operations accept optional `cwd`. It must resolve to an existing absolute directory. An invalid directory returns `invalid_workspace`. To read daemon scope, omit `cwd` and, for `history` and `events`, omit `workspace`. The CLI and MCP use a [read-only analyst projection](telemetry-access.md#privacy-and-coverage) with different default scopes. See [CLI scope and filters](telemetry-access.md#cli) and the [MCP tool list](telemetry-access.md#mcp-setup).

| `op` | Request and result |
|---|---|
| `snapshot` | `cwd` only. Returns the versioned current view with daemon instance, counters, timing distributions, workers, coverage, and history and export health. Each worker names its workspace key and label; the reply lists the admitted source labels and, at daemon scope, the known workspaces. |
| `history` | Select a workspace by `cwd` or a known `workspace` key, not both. Omit both for daemon scope. First page: optional `source`, `agent`, `controller`, `from`, `to`, `limit`. Bounds are Unix minutes, with `to` exclusive. Rows are newest first. The default page size is 60 and the maximum is 360. Next page: send `cursor` with the same effective workspace and filters and no window fields. A cursor from another scope, filter, operation, or instance returns `foreign_cursor`. A consumed, evicted or expired cursor returns `expired_cursor`. Storage failure can return `history_unavailable`. |
| `events` | Select a workspace by `cwd` or `workspace`, not both. Omit both for daemon scope. The first page requires `from` in Unix milliseconds. Optional `to` is exclusive and defaults to now. The window spans at most 24 hours. Optional exact filters are `source`, `agent`, `controller`, `instance`, `worker`, and `kind`. A positive `worker` requires `instance`. `limit` defaults to 500 and accepts 1 through 2000. For the next page, repeat scope and filters with `cursor`, without `from`, `to`, or `limit`. |
| `observe` | `cwd` only. Streams `observation` frames under the request ID. Normal observations carry `seq`, `kind`, `at`, `atMs`, `instance`, `workspace`, `source`, `worker`, `agent`, `controller`, `turn`, `measure`, `outcome`, and `tool`. A full observer table returns `busy`. Slow observers can lose events. Gap events identify dropped coverage without changing workload counters. |

Live delivery allows 64 subscribers and 256 queued observations per subscriber. History and events share at most 256 active single-use cursors. A restart invalidates them.

## Live worker snapshot

Worker identity describes the active ACP startup options. Defaults count when the source reports them unambiguously. To publish `model`, `role`, `provider`, `effort`, or `mode`, the daemon requires a local catalog binding with the same source, control ID, and exact name or value. An approved display name takes precedence over an approved value. The legacy exception is the confirmed `model` name `Gemini 3.8 Flash`. Path-shaped and handle-shaped strings, control characters, and unsafe whitespace are rejected. Unconfirmed or unapproved labels are `null`. A catalog worker reports its catalog name in `agent` and leaves `role` null.

| Worker field | Meaning |
|---|---|
| `readOnly` | Boolean when the worker is ready. `null` while starting. |
| `uptimeMs` | Monotonic milliseconds since worker startup. |
| `turns` | Number of ended turns for this worker, including faults and cancellations. A busy rejection is not a turn. |
| `lastTurnMs` | Duration of the most recently ended turn in milliseconds, or `null` before any turn ends. |
| `tools` | Sparse lifetime counts keyed by `<kind>.<status>`, such as `read.completed`. Kinds are `read`, `edit`, `execute`, `other`, and `unknown`. Statuses are `completed` and `failed`. Counts use at most 256 distinct tool calls per turn and do not double-count a call across minute boundaries. Calls without a usable ID do not count. |
| `traffic.acp` | `in` and `out` each contain `bytes` and `frames` from the daemon's perspective, for this worker only. |

Counters start at zero and disappear with the worker. A replacement starts fresh. These fields are additive on snapshot v1. Older daemons may omit them. An omitted measurement does not mean zero or `false`. Analyst snapshots retain the approved identity and worker measurements. Workspace labels and health errors remain masked. The new live worker fields do not extend minute records, journal events, detector observations, OTLP export, or `turnTelemetry`.

## Local history

History lives in `$XDG_STATE_HOME/acporter/telemetry`, or `$HOME/.local/state/acporter/telemetry` if the XDG variable is unset. The daemon owns the directories (0700) and files (0600). A private workspace index maps stable workspace keys to canonical paths and display labels. The history segments use keys, not full workspace paths.

Rotating segments store daemon starts, completed UTC minute aggregates, findings, and coverage gaps. A `data` row has measurements. A `zero` row has known coverage and no matching activity. A `gap` row reports unavailable coverage, such as downtime, storage loss, a truncated write, or an uncovered interval. The writer preserves complete records and records incomplete tails as gaps at startup or before the next append to that segment. Retention is capped at 14 days and 64 MiB across segments. Storage failure degrades history without blocking turns.

Recovery marks the affected minute when a truncated record has a complete timestamp in the segment hour. Otherwise it marks the whole hour. The writer tracks up to eight pending loss ranges per partition. Beyond that limit it merges the ranges into one gap, which can include intervening minutes. The failed record count stays exact. A `history_lost` finding written after the first page appears only in a fresh query.

An operator `history` finding can include `workerRef: {"instance": "...", "id": 7}`. `id` is a positive worker display ID, not a session handle. Match it with the daemon instance, never by ID alone. Built-in worker findings carry the daemon's attribution. For an external detector, the reference comes from the observation it cites, not from its evidence. Older findings and findings without worker attribution omit `workerRef`. Analyst history from the CLI and read-only MCP omits it as well.

The event journal is separate from minute history, under the `journal` subdirectory. It retains up to three days and 64 MiB. A snapshot reports journal health, retained bytes, the oldest retained time, drops and gaps. A gap can have an unknown loss count. Queue pressure, write errors or a truncated tail can leave event coverage incomplete. Event pages report gaps even when filters hide the gap rows.

A source fallback records `kind: "fallback"`. `fromSource` names the source the daemon left, and `toSource` names the replacement. `controller` names the controller when available, and `outcome` records the reason, such as `start_failed`. Only safe, registered source labels and safe controller labels appear. Missing or disallowed labels are `null`. See the [binding selection and fallback policy](agents.md#select-an-agent).

## Optional export

Export defaults to `noop` and opens no collector connection. Local collection and history remain active. To enable export, add this table to the daemon's `config.toml` or a trusted sibling `conf.d/*.toml` drop-in. The loader applies drop-ins in filename order after `config.toml`. Later `[telemetry]` values override earlier values for the same key.

```toml
[telemetry]
export = "otlp"
endpoint = "http://127.0.0.1:4318/v1/metrics"
interval_secs = 60
```

The endpoint must be HTTP with a loopback IP literal and an explicit, nonzero port. IPv6 loopback is `[::1]`. The interval accepts 1 through 3600 seconds, default 60. The daemon sends cumulative counters and histograms and current gauges in OTLP/HTTP protobuf. Vector 0.57.0 accepts protobuf on this endpoint, not OTLP/JSON, and requires unpacked histogram bucket counts and explicit bounds. The collector owns onward transport.

Export attributes are limited to enumerated link, direction, operation, outcome, and reason, plus configured registry source labels. The snapshot reports `mode`, `lastSuccess`, `attempted`, `succeeded`, `failed`, `rejected`, `partial`, and `lastError`. Requests and retries are bounded. Failed batches are not replayed from disk.

The exporter accepts chunked HTTP responses up to 64 KiB of decoded body and 8 KiB of chunk framing, including trailers. It reads through the final chunk and trailers without waiting for the collector to close the connection. An oversized body fails the export. A malformed or truncated chunked body on HTTP 200 fails without retry.

Check the merged registry with `acporter config check`. A successful `acporter reload` updates the snapshot's configured sources and limits, and applies the new identity approval rules to new workers. Existing workers keep their approved startup labels. An invalid reload leaves the live configuration intact. Changes to export mode, endpoint, interval, or detector configuration require a daemon restart.

## Turn telemetry

Successful `spawn` and `send` replies include `turnTelemetry` for every worker stop reason, including `cancelled`. IPC, CLI JSON, and both MCP result forms carry the same object. Terminal text stays unchanged. Older daemons may omit the object.

| Field | Measurement |
| --- | --- |
| `spawnMs` | Elapsed time from startup to ready on a cold spawn. `null` on a warm send. |
| `firstUpdateMs` | Time from turn admission to the first message, thought, or tool update for the active session. `null` if none arrives. |
| `turnMs` | Time from turn admission to completion. |
| `cpuUsec` | Worker unit CPU time in microseconds. Cold: cumulative at completion. Warm: completion minus admission. `null` if a required sample is missing or the counter decreases. |
| `memoryBytes` | Worker memory in bytes, from `memory.current` at completion. |
| `usageSource` | `acp_context` if a valid usage update arrived, otherwise `none`. |
| `usage` | An object with `contextUsed`, `contextSize`, and `cost`, or `null` if no valid usage update arrived. |

Durations are whole monotonic milliseconds. An unavailable measurement is `null`. A measured `0` stays `0`.

Only valid updates for the active ACP session during its prompt count. The last valid update supplies `contextUsed` and `contextSize` as unsigned 64-bit counts of used and total session context, not turn token counts. `cost` contains a numeric `amount` in the reported `currency`, which may be a unit such as `credits`. Missing or null cost retains the last valid non-null cost for that ACP session. Until the session reports a cost, `cost` is `null`. With no valid update on the turn, `usageSource` is `none` and `usage` is `null`, even if the session has a retained cost.

Status for one handle reports the last completed turn at `sessions[0].turnTelemetry`. A later busy or failed send does not replace it. Fault replies, unfiltered status rows even when only one session matches, and status before any completed turn omit `turnTelemetry`. The object does not enter snapshots, history, the journal, analyst or board output, or OTLP export.

## Acceptance record

2026-11-27. acporter 0.1.0 on Linux 7.3.6-1-cachyos-bore. Vector 0.57.0.

The four traffic legs matched the independent instruments in all three runs with observation and export varied. In each pair below, bytes precede frames, then inbound precedes outbound. The real full-volume test returned ENOSPC while a subsequent turn still completed. The warm-status p95 is a baseline, not a release threshold for this change.

```text
TELEMETRY_RECORD | traffic | A | ipc 507 4 538 8 | acp 1542 11 611 5
TELEMETRY_RECORD | traffic | B | ipc 507 4 538 8 | acp 1542 11 611 5
TELEMETRY_RECORD | traffic | C | ipc 507 4 538 8 | acp 1542 11 611 5
TELEMETRY_RECORD | limits | maxSessions=16 maxPendingStarts=4 maxConnections=64 memoryMax=2147483648 memorySwapMax=0 tasksMax=512 startTimeoutMs=60000 turnTimeoutMs=1800000 permissionTimeoutMs=300000
TELEMETRY_RECORD | elapsed | coldReadinessMs=41.104805 turnDurationMs=0.183215 turnSamples=1 permissionWaitMs=0.0
TELEMETRY_RECORD | warm-status-p95 | p95Us=20 samples=200 concurrency=1 payloadBytes=32
TELEMETRY_RECORD | vector | vector 0.57.0 (x86_64-unknown-linux-gnu) | events=52
```

Vector forwarded cumulative values that matched the daemon snapshot, an explicit zero worker gauge, and the cold-readiness histogram. The check also verified the bounded metric tags and Vector's resource and scope metadata, including the build version in `resource.service.version`.
