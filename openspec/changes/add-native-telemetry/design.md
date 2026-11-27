# Daemon observations and history

## Context

The planned supervisor already owns per-session cgroup accounting, deadlines and permission state. The daemon terminates both the private caller IPC link and the worker ACP link. These boundaries can measure broker traffic independently of the worker's network connections.

## Goals / Non-Goals

Support local inspection and optional aggregate export throughout the daemon lifetime. Provider bandwidth, billing and tokens require different evidence.

## Decisions

The daemon owns the versioned snapshot and paged history operations for both workspace and explicit same-user daemon scope. Bind each page cursor to the query filters, scope and daemon instance. If retention removes the next page, return an expired cursor so the reader can restart the query. Prove both operations with a private IPC client before the terminal board exists. The read operations are the IPC operations snapshot, history and observe; telemetry settings live in the telemetry table of config.toml (export, endpoint, interval_secs).

Classify caller traffic per operation on connections that carry both workload and observation queries. Exclude the shared IPC handshake from all workload totals. Attribute a response and its updates to the originating operation. Keep unclassifiable caller bytes out of workspace totals.

Keep typed lifecycle facts in `session`. Measure actual workload bytes at the framing boundaries, including the delimiter. Count a frame on completion. Count partial transfers as bytes only. Attribute each leg from the daemon's perspective. Bind traffic to the owning workspace and source when known. Leave unattributed traffic at daemon scope. Exclude observation queries and their handshakes, detector pipes and OTLP delivery. A status query used for readiness does not represent a completed turn.

Use monotonic timestamps for elapsed time. Measure cold readiness from launch to ACP session creation, warm first answer from accepted send to first answer chunk, and total turn time through terminal outcome. Accumulate all permission waits for a turn. Sample cgroup CPU and memory independently of board activity. Derive CPU utilization from valid consecutive CPU-time samples and elapsed time. Use an explicit unknown value after a reset. [Kernel resource accounting](https://docs.kernel.org/admin-guide/cgroup-v2.html)

Build observations from allowlisted fields before fan-out. Translate tool-call identity to a turn-local numeric key and discard it at turn end. Keep worker display IDs independent of handles. Bound live state, queues and history queries. Update authoritative workload counters independently of lossy observer queues. On loss, report counts and sequence gaps. Per-source local aggregates may include configured source labels. Export only bounded configured labels and enumerated operation, outcome, direction and link values.

Keep a single bounded background writer. Rotate owner-only history segments below the user's XDG state directory. Partition by a stable local workspace key derived from the canonical directory. Retain a display label that distinguishes projects with the same basename. Use wall-clock UTC minute buckets for queries, monotonic time for measured durations, and daemon instance identity to distinguish restarts. Record counter deltas and fixed histogram bucket counts, sums and sample counts. Prune all segment types against the combined cap. Keep completed buckets on restart, ignore incomplete tails and mark intervals of lost coverage. [XDG state directory](https://specifications.freedesktop.org/basedir/latest/)

Use OTLP/HTTP protobuf metrics at the configured loopback Collector endpoint; the chosen Collector accepts no OTLP/JSON on its HTTP endpoint. Give the exporter its own bounded worker. Export cumulative counters and histograms with an instance start time and current gauges. Keep request timeouts, response size, retries and backoff finite. Surface exporter mode, last success and loss. The Collector owns onward transport. [OTLP specification](https://opentelemetry.io/docs/specs/otlp/)

## Risks / Trade-offs

Disk churn and high-cardinality labels can overwhelm a small broker. Exercise workspace churn, unavailable storage and observer overload. Measure the packaged binary with collection active. Treat missing measurements and short retained histories as visible coverage limits.
