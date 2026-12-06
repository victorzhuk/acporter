# Telemetry checks

## Windows and paging

- Use half-open UTC windows `[from, to)`. Freeze the bounds before the first read. Keep requested bounds separate from retained and covered bounds.
- History bounds use Unix minutes. In `rows[]`, `at` is Unix seconds at the start of the minute. Use `at / 60` as the minute key. Finding `at` is also Unix seconds. Cite `floor(at / 60)` for a finding.
- History retains at most 14 days and 64 MiB. The byte limit can remove newer data than the time limit. There is no history `retainedFrom` field. Use returned minute states to check coverage. Set `to` no later than the current Unix minute.
- Split history into disjoint windows of at most 360 minutes. Set `limit` to the length of each window. Check returned minutes, not just page `from` and `to`. A byte cap can repeat a minute row on pages that split its `findings[]`. Count that minute once. Keep findings from each page in the cursor chain.
- Event bounds use Unix milliseconds. Split reads into disjoint slices of at most `86400000` ms. The journal retains at most three days and 64 MiB. Check each page's `retainedFrom` in milliseconds. It is the oldest retained segment start, not a guarantee of complete events. Null does not establish a retained window. Treat any requested portion before the retained floor as unavailable.
- Within each slice, follow `cursor` until it is null or absent. On continuation, keep the same operation, workspace, and exact filters. Omit `from`, `to`, and `limit`. An events `worker` filter requires its `instance`. Do not reuse tokens or share them between slices or daemon instances.
- For `foreign_cursor` or `expired_cursor`, start the affected slice again with its original bounds. Use only one complete chain per slice. If the retry cannot cover that interval, report it as unavailable. Do not stitch an expired chain to its replacement.

Example CLI reads for all workspaces. Set `from_min` and `to_min` to the intended minute bounds. Set `from_ms` and `to_ms` to the intended event bounds. Set `event_cursor` to the first event reply's non-null `cursor`.

```sh
acporter --json telemetry --all
acporter --json history --all --from "$from_min" --to "$to_min" --limit "$((to_min - from_min))"
acporter --json events --all --from "$from_ms" --to "$to_ms"
acporter --json events --all --cursor "$event_cursor"
```

### Coverage rules

- `rows[].state: "data"` carries measurements. `"zero"` means known inactivity for matching records, not proof of no lost labels. `"gap"` means unavailable coverage. Record `rows[].reason` for each gap minute. Treat a missing requested minute as unavailable.
- On a `data` row, `coverage.counters: "unavailable"` means older records may contain zero-filled counters. Do not count those zeros as measurements. The `zero` row uses the same marker for its placeholder body. Use the state as evidence of inactivity, not its placeholder fields as measurements.
- If a history filter is set, also read the same scope and minutes without label filters. Overflow records do not match exact `source`, `agent`, or `controller` filters. Nonzero `coverage.labels` invalidates a claim of complete filtered totals for the affected minutes. `coverage.tools` is separate and does not by itself invalidate latency or decision counts.
- `coverage.gaps` and `coverage.lost` in an event reply apply to the slice, not the current page or matching filter. Record them once per completed chain. Do not add them across filters on the same slice. A null `coverage.lost` means at least one gap has unknown loss, not zero losses.
- Check `history.journal.state`, `history.journal.retainedFrom`, `history.journal.dropped`, `history.journal.gaps`, and `history.journal.lastError`. Queue pressure, write failures, and truncated tails can hide events. Snapshot totals do not date the losses. Do not claim completeness when health or gap evidence leaves loss unresolved in the interval.
- For needed gap citations, read the same time slice with `--all --kind gap` and no other filters. A gap row has no workspace attribution. Do not attribute its loss to a workspace or controller. Use `kind`, `instance`, `seq`, `atMs`, `measure.afterSeq`, and `measure.lost` to report the evidence.

## Latency triage

These thresholds are proposed triage defaults, not production measurements or service targets.

1. For each histogram, use covered `data` minutes with usable fields. Reject mismatched `bounds` or `buckets` whose sum differs from `count`. Known inactivity adds no samples.
2. Sum each `buckets` position across minutes with the same `bounds`. Set `N = sum(count)`. Bucket counts are disjoint, not cumulative. Do not average minute percentiles or give each minute equal sample weight.
3. For percentile `p`, find the first bucket where the cumulative count reaches `ceil(p * N)`. Use `p = 0.50` for the median and `p = 0.95` for p95. Use the bucket's upper bound in milliseconds as the estimate. The final bucket has no finite upper bound. Report a needed percentile in that bucket as `unavailable`. Do not interpolate within buckets.
4. Cite the covered minutes, `N`, and the selected bucket bounds. If gap, retention, or label loss prevents a comparison for the selected window, report `unavailable`.

| Check | Window and denominator | Flag as `inferred` when |
| --- | --- | --- |
| Permission wait | Requested retained minute window. Merge `permission.buckets` against `permission.bounds`. Use `N = sum(permission.count)`. | `N >= 20`, the median is nonzero, and `p95 > 3 * median`. If the median lands in the first bucket, the histogram cannot establish a nonzero median. Report the threshold result as `unavailable`. |
| Cold readiness | For current `[B, E)`, use baseline `[B - (E - B), B)`. Keep the same scope and filters. Merge `cold.buckets` against `cold.bounds` separately for each window. Use `sum(cold.count)` per window. | Both windows have at least 20 samples and `current p95 > 2 * baseline p95`. Do not shorten one window to compensate for missing coverage. |

Example: 20 permission samples with rank 10 in the bucket ending at 25 ms and rank 19 in the bucket ending at 100 ms meet the estimated threshold. Report the estimates, not exact latencies.

## Session lifecycle and controller churn

1. Select closes in the requested retained event window. Query earlier retained slices when a worker starts before that window. Use the same workspace scope. Avoid `kind` and label filters when reconstructing lifecycles. Apply the requested attribution after matching rows.
2. Join `worker_started` and `worker_closed` by `(instance, worker)`. Require one start and one close in sequence order. Collapse repeated copies of the same event by `(instance, seq)`. Do not link worker numbers across instances.
3. Count distinct `turn_ended` rows between start and close by `(instance, worker, turn)`. A missing `turn`, conflicting endpoints, or a gap that can hide a turn makes that lifecycle incomplete. Nonconsecutive `seq` values alone do not prove a gap in a scoped read.
4. Exclude incomplete lifecycles from the share. Report their count and the reason as `insufficient coverage`. If none are complete, report the share as `unavailable`. Count zero completed turns only when coverage supports that count.

| Check | Calculation | Evidence |
| --- | --- | --- |
| Single-turn closes | Count complete lifecycles with exactly one distinct completed turn. Divide by all closes with complete lifecycles in the selected window, including zero-turn and multi-turn closes. | Report count and share as `observed` for this denominator. Cite start, close, and counted turn rows. Do not claim waste. |
| Immediate close | Subtract start `atMs` from close `atMs`. Count a close when the difference is `0` through `5000` ms inclusive. `at` is the display timestamp. | Report start and close `(instance, seq)` and elapsed milliseconds. Negative elapsed time is unavailable. Denominator: none. |
| Controller churn | Group immediate closes by the starting `worker_started.controller`. Sort by close `atMs`. For each close time `t`, count distinct immediate closes in `[t, t + 600000)` within the requested window. | Flag at least three for one controller as `inferred`. Cite the interval and the contributing pairs. Denominator: none. Keep null controllers unattributed. Do not infer no churn from incomplete evidence. |

## Rejection share

In the requested retained minute window, sum `decisions.allow` and `decisions.reject` from covered minutes. Set `N = allow + reject`. Do not include `decisions.expiry`, `decisions.cancel`, or `decisions.other`. Report `reject / N` only when `N > 0` and coverage supports the denominator. Flag a high rejection share as `inferred` when `N >= 10` and `reject / N >= 0.5`. If `0 < N < 10`, report the observed share and mark threshold assessment `unavailable`. Cite the contributing UTC minutes and both totals. For example, five rejects and five allows meet the threshold regardless of the number of expiries.

## OOM, counters, loss, and recurring findings

Report any positive count using the evidence below. These are counts, not rates. Use `denominator: none` and state the time range. Mark a total as partial if coverage cannot support the full-window total.

| Check | Count or evidence | Citation |
| --- | --- | --- |
| OOM | In the selected retained event window, count distinct `worker_closed` rows with `measure.oom: true`, one per `(instance, worker)`. Do not require a matching start to observe OOM. Missing `measure.oom` is unknown, not false. | Close `(instance, seq)` and `atMs`. |
| Timeout | Sum `outcomes.timeout` in the requested history window. An absent `timeout` in a usable `outcomes` map means no timeout outcome in that minute. Do not substitute permission expiry or a deadline event. | UTC minutes and positive counts. |
| Capacity and backpressure | Sum `rejections.capacity`, `backpressure.ipc`, and `backpressure.acp` separately in the requested history window. Do not infer zeros from older records. | UTC minutes and positive counts per field. |
| Label and tool loss | Report positive `coverage.labels` and `coverage.tools` separately for selected history minutes. Report positive snapshot `coverage.labels`, `coverage.overflow`, or `coverage.lost` separately as snapshot evidence. Snapshot `coverage.lost` concerns live delivery, not journal loss. | UTC minutes for history. Snapshot `instance` and `coverage.sequence` for snapshot counts. |
| Gaps and journal loss | Report history gap minutes and journal `kind: "gap"` rows separately. Flag positive event `coverage.gaps` or `coverage.lost` even if filters hide the rows. Report unknown loss explicitly. Do not add snapshot counters to event totals. | History minute and `reason`, or event `(instance, seq)` and `measure.lost`. If no gap row is available, cite the slice and reply coverage. |
| Recurring findings | Group returned `findings[]` by exact `rule` in the selected history window. Report groups of at least two records. Keep `detector`, `severity`, and `evidence` with each record. Do not merge different rules or claim a common cause from the grouping. | `floor(findings[].at / 60)` and the rule's recorded evidence. |
