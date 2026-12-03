# Design

## Context

Recorded 2026-11-29: telemetry retains minute aggregates per workspace and source. It has no persisted event log or CLI or MCP read surface. Workers start without MCP servers. Source prompt result keys do not currently provide parsed token usage.

This change depends on `add-droid-host-and-source`, `add-agent-catalog` and `add-controller-fleets`. A fleet narrows one registration's discovery and requests. It is not an authorization boundary for other same-user callers.

## Goals / Non-Goals

**Goals:** Preserve bounded, content-free measurements across restarts. Expose read-only analysis without session controls.

**Non-Goals:** Do not expose prompts, answers, tool arguments, paths, handles or token usage through analyst surfaces. The existing private history index retains canonical workspace paths and display labels. Do not provide worker MCP servers or change detector protocol version 1.

## Decisions

### Labels and facts

The catalog owns `agent` identity. Use that identity or null on worker observations and status. Do not change roster member shape or the swarm message `agent` field, which identifies the poster. Use existing starting controller attribution. Never infer a controller from a fleet name.

Group minute aggregates by workspace, source, agent and controller. Each workspace-minute has at most 63 distinct labeled tuples and one reserved overflow bucket. Allocate the overflow bucket only when needed. Its tuple labels are all null and it is explicitly marked overflow. Ordinary legacy null attribution remains distinct. Count every redirected sample once in `coverage.labels`, maintain totals exactly once, and exclude overflow from exact-label queries. Keep no unbounded source or overflow identity set. Do not collapse attributable worker event identities.

Define facts in `crates/session/src/observe.rs`, emit them in `crates/session/src/supervisor.rs`, and project and aggregate them in telemetry. Count UTF-8 prompt bytes once for admitted turns. Count assembled answer bytes admitted before the cap, which can be below the cap when a whole chunk is rejected. Keep byte counts aggregate-only.

Record one permission outcome per actual wait. Capture the selected option kind before ownership transfer. Expiry wins races, otherwise explicit cancellation maps to cancel. Map approved and rejected option classes to allow and reject, and unknown kinds to other. Pre-wait cancellation records no decision. Count distinct terminal tools by nonzero per-turn key. Duplicate terminal or progress updates do not add counts. Key zero increments loss coverage instead of a distinct count. Count worker start and close once each.

Keep minute record version 1. Add nullable `agent` and `controller`, tool and decision counters, prompt and answer bytes, and worker lifecycle counts. Old records read missing identity as null and missing counters as zero, with unavailable coverage for counters not collected historically. Those zero defaults do not prove zero past activity. Bind history cursors to agent and controller filters.

Expose permission decisions in minute payloads as `decisions.allow`, `decisions.reject`, `decisions.expiry`, `decisions.cancel`, and `decisions.other`. Keep `permission` and `cold` histograms and their `bounds`, `buckets`, and `count` fields. Retain `outcomes.timeout`, `rejections.capacity`, and `backpressure.ipc` and `.acp`.

### Journal and queries

Project typed allowlisted observations before persistence or export. Analyst CLI and MCP output contains opaque workspace keys, approved labels and numeric measures, never path suffixes, raw errors, content, tool or permission arguments, credentials, configuration values or handles. `cwd` is query input only. Preserve local board behavior. Derive finding attribution from the validated observation, never detector-supplied authority. OTLP excludes high-cardinality agent, controller, worker and workspace labels. Apply the board's locally approved model display policy through catalog and swarm. A provider-reported label alone cannot approve publication. Keep null structured attribution distinct from the board's `unknown` display bucket.

Append allowlisted observations to private hourly journal segments under the existing XDG state location. Verify directory and file ownership and private modes before use. Reject symlinks, unsafe segments and non-regular or foreign-owned files before opening. Replay and prune only owned private regular segments. Never truncate or delete foreign paths.

Use a nonblocking queue of 256. Retain at most three days and 64 MiB including the active segment. Rotate before crossing the cap, prune oldest closed segments, and degrade and count drops if the hard bound cannot be met. Prune at startup and during idle time. Bound line size and scan memory. A truncated final line produces a gap and requires rotation or recovery before another append. Preserve ordered loss reporting and flush a pending gap on recovery or clean shutdown even without later normal events. Journal health is separate from history health. Public `lastError` never contains a raw OS path.

Observations carry daemon `instance` and per-instance `seq`. Worker identity is `(instance, worker)` and a worker filter requires `instance`. Keep wire version 1 with additive nullable fields. Use `kind:"gap"` with `at`, `instance`, `seq`, and `measure:{afterSeq,lost}`. Unknown crash loss is null, not a fabricated count. Include gaps in query coverage even if a kind filter hides the gap row. Global storage loss must not disclose other workspace identities to scoped readers.

Keep the protocol v1 detector observation envelope. Document its nullable `agent` and `controller` labels and the approved nullable model label where present. The detector input contains no prompt or answer content or per-turn byte counts. Retain a nullable turn identifier on applicable events, local to `(instance, worker)`. Older events with no turn identifier cannot establish complete turn coverage.

`history` ranges use Unix minutes. `events` ranges and `retainedFrom` use Unix milliseconds. Events use the half-open interval `[from,to)`, with `to` defaulting to request-time now. An empty interval returns no events. Reject negative, inverted, nonintegral or over-24-hour windows, unknown fields, invalid limits, both scope selectors and mixed paging modes before scanning. The limit is 1 through 2000, default 500.

Order events by timestamp, instance and sequence descending. Freeze a first-page high-water mark. Continuations repeat the original normalized scope and filters, omit time and limit, and cannot switch operation. Share a bounded 256-token table holding operation, daemon, scope, filters, range, high-water mark and position. Return `foreign_cursor` for a scope, filter or operation mismatch and `expired_cursor` for unavailable, consumed or evicted tokens. A rejected foreign use cannot consume the original token. Refuse token creation on entropy failure. Bound pages by encoded bytes and row count so the complete envelope fits the 1 MiB IPC frame and bridge framing. Concurrent append must not duplicate or skip ties.

### CLI and bridge

Add `acporter telemetry`, `acporter history`, and `acporter events`. Accept `--all` or `--workspace PATH`, defaulting to the current directory. Expose applicable operation filters. Only the global `acporter --json <command>` prefix selects JSON. Add help topics and preserve existing help and result boundaries.

Human and JSON analyst output use the same safe projection. Events include instance and sequence, and history evidence includes its minute. Do not print raw workspace paths or runtime errors.

Add `acporter telemetry-bridge` with no arguments. Reuse the necessary MCP protocol code and parameterize discovery and handshake by server identity and capabilities. The server name is `acporter-telemetry`, independent of the session bridge identity.

Expose exactly three typed read-only tools: `acp_telemetry`, `acp_history` and `acp_events`. Validate all fields before dispatch. An events worker filter also requires its instance. Omitted `cwd` selects all workspaces. Never fall back from a failed scoped request to all workspaces.

Setup prints and verifies `acporter-telemetry` with `["telemetry-bridge"]` without changing host settings. Reject `--telemetry` with `--fleet`. Preview, classification and bridge probing use the same name and exact argv. Check the bridge identity and its three read-only tools. Native readback must confirm the effective name and layer where reported, and exact argv where it reports the launch. Droid reports the connected user registration without argv. omp has no separate native readback. For those hosts, prove exact argv from the effective configuration and recheck the evidence before reporting success. The printed verification command repeats the selected profile and telemetry mode. Preserve profile overlays, timeouts, imports, inactive entries and sibling server entries. A matching name without effective launch proof is not verification.

## Risks / Trade-offs

Byte and tool counters are workload proxies, not token accounting. A bounded journal can lose events under queue pressure or retention. Gap records and health state make loss visible. A read-only interface is not an authorization boundary for same-user callers.

## Migration Plan

Read existing version 1 history with defaults for missing keys. Create the journal lazily in private state storage. Register the telemetry bridge separately on each desired host. Disable the registration to stop analyst access. Retained history and journal remain subject to their independent retention limits.
