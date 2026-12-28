# Spec Delta

## ADDED Requirements

### Requirement: Safe history persistence, pagination, and collector accounting

`history.rs` SHALL enforce `O_NOFOLLOW | O_NONBLOCK`, ownership, private mode (`0o077 == 0`), `(dev, ino)` checks, and size/workspace caps on all metadata, truncation, segment, and prune operations. `page_next` SHALL check retention against daemon coverage. Dense-minute paging SHALL never strand empty pages with `cursor: null` or exceed `budget`. Collector loss merges and loop checks SHALL preserve turn, gap, and record boundaries.

#### Scenario: Idle or sparse workspace continuation succeeds

- **WHEN** `page_first` returns a cursor into an earlier hour where `daemon` retains coverage but `w-<key>/` has no segment file
- **THEN** `page_next` validates retention against `daemon` coverage and returns the next page instead of `ExpiredCursor`

#### Scenario: Dense minute near page budget never truncates history

- **WHEN** a dense minute's byte cost lies in `(budget - used, budget]` or a finding's `used + entry_cost > budget`
- **THEN** `fill_page` emits progress with a continuation cursor and `dense_chunk_indices` respects `budget`

#### Scenario: Symlinks, foreign directories, and duplicate minute records handled safely

- **WHEN** `workspaces.json.new` or a truncated segment is replaced with a symlink, an empty foreign directory exists under `root`, or two records share `(minute, bucket)`
- **THEN** `history.rs` refuses symlinks/foreign directories (`is_dir_empty` returns `false` on error) and merges duplicate `(minute, bucket)` bodies while marking `heartbeats` only for `(None, None, None, false)`

#### Scenario: Prune failure backs off and health recovers cleanly

- **WHEN** an expired segment cannot be removed
- **THEN** `next_expiry_wait` backs off instead of polling at 1,000 Hz, and `health.state` returns to `"ok"` after a successful write with empty `self.lost`

#### Scenario: Collector gap ordering, stale tool calls, and offline floor

- **WHEN** a live `observe` subscriber gap hits `Full`, a stale-turn `ToolCall` arrives, a delayed write fails before `loss.from`, or downtime spans >= 14 days
- **THEN** the observation cannot overtake the gap, `loops.tool_call` ignores stale turns, `submit_record` checks `minute + 1 >= loss.from` without duplicate `history_lost`, and `offline` gaps clamp to the 14-day floor

### Requirement: Complete OTLP proto3 and chunked HTTP responses

`export.rs` SHALL serialize proto3 `oneof` `NumberDataPoint.as_int` (field 6) even when zero, serialize `HistogramDataPoint.sum` (field 5) whenever `count > 0`, decode `Transfer-Encoding: chunked` HTTP/1.1 bodies, truncate to `Content-Length`, reject port `0` in `parse_endpoint`, and stop `export_loop` cleanly on collector shutdown.

#### Scenario: Zero gauges and zero-sum histograms stay present on wire

- **WHEN** a gauge value is `0` or a histogram has `count > 0` and `sum == 0.0`
- **THEN** `number_point` writes field 6 and `histogram_point` writes field 5 so OTLP receivers do not drop them as unset

#### Scenario: Chunked 200 OK empty body succeeds without partial error

- **WHEN** an HTTP/1.1 Collector answers `200 OK` with `Transfer-Encoding: chunked` and body `0\r\n\r\n`
- **THEN** `post()` decodes the empty body before `decode_200()` and counts a clean export instead of `partial`

### Requirement: Fallback observation allowlist and safe label ingress

`Fact::Fallback` SHALL carry controller attribution from `supervisor.rs` and record `"fallback"` with `safe_source`/`known_sources`-validated `fromSource` and `toSource` and allowlisted reason codes. `Fact::Starting` SHALL apply `safe_agent` and `safe_controller`. `Row::Zero` SHALL include `"agent"` and `"controller"` keys matching `Row::Data`.

#### Scenario: Fallback observation survives validation and replay

- **WHEN** an unpinned agent falls back between two known sources for an allowlisted reason
- **THEN** the collector writes a sanitized `"fallback"` observation with controller attribution and `events` replay returns it without error
