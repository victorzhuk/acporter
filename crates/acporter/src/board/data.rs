use std::collections::{BTreeMap, HashMap};

pub(super) const PEER_TITLE_MAX_CHARS: usize = 120;
pub(super) const PEER_LABEL_MAX_CHARS: usize = 120;
pub(super) const PEER_STATUS_MAX_CHARS: usize = 32;
pub(super) const PEER_REF_MAX_BYTES: usize = 128;
pub(super) const PEER_ERROR_MAX_CHARS: usize = 256;
pub(super) const PEER_REPLY_MAX_BYTES: usize = 128 * 1024;
pub(super) const MAX_PEERS: usize = 2048;

pub(super) struct WorkerRow {
    pub(super) id: u64,
    pub(super) source: Option<String>,
    pub(super) workspace: Option<String>,
    pub(super) label: Option<String>,
    pub(super) controller: Option<String>,
    pub(super) state: String,
    pub(super) wait_ms: Option<u64>,
    pub(super) turn_ms: Option<u64>,
    pub(super) activity_ms: Option<u64>,
    pub(super) outcome: Option<String>,
    pub(super) memory: Option<u64>,
    pub(super) cpu_util: Option<f64>,
    pub(super) cpu_time: Option<u64>,
    pub(super) resource_age: Option<u64>,
    pub(super) resource_state: Option<String>,
    pub(super) agent: Option<String>,
    pub(super) model: Option<String>,
    pub(super) role: Option<String>,
    pub(super) provider: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) mode: Option<String>,
    pub(super) read_only: Option<bool>,
    pub(super) uptime_ms: Option<u64>,
    pub(super) turns: Option<u64>,
    /// Outer `None`: the daemon omits the field (legacy). `Some(None)`:
    /// no completed turn yet. `Some(Some(ms))`: the last measured turn.
    pub(super) last_turn_ms: Option<Option<u64>>,
    pub(super) tools: Option<BTreeMap<String, u64>>,
    /// `[acp in bytes, acp in frames, acp out bytes, acp out frames]`.
    pub(super) acp_traffic: Option<[u64; 4]>,
}

#[derive(Clone, Debug)]
pub(super) struct Finding {
    pub(super) at: u64,
    pub(super) detector: String,
    pub(super) rule: String,
    pub(super) severity: String,
    pub(super) source: Option<String>,
    /// Catalog agent and controller of the cited observation, when the
    /// daemon supplies them.
    pub(super) agent: Option<String>,
    pub(super) controller: Option<String>,
    pub(super) workspace: Option<String>,
    pub(super) label: Option<String>,
    pub(super) evidence: BTreeMap<String, String>,
    /// The trusted attribution of a worker-scoped finding: the daemon
    /// instance and the worker display id it names.
    pub(super) worker_ref: Option<(String, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TrendState {
    Data,
    Zero,
    Gap,
}

pub(super) struct TrendRow {
    pub(super) state: TrendState,
    pub(super) turns: u64,
    pub(super) bytes: [u64; 4],
}

pub(super) type TrendSeries = [(&'static str, fn(&TrendRow) -> u64); 5];

pub(super) struct Page {
    pub(super) from: u64,
    pub(super) to: u64,
    pub(super) cursor: Option<String>,
    pub(super) rows: Vec<TrendRow>,
}

#[derive(Debug)]
pub(super) struct Exporter {
    pub(super) mode: String,
    pub(super) failed: u64,
    pub(super) rejected: u64,
    pub(super) partial: u64,
    pub(super) last_error: Option<String>,
}

#[derive(Debug)]
pub(super) struct Engine {
    pub(super) name: String,
    pub(super) state: String,
    pub(super) restarts: u64,
    pub(super) rejected: u64,
    pub(super) throttled: u64,
}

/// The parsed snapshot, kept between the reply and the render.
pub(super) struct Snapshot {
    pub(super) instance: String,
    pub(super) scope_label: Option<String>,
    pub(super) sample_age_ms: Option<u64>,
    pub(super) slots: (Option<u64>, Option<u64>),
    pub(super) rows: Vec<WorkerRow>,
    pub(super) turns_completed: Option<u64>,
    pub(super) traffic: [u64; 8],
    pub(super) history_state: Option<String>,
    pub(super) history_error: Option<String>,
    pub(super) exporter: Option<Exporter>,
    pub(super) engines: Vec<Engine>,
    pub(super) workspaces: Vec<(String, Option<String>)>,
    pub(super) sources: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PeerRow {
    pub(super) peer_ref: Option<String>,
    pub(super) status: String,
    pub(super) workspace_key: Option<String>,
    pub(super) workspace_label: Option<String>,
    pub(super) title: Option<String>,
    pub(super) last_activity_ms: Option<u64>,
    pub(super) subagents: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PeerOutcome {
    Replied { reply: String, truncated: bool },
    NoReply { reason: String },
    Rejected { reason: String, detail: String },
    Unconfirmed { reason: String, warning: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PeerMessageResult {
    Outcome(PeerOutcome),
    Error { code: String, message: String },
}

pub(crate) fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if hostile(c) { '\u{FFFD}' } else { c })
        .collect()
}

pub(super) fn clean_bounded(text: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut chars = text.chars();
    for _ in 0..max_chars {
        let Some(c) = chars.next() else {
            return out;
        };
        out.push(if hostile(c) { '\u{FFFD}' } else { c });
    }
    if chars.next().is_some() {
        out.pop();
        out.push('…');
    }
    out
}

pub(super) fn clean_multiline_bounded(text: &str, max_bytes: usize) -> (String, bool) {
    let mut out = String::with_capacity(text.len().min(max_bytes));
    let mut chars = text.chars().peekable();
    let mut truncated = false;
    while let Some(c) = chars.next() {
        let mapped = match c {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                '\n'
            }
            '\n' => '\n',
            '\t' => ' ',
            c if hostile(c) => '\u{FFFD}',
            c => c,
        };
        if out.len() + mapped.len_utf8() > max_bytes {
            truncated = true;
            break;
        }
        out.push(mapped);
    }
    (out, truncated)
}

/// Control characters and bidi directional marks: a terminal renders
/// neither safely inside provider-controlled labels.
pub(crate) fn hostile(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{61C}' | '\u{200E}' | '\u{200F}')
        || ('\u{202A}'..='\u{202E}').contains(&c)
        || ('\u{2066}'..='\u{2069}').contains(&c)
}

fn field_str(value: &serde_json::Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(clean)
}

fn field_u64(value: &serde_json::Value, key: &str) -> Option<u64> {
    value.get(key).and_then(serde_json::Value::as_u64)
}

pub(super) fn parse_snapshot(value: &serde_json::Value) -> Option<Snapshot> {
    let instance = field_str(value, "instance").filter(|text| !text.is_empty())?;
    let mut rows: Vec<WorkerRow> = value
        .get("workers")?
        .as_array()?
        .iter()
        .filter_map(parse_worker)
        .collect();
    rows.sort_by_key(|row| row.id);
    let scope = value.get("scope");
    let slots = (
        value
            .get("slots")
            .and_then(|slots| slots.get("used"))
            .and_then(serde_json::Value::as_u64),
        value
            .get("limits")
            .and_then(|limits| limits.get("maxSessions"))
            .and_then(serde_json::Value::as_u64),
    );
    let history = value.get("history");
    Some(Snapshot {
        instance,
        scope_label: scope
            .and_then(|scope| scope.get("label"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        sample_age_ms: field_u64(value, "sampleAgeMs"),
        slots,
        rows,
        turns_completed: value
            .get("turns")
            .and_then(|turns| turns.get("completed"))
            .and_then(serde_json::Value::as_u64),
        traffic: parse_traffic(value.get("traffic")),
        history_state: history
            .and_then(|history| history.get("state"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        history_error: history
            .and_then(|history| history.get("lastError"))
            .and_then(serde_json::Value::as_str)
            .map(|text| clean_bounded(text, PEER_ERROR_MAX_CHARS)),
        exporter: value.get("exporter").map(parse_exporter),
        engines: value
            .get("engines")
            .and_then(serde_json::Value::as_array)
            .map(|engines| engines.iter().filter_map(parse_engine).collect())
            .unwrap_or_default(),
        workspaces: value
            .get("workspaces")
            .and_then(serde_json::Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|entry| {
                        let key = field_str(entry, "key")?;
                        let label = field_str(entry, "label");
                        Some((key, label))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        sources: value
            .get("sources")
            .and_then(serde_json::Value::as_array)
            .map(|sources| {
                sources
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(clean)
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn parse_worker(value: &serde_json::Value) -> Option<WorkerRow> {
    let id = value.get("id").and_then(serde_json::Value::as_u64)?;
    let resources = value.get("resources");
    let resource_u64 = |key: &str| {
        resources
            .and_then(|resources| resources.get(key))
            .and_then(serde_json::Value::as_u64)
    };
    Some(WorkerRow {
        id,
        source: field_str(value, "source"),
        workspace: field_str(value, "workspace"),
        label: field_str(value, "label"),
        controller: field_str(value, "controller"),
        state: value
            .get("state")
            .and_then(serde_json::Value::as_str)
            .map(clean)
            .unwrap_or_default(),
        wait_ms: field_u64(value, "permissionWaitMs"),
        turn_ms: field_u64(value, "turnAgeMs"),
        activity_ms: field_u64(value, "lastActivityMs"),
        outcome: field_str(value, "lastOutcome"),
        memory: resource_u64("memoryBytes"),
        cpu_util: resources
            .and_then(|resources| resources.get("cpuUtil"))
            .and_then(serde_json::Value::as_f64),
        cpu_time: resource_u64("cpuUsec"),
        resource_age: resource_u64("ageMs"),
        resource_state: resources
            .and_then(|resources| resources.get("state"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        agent: field_str(value, "agent"),
        model: field_str(value, "model"),
        role: field_str(value, "role"),
        provider: field_str(value, "provider"),
        effort: field_str(value, "effort"),
        mode: field_str(value, "mode"),
        read_only: value.get("readOnly").and_then(serde_json::Value::as_bool),
        uptime_ms: field_u64(value, "uptimeMs"),
        turns: field_u64(value, "turns"),
        last_turn_ms: match value.get("lastTurnMs") {
            Some(serde_json::Value::Null) => Some(None),
            Some(value) => value.as_u64().map(Some),
            None => None,
        },
        tools: value.get("tools").and_then(|tools| {
            tools.as_object().map(|map| {
                map.iter()
                    .filter_map(|(key, count)| count.as_u64().map(|count| (clean(key), count)))
                    .collect()
            })
        }),
        acp_traffic: value
            .get("traffic")
            .and_then(|traffic| traffic.get("acp"))
            .map(|acp| {
                [
                    leg_u64(acp, "in", "bytes"),
                    leg_u64(acp, "in", "frames"),
                    leg_u64(acp, "out", "bytes"),
                    leg_u64(acp, "out", "frames"),
                ]
            }),
    })
}

fn leg_u64(value: &serde_json::Value, way: &str, key: &str) -> u64 {
    value
        .get(way)
        .and_then(|way| way.get(key))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

/// `[ipc in bytes, ipc in frames, ipc out bytes, ipc out frames, acp ...]`.
fn parse_traffic(value: Option<&serde_json::Value>) -> [u64; 8] {
    let legs = [("ipc", "in"), ("ipc", "out"), ("acp", "in"), ("acp", "out")];
    let mut traffic = [0; 8];
    for (index, (link, way)) in legs.iter().enumerate() {
        let leg = value
            .and_then(|value| value.get(*link))
            .and_then(|link| link.get(*way));
        traffic[index * 2] = leg
            .and_then(|leg| leg.get("bytes"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        traffic[index * 2 + 1] = leg
            .and_then(|leg| leg.get("frames"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
    }
    traffic
}

fn parse_exporter(value: &serde_json::Value) -> Exporter {
    Exporter {
        mode: value
            .get("mode")
            .and_then(serde_json::Value::as_str)
            .map(clean)
            .unwrap_or_default(),
        failed: field_u64(value, "failed").unwrap_or(0),
        rejected: field_u64(value, "rejected").unwrap_or(0),
        partial: field_u64(value, "partial").unwrap_or(0),
        last_error: value
            .get("lastError")
            .and_then(serde_json::Value::as_str)
            .map(|text| clean_bounded(text, PEER_ERROR_MAX_CHARS)),
    }
}

fn parse_engine(value: &serde_json::Value) -> Option<Engine> {
    Some(Engine {
        name: field_str(value, "name")?,
        state: field_str(value, "state").unwrap_or_default(),
        restarts: field_u64(value, "restarts").unwrap_or(0),
        rejected: field_u64(value, "rejected").unwrap_or(0),
        throttled: field_u64(value, "throttled").unwrap_or(0),
    })
}

pub(super) struct PageParsed {
    pub(super) from: u64,
    pub(super) to: u64,
    pub(super) cursor: Option<String>,
    pub(super) rows: Vec<TrendRow>,
    pub(super) findings: Vec<Finding>,
}

pub(super) fn parse_page(value: &serde_json::Value) -> Option<PageParsed> {
    Some(PageParsed {
        from: value.get("from").and_then(serde_json::Value::as_u64)?,
        to: value.get("to").and_then(serde_json::Value::as_u64)?,
        cursor: field_str(value, "cursor"),
        rows: value
            .get("rows")
            .and_then(serde_json::Value::as_array)
            .map(|rows| rows.iter().filter_map(parse_trend_row).collect())
            .unwrap_or_default(),
        findings: value
            .get("findings")
            .and_then(serde_json::Value::as_array)
            .map(|findings| findings.iter().filter_map(parse_finding).collect())
            .unwrap_or_default(),
    })
}

fn parse_trend_row(value: &serde_json::Value) -> Option<TrendRow> {
    value.get("at").and_then(serde_json::Value::as_u64)?;
    let traffic = parse_traffic(value.get("traffic"));
    Some(TrendRow {
        state: match value.get("state").and_then(serde_json::Value::as_str) {
            Some("gap") => TrendState::Gap,
            Some("zero") => TrendState::Zero,
            _ => TrendState::Data,
        },
        turns: field_u64(value, "turns").unwrap_or(0),
        bytes: [traffic[0], traffic[2], traffic[4], traffic[6]],
    })
}

pub(super) fn parse_finding(value: &serde_json::Value) -> Option<Finding> {
    let evidence = value
        .get("evidence")
        .and_then(serde_json::Value::as_object)
        .map(|map| {
            map.iter()
                .map(|(key, value)| (clean(key), clean(&value.to_string())))
                .collect()
        })
        .unwrap_or_default();
    Some(Finding {
        at: value.get("at").and_then(serde_json::Value::as_u64)?,
        detector: field_str(value, "detector").unwrap_or_default(),
        rule: field_str(value, "rule").unwrap_or_default(),
        severity: field_str(value, "severity").unwrap_or_default(),
        source: field_str(value, "source"),
        agent: field_str(value, "agent"),
        controller: field_str(value, "controller"),
        workspace: field_str(value, "workspace"),
        label: field_str(value, "label"),
        evidence,
        worker_ref: value.get("workerRef").and_then(|reference| {
            let instance = field_str(reference, "instance").filter(|text| !text.is_empty())?;
            let id = field_u64(reference, "id").filter(|id| *id > 0)?;
            Some((instance, id))
        }),
    })
}

fn optional_bounded_str(value: &serde_json::Value, key: &str, max_chars: usize) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|text| !text.is_empty())
        .map(|text| clean_bounded(text, max_chars))
}

pub(super) fn parse_peers(value: &serde_json::Value) -> Option<Vec<PeerRow>> {
    let raw = value.get("peers")?.as_array()?;
    let mut rows: Vec<PeerRow> = raw.iter().take(MAX_PEERS).filter_map(parse_peer).collect();
    if !raw.is_empty() && rows.is_empty() {
        return None;
    }
    let mut ref_counts: HashMap<String, usize> = HashMap::new();
    for row in &rows {
        if let Some(peer_ref) = &row.peer_ref {
            *ref_counts.entry(peer_ref.clone()).or_insert(0) += 1;
        }
    }
    for row in &mut rows {
        if let Some(peer_ref) = &row.peer_ref
            && ref_counts.get(peer_ref).copied().unwrap_or(0) > 1
        {
            row.peer_ref = None;
        }
    }
    Some(rows)
}

fn parse_peer(value: &serde_json::Value) -> Option<PeerRow> {
    if !value.is_object() {
        return None;
    }
    let status = value
        .get("status")
        .and_then(serde_json::Value::as_str)
        .filter(|text| !text.is_empty())
        .map(|text| clean_bounded(text, PEER_STATUS_MAX_CHARS))?;
    let peer_ref = value
        .get("peer")
        .and_then(serde_json::Value::as_str)
        .filter(|text| {
            !text.is_empty() && text.len() <= PEER_REF_MAX_BYTES && !text.chars().any(hostile)
        })
        .map(str::to_owned);
    Some(PeerRow {
        peer_ref,
        status,
        workspace_key: optional_bounded_str(value, "workspaceKey", PEER_LABEL_MAX_CHARS),
        workspace_label: optional_bounded_str(value, "workspaceLabel", PEER_LABEL_MAX_CHARS),
        title: optional_bounded_str(value, "title", PEER_TITLE_MAX_CHARS),
        last_activity_ms: field_u64(value, "lastActivity"),
        subagents: field_u64(value, "subagents"),
    })
}

pub(super) fn parse_peer_send_outcome(value: &serde_json::Value) -> Option<PeerOutcome> {
    match value.get("outcome").and_then(serde_json::Value::as_str) {
        Some("replied") => {
            let raw = value.get("reply").and_then(serde_json::Value::as_str)?;
            let (reply, cut) = clean_multiline_bounded(raw, PEER_REPLY_MAX_BYTES);
            let truncated = value.get("truncated") == Some(&serde_json::Value::Bool(true)) || cut;
            Some(PeerOutcome::Replied { reply, truncated })
        }
        Some("no_reply") => {
            let reason = value
                .get("reason")
                .and_then(serde_json::Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or("unknown");
            Some(PeerOutcome::NoReply {
                reason: clean_bounded(reason, PEER_ERROR_MAX_CHARS),
            })
        }
        Some("rejected") => {
            let reason = value
                .get("reason")
                .and_then(serde_json::Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or("unknown");
            let detail = value
                .get("detail")
                .and_then(serde_json::Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or("rejected");
            Some(PeerOutcome::Rejected {
                reason: clean_bounded(reason, PEER_ERROR_MAX_CHARS),
                detail: clean_bounded(detail, PEER_ERROR_MAX_CHARS),
            })
        }
        Some("unconfirmed") => {
            let reason = value
                .get("reason")
                .and_then(serde_json::Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or("unknown");
            let warning = value
                .get("warning")
                .and_then(serde_json::Value::as_str)
                .filter(|text| !text.is_empty())
                .unwrap_or(crate::daemon::omp_mesh::UNCONFIRMED_WARNING);
            Some(PeerOutcome::Unconfirmed {
                reason: clean_bounded(reason, PEER_ERROR_MAX_CHARS),
                warning: clean_bounded(warning, PEER_ERROR_MAX_CHARS),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn labels_lose_control_characters() {
        let text = "a\u{0}b\u{7}c\u{7f}d\u{85}e\u{1b}f";
        let cleaned = clean(text);
        assert_eq!(cleaned, "a\u{fffd}b\u{fffd}c\u{fffd}d\u{fffd}e\u{fffd}f");
        assert!(!cleaned.chars().any(char::is_control));
        let text = "a\u{202e}b\u{200f}c\u{2066}d\u{61c}e";
        let cleaned = clean(text);
        assert_eq!(cleaned, "a\u{fffd}b\u{fffd}c\u{fffd}d\u{fffd}e");
        assert!(!cleaned.chars().any(char::is_control));
    }

    #[test]
    fn clean_bounded_stops_at_the_character_limit_and_preserves_markers() {
        assert_eq!(clean_bounded("abcdef", 6), "abcdef");
        assert_eq!(clean_bounded("abcdef", 4), "abc…");
        assert_eq!(clean_bounded("é界ab", 3), "é界…");
        assert_eq!(clean_bounded("a\u{1b}b", 3), "a\u{fffd}b");
        assert_eq!(clean_bounded("a\u{1b}bc", 3), "a\u{fffd}…");
        assert_eq!(clean_bounded("\u{1b}abcd", 2), "\u{fffd}…");
        assert_eq!(clean_bounded("abcd\u{1b}efgh", 3), "ab…");
        assert_eq!(clean_bounded("abc", 0), "…");
        assert_eq!(clean_bounded("", 0), "");
        assert_eq!(clean_bounded("a", 1), "a");
        assert_eq!(clean_bounded("ab", 1), "…");
    }

    #[test]
    fn parse_snapshot_rejects_empty_instance_and_bounds_last_errors() {
        assert!(
            parse_snapshot(&json!({"instance": "", "workers": []})).is_none(),
            "an empty instance is malformed"
        );
        let long = format!("bad\u{1b}\u{202e}{}", "x".repeat(PEER_ERROR_MAX_CHARS * 2));
        let parsed = parse_snapshot(&json!({
            "instance": "a1",
            "workers": [],
            "history": {"state": "degraded", "lastError": long.clone()},
            "exporter": {"mode": "otlp", "lastError": long},
        }))
        .expect("snapshot parses");
        assert_eq!(parsed.history_state.as_deref(), Some("degraded"));
        let errors = [
            parsed.history_error.as_deref().expect("history last error"),
            parsed
                .exporter
                .as_ref()
                .and_then(|exporter| exporter.last_error.as_deref())
                .expect("exporter last error"),
        ];
        for error in errors {
            assert!(error.ends_with('…'), "{error:?}");
            assert!(error.contains('\u{fffd}'), "{error:?}");
            assert!(!error.chars().any(hostile), "{error:?}");
            assert!(error.chars().count() <= PEER_ERROR_MAX_CHARS, "{error:?}");
        }
    }

    #[test]
    fn parse_peers_handles_optional_invalid_duplicate_refs_and_hostile_text() {
        assert_eq!(parse_peers(&json!({})), None);
        assert_eq!(parse_peers(&json!({ "peers": [] })), Some(vec![]));
        assert_eq!(
            parse_peers(&json!({ "peers": ["bad", {}, { "status": "" }, { "status": 7 }] })),
            None
        );

        let long_title = "x".repeat(PEER_TITLE_MAX_CHARS + 20);
        let long_ref = "p-".to_owned() + &"a".repeat(PEER_REF_MAX_BYTES);
        let parsed = parse_peers(&json!({
            "peers": [
                {
                    "status": "working"
                },
                {
                    "peer": "p-dup",
                    "status": "idle\u{1b}",
                    "workspaceKey": "k1",
                    "workspaceLabel": "ws/\u{202e}one",
                    "title": long_title,
                    "lastActivity": "not-a-number",
                    "subagents": -1
                },
                {
                    "peer": "p-dup",
                    "status": "idle",
                    "title": "dup\u{7}title"
                },
                {
                    "peer": "p-bad\u{1b}ref",
                    "status": "idle",
                    "title": "hostile-ref"
                },
                {
                    "peer": long_ref,
                    "status": "idle",
                    "title": "long-ref"
                },
                {
                    "peer": "p-good",
                    "status": "busy",
                    "workspaceKey": "k2",
                    "workspaceLabel": "own/app",
                    "title": "ok",
                    "lastActivity": 1_760_000_000_000u64,
                    "subagents": 3
                },
                { "broken": true }
            ]
        }))
        .expect("mixed array keeps valid rows");
        assert_eq!(parsed.len(), 6);
        assert_eq!(parsed[0].peer_ref, None);
        assert_eq!(parsed[0].status, "working");
        assert_eq!(parsed[0].workspace_key, None);
        assert_eq!(parsed[0].workspace_label, None);
        assert_eq!(parsed[0].title, None);
        assert_eq!(parsed[0].last_activity_ms, None);
        assert_eq!(parsed[0].subagents, None);

        assert_eq!(parsed[1].peer_ref, None, "duplicate peer ref cleared");
        assert_eq!(parsed[2].peer_ref, None, "duplicate peer ref cleared");
        assert_eq!(parsed[1].status, "idle\u{fffd}");
        assert_eq!(parsed[1].workspace_label.as_deref(), Some("ws/\u{fffd}one"));
        assert_eq!(
            parsed[1].title.as_deref().map(|t| t.chars().count()),
            Some(PEER_TITLE_MAX_CHARS)
        );
        assert!(parsed[1].title.as_deref().unwrap().ends_with('…'));
        assert_eq!(parsed[1].last_activity_ms, None);
        assert_eq!(parsed[1].subagents, None);
        assert_eq!(parsed[2].title.as_deref(), Some("dup\u{fffd}title"));
        assert_eq!(parsed[3].peer_ref, None, "hostile ref rejected");
        assert_eq!(parsed[4].peer_ref, None, "oversized ref rejected");
        assert_eq!(parsed[5].peer_ref.as_deref(), Some("p-good"));
        assert_eq!(parsed[5].last_activity_ms, Some(1_760_000_000_000));
        assert_eq!(parsed[5].subagents, Some(3));
    }

    #[test]
    fn parse_peer_send_outcomes_and_multiline_reply_bounds() {
        let raw_reply = format!(
            "l1\r\nl2\rl3\t\u{1b}\u{202e}{}",
            "é".repeat(PEER_REPLY_MAX_BYTES)
        );
        let replied = parse_peer_send_outcome(&json!({
            "outcome": "replied",
            "reply": raw_reply,
            "truncated": false,
        }))
        .expect("replied parses");
        match replied {
            PeerOutcome::Replied { reply, truncated } => {
                assert!(truncated);
                assert!(reply.len() <= PEER_REPLY_MAX_BYTES);
                assert!(reply.starts_with("l1\nl2\nl3 \u{fffd}\u{fffd}"));
                assert!(!reply.contains('\r'));
                assert!(!reply.contains('\x1b'));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }

        assert_eq!(
            parse_peer_send_outcome(&json!({"outcome": "replied", "reply": 12})),
            None
        );
        assert_eq!(
            parse_peer_send_outcome(&json!({"outcome": "no_reply", "reason": "deadline\u{7}"})),
            Some(PeerOutcome::NoReply {
                reason: "deadline\u{fffd}".to_owned()
            })
        );
        assert_eq!(
            parse_peer_send_outcome(
                &json!({"outcome": "rejected", "reason": "refused", "detail": "budget\u{202e}"})
            ),
            Some(PeerOutcome::Rejected {
                reason: "refused".to_owned(),
                detail: "budget\u{fffd}".to_owned()
            })
        );
        assert_eq!(
            parse_peer_send_outcome(&json!({"outcome": "unconfirmed", "reason": "peer_left"})),
            Some(PeerOutcome::Unconfirmed {
                reason: "peer_left".to_owned(),
                warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
            })
        );
        assert_eq!(
            parse_peer_send_outcome(&json!({"outcome": "unknown_kind"})),
            None
        );
    }
}
