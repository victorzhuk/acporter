use std::collections::BTreeMap;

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

pub(crate) fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if hostile(c) { '\u{FFFD}' } else { c })
        .collect()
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
    let instance = field_str(value, "instance")?;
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
            .map(clean),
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
        last_error: field_str(value, "lastError"),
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
