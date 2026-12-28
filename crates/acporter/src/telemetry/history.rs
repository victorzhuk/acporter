//! Private minute history: append-only JSONL segments with retention,
//! coverage gaps and paged queries.
//!
//! Conversion contract for the collector: a minute record is
//! `Record::Minute { minute, partition, body }` and the body carries its own
//! `source`; histograms persist as [`Hist`] with the fixed [`BOUNDS`], which
//! are the collector's `HISTOGRAM_BOUNDS`, over 16 buckets and 15 bounds.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use session::random_hex;

use super::journal::{safe_agent, safe_controller};
use super::json_de::{self, MapOutcome, Scalar};
use super::{HISTORY_LOST_RULE, LossRange, safe_source};

pub(crate) const RETENTION_DAYS: u64 = 14;
pub(crate) const RETENTION_BYTES: u64 = 64 << 20;
pub(crate) const BOUNDS: [f64; 15] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0,
    60000.0, 300000.0,
];

const WRITER_QUEUE: usize = 256;
const CURSOR_CAP: usize = 256;
const WORKSPACE_CAP: usize = 1024;
const MAX_WORKSPACES_JSON: usize = 1 << 20;
const VERSION: u64 = 1;
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const PRUNE_WATERMARK: u64 = 1 << 20;
const RECENT_FINDING_MINUTES: u64 = 65;
const RECENT_FINDING_CAP: usize = 2048;
const MAX_HISTORY_LINE: usize = 1 << 20;
const REPAIR_RESERVE_BYTES: u64 = 96;
const MAX_IDLE_WAIT: Duration = Duration::from_secs(3600);
const EXPIRY_BACKOFF_WAIT: Duration = Duration::from_secs(1);
const GAP_REASONS: [&str; 4] = ["offline", "storage", "truncated", "uncovered"];
const OUTCOMES: [&str; 8] = [
    "end_turn",
    "cancelled",
    "other",
    "timeout",
    "output_limit",
    "worker_error",
    "protocol",
    "failed",
];
const TOOL_KINDS: [&str; 5] = ["read", "edit", "execute", "other", "unknown"];
const TOOL_STATUSES: [&str; 4] = ["pending", "completed", "failed", "other"];

pub(super) fn safe_detector(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && name.len() <= 32
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

pub(super) fn safe_rule(rule: &str) -> bool {
    let mut chars = rule.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && rule.len() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

pub(super) fn safe_evidence_key(key: &str) -> bool {
    let mut chars = key.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_alphabetic())
        && key.len() <= 32
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub(super) fn safe_outcome(key: &str) -> bool {
    OUTCOMES.contains(&key)
}

pub(super) fn safe_tool(key: &str) -> bool {
    let Some((kind, status)) = key.split_once('.') else {
        return false;
    };
    TOOL_KINDS.contains(&kind) && TOOL_STATUSES.contains(&status)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Partition {
    Daemon,
    Workspace(String),
}

/// The worker a finding cites: the daemon instance and the numeric id of
/// the cited observation. Attribution follows the collector's own facts
/// or the validated observation a detector cited, never detector
/// evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkerRef {
    pub instance: String,
    pub id: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Finding {
    pub detector: String,
    pub rule: String,
    pub severity: &'static str,
    pub source: Option<String>,
    /// Catalog agent of the observation the finding cites; never supplied
    /// by a detector.
    pub agent: Option<String>,
    /// Controller of the cited observation.
    pub controller: Option<String>,
    pub evidence: BTreeMap<String, i64>,
    /// Trusted worker attribution, `None` for legacy and scope-wide
    /// findings.
    pub worker_ref: Option<WorkerRef>,
}

impl Finding {
    fn to_record_json(&self) -> Value {
        let mut object = Map::new();
        object.insert("v".into(), json!(VERSION));
        object.insert("detector".into(), json!(self.detector));
        object.insert("rule".into(), json!(self.rule));
        object.insert("severity".into(), json!(self.severity));
        object.insert("source".into(), json!(self.source));
        object.insert("agent".into(), json!(self.agent));
        object.insert("controller".into(), json!(self.controller));
        object.insert("evidence".into(), json!(self.evidence));
        if let Some(worker_ref) = &self.worker_ref {
            object.insert(
                "workerRef".into(),
                json!({ "instance": worker_ref.instance, "id": worker_ref.id }),
            );
        }
        Value::Object(object)
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<Finding> {
        let object = value.as_object()?;
        if object.get("v").and_then(Value::as_u64) != Some(VERSION) {
            return None;
        }
        let severity = object.get("severity").and_then(Value::as_str)?;
        if !matches!(severity, "info" | "warning" | "critical") {
            return None;
        }
        let mut evidence = BTreeMap::new();
        if let Some(entries) = object.get("evidence").and_then(Value::as_object) {
            for (key, entry) in entries {
                evidence.insert(key.clone(), entry.as_i64()?);
            }
        }
        let worker_ref = match object.get("workerRef") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let inner = value.as_object()?;
                let instance = inner.get("instance").and_then(Value::as_str)?;
                if instance.is_empty() || instance.chars().any(char::is_control) {
                    return None;
                }
                let id = inner.get("id").and_then(Value::as_u64)?;
                if id == 0 {
                    return None;
                }
                Some(WorkerRef {
                    instance: instance.to_owned(),
                    id,
                })
            }
        };
        Some(Finding {
            detector: object.get("detector").and_then(Value::as_str)?.to_owned(),
            rule: object.get("rule").and_then(Value::as_str)?.to_owned(),
            severity: match severity {
                "critical" => "critical",
                "warning" => "warning",
                _ => "info",
            },
            source: object
                .get("source")
                .and_then(Value::as_str)
                .map(str::to_owned),
            agent: object
                .get("agent")
                .and_then(Value::as_str)
                .map(str::to_owned),
            controller: object
                .get("controller")
                .and_then(Value::as_str)
                .map(str::to_owned),
            evidence,
            worker_ref,
        })
    }
}

/// Self-contained persisted histogram: bucket bounds are always [`BOUNDS`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Hist {
    pub buckets: [u64; 16],
    pub count: u64,
    pub sum_ms: f64,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            buckets: [0; 16],
            count: 0,
            sum_ms: 0.0,
        }
    }
}

impl Hist {
    pub fn merge(&mut self, other: &Hist) {
        for (slot, entry) in self.buckets.iter_mut().zip(other.buckets) {
            *slot += entry;
        }
        self.count += other.count;
        self.sum_ms += other.sum_ms;
    }

    pub fn to_value(&self) -> Value {
        json!({
            "bounds": BOUNDS,
            "buckets": self.buckets,
            "count": self.count,
            "sumMs": self.sum_ms,
        })
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<Hist> {
        let object = value.as_object()?;
        let bounds = f64_array(object.get("bounds"), BOUNDS.len())?;
        if bounds != BOUNDS {
            return None;
        }
        let buckets = u64_array(object.get("buckets"), 16)?;
        let mut out = Hist::default();
        for (slot, entry) in out.buckets.iter_mut().zip(buckets) {
            *slot = entry;
        }
        out.count = object.get("count").and_then(Value::as_u64).unwrap_or(0);
        out.sum_ms = object.get("sumMs").and_then(Value::as_f64).unwrap_or(0.0);
        Some(out)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Dir {
    pub bytes: u64,
    pub frames: u64,
}

impl Dir {
    fn to_json(self) -> Value {
        json!({ "bytes": self.bytes, "frames": self.frames })
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<Dir> {
        let object = value.as_object()?;
        Some(Dir {
            bytes: object.get("bytes").and_then(Value::as_u64).unwrap_or(0),
            frames: object.get("frames").and_then(Value::as_u64).unwrap_or(0),
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LinkTraffic {
    /// JSON key `in`.
    pub inbound: Dir,
    /// JSON key `out`.
    pub outbound: Dir,
}

impl LinkTraffic {
    fn to_json(self) -> Value {
        json!({ "in": self.inbound.to_json(), "out": self.outbound.to_json() })
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<LinkTraffic> {
        let object = value.as_object()?;
        Some(LinkTraffic {
            inbound: object.get("in").and_then(Dir::parse).unwrap_or_default(),
            outbound: object.get("out").and_then(Dir::parse).unwrap_or_default(),
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TrafficBody {
    pub ipc: LinkTraffic,
    pub acp: LinkTraffic,
}

impl TrafficBody {
    fn to_json(self) -> Value {
        json!({ "ipc": self.ipc.to_json(), "acp": self.acp.to_json() })
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<TrafficBody> {
        let object = value.as_object()?;
        Some(TrafficBody {
            ipc: object
                .get("ipc")
                .and_then(LinkTraffic::parse)
                .unwrap_or_default(),
            acp: object
                .get("acp")
                .and_then(LinkTraffic::parse)
                .unwrap_or_default(),
        })
    }
}

/// One minute of counters and histograms. The default is all zero.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct MinuteBody {
    pub source: Option<String>,
    /// Catalog agent of the bucket; null for legacy records, the daemon
    /// heartbeat and unattributed traffic.
    pub agent: Option<String>,
    /// Starting controller of the bucket.
    pub controller: Option<String>,
    /// True for the bucket that collects samples past the label-tuple cap.
    pub overflow: bool,
    pub turns: u64,
    pub outcomes: BTreeMap<String, u64>,
    pub traffic: TrafficBody,
    pub cold: Hist,
    pub first_answer: Hist,
    pub turn: Hist,
    pub permission: Hist,
    /// capacity, busy, connections, in_flight.
    pub rejections: [u64; 4],
    /// ipc, acp.
    pub backpressure: [u64; 2],
    /// `<kind>.<status>` counts of distinct terminal tool keys.
    pub tools: BTreeMap<String, u64>,
    /// allow, reject, expiry, cancel, other.
    pub decisions: [u64; 5],
    pub prompt_bytes: u64,
    pub answer_bytes: u64,
    pub workers_started: u64,
    pub workers_closed: u64,
    /// Samples redirected to the overflow bucket.
    pub coverage_labels: u64,
    /// Tool keys skipped as unattributable.
    pub coverage_tools: u64,
}

impl MinuteBody {
    pub fn merge(&mut self, other: &MinuteBody) {
        self.turns += other.turns;
        for (key, entry) in &other.outcomes {
            *self.outcomes.entry(key.clone()).or_default() += entry;
        }
        self.traffic.ipc.inbound.bytes += other.traffic.ipc.inbound.bytes;
        self.traffic.ipc.inbound.frames += other.traffic.ipc.inbound.frames;
        self.traffic.ipc.outbound.bytes += other.traffic.ipc.outbound.bytes;
        self.traffic.ipc.outbound.frames += other.traffic.ipc.outbound.frames;
        self.traffic.acp.inbound.bytes += other.traffic.acp.inbound.bytes;
        self.traffic.acp.inbound.frames += other.traffic.acp.inbound.frames;
        self.traffic.acp.outbound.bytes += other.traffic.acp.outbound.bytes;
        self.traffic.acp.outbound.frames += other.traffic.acp.outbound.frames;
        self.cold.merge(&other.cold);
        self.first_answer.merge(&other.first_answer);
        self.turn.merge(&other.turn);
        self.permission.merge(&other.permission);
        for (slot, entry) in self.rejections.iter_mut().zip(other.rejections) {
            *slot += entry;
        }
        for (slot, entry) in self.backpressure.iter_mut().zip(other.backpressure) {
            *slot += entry;
        }
        for (key, entry) in &other.tools {
            *self.tools.entry(key.clone()).or_default() += entry;
        }
        for (slot, entry) in self.decisions.iter_mut().zip(other.decisions) {
            *slot += entry;
        }
        self.prompt_bytes += other.prompt_bytes;
        self.answer_bytes += other.answer_bytes;
        self.workers_started += other.workers_started;
        self.workers_closed += other.workers_closed;
        self.coverage_labels += other.coverage_labels;
        self.coverage_tools += other.coverage_tools;
    }

    /// Compact version 1 line body: always emits `v` and `overflow`, omits
    /// null labels, zero counters/arrays/maps/traffic directions, and empty
    /// histograms while keeping `bounds`/`buckets` on populated histograms.
    pub fn to_record_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("v".into(), Value::from(VERSION));
        if let Some(source) = &self.source {
            out.insert("source".into(), json!(source));
        }
        if let Some(agent) = &self.agent {
            out.insert("agent".into(), json!(agent));
        }
        if let Some(controller) = &self.controller {
            out.insert("controller".into(), json!(controller));
        }
        out.insert("overflow".into(), Value::from(self.overflow));
        if self.turns > 0 {
            out.insert("turns".into(), Value::from(self.turns));
        }
        if !self.outcomes.is_empty() {
            out.insert("outcomes".into(), json!(self.outcomes));
        }
        if let Some(traffic) = compact_traffic(&self.traffic) {
            out.insert("traffic".into(), traffic);
        }
        if self.cold.count > 0 {
            out.insert("cold".into(), self.cold.to_value());
        }
        if self.first_answer.count > 0 {
            out.insert("firstAnswer".into(), self.first_answer.to_value());
        }
        if self.turn.count > 0 {
            out.insert("turn".into(), self.turn.to_value());
        }
        if self.permission.count > 0 {
            out.insert("permission".into(), self.permission.to_value());
        }
        if let Some(rejections) = compact_named_counts(
            &["capacity", "busy", "connections", "inFlight"],
            &self.rejections,
        ) {
            out.insert("rejections".into(), rejections);
        }
        if let Some(backpressure) = compact_named_counts(&["ipc", "acp"], &self.backpressure) {
            out.insert("backpressure".into(), backpressure);
        }
        if !self.tools.is_empty() {
            out.insert("tools".into(), json!(self.tools));
        }
        if let Some(decisions) = compact_named_counts(
            &["allow", "reject", "expiry", "cancel", "other"],
            &self.decisions,
        ) {
            out.insert("decisions".into(), decisions);
        }
        if self.prompt_bytes > 0 {
            out.insert("promptBytes".into(), Value::from(self.prompt_bytes));
        }
        if self.answer_bytes > 0 {
            out.insert("answerBytes".into(), Value::from(self.answer_bytes));
        }
        if self.workers_started > 0 {
            out.insert("workersStarted".into(), Value::from(self.workers_started));
        }
        if self.workers_closed > 0 {
            out.insert("workersClosed".into(), Value::from(self.workers_closed));
        }
        if let Some(coverage) = compact_named_counts(
            &["labels", "tools"],
            &[self.coverage_labels, self.coverage_tools],
        ) {
            out.insert("coverage".into(), coverage);
        }
        Value::Object(out)
    }

    /// The row payload of a history reply: the minute body without `v` and
    /// the label identity.
    pub fn to_wire(&self) -> Value {
        json!({
            "turns": self.turns,
            "outcomes": self.outcomes,
            "traffic": self.traffic.to_json(),
            "cold": self.cold.to_value(),
            "firstAnswer": self.first_answer.to_value(),
            "turn": self.turn.to_value(),
            "permission": self.permission.to_value(),
            "rejections": {
                "capacity": self.rejections[0],
                "busy": self.rejections[1],
                "connections": self.rejections[2],
                "inFlight": self.rejections[3],
            },
            "backpressure": {
                "ipc": self.backpressure[0],
                "acp": self.backpressure[1],
            },
            "tools": self.tools,
            "decisions": {
                "allow": self.decisions[0],
                "reject": self.decisions[1],
                "expiry": self.decisions[2],
                "cancel": self.decisions[3],
                "other": self.decisions[4],
            },
            "promptBytes": self.prompt_bytes,
            "answerBytes": self.answer_bytes,
            "workersStarted": self.workers_started,
            "workersClosed": self.workers_closed,
            "coverage": {
                "labels": self.coverage_labels,
                "tools": self.coverage_tools,
            },
        })
    }

    #[cfg(test)]
    fn parse(value: &Value) -> Option<MinuteBody> {
        let object = value.as_object()?;
        if object.get("v").and_then(Value::as_u64) != Some(VERSION) {
            return None;
        }
        let label = |key: &str| object.get(key).and_then(Value::as_str).map(str::to_owned);
        let mut body = MinuteBody {
            source: label("source"),
            agent: label("agent"),
            controller: label("controller"),
            overflow: object
                .get("overflow")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            turns: object.get("turns").and_then(Value::as_u64).unwrap_or(0),
            cold: object.get("cold").and_then(Hist::parse).unwrap_or_default(),
            first_answer: object
                .get("firstAnswer")
                .and_then(Hist::parse)
                .unwrap_or_default(),
            turn: object.get("turn").and_then(Hist::parse).unwrap_or_default(),
            permission: object
                .get("permission")
                .and_then(Hist::parse)
                .unwrap_or_default(),
            ..Default::default()
        };
        if let Some(outcomes) = object.get("outcomes").and_then(Value::as_object) {
            for (key, entry) in outcomes {
                body.outcomes.insert(key.clone(), entry.as_u64()?);
            }
        }
        if let Some(traffic) = object.get("traffic") {
            body.traffic = TrafficBody::parse(traffic)?;
        }
        if let Some(rejections) = object.get("rejections").and_then(Value::as_object) {
            for (slot, key) in
                body.rejections
                    .iter_mut()
                    .zip(["capacity", "busy", "connections", "inFlight"])
            {
                *slot = rejections.get(key).and_then(Value::as_u64).unwrap_or(0);
            }
        }
        if let Some(backpressure) = object.get("backpressure").and_then(Value::as_object) {
            for (slot, key) in body.backpressure.iter_mut().zip(["ipc", "acp"]) {
                *slot = backpressure.get(key).and_then(Value::as_u64).unwrap_or(0);
            }
        }
        if let Some(tools) = object.get("tools").and_then(Value::as_object) {
            for (key, entry) in tools {
                body.tools.insert(key.clone(), entry.as_u64()?);
            }
        }
        if let Some(decisions) = object.get("decisions").and_then(Value::as_object) {
            for (slot, key) in body
                .decisions
                .iter_mut()
                .zip(["allow", "reject", "expiry", "cancel", "other"])
            {
                *slot = decisions.get(key).and_then(Value::as_u64).unwrap_or(0);
            }
        }
        body.prompt_bytes = object
            .get("promptBytes")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        body.answer_bytes = object
            .get("answerBytes")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        body.workers_started = object
            .get("workersStarted")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        body.workers_closed = object
            .get("workersClosed")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let coverage = object.get("coverage").and_then(Value::as_object);
        body.coverage_labels = coverage
            .and_then(|entry| entry.get("labels"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        body.coverage_tools = coverage
            .and_then(|entry| entry.get("tools"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        Some(body)
    }
}

pub(crate) enum Record {
    Start {
        at: SystemTime,
    },
    Minute {
        minute: u64,
        partition: Partition,
        body: Box<MinuteBody>,
    },
    Finding {
        at: SystemTime,
        partition: Partition,
        finding: Finding,
    },
    Gap {
        from: u64,
        to: u64,
        partition: Partition,
        reason: &'static str,
    },
}

pub(crate) enum Query {
    First {
        partition: Partition,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        from: Option<u64>,
        to: Option<u64>,
        limit: Option<u64>,
    },
    Next {
        cursor: String,
        cwd_key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryError {
    ForeignCursor,
    ExpiredCursor,
    Unavailable,
}

/// A finding of a page with its record timestamp and owning workspace key.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PageFinding {
    pub finding: Finding,
    /// Unix seconds.
    pub at: u64,
    pub workspace: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Page {
    pub key: Option<String>,
    pub label: Option<String>,
    pub from: u64,
    pub to: u64,
    pub rows: Vec<Row>,
    pub findings: Vec<PageFinding>,
    pub encoded_rows: Vec<String>,
    pub encoded_findings: Vec<String>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Row {
    Data {
        minute: u64,
        /// Echoed from the query filters, null without one.
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        /// True when every merged record carried the analyst counters.
        counters: bool,
        body: Box<MinuteBody>,
    },
    Zero {
        minute: u64,
    },
    Gap {
        minute: u64,
        reason: &'static str,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Health {
    /// `ok`, `degraded` or `unavailable`.
    pub state: &'static str,
    pub retained_bytes: u64,
    pub last_error: Option<String>,
}

enum Command {
    Submit(Record),
    Loss(LossRange),
    #[allow(dead_code)]
    Prune,
    Register {
        key: String,
        path: PathBuf,
        label: String,
    },
    Query {
        query: Query,
        reply: SyncSender<Result<Page, HistoryError>>,
    },
}

pub(crate) struct History {
    commands: SyncSender<Command>,
    available: Arc<AtomicBool>,
    health: Arc<Mutex<Health>>,
    workspaces: Arc<Mutex<BTreeMap<String, (PathBuf, String)>>>,
    cursors: Arc<Mutex<Cursors>>,
    /// The per-run daemon instance id, shared with the collector snapshot.
    instance: String,
}

impl History {
    pub(crate) fn spawn(dir: Option<PathBuf>, uid: u32) -> Arc<History> {
        let (commands, incoming) = sync_channel(WRITER_QUEUE);
        let available = Arc::new(AtomicBool::new(dir.is_some()));
        let health = Arc::new(Mutex::new(Health {
            state: "ok",
            retained_bytes: 0,
            last_error: None,
        }));
        let workspaces = Arc::new(Mutex::new(BTreeMap::new()));
        let instance =
            random_hex(16).unwrap_or_else(|| format!("{:032x}", unix_seconds(SystemTime::now())));
        let cursors = Arc::new(Mutex::new(Cursors::new(instance.clone())));
        let writer = Writer {
            root: dir,
            uid,
            unavailable: false,
            available: Arc::clone(&available),
            health: Arc::clone(&health),
            workspaces: Arc::clone(&workspaces),
            lost: Vec::new(),
            finding_rev: 0,
            cursors: Arc::clone(&cursors),
            latest_start_minute: None,
            gaps: Vec::new(),
            recent_findings: Vec::new(),
            recent_findings_count: 0,
            cache_complete_from: None,
            last_wall_minute: None,
            retained_bytes: 0,
            written_since_prune: 0,
            last_pruned_hour: None,
            oldest_retained_hour: None,
            expiry_backoff: false,
            #[cfg(test)]
            prune_sweeps: 0,
        };
        let mut writer = writer;
        writer.recover();
        let _ = thread::Builder::new()
            .name("telemetry-history".into())
            .spawn(move || {
                writer.serve(incoming);
            });
        Arc::new(History {
            commands,
            available,
            health,
            workspaces,
            cursors,
            instance,
        })
    }

    /// False when the history is unavailable or the writer queue is full.
    pub(crate) fn submit(&self, record: Record) -> bool {
        self.send(Command::Submit(record))
    }

    /// Queues a whole collector loss report without blocking. A refused
    /// report returns to the collector with its original ownership.
    pub(super) fn submit_loss(&self, mut loss: LossRange) -> Result<(), LossRange> {
        if !self.available.load(Ordering::Relaxed) {
            return Err(loss);
        }
        let previous = loss.reported_at;
        if loss.reported_at.is_none() {
            loss.reported_at = Some(SystemTime::now());
        }
        match self.commands.try_send(Command::Loss(loss)) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(command)) | Err(TrySendError::Disconnected(command)) => {
                let Command::Loss(mut loss) = command else {
                    unreachable!("a loss command is sent");
                };
                loss.reported_at = previous;
                Err(loss)
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn prune(&self) {
        let _ = self.send(Command::Prune);
    }

    pub(crate) fn register(&self, key: &str, path: &Path, label: &str) {
        if !self.available.load(Ordering::Relaxed) {
            return;
        }
        let queued = self
            .commands
            .try_send(Command::Register {
                key: key.to_owned(),
                path: path.to_owned(),
                label: label.to_owned(),
            })
            .is_ok();
        if queued {
            return;
        }
        let mut health = self.health.lock().expect("history health");
        if health.state != "unavailable" {
            health.state = "degraded";
            health.last_error = Some("history workspace registration was not queued".to_owned());
        }
    }

    pub(crate) fn query(&self, query: Query) -> Result<Page, HistoryError> {
        let deadline = Instant::now() + QUERY_TIMEOUT;
        if !self.available.load(Ordering::Relaxed) {
            return Err(HistoryError::Unavailable);
        }
        let (reply, receive) = sync_channel(1);
        let mut command = Some(Command::Query { query, reply });
        loop {
            match self
                .commands
                .try_send(command.take().expect("a pending query command"))
            {
                Ok(()) => break,
                Err(TrySendError::Full(pending)) => {
                    command = Some(pending);
                    if Instant::now() >= deadline {
                        return Err(HistoryError::Unavailable);
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(TrySendError::Disconnected(_)) => return Err(HistoryError::Unavailable),
            }
        }
        match receive.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(result) => result,
            Err(_) => Err(HistoryError::Unavailable),
        }
    }

    /// A coherent snapshot of the health state.
    pub(crate) fn health(&self) -> Health {
        self.health.lock().expect("history health").clone()
    }

    pub(crate) fn workspaces(&self) -> Arc<Mutex<BTreeMap<String, (PathBuf, String)>>> {
        Arc::clone(&self.workspaces)
    }

    pub(crate) fn cursors(&self) -> Arc<Mutex<Cursors>> {
        Arc::clone(&self.cursors)
    }

    /// The per-run daemon instance id; also the prefix of every cursor token.
    pub(crate) fn instance(&self) -> &str {
        &self.instance
    }

    fn send(&self, command: Command) -> bool {
        if !self.available.load(Ordering::Relaxed) {
            return false;
        }
        self.commands.try_send(command).is_ok()
    }
}

struct Writer {
    root: Option<PathBuf>,
    uid: u32,
    unavailable: bool,
    available: Arc<AtomicBool>,
    health: Arc<Mutex<Health>>,
    workspaces: Arc<Mutex<BTreeMap<String, (PathBuf, String)>>>,
    lost: Vec<LossRange>,
    /// The revision of the last written finding: wall-clock milliseconds
    /// pushed past the previous value, so revisions never repeat or go
    /// backwards within a run even when the clock rolls back.
    finding_rev: u64,
    cursors: Arc<Mutex<Cursors>>,
    latest_start_minute: Option<u64>,
    gaps: Vec<(Partition, u64, u64, &'static str)>,
    recent_findings: Vec<(Partition, Vec<FindingEntry>)>,
    recent_findings_count: usize,
    /// Whole-minute inclusive lower bound where `recent_findings` holds
    /// every persisted finding across all partitions; `None` forces disk scan.
    cache_complete_from: Option<u64>,
    last_wall_minute: Option<u64>,
    retained_bytes: u64,
    written_since_prune: u64,
    last_pruned_hour: Option<u64>,
    oldest_retained_hour: Option<u64>,
    expiry_backoff: bool,
    #[cfg(test)]
    prune_sweeps: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    History,
    Events,
}

/// The newest row of an event page; the next page continues strictly below it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EventPosition {
    pub at_ms: u64,
    pub instance: String,
    /// The row sequence; a gap envelope can carry none.
    pub seq: Option<u64>,
    /// The private tie-break inside a physical tie on the public key: the
    /// segment id and line byte offset of the row. Never serialized to a
    /// client.
    pub segment_ms: u64,
    pub offset: u64,
}

impl EventPosition {
    /// The replay-order key of the position.
    pub(crate) fn key(&self) -> (u64, &str, Option<u64>, u64, u64) {
        (
            self.at_ms,
            &self.instance,
            self.seq,
            self.segment_ms,
            self.offset,
        )
    }
}

/// Continuation state of a history chain, kept apart from the event
/// position so each operation extends its own paging independently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HistoryPosition {
    /// The next minute to emit, walking down.
    pub minute: u64,
    /// Findings of `minute` already emitted in a dense split.
    pub skip: u64,
    /// Findings written after the first query carry a write revision
    /// above this and stay invisible to the chain.
    pub boundary_rev: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub operation: Operation,
    pub key: Option<String>,
    pub source: Option<String>,
    pub agent: Option<String>,
    pub controller: Option<String>,
    pub instance: Option<String>,
    pub worker: Option<u64>,
    pub kind: Option<String>,
    pub from: u64,
    pub to: u64,
    /// The frozen `(segment, bytes)` committed prefix of an events chain;
    /// history chains carry none.
    pub prefix: (u64, u64),
    pub floor: u64,
    pub limit: u64,
    pub position: Option<EventPosition>,
    pub history: Option<HistoryPosition>,
}

/// The fields a continuation request must repeat to reuse a token.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Binding<'a> {
    pub operation: Operation,
    pub key: Option<&'a str>,
    pub source: Option<&'a str>,
    pub agent: Option<&'a str>,
    pub controller: Option<&'a str>,
    pub instance: Option<&'a str>,
    pub worker: Option<u64>,
    pub kind: Option<&'a str>,
}

/// The continuation tokens of one daemon run, oldest evicted first.
pub(crate) struct Cursors {
    instance: String,
    order: VecDeque<String>,
    table: HashMap<String, Cursor>,
}

impl Cursors {
    pub(crate) fn new(instance: String) -> Cursors {
        Cursors {
            instance,
            order: VecDeque::new(),
            table: HashMap::new(),
        }
    }

    /// The per-run instance id that prefixes every token.
    pub(crate) fn instance(&self) -> &str {
        &self.instance
    }

    /// Stores one continuation and returns its token. A failure to gather
    /// entropy yields no token, so the page ends without a cursor.
    pub(crate) fn insert(&mut self, cursor: Cursor) -> Option<String> {
        self.store(random_hex(16), cursor)
    }

    /// Builds the token from `suffix` and stores the continuation; a
    /// missing suffix means entropy failed and leaves the table untouched.
    fn store(&mut self, suffix: Option<String>, cursor: Cursor) -> Option<String> {
        let suffix = suffix?;
        let token = format!("{}-{suffix}", self.instance);
        while self.order.len() >= CURSOR_CAP {
            if let Some(oldest) = self.order.pop_front() {
                self.table.remove(&oldest);
            }
        }
        self.order.push_back(token.clone());
        self.table.insert(token.clone(), cursor);
        Some(token)
    }

    /// Consumes the token when its instance, operation and filters match the
    /// request. A token for another instance or binding survives the attempt.
    pub(crate) fn take(
        &mut self,
        token: &str,
        binding: &Binding<'_>,
    ) -> Result<Cursor, HistoryError> {
        match token.split_once('-') {
            Some((prefix, suffix)) if prefix == self.instance && !suffix.is_empty() => {}
            _ => return Err(HistoryError::ForeignCursor),
        }
        let Some(cursor) = self.table.get(token) else {
            return Err(HistoryError::ExpiredCursor);
        };
        let binds = cursor.operation == binding.operation
            && cursor.key.as_deref() == binding.key
            && cursor.source.as_deref() == binding.source
            && cursor.agent.as_deref() == binding.agent
            && cursor.controller.as_deref() == binding.controller
            && cursor.instance.as_deref() == binding.instance
            && cursor.worker == binding.worker
            && cursor.kind.as_deref() == binding.kind;
        if !binds {
            return Err(HistoryError::ForeignCursor);
        }
        let cursor = self.table.remove(token).expect("the cursor was found");
        self.order.retain(|existing| existing != token);
        Ok(cursor)
    }
}

/// One stored finding with its write revision; version 1 records
/// written before revisions existed predate the field.
#[derive(Debug, Clone, PartialEq)]
struct FindingEntry {
    at: u64,
    finding: Finding,
    rev: Option<u64>,
}

/// The label identity of one stored minute record: source, agent,
/// controller and whether it collects overflow samples.
type MinuteBucket = (Option<String>, Option<String>, Option<String>, bool);

/// One loaded minute record and whether it carried the analyst counters;
/// records without the `overflow` key predate them.
#[derive(Debug, Default)]
struct MinuteEntry {
    body: MinuteBody,
    counters: bool,
}

#[derive(Debug, Default)]
struct PartitionData {
    minutes: BTreeMap<u64, BTreeMap<MinuteBucket, MinuteEntry>>,
    gaps: Vec<(u64, u64, &'static str)>,
    starts: BTreeSet<u64>,
    heartbeats: BTreeSet<u64>,
    findings: Vec<FindingEntry>,
}

impl Writer {
    fn oldest_expires_at(&self) -> Option<u64> {
        self.oldest_retained_hour.map(|hour| {
            hour.saturating_add(1)
                .saturating_mul(3600)
                .saturating_add(RETENTION_DAYS * 86400)
        })
    }

    fn next_expiry_wait(&self) -> Duration {
        let Some(expires_at) = self.oldest_expires_at() else {
            return MAX_IDLE_WAIT;
        };
        let now = now_unix_secs();
        if expires_at <= now {
            return if self.expiry_backoff {
                EXPIRY_BACKOFF_WAIT
            } else {
                Duration::from_millis(1)
            };
        }
        Duration::from_secs((expires_at - now).min(MAX_IDLE_WAIT.as_secs()))
    }

    fn serve(mut self, incoming: Receiver<Command>) {
        loop {
            let timeout = self.next_expiry_wait();
            match incoming.recv_timeout(timeout) {
                Ok(Command::Submit(record)) => self.write_record(record),
                Ok(Command::Loss(loss)) => {
                    self.note_loss_range(loss);
                    self.flush_lost();
                }
                Ok(Command::Prune) => self.prune_with_reserve(0),
                Ok(Command::Register { key, path, label }) => self.register(key, path, label),
                Ok(Command::Query { query, reply }) => {
                    let result = self.run_query(query);
                    let _ = reply.send(result);
                }
                Err(RecvTimeoutError::Timeout) => {
                    self.prune_with_reserve(0);
                    self.flush_lost();
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    fn clear_cache(&mut self) {
        self.recent_findings.clear();
        self.recent_findings_count = 0;
        self.cache_complete_from = None;
    }

    fn check_wall_clock(&mut self, now_min: u64) {
        if self.last_wall_minute.is_some_and(|prev| now_min < prev) {
            self.clear_cache();
        }
        self.last_wall_minute = Some(now_min);
    }

    fn recover(&mut self) {
        let Some(root) = self.root.clone() else {
            self.mark_unavailable("history storage is disabled");
            return;
        };
        if let Err(error) = ensure_private_dir(&root, self.uid) {
            self.mark_unavailable(&error.to_string());
            return;
        }
        self.expiry_backoff = false;
        self.load_workspaces(&root);
        self.gaps.clear();
        self.latest_start_minute = None;
        self.clear_cache();
        let now = now_minute();
        self.last_wall_minute = Some(now);
        let cache_floor = now.saturating_sub(RECENT_FINDING_MINUTES);
        let mut truncations: Vec<(Partition, u64, u64)> = Vec::new();
        let mut daemon_latest = None;
        let mut cache_ok = true;
        for partition in list_partitions(&root) {
            let dir = root.join(partition_name(&partition));
            if !partition_accepted(&dir, self.uid) {
                continue;
            }
            for segment in accepted_segments(&dir, self.uid) {
                self.retained_bytes = self.retained_bytes.saturating_add(segment.len);
                self.oldest_retained_hour = Some(
                    self.oldest_retained_hour
                        .map_or(segment.hour, |seen| seen.min(segment.hour)),
                );
            }
            let (latest, max_rev, ok) = scan_partition(
                &root,
                &partition,
                self.uid,
                cache_floor,
                Some(&mut truncations),
                &mut self.latest_start_minute,
                &mut self.gaps,
                &mut self.recent_findings,
                &mut self.recent_findings_count,
            );
            cache_ok &= ok;
            if partition == Partition::Daemon {
                daemon_latest = latest;
            }
            self.finding_rev = self.finding_rev.max(max_rev);
        }
        if cache_ok {
            self.cache_complete_from = Some(cache_floor);
            self.trim_recent_findings(now);
        } else {
            self.clear_cache();
        }
        for (partition, from, to) in coalesce(truncations) {
            self.write_record(Record::Gap {
                from,
                to,
                partition,
                reason: "truncated",
            });
        }
        if let Some(latest) = daemon_latest {
            let floor = now.saturating_sub(RETENTION_DAYS.saturating_mul(24 * 60));
            let from = latest.saturating_add(1).max(floor);
            if from < now {
                self.write_record(Record::Gap {
                    from,
                    to: now,
                    partition: Partition::Daemon,
                    reason: "offline",
                });
            }
        }
        self.prune_with_reserve(0);
        self.write_record(Record::Start {
            at: SystemTime::now(),
        });
    }

    fn rebuild_metadata(&mut self) {
        let Some(root) = self.root.clone() else {
            return;
        };
        if check_private_root(&root, self.uid).is_err() {
            return;
        }
        self.gaps.clear();
        self.latest_start_minute = None;
        self.clear_cache();
        let now = now_minute();
        let cache_floor = now.saturating_sub(RECENT_FINDING_MINUTES);
        let mut cache_ok = true;
        for partition in list_partitions(&root) {
            if !partition_accepted(&root.join(partition_name(&partition)), self.uid) {
                continue;
            }
            let (_, max_rev, ok) = scan_partition(
                &root,
                &partition,
                self.uid,
                cache_floor,
                None,
                &mut self.latest_start_minute,
                &mut self.gaps,
                &mut self.recent_findings,
                &mut self.recent_findings_count,
            );
            cache_ok &= ok;
            self.finding_rev = self.finding_rev.max(max_rev);
        }
        if cache_ok {
            self.cache_complete_from = Some(cache_floor);
            self.trim_recent_findings(now);
        } else {
            self.clear_cache();
        }
    }

    fn record_finding_cached(&mut self, partition: &Partition, entry: FindingEntry, now_min: u64) {
        self.check_wall_clock(now_min);
        let Some(floor) = self.cache_complete_from else {
            return;
        };
        if entry.at / 60 < floor {
            return;
        }
        insert_finding_by_hour(
            findings_slot_mut(&mut self.recent_findings, partition),
            entry,
        );
        self.recent_findings_count += 1;
        self.trim_recent_findings(now_min);
    }

    fn trim_recent_findings(&mut self, now_min: u64) {
        let cutoff = now_min.saturating_sub(RECENT_FINDING_MINUTES);
        while let Some(floor) = self.cache_complete_from {
            if floor >= cutoff {
                break;
            }
            self.evict_through_minute(floor);
            self.cache_complete_from = Some(floor.saturating_add(1));
        }
        while self.recent_findings_count > RECENT_FINDING_CAP {
            let Some(min_minute) = self
                .recent_findings
                .iter()
                .filter_map(|(_, entries)| entries.iter().map(|entry| entry.at / 60).min())
                .min()
            else {
                self.recent_findings_count = 0;
                break;
            };
            self.evict_through_minute(min_minute);
            let next_floor = min_minute.saturating_add(1);
            self.cache_complete_from = Some(
                self.cache_complete_from
                    .map_or(next_floor, |floor| floor.max(next_floor)),
            );
        }
    }

    fn evict_through_minute(&mut self, max_minute: u64) {
        let mut removed = 0usize;
        self.recent_findings.retain_mut(|(_, entries)| {
            let before = entries.len();
            entries.retain(|entry| entry.at / 60 > max_minute);
            removed += before - entries.len();
            !entries.is_empty()
        });
        self.recent_findings_count = self.recent_findings_count.saturating_sub(removed);
    }

    fn mark_unavailable(&mut self, message: &str) {
        self.unavailable = true;
        self.available.store(false, Ordering::Relaxed);
        let mut health = self.health.lock().expect("history health");
        health.state = "unavailable";
        health.retained_bytes = 0;
        health.last_error = Some(truncate_text(message, 200));
    }

    fn degrade(&mut self, message: &str) {
        let mut health = self.health.lock().expect("history health");
        health.state = "degraded";
        health.last_error = Some(truncate_text(message, 200));
    }

    fn next_finding_revision(&mut self) -> u64 {
        let now = u64::try_from(super::system_time_millis(SystemTime::now())).unwrap_or(u64::MAX);
        self.finding_rev = self.finding_rev.saturating_add(1).max(now);
        self.finding_rev
    }

    fn maybe_prune_after_write(&mut self, now_hour: u64) {
        if self.last_pruned_hour != Some(now_hour) || self.written_since_prune >= PRUNE_WATERMARK {
            self.prune_with_reserve(0);
        }
    }

    fn write_record(&mut self, record: Record) {
        if self.unavailable {
            return;
        }
        let now_secs = now_unix_secs();
        let now_hour = now_secs / 3600;
        let now_min = now_secs / 60;
        self.check_wall_clock(now_min);
        let rev = match record {
            Record::Finding { .. } => self.next_finding_revision(),
            _ => 0,
        };
        let (partition, hour, line) = record_wire(&record, rev);
        match self.append(&partition, hour, &line) {
            Ok(_written) => {
                match record {
                    Record::Start { at } => {
                        let start_min = unix_minute(at);
                        self.latest_start_minute = Some(
                            self.latest_start_minute
                                .map_or(start_min, |seen| seen.max(start_min)),
                        );
                    }
                    Record::Gap {
                        from,
                        to,
                        partition,
                        reason,
                    } => {
                        self.gaps.push((partition, from, to, reason));
                    }
                    Record::Finding {
                        at,
                        partition,
                        finding,
                    } => {
                        self.record_finding_cached(
                            &partition,
                            FindingEntry {
                                at: unix_seconds(at),
                                finding,
                                rev: Some(rev),
                            },
                            now_min,
                        );
                    }
                    Record::Minute { .. } => {}
                }
                self.oldest_retained_hour = Some(
                    self.oldest_retained_hour
                        .map_or(hour, |seen| seen.min(hour)),
                );
                self.maybe_prune_after_write(now_hour);
            }
            Err(error) => {
                self.degrade(&format!("writing a history record failed: {error}"));
                match record {
                    Record::Minute {
                        minute, partition, ..
                    } => self.note_loss(partition, minute),
                    Record::Finding { at, partition, .. } => {
                        self.note_loss(partition, unix_minute(at))
                    }
                    Record::Start { .. } | Record::Gap { .. } => {}
                }
                return;
            }
        }
        self.flush_lost();
        if self.lost.is_empty() {
            self.health.lock().expect("history health").state = "ok";
        }
    }

    fn note_loss(&mut self, partition: Partition, minute: u64) {
        self.note_loss_range(LossRange {
            partition,
            from: minute,
            to: minute + 1,
            records: 1,
            gap_written: false,
            reported_at: None,
        });
    }

    fn note_loss_range(&mut self, loss: LossRange) {
        if self.unavailable {
            return;
        }
        let partition = loss.partition.clone();
        LossRange::merge(&mut self.lost, loss);
        LossRange::bound(&mut self.lost, &partition);
    }

    fn flush_lost(&mut self) {
        if self.lost.is_empty() {
            return;
        }
        let now_min = now_minute();
        let pending = std::mem::take(&mut self.lost);
        let mut remaining = Vec::new();
        for mut range in pending {
            if !range.gap_written {
                let line = format!(
                    "g {} {} {{\"v\":{VERSION},\"reason\":\"storage\"}}",
                    range.from, range.to
                );
                match self.append(&range.partition, range.from / 60, &line) {
                    Ok(_) => {
                        self.gaps
                            .push((range.partition.clone(), range.from, range.to, "storage"));
                        range.gap_written = true;
                    }
                    Err(error) => {
                        self.degrade(&format!("writing a history coverage gap failed: {error}"));
                        remaining.push(range);
                        continue;
                    }
                }
            }
            let finding = Finding {
                detector: "collector".into(),
                rule: HISTORY_LOST_RULE.into(),
                severity: "warning",
                source: None,
                agent: None,
                controller: None,
                evidence: BTreeMap::from([
                    ("records".into(), range.records as i64),
                    ("minutes".into(), range.to.saturating_sub(range.from) as i64),
                ]),
                worker_ref: None,
            };
            let at = range
                .reported_at
                .unwrap_or_else(|| UNIX_EPOCH + Duration::from_secs(range.from.saturating_mul(60)));
            let rev = self.next_finding_revision();
            let record = Record::Finding {
                at,
                partition: range.partition.clone(),
                finding: finding.clone(),
            };
            let (partition, hour, line) = record_wire(&record, rev);
            match self.append(&partition, hour, &line) {
                Ok(_) => {
                    self.record_finding_cached(
                        &partition,
                        FindingEntry {
                            at: unix_seconds(at),
                            finding,
                            rev: Some(rev),
                        },
                        now_min,
                    );
                }
                Err(error) => {
                    self.degrade(&format!("writing a history loss finding failed: {error}"));
                    remaining.push(range);
                }
            }
        }
        if remaining.is_empty() {
            self.health.lock().expect("history health").state = "ok";
        }
        self.lost = remaining;
    }

    fn append(&mut self, partition: &Partition, hour: u64, line: &str) -> io::Result<u64> {
        let Some(root) = self.root.clone() else {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "history storage is disabled",
            ));
        };
        check_private_root(&root, self.uid)?;
        let projected = (line.len() as u64)
            .saturating_add(1)
            .saturating_add(REPAIR_RESERVE_BYTES);
        if self.retained_bytes.saturating_add(projected) > RETENTION_BYTES {
            self.prune_with_reserve(projected);
            if self.retained_bytes.saturating_add(projected) > RETENTION_BYTES {
                return Err(io::Error::new(
                    ErrorKind::StorageFull,
                    "history retention cap reached",
                ));
            }
        }
        let dir = root.join(partition_name(partition));
        for attempt in 0..2 {
            match fs::symlink_metadata(&dir) {
                Ok(metadata) => check_private_dir(&metadata, self.uid)?,
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    match DirBuilder::new().mode(0o700).create(&dir) {
                        Ok(()) => {}
                        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                        Err(error) => return Err(error),
                    }
                    let metadata = fs::symlink_metadata(&dir)?;
                    check_private_dir(&metadata, self.uid)?;
                }
                Err(error) => return Err(error),
            }
            let (mut file, metadata) =
                open_append_segment(&dir.join(segment_name(hour)), self.uid)?;
            let before_len = metadata.len();
            let over_cap = before_len > self.retained_bytes
                || before_len.saturating_add(projected) > RETENTION_BYTES;
            if over_cap {
                drop(file);
                if attempt == 0 {
                    self.prune_with_reserve(projected);
                    if self.retained_bytes.saturating_add(projected) <= RETENTION_BYTES {
                        continue;
                    }
                }
                return Err(io::Error::new(
                    ErrorKind::StorageFull,
                    "history retention cap reached",
                ));
            }
            let repaired_gap = repair_tail_before_append(&mut file, before_len, hour)?;
            if let Some((from, to)) = repaired_gap {
                self.gaps.push((partition.clone(), from, to, "truncated"));
            }
            let write_result = writeln!(file, "{line}");
            let after_len = file.metadata().map(|meta| meta.len()).unwrap_or(before_len);
            let delta = after_len.saturating_sub(before_len);
            if after_len < before_len {
                let shrunk = before_len - after_len;
                self.retained_bytes = self.retained_bytes.saturating_sub(shrunk);
            } else {
                self.retained_bytes = self.retained_bytes.saturating_add(delta);
                self.written_since_prune = self.written_since_prune.saturating_add(delta);
            }
            self.health.lock().expect("history health").retained_bytes = self.retained_bytes;
            write_result?;
            return Ok(delta);
        }
        Err(io::Error::new(
            ErrorKind::StorageFull,
            "history retention cap reached",
        ))
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn prune(&mut self) {
        self.prune_with_reserve(0);
    }

    fn prune_with_reserve(&mut self, incoming: u64) {
        if self.unavailable {
            return;
        }
        let Some(root) = self.root.clone() else {
            return;
        };
        if check_private_root(&root, self.uid).is_err() {
            if self.oldest_retained_hour.is_some() {
                self.expiry_backoff = true;
            }
            return;
        }
        #[cfg(test)]
        {
            self.prune_sweeps = self.prune_sweeps.saturating_add(1);
        }
        let now_secs = now_unix_secs();
        let cutoff = now_secs.saturating_sub(RETENTION_DAYS * 86400);
        let mut retained: Vec<Segment> = Vec::new();
        let mut removed_any = false;
        let mut expired_remaining = false;
        for partition in list_partitions(&root) {
            let dir = root.join(partition_name(&partition));
            if !partition_accepted(&dir, self.uid) {
                continue;
            }
            for mut segment in accepted_segments(&dir, self.uid) {
                if segment.hour.saturating_add(1).saturating_mul(3600) <= cutoff {
                    match remove_enumerated_segment(&segment, self.uid) {
                        Ok(()) => removed_any = true,
                        Err(observed) => {
                            segment.len = observed;
                            expired_remaining = true;
                            retained.push(segment);
                        }
                    }
                } else {
                    retained.push(segment);
                }
            }
        }
        self.expiry_backoff = expired_remaining;
        let mut total: u64 = retained.iter().map(|segment| segment.len).sum();
        let mut unremovable = 0usize;
        while total.saturating_add(incoming) > RETENTION_BYTES && retained.len() > unremovable {
            let index = oldest_index_skipping(&retained, unremovable);
            match remove_enumerated_segment(&retained[index], self.uid) {
                Ok(()) => {
                    total = total.saturating_sub(retained[index].len);
                    retained.remove(index);
                    removed_any = true;
                }
                Err(observed) => {
                    total = total
                        .saturating_sub(retained[index].len)
                        .saturating_add(observed);
                    retained[index].len = observed;
                    retained.swap(index, unremovable);
                    unremovable += 1;
                }
            }
        }
        for partition in list_partitions(&root) {
            let dir = root.join(partition_name(&partition));
            if !partition_accepted(&dir, self.uid) {
                continue;
            }
            if is_dir_empty(&dir) {
                let _ = fs::remove_dir(&dir);
            }
        }
        self.retained_bytes = total;
        self.written_since_prune = 0;
        self.last_pruned_hour = Some(now_secs / 3600);
        self.oldest_retained_hour = retained.iter().map(|segment| segment.hour).min();
        self.health.lock().expect("history health").retained_bytes = total;
        if removed_any {
            self.rebuild_metadata();
        }
    }

    fn register(&mut self, key: String, path: PathBuf, label: String) {
        if self.unavailable {
            return;
        }
        let Some(root) = self.root.clone() else {
            return;
        };
        let body = {
            let workspaces = self.workspaces.lock().expect("history workspaces");
            if workspaces.contains_key(&key) || workspaces.len() >= WORKSPACE_CAP {
                return;
            }
            let body = workspaces_json(&workspaces, Some((&key, &path, &label)));
            if body.len() > MAX_WORKSPACES_JSON {
                return;
            }
            body
        };
        let written = check_private_root(&root, self.uid)
            .and_then(|()| write_workspaces_index(&root, self.uid, body.as_bytes()));
        if written.is_err() {
            self.degrade("writing workspaces.json failed");
            return;
        }
        self.workspaces
            .lock()
            .expect("history workspaces")
            .insert(key, (path, label));
    }

    fn load_workspaces(&mut self, root: &Path) {
        if check_private_root(root, self.uid).is_err() {
            return;
        }
        let path = root.join("workspaces.json");
        let Ok(mut file) = open_private_file(&path, self.uid, false) else {
            return;
        };
        let Ok(metadata) = file.metadata() else {
            return;
        };
        if metadata.len() > MAX_WORKSPACES_JSON as u64 {
            return;
        }
        let mut text = String::new();
        if Read::take(&mut file, MAX_WORKSPACES_JSON as u64 + 1)
            .read_to_string(&mut text)
            .is_err()
        {
            return;
        }
        if text.len() > MAX_WORKSPACES_JSON {
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            return;
        };
        let Some(object) = value.as_object() else {
            return;
        };
        let mut loaded = BTreeMap::new();
        for (key, entry) in object {
            if loaded.len() >= WORKSPACE_CAP {
                break;
            }
            let path = entry.get("path").and_then(Value::as_str);
            let label = entry.get("label").and_then(Value::as_str);
            if let (Some(path), Some(label)) = (path, label) {
                loaded.insert(key.clone(), (PathBuf::from(path), label.to_owned()));
            }
        }
        let mut workspaces = self.workspaces.lock().expect("history workspaces");
        *workspaces = loaded;
    }

    fn run_query(&mut self, query: Query) -> Result<Page, HistoryError> {
        if self.unavailable {
            return Err(HistoryError::Unavailable);
        }
        match query {
            Query::First {
                partition,
                source,
                agent,
                controller,
                from,
                to,
                limit,
            } => self.page_first(partition, source, agent, controller, (from, to), limit),
            Query::Next {
                cursor,
                cwd_key,
                source,
                agent,
                controller,
            } => self.page_next(&cursor, cwd_key, source, agent, controller),
        }
    }

    fn label_of(&self, key: &str) -> Option<String> {
        self.workspaces
            .lock()
            .expect("history workspaces")
            .get(key)
            .map(|(_, label)| label.clone())
    }

    fn page_first(
        &mut self,
        partition: Partition,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        window: (Option<u64>, Option<u64>),
        limit: Option<u64>,
    ) -> Result<Page, HistoryError> {
        let (from, to) = window;
        let limit = limit.unwrap_or(60).clamp(1, 360);
        let to_limit = to.unwrap_or_else(now_minute);
        let floor = from.unwrap_or(to_limit.saturating_sub(limit));
        let start = floor.max(to_limit.saturating_sub(limit));
        let (key, label) = match &partition {
            Partition::Workspace(key) => (Some(key.clone()), self.label_of(key)),
            Partition::Daemon => (None, None),
        };
        if start >= to_limit {
            return Ok(Page {
                key,
                label,
                from: start,
                to: to_limit,
                rows: Vec::new(),
                findings: Vec::new(),
                encoded_rows: Vec::new(),
                encoded_findings: Vec::new(),
                cursor: None,
            });
        }
        if self.root.is_none() {
            return Err(HistoryError::Unavailable);
        }
        let resume = HistoryPosition {
            minute: to_limit - 1,
            skip: 0,
            boundary_rev: self.finding_rev,
        };
        let (rows, findings, encoded_rows, encoded_findings, next) = self.fill_page(
            &partition,
            source.as_deref(),
            agent.as_deref(),
            controller.as_deref(),
            start,
            resume.clone(),
            (start, to_limit),
        );
        let cursor = next
            .filter(|pos| self.continues(pos, &resume, floor))
            .and_then(|pos| {
                self.cursors
                    .lock()
                    .expect("history cursors")
                    .insert(Cursor {
                        operation: Operation::History,
                        key: key.clone(),
                        source: source.clone(),
                        agent: agent.clone(),
                        controller: controller.clone(),
                        instance: None,
                        worker: None,
                        kind: None,
                        from: pos.minute,
                        to: to_limit,
                        prefix: (0, 0),
                        floor,
                        limit,
                        position: None,
                        history: Some(pos),
                    })
            });
        Ok(Page {
            key,
            label,
            from: start,
            to: to_limit,
            rows,
            findings,
            encoded_rows,
            encoded_findings,
            cursor,
        })
    }

    fn page_next(
        &mut self,
        token: &str,
        cwd_key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    ) -> Result<Page, HistoryError> {
        let binding = Binding {
            operation: Operation::History,
            key: cwd_key.as_deref(),
            source: source.as_deref(),
            agent: agent.as_deref(),
            controller: controller.as_deref(),
            instance: None,
            worker: None,
            kind: None,
        };
        let cursor = self
            .cursors
            .lock()
            .expect("history cursors")
            .take(token, &binding)?;
        let Some(resume) = cursor.history else {
            return Err(HistoryError::ExpiredCursor);
        };
        let Some(root) = self.root.clone() else {
            return Err(HistoryError::Unavailable);
        };
        let partition = match &cursor.key {
            Some(key) => Partition::Workspace(key.clone()),
            None => Partition::Daemon,
        };
        let oldest = oldest_segment_hour(&root, &Partition::Daemon, self.uid);
        if oldest.is_none_or(|hour| resume.minute / 60 < hour) {
            return Err(HistoryError::ExpiredCursor);
        }
        let (key, label) = match &partition {
            Partition::Workspace(key) => (Some(key.clone()), self.label_of(key)),
            Partition::Daemon => (None, None),
        };
        let stop = cursor
            .floor
            .max(resume.minute.saturating_add(1).saturating_sub(cursor.limit));
        let (rows, findings, encoded_rows, encoded_findings, next) = self.fill_page(
            &partition,
            cursor.source.as_deref(),
            cursor.agent.as_deref(),
            cursor.controller.as_deref(),
            stop,
            resume.clone(),
            (stop, resume.minute.saturating_add(1)),
        );
        let next_cursor = next
            .filter(|pos| self.continues(pos, &resume, cursor.floor))
            .and_then(|pos| {
                self.cursors
                    .lock()
                    .expect("history cursors")
                    .insert(Cursor {
                        operation: Operation::History,
                        key: cursor.key.clone(),
                        source: cursor.source.clone(),
                        agent: cursor.agent.clone(),
                        controller: cursor.controller.clone(),
                        instance: None,
                        worker: None,
                        kind: None,
                        from: pos.minute,
                        to: cursor.to,
                        prefix: (0, 0),
                        floor: cursor.floor,
                        limit: cursor.limit,
                        position: None,
                        history: Some(pos),
                    })
            });
        Ok(Page {
            key,
            label,
            from: stop,
            to: resume.minute.saturating_add(1),
            rows,
            findings,
            encoded_rows,
            encoded_findings,
            cursor: next_cursor,
        })
    }

    /// Whether a chain position still owes a page: it stays inside the
    /// frozen range and makes progress over the position it followed.
    fn continues(&self, pos: &HistoryPosition, previous: &HistoryPosition, floor: u64) -> bool {
        pos.minute >= floor && (pos.minute < previous.minute || pos.skip > previous.skip)
    }

    /// One page of the frozen window: complete minutes newest first
    /// while they fit the reply budget, and a minute whose row and
    /// findings alone exceed the budget split into finding chunks that
    /// repeat only its row. `stop` bounds the walk, `resume` carries the
    /// chain position and `reply` the from and to members of the reply.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn fill_page(
        &mut self,
        partition: &Partition,
        source: Option<&str>,
        agent: Option<&str>,
        controller: Option<&str>,
        stop: u64,
        resume: HistoryPosition,
        reply: (u64, u64),
    ) -> (
        Vec<Row>,
        Vec<PageFinding>,
        Vec<String>,
        Vec<String>,
        Option<HistoryPosition>,
    ) {
        let Some(root) = self.root.clone() else {
            return (Vec::new(), Vec::new(), Vec::new(), Vec::new(), None);
        };
        let instance = self
            .cursors
            .lock()
            .expect("history cursors")
            .instance()
            .to_owned();
        let (key, label) = match partition {
            Partition::Workspace(key) => (Some(key.clone()), self.label_of(key)),
            Partition::Daemon => (None, None),
        };
        let budget = crate::ipc::page_budget();
        let mut used = super::history_fixed_bytes(
            key.as_deref(),
            label.as_deref(),
            reply.0,
            reply.1,
            &instance,
        );
        if used >= budget {
            return (Vec::new(), Vec::new(), Vec::new(), Vec::new(), None);
        }
        let filtered = source.is_some() || agent.is_some() || controller.is_some();
        let daemon_scope = matches!(partition, Partition::Daemon);
        let hour_range = (stop / 60, resume.minute / 60);
        let daemon_ok = check_private_root(&root, self.uid).is_ok()
            && partition_accepted(&root.join("daemon"), self.uid);
        if !daemon_ok && self.cache_complete_from.is_some() {
            self.clear_cache();
        }
        let use_cache = daemon_scope
            && !filtered
            && daemon_ok
            && self.cache_complete_from.is_some_and(|floor| stop >= floor);
        let scopes = Scopes::load_range(
            &root,
            partition,
            self.uid,
            hour_range,
            use_cache,
            daemon_scope && !filtered && !use_cache,
        );
        let eligible: Vec<PageFinding> = if use_cache {
            collect_cached_findings(
                &self.recent_findings,
                source,
                agent,
                controller,
                stop,
                resume.minute.saturating_add(1),
                resume.boundary_rev,
            )
        } else {
            let sources = scopes.sources();
            range_findings(
                &sources,
                source,
                agent,
                controller,
                stop,
                resume.minute.saturating_add(1),
                resume.boundary_rev,
            )
        };
        let span = resume
            .minute
            .checked_sub(stop)
            .map_or(0, |d| (d as usize) + 1);
        let mut by_minute: Vec<Vec<usize>> = vec![Vec::new(); span];
        for (idx, entry) in eligible.iter().enumerate() {
            let m = entry.at / 60;
            if m >= stop && m <= resume.minute {
                by_minute[(m - stop) as usize].push(idx);
            }
        }
        let mut memo: Vec<Option<(String, usize)>> = vec![None; eligible.len()];
        let workspaces = self.workspaces.lock().expect("history workspaces");
        let mut finding_cost = |idx: usize| -> usize {
            if let Some((_, cost)) = memo[idx] {
                return cost;
            }
            let entry = &eligible[idx];
            let label = entry
                .workspace
                .as_deref()
                .and_then(|key| workspaces.get(key))
                .map(|(_, label)| label.as_str());
            let text = super::finding_json(entry, label).to_string();
            let cost = crate::ipc::page_bytes(&text);
            memo[idx] = Some((text, cost));
            cost
        };
        let encode_row = |row: &Row| -> (String, usize) {
            let text = super::row_json(row).to_string();
            let cost = crate::ipc::page_bytes(&text);
            (text, cost)
        };
        let latest_start = self.latest_start_minute;
        let mut rows = Vec::new();
        let mut encoded_rows = Vec::new();
        let mut finding_indices: Vec<usize> = Vec::new();
        let mut next = None;
        if resume.skip > 0 {
            let minute_idxs = resume
                .minute
                .checked_sub(stop)
                .and_then(|d| by_minute.get(d as usize))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let eligible_count = minute_idxs.len() as u64;
            let row = minute_row(
                &scopes.target,
                &scopes.scopes,
                scopes.daemon(),
                daemon_scope,
                partition,
                &self.gaps,
                latest_start,
                source,
                agent,
                controller,
                resume.minute,
            );
            let (row_text, cost) = encode_row(&row);
            let follow = |minute: u64| {
                (minute > 0).then(|| HistoryPosition {
                    minute: minute - 1,
                    skip: 0,
                    boundary_rev: resume.boundary_rev,
                })
            };
            if (resume.skip as usize) >= minute_idxs.len() {
                if used + cost <= budget {
                    rows.push(row);
                    encoded_rows.push(row_text);
                }
                return (
                    rows,
                    Vec::new(),
                    encoded_rows,
                    Vec::new(),
                    follow(resume.minute),
                );
            }
            let (chunk, with_row, consumed) = dense_chunk_indices(
                budget,
                used,
                cost,
                &minute_idxs[resume.skip as usize..],
                &mut finding_cost,
            );
            if chunk.is_empty() {
                if used + cost <= budget {
                    rows.push(row);
                    encoded_rows.push(row_text);
                }
                return (
                    rows,
                    Vec::new(),
                    encoded_rows,
                    Vec::new(),
                    follow(resume.minute),
                );
            }
            if with_row {
                rows.push(row);
                encoded_rows.push(row_text);
            }
            finding_indices = chunk;
            next = if resume.skip + consumed >= eligible_count {
                follow(resume.minute)
            } else {
                Some(HistoryPosition {
                    minute: resume.minute,
                    skip: resume.skip + consumed,
                    boundary_rev: resume.boundary_rev,
                })
            };
        } else {
            let mut minute = Some(resume.minute);
            let mut covered: Option<u64> = None;
            while let Some(current) = minute {
                if current < stop {
                    break;
                }
                let row = minute_row(
                    &scopes.target,
                    &scopes.scopes,
                    scopes.daemon(),
                    daemon_scope,
                    partition,
                    &self.gaps,
                    latest_start,
                    source,
                    agent,
                    controller,
                    current,
                );
                let (row_text, cost) = encode_row(&row);
                let minute_idxs = current
                    .checked_sub(stop)
                    .and_then(|d| by_minute.get(d as usize))
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let mut total = cost;
                for &idx in minute_idxs {
                    total += finding_cost(idx);
                }
                if used + total <= budget {
                    used += total;
                    rows.push(row);
                    encoded_rows.push(row_text);
                    covered = Some(current);
                    minute = current.checked_sub(1);
                    continue;
                }
                if rows.is_empty() {
                    let eligible_count = minute_idxs.len() as u64;
                    let (chunk, with_row, consumed) =
                        dense_chunk_indices(budget, used, cost, minute_idxs, &mut finding_cost);
                    if chunk.is_empty() {
                        if used + cost <= budget {
                            rows.push(row);
                            encoded_rows.push(row_text);
                        }
                        next = (current > 0).then(|| HistoryPosition {
                            minute: current - 1,
                            skip: 0,
                            boundary_rev: resume.boundary_rev,
                        });
                    } else {
                        if with_row {
                            rows.push(row);
                            encoded_rows.push(row_text);
                        }
                        finding_indices = chunk;
                        next = if consumed >= eligible_count {
                            (current > 0).then(|| HistoryPosition {
                                minute: current - 1,
                                skip: 0,
                                boundary_rev: resume.boundary_rev,
                            })
                        } else {
                            Some(HistoryPosition {
                                minute: current,
                                skip: consumed,
                                boundary_rev: resume.boundary_rev,
                            })
                        };
                    }
                } else {
                    next = Some(HistoryPosition {
                        minute: current,
                        skip: 0,
                        boundary_rev: resume.boundary_rev,
                    });
                }
                break;
            }
            if next.is_none() {
                next = stop.checked_sub(1).map(|minute| HistoryPosition {
                    minute,
                    skip: 0,
                    boundary_rev: resume.boundary_rev,
                });
            }
            if let Some(low) = covered {
                let hi = resume.minute;
                // Keep partition-major stored order across the covered minute range.
                for (idx, entry) in eligible.iter().enumerate() {
                    let m = entry.at / 60;
                    if m >= low && m <= hi {
                        finding_indices.push(idx);
                    }
                }
            }
        }
        let mut findings = Vec::with_capacity(finding_indices.len());
        let mut encoded_findings = Vec::with_capacity(finding_indices.len());
        for idx in finding_indices {
            let text = match memo[idx].take() {
                Some((text, _)) => text,
                None => {
                    let entry = &eligible[idx];
                    let label = entry
                        .workspace
                        .as_deref()
                        .and_then(|key| workspaces.get(key))
                        .map(|(_, label)| label.as_str());
                    super::finding_json(entry, label).to_string()
                }
            };
            findings.push(eligible[idx].clone());
            encoded_findings.push(text);
        }
        (rows, findings, encoded_rows, encoded_findings, next)
    }
}

/// The partitions of one query scope, loaded once for rows and findings.
struct Scopes {
    target: PartitionData,
    /// The workspace key of the target partition when it is a workspace.
    target_key: Option<String>,
    /// Workspace partitions beside the daemon partition, sorted by key.
    scopes: Vec<(Partition, PartitionData)>,
    /// The daemon partition when it is not the target.
    daemon: Option<PartitionData>,
}

impl Scopes {
    fn load_range(
        root: &Path,
        partition: &Partition,
        uid: u32,
        hour_range: (u64, u64),
        skip_workspaces: bool,
        workspaces_findings_only: bool,
    ) -> Scopes {
        match partition {
            Partition::Workspace(key) => Scopes {
                target: load_partition_range(root, partition, uid, hour_range, false),
                target_key: Some(key.clone()),
                scopes: Vec::new(),
                daemon: Some(load_partition_range(
                    root,
                    &Partition::Daemon,
                    uid,
                    hour_range,
                    false,
                )),
            },
            Partition::Daemon => {
                let target = load_partition_range(root, partition, uid, hour_range, false);
                let mut scopes: Vec<(Partition, PartitionData)> = if skip_workspaces {
                    Vec::new()
                } else {
                    list_partitions(root)
                        .into_iter()
                        .filter(|entry| !matches!(entry, Partition::Daemon))
                        .map(|entry| {
                            let data = load_partition_range(
                                root,
                                &entry,
                                uid,
                                hour_range,
                                workspaces_findings_only,
                            );
                            (entry, data)
                        })
                        .collect()
                };
                scopes.sort_by(|left, right| left.0.cmp(&right.0));
                Scopes {
                    target,
                    target_key: None,
                    scopes,
                    daemon: None,
                }
            }
        }
    }

    /// The coverage reference for rows outside the target partition.
    fn daemon(&self) -> &PartitionData {
        self.daemon.as_ref().unwrap_or(&self.target)
    }

    /// Findings in legacy output order: the daemon partition first,
    /// then workspace partitions by key, each in stored order. A
    /// workspace query includes its own target findings beside the
    /// daemon's.
    fn sources(&self) -> Vec<(Option<String>, &PartitionData)> {
        let mut out: Vec<(Option<String>, &PartitionData)> =
            Vec::with_capacity(self.scopes.len() + 2);
        if let Some(daemon) = &self.daemon {
            out.push((None, daemon));
        } else {
            out.push((None, &self.target));
        }
        if let Some(key) = &self.target_key {
            out.push((Some(key.clone()), &self.target));
        }
        for (partition, data) in &self.scopes {
            if let Partition::Workspace(key) = partition {
                out.push((Some(key.clone()), data));
            }
        }
        out
    }
}

/// The heartbeat record of one minute: the row that already sums every
/// bucket of that minute, attributed or not.
fn heartbeat_body(data: &PartitionData, minute: u64) -> Option<(MinuteBody, bool)> {
    let entry = data.minutes.get(&minute)?.get(&(None, None, None, false))?;
    let mut body = MinuteBody::default();
    body.merge(&entry.body);
    Some((body, entry.counters))
}

/// The row of one minute: merged matching records, a coverage gap or
/// the zero and uncovered states.
#[allow(clippy::too_many_arguments)]
fn minute_row(
    target: &PartitionData,
    scopes: &[(Partition, PartitionData)],
    daemon: &PartitionData,
    daemon_scope: bool,
    partition: &Partition,
    cached_gaps: &[(Partition, u64, u64, &'static str)],
    latest_start_minute: Option<u64>,
    source: Option<&str>,
    agent: Option<&str>,
    controller: Option<&str>,
    minute: u64,
) -> Row {
    let filtered = source.is_some() || agent.is_some() || controller.is_some();
    let mut merged: Option<(MinuteBody, bool)> = if daemon_scope && !filtered {
        heartbeat_body(target, minute)
    } else {
        filtered_minute_body(target, source, agent, controller, minute)
    };
    // Workspace partitions join filtered daemon pages only: an unfiltered
    // daemon page reads the heartbeat once, and that heartbeat already
    // sums every workspace bucket.
    if !daemon_scope || filtered {
        for (_, scope) in scopes {
            if let Some((body, counters)) =
                filtered_minute_body(scope, source, agent, controller, minute)
            {
                match &mut merged {
                    Some((total, ok)) => {
                        total.merge(&body);
                        *ok &= counters;
                    }
                    None => merged = Some((body, counters)),
                }
            }
        }
    }
    if let Some((body, counters)) = merged {
        return Row::Data {
            minute,
            source: source.map(str::to_owned),
            agent: agent.map(str::to_owned),
            controller: controller.map(str::to_owned),
            counters,
            body: Box::new(body),
        };
    }
    if let Some(reason) = gap_at(target, minute)
        .or_else(|| gap_for_partition(cached_gaps, partition, minute))
        .or_else(|| gap_at(daemon, minute))
        .or_else(|| gap_for_partition(cached_gaps, &Partition::Daemon, minute))
    {
        return Row::Gap { minute, reason };
    }
    let now = now_minute();
    let covered_since = daemon
        .starts
        .iter()
        .next_back()
        .copied()
        .into_iter()
        .chain(latest_start_minute)
        .max();
    let covered = daemon.heartbeats.contains(&minute)
        || covered_since.is_some_and(|begin| minute >= begin && minute <= now);
    if covered {
        Row::Zero { minute }
    } else {
        Row::Gap {
            minute,
            reason: "uncovered",
        }
    }
}

fn finding_matches(
    entry: &FindingEntry,
    source: Option<&str>,
    agent: Option<&str>,
    controller: Option<&str>,
    from_minute: u64,
    to_minute: u64,
    boundary_rev: u64,
) -> bool {
    let minute = entry.at / 60;
    if minute < from_minute || minute >= to_minute {
        return false;
    }
    if entry.rev.unwrap_or(0) > boundary_rev {
        return false;
    }
    entry
        .finding
        .source
        .as_deref()
        .is_none_or(|label| source.is_none_or(|value| safe_source(label) && label == value))
        && entry
            .finding
            .agent
            .as_deref()
            .is_none_or(|label| agent.is_none_or(|value| label == value))
        && entry
            .finding
            .controller
            .as_deref()
            .is_none_or(|label| controller.is_none_or(|value| label == value))
}

fn findings_slot_mut<'a>(
    slots: &'a mut Vec<(Partition, Vec<FindingEntry>)>,
    partition: &Partition,
) -> &'a mut Vec<FindingEntry> {
    match slots.binary_search_by(|(p, _)| p.cmp(partition)) {
        Ok(idx) => &mut slots[idx].1,
        Err(idx) => {
            slots.insert(idx, (partition.clone(), Vec::new()));
            &mut slots[idx].1
        }
    }
}

fn insert_finding_by_hour(entries: &mut Vec<FindingEntry>, entry: FindingEntry) {
    let hour = entry.at / 3600;
    let idx = entries.partition_point(|existing| existing.at / 3600 <= hour);
    entries.insert(idx, entry);
}

fn collect_cached_findings(
    cache: &[(Partition, Vec<FindingEntry>)],
    source: Option<&str>,
    agent: Option<&str>,
    controller: Option<&str>,
    from_minute: u64,
    to_minute: u64,
    boundary_rev: u64,
) -> Vec<PageFinding> {
    let mut out = Vec::new();
    // `cache` stays sorted by `Partition`, so `Daemon` precedes workspaces by key.
    for (partition, entries) in cache {
        let workspace = match partition {
            Partition::Daemon => None,
            Partition::Workspace(key) => Some(key.clone()),
        };
        for entry in entries {
            if finding_matches(
                entry,
                source,
                agent,
                controller,
                from_minute,
                to_minute,
                boundary_rev,
            ) {
                out.push(PageFinding {
                    finding: entry.finding.clone(),
                    at: entry.at,
                    workspace: workspace.clone(),
                });
            }
        }
    }
    out
}

/// The findings of a minute range in legacy output order: partition
/// major, stored order within each partition, restricted to findings
/// written at or before `boundary_rev` whose labels match the filters.
fn range_findings(
    sources: &[(Option<String>, &PartitionData)],
    source: Option<&str>,
    agent: Option<&str>,
    controller: Option<&str>,
    from_minute: u64,
    to_minute: u64,
    boundary_rev: u64,
) -> Vec<PageFinding> {
    let mut out = Vec::new();
    for (workspace, data) in sources {
        for entry in &data.findings {
            if !finding_matches(
                entry,
                source,
                agent,
                controller,
                from_minute,
                to_minute,
                boundary_rev,
            ) {
                continue;
            }
            out.push(PageFinding {
                finding: entry.finding.clone(),
                at: entry.at,
                workspace: workspace.clone(),
            });
        }
    }
    out
}

/// The finding chunk of one dense minute over pre-indexed entries.
fn dense_chunk_indices(
    budget: usize,
    used: usize,
    row_cost: usize,
    remaining: &[usize],
    cost: &mut dyn FnMut(usize) -> usize,
) -> (Vec<usize>, bool, u64) {
    let available = budget.saturating_sub(used);
    let mut chunk_used = used.saturating_add(row_cost);
    let mut emitted: Vec<usize> = Vec::new();
    let mut with_row = true;
    let mut consumed = 0u64;
    for &idx in remaining {
        let entry_cost = cost(idx);
        if chunk_used.saturating_add(entry_cost) <= budget {
            chunk_used += entry_cost;
            emitted.push(idx);
        } else if emitted.is_empty() {
            if entry_cost > available {
                consumed += 1;
                continue;
            }
            with_row = false;
            emitted.push(idx);
            break;
        } else {
            break;
        }
    }
    consumed += emitted.len() as u64;
    (emitted, with_row, consumed)
}

/// Merges the minute records whose label identity matches the filters. An
/// omitted filter is a wildcard and matches every identity; an exact
/// filter excludes overflow records and only records whose labels match
/// every given filter merge, where a stored source label outside the
/// shared source shape never matches. `counters` stays true only while
/// every merged record carried the analyst counters.
fn filtered_minute_body(
    data: &PartitionData,
    source: Option<&str>,
    agent: Option<&str>,
    controller: Option<&str>,
    minute: u64,
) -> Option<(MinuteBody, bool)> {
    let records = data.minutes.get(&minute)?;
    let filtered = source.is_some() || agent.is_some() || controller.is_some();
    let mut body = MinuteBody::default();
    let mut matched = 0u64;
    let mut counters = true;
    for (bucket, entry) in records {
        if filtered && bucket.3 {
            continue;
        }
        let matches = source.is_none_or(|value| {
            bucket
                .0
                .as_deref()
                .is_some_and(|label| safe_source(label) && label == value)
        }) && agent.is_none_or(|value| bucket.1.as_deref() == Some(value))
            && controller.is_none_or(|value| bucket.2.as_deref() == Some(value));
        if !matches {
            continue;
        }
        body.merge(&entry.body);
        counters &= entry.counters;
        matched += 1;
    }
    (matched > 0).then_some((body, counters))
}

fn gap_for_partition(
    gaps: &[(Partition, u64, u64, &'static str)],
    partition: &Partition,
    minute: u64,
) -> Option<&'static str> {
    gaps.iter()
        .find(|(part, from, to, _)| part == partition && *from <= minute && minute < *to)
        .map(|(_, _, _, reason)| *reason)
}

fn gap_in(gaps: &[(u64, u64, &'static str)], minute: u64) -> Option<&'static str> {
    gaps.iter()
        .find(|(from, to, _)| *from <= minute && minute < *to)
        .map(|(_, _, reason)| *reason)
}

fn gap_at(data: &PartitionData, minute: u64) -> Option<&'static str> {
    gap_in(&data.gaps, minute)
}

fn stream_complete_lines(path: &Path, uid: u32, on_line: &mut dyn FnMut(&[u8])) -> io::Result<()> {
    let (file, metadata) = open_verified_segment(path, uid, SegmentAccess::Read)?;
    let limit = metadata.len();
    if limit > RETENTION_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "history segment exceeds the retention size cap",
        ));
    }
    let mut reader = BufReader::with_capacity(64 << 10, Read::take(file, limit));
    let mut buf = Vec::with_capacity(1024);
    loop {
        buf.clear();
        let mut overflow = false;
        loop {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                return Ok(());
            }
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                if !overflow && buf.len() + pos <= MAX_HISTORY_LINE {
                    buf.extend_from_slice(&chunk[..pos]);
                    reader.consume(pos + 1);
                    let len = buf
                        .last()
                        .filter(|&&b| b == b'\r')
                        .map_or(buf.len(), |_| buf.len() - 1);
                    on_line(&buf[..len]);
                } else {
                    reader.consume(pos + 1);
                }
                break;
            }
            if !overflow {
                if buf.len() + chunk.len() > MAX_HISTORY_LINE {
                    buf.clear();
                    overflow = true;
                } else {
                    buf.extend_from_slice(chunk);
                }
            }
            let n = chunk.len();
            reader.consume(n);
        }
    }
}

fn load_partition_range(
    root: &Path,
    partition: &Partition,
    uid: u32,
    hour_range: (u64, u64),
    findings_only: bool,
) -> PartitionData {
    let mut data = PartitionData::default();
    let dir = root.join(partition_name(partition));
    if check_private_root(root, uid).is_err() || !partition_accepted(&dir, uid) {
        return data;
    }
    for hour in hour_range.0..=hour_range.1 {
        let path = dir.join(segment_name(hour));
        if !segment_accepted(&path, uid) {
            continue;
        }
        let _ = stream_complete_lines(&path, uid, &mut |raw| {
            if findings_only && !raw.starts_with(b"f ") {
                return;
            }
            let line = String::from_utf8_lossy(raw);
            let Some((kind, numbers, body)) = parse_line(&line) else {
                return;
            };
            let Some(first) = numbers.first().and_then(|entry| entry.parse::<u64>().ok()) else {
                return;
            };
            match kind {
                "m" => {
                    let Some((parsed, counters)) = parse_minute_body_str(body) else {
                        return;
                    };
                    let bucket = (
                        parsed.source.clone(),
                        parsed.agent.clone(),
                        parsed.controller.clone(),
                        parsed.overflow,
                    );
                    if bucket == (None, None, None, false) {
                        data.heartbeats.insert(first);
                    }
                    let records = data.minutes.entry(first).or_default();
                    match records.entry(bucket) {
                        std::collections::btree_map::Entry::Occupied(mut entry) => {
                            entry.get_mut().body.merge(&parsed);
                            entry.get_mut().counters &= counters;
                        }
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            entry.insert(MinuteEntry {
                                body: parsed,
                                counters,
                            });
                        }
                    }
                }
                "s" => {
                    if !matches!(parse_meta_str(body), Some((VERSION, _))) {
                        return;
                    }
                    data.starts.insert(first / 60);
                }
                "f" => {
                    if let Some((finding, rev)) = parse_finding_str(body) {
                        data.findings.push(FindingEntry {
                            at: first,
                            finding,
                            rev,
                        });
                    }
                }
                "g" => {
                    let Some(second) = numbers.get(1).and_then(|entry| entry.parse::<u64>().ok())
                    else {
                        return;
                    };
                    if let Some((VERSION, Some(reason))) = parse_meta_str(body) {
                        data.gaps.push((first, second, reason));
                    }
                }
                _ => {}
            }
        });
    }
    data
}

#[allow(clippy::too_many_arguments)]
fn scan_partition(
    root: &Path,
    partition: &Partition,
    uid: u32,
    cache_floor: u64,
    mut truncations: Option<&mut Vec<(Partition, u64, u64)>>,
    latest_start_minute: &mut Option<u64>,
    gaps: &mut Vec<(Partition, u64, u64, &'static str)>,
    recent_findings: &mut Vec<(Partition, Vec<FindingEntry>)>,
    recent_findings_count: &mut usize,
) -> (Option<u64>, u64, bool) {
    let dir = root.join(partition_name(partition));
    let mut latest = None;
    let mut max_rev = 0;
    let mut cache_ok = true;
    if check_private_root(root, uid).is_err() || !partition_accepted(&dir, uid) {
        return (None, 0, false);
    }
    for segment in accepted_segments(&dir, uid) {
        if let Some(out) = truncations.as_deref_mut()
            && let Ok((mut file, metadata)) =
                open_verified_segment(&segment.path, uid, SegmentAccess::ReadWrite)
        {
            let len = metadata.len();
            if let Some((complete, nonzero, tail_prefix)) = inspect_tail(&mut file, len)
                && complete < len
                && nonzero
                && file.set_len(complete).is_ok()
            {
                let (from, to) = truncated_range(&tail_prefix, segment.hour);
                out.push((partition.clone(), from, to));
            }
        }
        let check_m = truncations.is_some();
        let res = stream_complete_lines(&segment.path, uid, &mut |raw| {
            let line = String::from_utf8_lossy(raw);
            let Some((kind, numbers, body)) = parse_line(&line) else {
                return;
            };
            let Some(first) = numbers.first().and_then(|entry| entry.parse::<u64>().ok()) else {
                return;
            };
            match kind {
                "f" => {
                    if let Some((finding, rev)) = parse_finding_str(body) {
                        if let Some(r) = rev {
                            max_rev = max_rev.max(r);
                        }
                        if first / 60 >= cache_floor {
                            insert_finding_by_hour(
                                findings_slot_mut(recent_findings, partition),
                                FindingEntry {
                                    at: first,
                                    finding,
                                    rev,
                                },
                            );
                            *recent_findings_count += 1;
                        }
                    }
                }
                "s" => {
                    if matches!(parse_meta_str(body), Some((VERSION, _))) {
                        let minute = first / 60;
                        latest = Some(latest.map_or(minute, |seen: u64| seen.max(minute)));
                        if *partition == Partition::Daemon {
                            *latest_start_minute =
                                Some(latest_start_minute.map_or(minute, |seen| seen.max(minute)));
                        }
                    }
                }
                "m" if check_m => {
                    if matches!(parse_meta_str(body), Some((VERSION, _))) {
                        latest = Some(latest.map_or(first, |seen: u64| seen.max(first)));
                    }
                }
                "g" => {
                    if let Some(second) = numbers.get(1).and_then(|entry| entry.parse::<u64>().ok())
                        && let Some((VERSION, Some(reason))) = parse_meta_str(body)
                    {
                        gaps.push((partition.clone(), first, second, reason));
                    }
                }
                _ => {}
            }
        });
        if res.is_err() {
            cache_ok = false;
        }
    }
    (latest, max_rev, cache_ok)
}

fn inspect_tail(file: &mut fs::File, len: u64) -> Option<(u64, bool, Vec<u8>)> {
    if len > RETENTION_BYTES {
        return None;
    }
    if len == 0 {
        return Some((0, false, Vec::new()));
    }
    let mut last = [0u8];
    file.read_exact_at(&mut last, len - 1).ok()?;
    if last == [b'\n'] {
        return Some((len, false, Vec::new()));
    }
    let mut chunk = [0u8; 4096];
    let mut end = len;
    let mut nonzero = false;
    while end != 0 {
        let start = end.saturating_sub(chunk.len() as u64);
        let bytes = &mut chunk[..(end - start) as usize];
        file.read_exact_at(bytes, start).ok()?;
        if let Some(newline) = bytes.iter().rposition(|&byte| byte == b'\n') {
            nonzero |= bytes[newline + 1..].iter().any(|&byte| byte != 0);
            end = start + newline as u64 + 1;
            break;
        }
        nonzero |= bytes.iter().any(|&byte| byte != 0);
        end = start;
    }
    let prefix_len = (len - end).min(32) as usize;
    let mut prefix = vec![0u8; prefix_len];
    if prefix_len > 0 {
        file.read_exact_at(&mut prefix, end).ok()?;
    }
    Some((end, nonzero, prefix))
}

fn repair_tail_before_append(
    file: &mut fs::File,
    len: u64,
    hour: u64,
) -> io::Result<Option<(u64, u64)>> {
    let Some((end, nonzero, prefix)) = inspect_tail(file, len) else {
        return Ok(None);
    };
    if end == len {
        return Ok(None);
    }
    if !nonzero {
        file.write_all(b"\n")?;
        return Ok(None);
    }
    let (from, to) = truncated_range(&prefix, hour);
    file.set_len(end)?;
    writeln!(
        file,
        "g {from} {to} {{\"v\":{VERSION},\"reason\":\"truncated\"}}"
    )?;
    Ok(Some((from, to)))
}

fn truncated_range(tail: &[u8], hour: u64) -> (u64, u64) {
    let tail = String::from_utf8_lossy(tail);
    let minute = tail
        .split_once(' ')
        .and_then(|(kind, rest)| {
            let (number, _) = rest.split_once(' ')?;
            record_minute(kind, number)
        })
        .filter(|minute| minute / 60 == hour);
    match minute {
        Some(minute) => (minute, minute.saturating_add(1)),
        None => {
            let from = hour.saturating_mul(60);
            (from, from.saturating_add(60))
        }
    }
}

fn parse_line(line: &str) -> Option<(&str, Vec<&str>, &str)> {
    let (kind, rest) = line.split_once(' ')?;
    if kind == "g" {
        let (from, rest) = rest.split_once(' ')?;
        let (to, body) = rest.split_once(' ')?;
        return Some((kind, vec![from, to], body));
    }
    let (numbers, body) = rest.split_once(' ')?;
    Some((kind, numbers.split(' ').collect(), body))
}

fn record_minute(kind: &str, number: &str) -> Option<u64> {
    match kind {
        "m" | "g" => number.parse().ok(),
        "s" | "f" => number.parse::<u64>().ok().map(|secs| secs / 60),
        _ => None,
    }
}

fn record_wire(record: &Record, rev: u64) -> (Partition, u64, String) {
    match record {
        Record::Start { at } => {
            let secs = unix_seconds(*at);
            (
                Partition::Daemon,
                secs / 3600,
                format!("s {secs} {{\"v\":{VERSION}}}"),
            )
        }
        Record::Minute {
            minute,
            partition,
            body,
        } => (
            partition.clone(),
            minute / 60,
            format!("m {minute} {}", body.to_record_json()),
        ),
        Record::Finding {
            at,
            partition,
            finding,
        } => {
            let secs = unix_seconds(*at);
            let mut body = finding.to_record_json();
            body["r"] = json!(rev);
            (partition.clone(), secs / 3600, format!("f {secs} {body}"))
        }
        Record::Gap {
            from,
            to,
            partition,
            reason,
        } => (
            partition.clone(),
            from / 60,
            format!("g {from} {to} {{\"v\":{VERSION},\"reason\":\"{reason}\"}}"),
        ),
    }
}

fn coalesce(mut ranges: Vec<(Partition, u64, u64)>) -> Vec<(Partition, u64, u64)> {
    ranges.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
    let mut out: Vec<(Partition, u64, u64)> = Vec::new();
    for (partition, from, to) in ranges {
        match out.last_mut() {
            Some((last_partition, _, last_to))
                if *last_partition == partition && from <= *last_to =>
            {
                *last_to = (*last_to).max(to);
            }
            _ => out.push((partition, from, to)),
        }
    }
    out
}

pub(crate) fn ensure_private_dir(path: &Path, uid: u32) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            DirBuilder::new().mode(0o700).recursive(true).create(path)?;
            // Creation can race a concurrent swap of the name, so the
            // final path is vetted before the caller trusts it.
            fs::symlink_metadata(path)?
        }
        Err(err) => return Err(err),
    };
    check_private_dir(&metadata, uid)
}

pub(crate) fn check_private_dir(metadata: &fs::Metadata, uid: u32) -> io::Result<()> {
    if !metadata.is_dir() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "history path is not a directory",
        ));
    }
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history directory must be a private 0700 directory owned by this user",
        ));
    }
    Ok(())
}

fn partition_accepted(dir: &Path, uid: u32) -> bool {
    fs::symlink_metadata(dir)
        .map(|metadata| check_private_dir(&metadata, uid).is_ok())
        .unwrap_or(false)
}

fn check_private_segment(metadata: &fs::Metadata, uid: u32) -> io::Result<()> {
    if !metadata.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "history segment is not a regular file",
        ));
    }
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history segment must be a private file owned by this user",
        ));
    }
    Ok(())
}

fn check_segment_links(metadata: &fs::Metadata) -> io::Result<()> {
    if metadata.nlink() != 1 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history segment must not have multiple hard links",
        ));
    }
    Ok(())
}

fn segment_accepted(path: &Path, uid: u32) -> bool {
    fs::symlink_metadata(path)
        .map(|metadata| check_private_segment(&metadata, uid).is_ok())
        .unwrap_or(false)
}

struct Segment {
    hour: u64,
    path: PathBuf,
    len: u64,
    dev: u64,
    ino: u64,
}

fn accepted_segments(dir: &Path, uid: u32) -> Vec<Segment> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut segments = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(hour) = parse_segment_name(&name.to_string_lossy()) else {
            continue;
        };
        let path = entry.path();
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if check_private_segment(&metadata, uid).is_err() {
            continue;
        }
        segments.push(Segment {
            hour,
            path,
            len: metadata.len(),
            dev: metadata.dev(),
            ino: metadata.ino(),
        });
    }
    segments.sort_unstable_by_key(|segment| segment.hour);
    segments
}

fn remove_enumerated_segment(segment: &Segment, uid: u32) -> Result<(), u64> {
    let metadata = match fs::symlink_metadata(&segment.path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(segment.len),
    };
    if check_private_segment(&metadata, uid).is_err()
        || metadata.dev() != segment.dev
        || metadata.ino() != segment.ino
    {
        return Err(metadata.len());
    }
    match fs::remove_file(&segment.path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(metadata.len()),
    }
}

fn check_private_root(root: &Path, uid: u32) -> io::Result<()> {
    let metadata = fs::symlink_metadata(root)?;
    check_private_dir(&metadata, uid)
}

fn check_private_file(metadata: &fs::Metadata, uid: u32) -> io::Result<()> {
    if !metadata.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "history index is not a regular file",
        ));
    }
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history index must be a private file owned by this user",
        ));
    }
    Ok(())
}

fn open_private_file(path: &Path, uid: u32, write: bool) -> io::Result<fs::File> {
    let existing = match fs::symlink_metadata(path) {
        Ok(metadata) => Some(metadata),
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => return Err(err),
    };
    if let Some(metadata) = &existing {
        check_private_file(metadata, uid)?;
    }
    let mut options = OpenOptions::new();
    options
        .write(write)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    if !write {
        options.read(true);
    } else if existing.is_none() {
        options.create_new(true);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    check_private_file(&metadata, uid)?;
    if write && metadata.nlink() != 1 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history index must not have multiple hard links",
        ));
    }
    if let Some(before) = existing
        && (before.dev() != metadata.dev() || before.ino() != metadata.ino())
    {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history index changed while opening",
        ));
    }
    Ok(file)
}

#[derive(Clone, Copy)]
enum SegmentAccess {
    Read,
    ReadWrite,
    Append,
}

fn open_verified_segment(
    path: &Path,
    uid: u32,
    access: SegmentAccess,
) -> io::Result<(fs::File, fs::Metadata)> {
    let before = fs::symlink_metadata(path)?;
    check_private_segment(&before, uid)?;
    if !matches!(access, SegmentAccess::Read) {
        check_segment_links(&before)?;
    }
    let mut options = OpenOptions::new();
    options.read(true);
    match access {
        SegmentAccess::Read => {}
        SegmentAccess::ReadWrite => {
            options.write(true);
        }
        SegmentAccess::Append => {
            options.append(true);
        }
    }
    options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    check_private_segment(&metadata, uid)?;
    if !matches!(access, SegmentAccess::Read) {
        check_segment_links(&metadata)?;
    }
    if before.dev() != metadata.dev() || before.ino() != metadata.ino() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history segment changed while opening",
        ));
    }
    Ok((file, metadata))
}

fn open_append_segment(path: &Path, uid: u32) -> io::Result<(fs::File, fs::Metadata)> {
    for _ in 0..2 {
        match open_verified_segment(path, uid, SegmentAccess::Append) {
            Ok(opened) => return Ok(opened),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let mut options = OpenOptions::new();
                options
                    .read(true)
                    .append(true)
                    .create_new(true)
                    .mode(0o600)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
                match options.open(path) {
                    Ok(file) => {
                        let mut metadata = file.metadata()?;
                        check_private_segment(&metadata, uid)?;
                        check_segment_links(&metadata)?;
                        if metadata.mode() & 0o777 != 0o600 {
                            file.set_permissions(fs::Permissions::from_mode(0o600))?;
                            metadata = file.metadata()?;
                            check_private_segment(&metadata, uid)?;
                            check_segment_links(&metadata)?;
                        }
                        let current = fs::symlink_metadata(path)?;
                        check_private_segment(&current, uid)?;
                        check_segment_links(&current)?;
                        if current.dev() != metadata.dev() || current.ino() != metadata.ino() {
                            return Err(io::Error::new(
                                ErrorKind::PermissionDenied,
                                "history segment changed while creating",
                            ));
                        }
                        return Ok((file, metadata));
                    }
                    Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        ErrorKind::AlreadyExists,
        "history segment changed while opening",
    ))
}

fn write_workspaces_index(root: &Path, uid: u32, body: &[u8]) -> io::Result<()> {
    if body.len() > MAX_WORKSPACES_JSON {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "workspaces.json exceeds the size limit",
        ));
    }
    let target = root.join("workspaces.json");
    let temp = root.join("workspaces.json.new");
    let mut file = open_private_file(&temp, uid, true)?;
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    file.set_len(0)?;
    file.write_all(body)?;
    let written = file.metadata()?;
    check_private_file(&written, uid)?;
    let current = fs::symlink_metadata(&temp)?;
    check_private_file(&current, uid)?;
    if current.dev() != written.dev() || current.ino() != written.ino() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history index path changed while writing",
        ));
    }
    fs::rename(&temp, &target)
}

fn partition_name(partition: &Partition) -> String {
    match partition {
        Partition::Daemon => "daemon".into(),
        Partition::Workspace(key) => format!("w-{key}"),
    }
}

fn list_partitions(root: &Path) -> Vec<Partition> {
    let Ok(entries) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == "daemon" {
            out.push(Partition::Daemon);
        } else if let Some(key) = name.strip_prefix("w-")
            && !key.is_empty()
        {
            out.push(Partition::Workspace(key.to_owned()));
        }
    }
    out
}

fn segment_name(hour: u64) -> String {
    format!("seg-{hour}.jsonl")
}

fn parse_segment_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("seg-")?.strip_suffix(".jsonl")?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn oldest_segment_hour(root: &Path, partition: &Partition, uid: u32) -> Option<u64> {
    if check_private_root(root, uid).is_err() {
        return None;
    }
    let dir = root.join(partition_name(partition));
    if !partition_accepted(&dir, uid) {
        return None;
    }
    accepted_segments(&dir, uid)
        .first()
        .map(|segment| segment.hour)
}

fn compact_dir(dir: Dir) -> Option<Value> {
    (dir.bytes > 0 || dir.frames > 0).then(|| dir.to_json())
}

fn compact_link(link: LinkTraffic) -> Option<Value> {
    let mut map = Map::new();
    if let Some(v) = compact_dir(link.inbound) {
        map.insert("in".into(), v);
    }
    if let Some(v) = compact_dir(link.outbound) {
        map.insert("out".into(), v);
    }
    (!map.is_empty()).then_some(Value::Object(map))
}

fn compact_traffic(traffic: &TrafficBody) -> Option<Value> {
    let mut map = Map::new();
    if let Some(v) = compact_link(traffic.ipc) {
        map.insert("ipc".into(), v);
    }
    if let Some(v) = compact_link(traffic.acp) {
        map.insert("acp".into(), v);
    }
    (!map.is_empty()).then_some(Value::Object(map))
}

fn compact_named_counts(keys: &[&str], values: &[u64]) -> Option<Value> {
    let mut map = Map::new();
    for (&key, &val) in keys.iter().zip(values) {
        if val > 0 {
            map.insert(key.into(), Value::from(val));
        }
    }
    (!map.is_empty()).then_some(Value::Object(map))
}

fn oldest_index_skipping(segments: &[Segment], start: usize) -> usize {
    let mut best = start;
    for (index, segment) in segments.iter().enumerate().skip(start) {
        if segment.hour < segments[best].hour {
            best = index;
        }
    }
    best
}

fn parse_meta_str(body: &str) -> Option<(u64, Option<&'static str>)> {
    let mut version = None;
    let mut reason = None;
    let ok = json_de::parse_object(body, &mut |key, r| {
        match key {
            "v" => version = r.scalar()?.as_u64(),
            "reason" => {
                reason = r
                    .scalar()?
                    .into_str()
                    .and_then(|s| GAP_REASONS.iter().copied().find(|k| *k == s));
            }
            _ => r.ignore()?,
        }
        Ok(())
    });
    ok.then_some(version.map(|v| (v, reason))).flatten()
}

fn parse_hist(r: &mut dyn json_de::FieldReader) -> Result<Hist, ()> {
    let mut bounds = [0.0f64; 15];
    let mut bounds_ok = false;
    let mut buckets = [0u64; 16];
    let mut buckets_ok = false;
    let mut count = 0u64;
    let mut sum_ms = 0.0f64;
    let outcome = r.map(&mut |key, inner| {
        match key {
            "bounds" => {
                bounds_ok = inner.num_seq(json_de::NumSlice::F64(&mut bounds))?
                    == Some(BOUNDS.len())
                    && bounds == BOUNDS;
            }
            "buckets" => {
                buckets_ok = inner.num_seq(json_de::NumSlice::U64(&mut buckets))? == Some(16);
            }
            "count" => count = inner.scalar()?.as_u64().unwrap_or(0),
            "sumMs" => {
                sum_ms = match inner.scalar()? {
                    Scalar::F64(v) => v,
                    Scalar::U64(v) => v as f64,
                    Scalar::I64(v) => v as f64,
                    _ => 0.0,
                };
            }
            _ => inner.ignore()?,
        }
        Ok(())
    })?;
    Ok(
        if outcome == MapOutcome::Object && bounds_ok && buckets_ok {
            Hist {
                buckets,
                count,
                sum_ms,
            }
        } else {
            Hist::default()
        },
    )
}

fn parse_counts_map(
    r: &mut dyn json_de::FieldReader,
    ok: &mut bool,
    allowed: fn(&str) -> bool,
) -> Result<BTreeMap<String, u64>, ()> {
    let mut out = BTreeMap::new();
    let outcome = r.map(&mut |k, inner| {
        if !allowed(k) {
            inner.ignore()?;
            return Ok(());
        }
        match inner.scalar()?.as_u64() {
            Some(v) => {
                out.insert(k.to_owned(), v);
            }
            None => *ok = false,
        }
        Ok(())
    })?;
    if outcome == MapOutcome::Other {
        *ok = false;
    }
    Ok(out)
}

fn parse_fixed_counts(
    r: &mut dyn json_de::FieldReader,
    names: &[&str],
    out: &mut [u64],
) -> Result<(), ()> {
    let _ = r.map(&mut |k, inner| {
        if let Some(pos) = names.iter().position(|&n| n == k) {
            out[pos] = inner.scalar()?.as_u64().unwrap_or(0);
        } else {
            inner.ignore()?;
        }
        Ok(())
    })?;
    Ok(())
}

fn parse_dir(r: &mut dyn json_de::FieldReader) -> Result<Dir, ()> {
    let mut dir = Dir::default();
    let _ = r.map(&mut |k, inner| {
        match k {
            "bytes" => dir.bytes = inner.scalar()?.as_u64().unwrap_or(0),
            "frames" => dir.frames = inner.scalar()?.as_u64().unwrap_or(0),
            _ => inner.ignore()?,
        }
        Ok(())
    })?;
    Ok(dir)
}

fn parse_link(r: &mut dyn json_de::FieldReader) -> Result<LinkTraffic, ()> {
    let mut link = LinkTraffic::default();
    let _ = r.map(&mut |k, inner| {
        match k {
            "in" => link.inbound = parse_dir(inner)?,
            "out" => link.outbound = parse_dir(inner)?,
            _ => inner.ignore()?,
        }
        Ok(())
    })?;
    Ok(link)
}

fn parse_minute_body_str(text: &str) -> Option<(MinuteBody, bool)> {
    let mut version = None;
    let mut has_overflow = false;
    let mut ok = true;
    let mut body = MinuteBody::default();
    let parsed = json_de::parse_object(text, &mut |key, r| {
        match key {
            "v" => version = r.scalar()?.as_u64(),
            "source" => match r.scalar()? {
                Scalar::Null => {}
                Scalar::Str(text) => body.source = Some(text),
                _ => ok = false,
            },
            "agent" => match r.scalar()? {
                Scalar::Null => {}
                Scalar::Str(name) => body.agent = Some(name),
                _ => ok = false,
            },
            "controller" => match r.scalar()? {
                Scalar::Null => {}
                Scalar::Str(name) => body.controller = Some(name),
                _ => ok = false,
            },
            "overflow" => {
                has_overflow = true;
                body.overflow = r.scalar()?.as_bool().unwrap_or(false);
            }
            "turns" => body.turns = r.scalar()?.as_u64().unwrap_or(0),
            "outcomes" => body.outcomes = parse_counts_map(r, &mut ok, safe_outcome)?,
            "traffic" => {
                let outcome = r.map(&mut |k, inner| {
                    match k {
                        "ipc" => body.traffic.ipc = parse_link(inner)?,
                        "acp" => body.traffic.acp = parse_link(inner)?,
                        _ => inner.ignore()?,
                    }
                    Ok(())
                })?;
                if outcome != MapOutcome::Object {
                    ok = false;
                }
            }
            "cold" => body.cold = parse_hist(r)?,
            "firstAnswer" => body.first_answer = parse_hist(r)?,
            "turn" => body.turn = parse_hist(r)?,
            "permission" => body.permission = parse_hist(r)?,
            "rejections" => parse_fixed_counts(
                r,
                &["capacity", "busy", "connections", "inFlight"],
                &mut body.rejections,
            )?,
            "backpressure" => parse_fixed_counts(r, &["ipc", "acp"], &mut body.backpressure)?,
            "tools" => body.tools = parse_counts_map(r, &mut ok, safe_tool)?,
            "decisions" => parse_fixed_counts(
                r,
                &["allow", "reject", "expiry", "cancel", "other"],
                &mut body.decisions,
            )?,
            "promptBytes" => body.prompt_bytes = r.scalar()?.as_u64().unwrap_or(0),
            "answerBytes" => body.answer_bytes = r.scalar()?.as_u64().unwrap_or(0),
            "workersStarted" => body.workers_started = r.scalar()?.as_u64().unwrap_or(0),
            "workersClosed" => body.workers_closed = r.scalar()?.as_u64().unwrap_or(0),
            "coverage" => {
                let mut cov = [0u64; 2];
                parse_fixed_counts(r, &["labels", "tools"], &mut cov)?;
                body.coverage_labels = cov[0];
                body.coverage_tools = cov[1];
            }
            _ => r.ignore()?,
        }
        Ok(())
    });
    if !parsed || !ok || version != Some(VERSION) {
        return None;
    }
    if body.agent.as_deref().is_some_and(|name| !safe_agent(name))
        || body
            .controller
            .as_deref()
            .is_some_and(|name| !safe_controller(name))
    {
        return None;
    }
    Some((body, has_overflow))
}

fn parse_finding_str(text: &str) -> Option<(Finding, Option<u64>)> {
    let mut version = None;
    let mut rev = None;
    let mut detector = None;
    let mut rule = None;
    let mut severity = None;
    let mut source = None;
    let mut agent = None;
    let mut controller = None;
    let mut evidence = BTreeMap::new();
    let mut worker_ref = None;
    let mut ok = true;
    let parsed = json_de::parse_object(text, &mut |k, r| {
        match k {
            "v" => version = r.scalar()?.as_u64(),
            "r" => rev = r.scalar()?.as_u64(),
            "detector" => detector = r.scalar()?.into_str(),
            "rule" => rule = r.scalar()?.into_str(),
            "severity" => severity = r.scalar()?.into_str(),
            "source" => source = r.scalar()?.into_str(),
            "agent" => agent = r.scalar()?.into_str(),
            "controller" => controller = r.scalar()?.into_str(),
            "evidence" => {
                let outcome = r.map(&mut |ek, inner| {
                    if !safe_evidence_key(ek) {
                        inner.ignore()?;
                        return Ok(());
                    }
                    match inner.scalar()?.as_i64() {
                        Some(v) => {
                            evidence.insert(ek.to_owned(), v);
                        }
                        None => ok = false,
                    }
                    Ok(())
                })?;
                if outcome == MapOutcome::Other {
                    ok = false;
                }
            }
            "workerRef" => {
                let mut instance = None;
                let mut id = None;
                let outcome = r.map(&mut |wk, inner| {
                    match wk {
                        "instance" => instance = inner.scalar()?.into_str(),
                        "id" => id = inner.scalar()?.as_u64(),
                        _ => inner.ignore()?,
                    }
                    Ok(())
                })?;
                match outcome {
                    MapOutcome::Null => worker_ref = None,
                    MapOutcome::Object => match (instance, id) {
                        (Some(instance), Some(id))
                            if !instance.is_empty()
                                && !instance.chars().any(char::is_control)
                                && id > 0 =>
                        {
                            worker_ref = Some(WorkerRef { instance, id });
                        }
                        _ => ok = false,
                    },
                    MapOutcome::Other => ok = false,
                }
            }
            _ => r.ignore()?,
        }
        Ok(())
    });
    if !parsed || !ok || version != Some(VERSION) {
        return None;
    }
    let severity = match severity.as_deref() {
        Some("critical") => "critical",
        Some("warning") => "warning",
        Some("info") => "info",
        _ => return None,
    };
    let (Some(detector), Some(rule)) = (detector, rule) else {
        return None;
    };
    if !safe_detector(&detector) || !safe_rule(&rule) {
        return None;
    }
    let agent = agent.filter(|name| safe_agent(name));
    let controller = controller.filter(|name| safe_controller(name));
    Some((
        Finding {
            detector,
            rule,
            severity,
            source,
            agent,
            controller,
            evidence,
            worker_ref,
        },
        rev,
    ))
}

fn is_dir_empty(dir: &Path) -> bool {
    fs::read_dir(dir)
        .map(|mut entries| entries.next().is_none())
        .unwrap_or(false)
}

fn workspaces_json(
    workspaces: &BTreeMap<String, (PathBuf, String)>,
    candidate: Option<(&str, &Path, &str)>,
) -> String {
    let mut out = Map::new();
    let mut pending = candidate;
    let mut add = |key: &str, path: &Path, label: &str| {
        out.insert(
            key.to_owned(),
            json!({ "path": path.display().to_string(), "label": label }),
        );
    };
    for (key, (path, label)) in workspaces {
        if let Some((candidate_key, candidate_path, candidate_label)) = pending
            && candidate_key < key.as_str()
        {
            add(candidate_key, candidate_path, candidate_label);
            pending = None;
        }
        add(key, path, label);
    }
    if let Some((candidate_key, candidate_path, candidate_label)) = pending {
        add(candidate_key, candidate_path, candidate_label);
    }
    Value::Object(out).to_string()
}

#[cfg(test)]
fn u64_array(value: Option<&Value>, len: usize) -> Option<Vec<u64>> {
    let items = value?.as_array()?;
    if items.len() != len {
        return None;
    }
    items.iter().map(Value::as_u64).collect()
}

#[cfg(test)]
fn f64_array(value: Option<&Value>, len: usize) -> Option<Vec<f64>> {
    let items = value?.as_array()?;
    if items.len() != len {
        return None;
    }
    items.iter().map(Value::as_f64).collect()
}

fn unix_seconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .map(|delta| delta.as_secs())
        .unwrap_or(0)
}

fn unix_minute(at: SystemTime) -> u64 {
    unix_seconds(at) / 60
}

fn now_unix_secs() -> u64 {
    unix_seconds(SystemTime::now())
}

fn now_minute() -> u64 {
    now_unix_secs() / 60
}

fn truncate_text(text: &str, cap: usize) -> String {
    if text.len() <= cap {
        return text.to_owned();
    }
    let mut end = cap;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::os::unix::fs::symlink;
    use std::path::Path;

    pub(crate) fn uid_of(path: &Path) -> u32 {
        fs::metadata(path).unwrap().uid()
    }

    pub(crate) fn temp_history() -> (tempfile::TempDir, Arc<History>) {
        let dir = tempfile::tempdir().unwrap();
        let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
        (dir, history)
    }

    /// Runs as a barrier: the writer answers only after earlier commands.
    pub(crate) fn drain(history: &History) {
        history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(1),
                to: Some(1),
                limit: None,
            })
            .ok();
    }

    pub(super) fn private_root() -> (tempfile::TempDir, PathBuf, u32) {
        let dir = tempfile::tempdir().unwrap();
        let uid = uid_of(dir.path());
        let root = dir.path().join("telemetry");
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        (dir, root, uid)
    }

    fn write_index(path: &Path, body: &str, mode: u32) {
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    pub(crate) fn create_private_file(path: &Path) -> File {
        let file = File::create(path).unwrap();
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .unwrap();
        file
    }

    #[test]
    fn workspace_index_load_rejects_unsafe_metadata() {
        let body = r#"{"old":{"path":"/old","label":"old"}}"#;
        {
            let (dir, root, uid) = private_root();
            let outside = dir.path().join("outside.json");
            write_index(&outside, body, 0o600);
            symlink(&outside, root.join("workspaces.json")).unwrap();
            let history = History::spawn(Some(root), uid);
            assert!(history.workspaces().lock().unwrap().is_empty());
            assert_eq!(fs::read_to_string(&outside).unwrap(), body);
        }
        {
            let (_dir, root, uid) = private_root();
            write_index(&root.join("workspaces.json"), body, 0o644);
            let history = History::spawn(Some(root), uid);
            assert!(
                history.workspaces().lock().unwrap().is_empty(),
                "a permissive index is rejected"
            );
        }
        {
            let (_dir, root, uid) = private_root();
            fs::create_dir(root.join("workspaces.json")).unwrap();
            let history = History::spawn(Some(root), uid);
            assert!(
                history.workspaces().lock().unwrap().is_empty(),
                "a directory index is rejected"
            );
        }
    }

    #[test]
    fn workspace_index_registration_rejects_unsafe_temp_without_truncating() {
        let (dir, root, uid) = private_root();
        let index = root.join("workspaces.json");
        let old = r#"{"old":{"path":"/old","label":"old"}}"#;
        write_index(&index, old, 0o600);
        let history = History::spawn(Some(root.clone()), uid);
        assert!(history.workspaces().lock().unwrap().contains_key("old"));

        let sentinel = dir.path().join("sentinel");
        write_index(&sentinel, "keep", 0o600);
        let temp = root.join("workspaces.json.new");
        symlink(&sentinel, &temp).unwrap();
        history.register("wkey", &dir.path().join("work"), "work");
        drain(&history);
        assert_eq!(fs::read_to_string(&sentinel).unwrap(), "keep");
        assert_eq!(fs::read_to_string(&index).unwrap(), old);
        assert_eq!(history.health().state, "degraded");
        assert!(!history.workspaces().lock().unwrap().contains_key("wkey"));

        fs::remove_file(&temp).unwrap();
        write_index(&temp, "keep2", 0o644);
        history.register("wkey2", &dir.path().join("work2"), "work2");
        drain(&history);
        assert_eq!(fs::read_to_string(&temp).unwrap(), "keep2");
        assert_eq!(fs::read_to_string(&index).unwrap(), old);
        assert!(!history.workspaces().lock().unwrap().contains_key("wkey2"));

        fs::remove_file(&temp).unwrap();
        write_index(&temp, "keep3", 0o600);
        let linked = dir.path().join("temp-link");
        fs::hard_link(&temp, &linked).unwrap();
        history.register("wkey3", &dir.path().join("work3"), "work3");
        drain(&history);
        assert_eq!(fs::read_to_string(&temp).unwrap(), "keep3");
        assert_eq!(fs::read_to_string(&linked).unwrap(), "keep3");
        assert_eq!(fs::read_to_string(&index).unwrap(), old);
        assert!(!history.workspaces().lock().unwrap().contains_key("wkey3"));
        fs::remove_file(&linked).unwrap();

        fs::remove_file(&temp).unwrap();
        history.register("wkey3", &dir.path().join("work3"), "work3");
        drain(&history);
        let metadata = fs::symlink_metadata(&index).unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.mode() & 0o777, 0o600);
        assert!(history.workspaces().lock().unwrap().contains_key("wkey3"));
        assert!(fs::read_to_string(&index).unwrap().contains("wkey3"));

        drop(history);
        let restarted = History::spawn(Some(root), uid);
        assert_eq!(
            restarted.workspaces().lock().unwrap().get("wkey3"),
            Some(&(dir.path().join("work3"), "work3".to_owned()))
        );
    }

    #[test]
    fn workspace_index_registration_drops_oversized_entry_and_keeps_later_ones() {
        let (dir, root, uid) = private_root();
        let history = History::spawn(Some(root.clone()), uid);
        let huge = "a".repeat(MAX_WORKSPACES_JSON);
        history.register("huge", &dir.path().join("huge"), &huge);
        drain(&history);
        assert!(!history.workspaces().lock().unwrap().contains_key("huge"));
        assert_eq!(history.health().state, "ok");

        let work = dir.path().join("work");
        history.register("valid", &work, "work");
        drain(&history);
        assert!(history.workspaces().lock().unwrap().contains_key("valid"));
        let index = fs::read_to_string(root.join("workspaces.json")).unwrap();
        assert!(index.contains("valid"));
        assert!(!index.contains("huge"));
    }

    #[test]
    fn workspace_index_load_is_bounded_and_capped() {
        {
            let (_dir, root, uid) = private_root();
            let huge = format!(
                r#"{{"big":{{"path":"/tmp","label":"{}"}}}}"#,
                "a".repeat(MAX_WORKSPACES_JSON)
            );
            write_index(&root.join("workspaces.json"), &huge, 0o600);
            let history = History::spawn(Some(root), uid);
            assert!(
                history.workspaces().lock().unwrap().is_empty(),
                "an oversized index is rejected"
            );
        }
        {
            let (_dir, root, uid) = private_root();
            let mut entries = BTreeMap::new();
            for index in 0..WORKSPACE_CAP + 8 {
                entries.insert(
                    format!("w{index:04}"),
                    (PathBuf::from(format!("/tmp/w{index}")), "label".to_owned()),
                );
            }
            let body = workspaces_json(&entries, None);
            write_index(&root.join("workspaces.json"), &body, 0o600);
            let history = History::spawn(Some(root), uid);
            let workspaces = history.workspaces();
            let loaded = workspaces.lock().unwrap();
            assert_eq!(loaded.len(), WORKSPACE_CAP);
            assert!(loaded.contains_key("w0000"));
            assert!(!loaded.contains_key(&format!("w{:04}", WORKSPACE_CAP + 7)));
        }
    }

    fn cursor(operation: Operation, key: Option<&str>, agent: Option<&str>) -> Cursor {
        Cursor {
            operation,
            key: key.map(str::to_owned),
            source: None,
            agent: agent.map(str::to_owned),
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            from: 120,
            to: 240,
            prefix: (0, 0),
            floor: 0,
            limit: 60,
            position: None,
            history: None,
        }
    }

    #[test]
    fn cursor_table_rejects_foreign_tokens_without_consuming_them() {
        let mut cursors = Cursors::new("run1".into());
        let token = cursors
            .insert(cursor(Operation::History, Some("k"), Some("reviewer")))
            .expect("a token");
        assert!(token.starts_with("run1-"));
        assert_eq!(token.len(), "run1-".len() + 32);
        let suffix = token
            .strip_prefix("run1-")
            .expect("the token carries its instance");
        let binding = Binding {
            operation: Operation::History,
            key: Some("k"),
            source: None,
            agent: Some("reviewer"),
            controller: None,
            instance: None,
            worker: None,
            kind: None,
        };
        assert_eq!(
            cursors.take(&format!("run2-{suffix}"), &binding),
            Err(HistoryError::ForeignCursor)
        );
        assert_eq!(
            cursors.take(suffix, &binding),
            Err(HistoryError::ForeignCursor),
            "a token without an instance prefix is foreign"
        );
        for wrong in [
            Binding {
                key: Some("other"),
                ..binding
            },
            Binding {
                agent: Some("other"),
                ..binding
            },
            Binding {
                operation: Operation::Events,
                ..binding
            },
        ] {
            assert_eq!(
                cursors.take(&token, &wrong),
                Err(HistoryError::ForeignCursor)
            );
        }
        let taken = cursors.take(&token, &binding).expect("the token is valid");
        assert_eq!(taken.agent.as_deref(), Some("reviewer"));
        assert_eq!(
            cursors.take(&token, &binding),
            Err(HistoryError::ExpiredCursor)
        );
    }

    #[test]
    fn cursor_table_binds_event_filters_and_prefixes() {
        let mut cursors = Cursors::new("run1".into());
        let mut event = cursor(Operation::Events, Some("k"), None);
        event.instance = Some("agent1".into());
        event.worker = Some(2);
        event.kind = Some("turn_ended".into());
        let token = cursors.insert(event).expect("a token");
        assert!(
            token.starts_with("run1-"),
            "the token prefix is the shared daemon instance"
        );
        let binding = Binding {
            operation: Operation::Events,
            key: Some("k"),
            source: None,
            agent: None,
            controller: None,
            instance: Some("agent1"),
            worker: Some(2),
            kind: Some("turn_ended"),
        };
        let suffix = token
            .strip_prefix("run1-")
            .expect("the token carries its instance");
        assert_eq!(
            cursors.take(&format!("run2-{suffix}"), &binding),
            Err(HistoryError::ForeignCursor),
            "a foreign instance prefix stays foreign with equal filters"
        );
        for wrong in [
            Binding {
                instance: Some("agent2"),
                ..binding
            },
            Binding {
                worker: Some(3),
                ..binding
            },
            Binding {
                kind: Some("permission_ended"),
                ..binding
            },
        ] {
            assert_eq!(
                cursors.take(&token, &wrong),
                Err(HistoryError::ForeignCursor)
            );
        }
        let taken = cursors
            .take(&token, &binding)
            .expect("the token survives mismatched event filters");
        assert_eq!(taken.instance.as_deref(), Some("agent1"));
        assert_eq!(taken.worker, Some(2));
        assert_eq!(taken.kind.as_deref(), Some("turn_ended"));
        assert_eq!(
            cursors.take(&token, &binding),
            Err(HistoryError::ExpiredCursor)
        );
    }

    #[test]
    fn cursor_table_evicts_the_oldest_token() {
        let mut cursors = Cursors::new("run1".into());
        let binding = Binding {
            operation: Operation::History,
            key: Some("k"),
            source: None,
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
        };
        let mut tokens = Vec::new();
        for _ in 0..CURSOR_CAP {
            tokens.push(
                cursors
                    .insert(cursor(Operation::History, Some("k"), None))
                    .expect("a token"),
            );
        }
        let oldest = tokens.remove(0);
        let newest = cursors
            .insert(cursor(Operation::History, Some("k"), None))
            .expect("a token");
        assert_eq!(
            cursors.take(&oldest, &binding),
            Err(HistoryError::ExpiredCursor)
        );
        assert!(cursors.take(&newest, &binding).is_ok());
    }

    #[test]
    fn cursor_table_keeps_every_entry_when_entropy_fails() {
        let mut cursors = Cursors::new("run1".into());
        let binding = Binding {
            operation: Operation::History,
            key: Some("k"),
            source: None,
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
        };
        let mut tokens = Vec::new();
        for _ in 0..CURSOR_CAP {
            tokens.push(
                cursors
                    .insert(cursor(Operation::History, Some("k"), None))
                    .expect("a token"),
            );
        }
        assert_eq!(
            cursors.store(None, cursor(Operation::History, Some("k"), None)),
            None,
            "no token is created when entropy is unavailable"
        );
        assert_eq!(
            cursors.order.len(),
            CURSOR_CAP,
            "the failed insert evicted nothing"
        );
        assert_eq!(cursors.table.len(), CURSOR_CAP);
        for token in &tokens {
            assert!(
                cursors.take(token, &binding).is_ok(),
                "every pre-existing entry is still consumable"
            );
        }
    }

    pub(crate) fn minute_time(minute: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(minute * 60)
    }

    fn histogram(count: u64, sum_ms: f64, hot: usize) -> Hist {
        let mut out = Hist {
            buckets: [0; 16],
            count,
            sum_ms,
        };
        out.buckets[hot] = count;
        out
    }

    pub(crate) fn minute_record(minute: u64, partition: Partition, turns: u64) -> Record {
        Record::Minute {
            minute,
            partition,
            body: Box::new(MinuteBody {
                source: Some("peer".into()),
                turns,
                ..MinuteBody::default()
            }),
        }
    }

    #[test]
    fn records_round_trip_and_query_merges_sources() {
        let (dir, history) = temp_history();
        let work = dir.path().join("work");
        fs::create_dir_all(&work).unwrap();
        history.register("wkey", &work, "own/acporter");
        drain(&history);
        assert!(history.workspaces().lock().unwrap().contains_key("wkey"));
        let base = now_minute() - 300;
        assert!(history.submit(Record::Start {
            at: minute_time(base - 10)
        }));
        let mut peer = MinuteBody {
            source: Some("peer".into()),
            turns: 3,
            cold: histogram(2, 30.0, 4),
            ..MinuteBody::default()
        };
        peer.outcomes.insert("end_turn".into(), 3);
        let other = MinuteBody {
            source: Some("other".into()),
            turns: 4,
            cold: histogram(1, 50.0, 4),
            ..MinuteBody::default()
        };
        let partition = Partition::Workspace("wkey".into());
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: Box::new(peer)
        }));
        assert!(history.submit(Record::Minute {
            minute: base + 1,
            partition: partition.clone(),
            body: Box::new(other)
        }));
        assert!(history.submit(Record::Finding {
            at: minute_time(base) + Duration::from_secs(30),
            partition: partition.clone(),
            finding: Finding {
                detector: "collector".into(),
                rule: "test".into(),
                severity: "warning",
                source: Some("peer".into()),
                agent: Some("z-review-general".into()),
                controller: Some("main".into()),
                evidence: BTreeMap::from([("hits".into(), 3)]),
                worker_ref: None,
            },
        }));
        drain(&history);

        let page = history
            .query(Query::First {
                partition: partition.clone(),
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 2),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.key.as_deref(), Some("wkey"));
        assert_eq!(page.label.as_deref(), Some("own/acporter"));
        assert_eq!(page.rows.len(), 2);
        let Row::Data {
            minute,
            source,
            body,
            ..
        } = &page.rows[0]
        else {
            panic!("data row expected")
        };
        assert_eq!(*minute, base + 1);
        assert_eq!(source.as_deref(), None);
        assert_eq!(body.turns, 4);
        assert_eq!(body.cold.count, 1);
        let Row::Data { minute, body, .. } = &page.rows[1] else {
            panic!("data row expected")
        };
        assert_eq!(*minute, base);
        assert_eq!(body.turns, 3);
        assert_eq!(body.cold.count, 2);
        assert_eq!(body.cold.buckets[4], 2);
        assert!((body.cold.sum_ms - 30.0).abs() < 1e-9);
        assert_eq!(page.findings.len(), 1);
        assert_eq!(page.findings[0].finding.rule, "test");
        assert_eq!(page.findings[0].workspace.as_deref(), Some("wkey"));
        assert_eq!(page.findings[0].at, base * 60 + 30);

        let filtered = history
            .query(Query::First {
                partition,
                source: Some("peer".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 2),
                limit: None,
            })
            .unwrap();
        let Row::Data { source, body, .. } = &filtered.rows[1] else {
            panic!("data row expected")
        };
        assert_eq!(source.as_deref(), Some("peer"));
        assert_eq!(body.turns, 3);
        assert_eq!(body.outcomes["end_turn"], 3);
    }

    #[test]
    fn truncated_tail_is_dropped_and_marked() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        for offset in 0..3u64 {
            history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody {
                    turns: offset,
                    ..MinuteBody::default()
                }),
            });
        }
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry/daemon")
            .join(segment_name(base / 60));
        let bytes = fs::read(&segment).unwrap();
        assert_eq!(bytes.last(), Some(&b'\n'));
        drop(history);
        write_private_file(&segment, &bytes[..bytes.len() - 10]);
        let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 3),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 3);
        let raw = String::from_utf8_lossy(&fs::read(&segment).unwrap_or_default()).into_owned();
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "truncated",
                    ..
                }
            ),
            "rows: {:?}\nfile: {raw}",
            page.rows
        );
        let Row::Data { body, .. } = &page.rows[1] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 1);
        let Row::Data { body, .. } = &page.rows[2] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 0);
        assert_eq!(fs::read(&segment).unwrap().last(), Some(&b'\n'));
    }

    #[test]
    fn truncated_tail_uses_the_record_unit_and_segment_hour() {
        let base = (now_minute() / 60 - 1) * 60;
        let minute = base + 8;
        let seconds = minute * 60 + 37;
        for (tail, expected) in [
            (format!("f {seconds} {{"), minute..minute + 1),
            (format!("s {seconds} {{"), minute..minute + 1),
            (format!("g {minute} {}", minute + 1), minute..minute + 1),
            (format!("m {minute}"), base..base + 60),
            (format!("m {} {{", base + 60), base..base + 60),
            (format!("unknown {minute} {{"), base..base + 60),
        ] {
            let (dir, history) = temp_history();
            let root = dir.path().join("telemetry");
            let segment = root.join("daemon").join(segment_name(base / 60));
            drop(history);
            write_private_file(&segment, tail.as_bytes());
            let history = History::spawn(Some(root), uid_of(dir.path()));
            let page = history
                .query(Query::First {
                    partition: Partition::Daemon,
                    source: None,
                    agent: None,
                    controller: None,
                    from: Some(base),
                    to: Some(base + 60),
                    limit: None,
                })
                .unwrap();
            let gaps = page.rows.iter().rev().filter_map(|row| match row {
                Row::Gap {
                    minute,
                    reason: "truncated",
                } => Some(*minute),
                _ => None,
            });
            assert_eq!(
                gaps.collect::<Vec<_>>(),
                expected.collect::<Vec<_>>(),
                "{tail}"
            );
        }
    }

    #[test]
    fn prune_removes_expired_then_oldest_segments_until_under_cap() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let hour = now_unix_secs() / 3600;
        let old = hour - RETENTION_DAYS * 24 - 1;
        let first = hour - 3;
        let second = hour - 2;
        let fresh = hour - 1;
        for name in ["daemon", "w-a", "w-b", "w-c"] {
            DirBuilder::new()
                .mode(0o700)
                .recursive(true)
                .create(root.join(name))
                .unwrap();
        }
        write_private_file(
            &root.join("daemon").join(segment_name(old)),
            b"s 1 {\"v\":1}\n",
        );
        let file = create_private_file(&root.join("w-a").join(segment_name(first)));
        file.set_len(33 << 20).unwrap();
        let file = create_private_file(&root.join("w-b").join(segment_name(second)));
        file.set_len(33 << 20).unwrap();
        write_private_file(
            &root.join("w-c").join(segment_name(fresh)),
            b"m 1 {\"v\":1}\n",
        );
        let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
        drain(&history);
        assert!(!root.join("daemon").join(segment_name(old)).exists());
        assert!(!root.join("w-a").join(segment_name(first)).exists());
        assert!(root.join("w-b").join(segment_name(second)).exists());
        assert!(root.join("w-c").join(segment_name(fresh)).exists());
        let health = history.health();
        assert_eq!(health.state, "ok");
        assert!(health.retained_bytes <= RETENTION_BYTES);
        history.prune();
        drain(&history);
        assert!(root.join("w-b").join(segment_name(second)).exists());
        assert!(history.health().retained_bytes <= RETENTION_BYTES);
    }

    #[test]
    fn unavailable_when_the_path_is_a_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocker");
        fs::write(&path, b"x").unwrap();
        let history = History::spawn(Some(path), uid_of(dir.path()));
        let health = history.health();
        assert_eq!(health.state, "unavailable");
        assert!(health.last_error.is_some());
        assert!(!history.submit(Record::Start {
            at: SystemTime::now()
        }));
        assert_eq!(
            history.query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: None,
                to: None,
                limit: None,
            }),
            Err(HistoryError::Unavailable)
        );
    }

    #[test]
    fn write_loss_becomes_a_gap_and_a_finding() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        let body = |turns: u64| {
            Box::new(MinuteBody {
                source: Some("peer".into()),
                turns,
                ..MinuteBody::default()
            })
        };
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: body(1)
        }));
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry")
            .join("w-w1")
            .join(segment_name(base / 60));
        fs::remove_file(&segment).unwrap();
        fs::create_dir(&segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 1,
            partition: partition.clone(),
            body: body(2)
        }));
        assert!(history.submit(Record::Minute {
            minute: base + 2,
            partition: partition.clone(),
            body: body(3)
        }));
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        fs::remove_dir(&segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 3,
            partition: partition.clone(),
            body: body(4)
        }));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: partition.clone(),
                source: Some("peer".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 4),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 4);
        let Row::Data { body, .. } = &page.rows[0] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 4);
        assert!(
            matches!(
                &page.rows[1],
                Row::Gap {
                    reason: "storage",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
        assert!(matches!(
            &page.rows[2],
            Row::Gap {
                reason: "storage",
                ..
            }
        ));
        assert!(
            matches!(
                &page.rows[3],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
        assert_eq!(history.health().state, "ok");
        assert_eq!(page.findings.len(), 1);
        assert_eq!(page.findings[0].finding.rule, "history_lost");
        assert!(page.findings[0].finding.evidence["records"] >= 2);
        assert_eq!(page.findings[0].finding.severity, "warning");
        assert_eq!(page.findings[0].workspace.as_deref(), Some("w1"));
        assert_eq!(page.findings[0].at, unix_seconds(minute_time(base + 1)));
    }

    #[test]
    fn repeated_and_sparse_write_losses_report_bounded_ranges() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        let record = |minute| Record::Minute {
            minute,
            partition: partition.clone(),
            body: Box::default(),
        };
        assert!(history.submit(record(base)));
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry/w-w1")
            .join(segment_name(base / 60));
        fs::remove_file(&segment).unwrap();
        fs::create_dir(&segment).unwrap();

        let lost = (0..=super::super::LOSS_RANGE_CAP as u64).map(|offset| base + 1 + offset * 3);
        for minute in lost.clone() {
            for _ in 0..3 {
                assert!(history.submit(Record::Finding {
                    at: minute_time(minute),
                    partition: partition.clone(),
                    finding: Finding {
                        detector: "collector".into(),
                        rule: "fixture".into(),
                        severity: "warning",
                        source: None,
                        agent: None,
                        controller: None,
                        evidence: BTreeMap::new(),
                        worker_ref: None,
                    },
                }));
            }
        }
        drain(&history);
        assert_eq!(history.health().state, "degraded");

        fs::remove_dir(&segment).unwrap();
        assert!(history.submit(record(base + 59)));
        let page = history
            .query(Query::First {
                partition,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 60),
                limit: None,
            })
            .unwrap();
        assert_eq!(history.health().state, "ok");
        assert_eq!(page.findings.len(), 1);
        assert_eq!(page.findings[0].finding.rule, "history_lost");
        assert_eq!(
            page.findings[0].finding.evidence["records"],
            lost.clone().count() as i64 * 3,
        );
        for minute in lost {
            assert!(page.rows.contains(&Row::Gap {
                minute,
                reason: "storage",
            }));
        }
        assert!(
            matches!(page.rows.first(), Some(Row::Data { minute, .. }) if *minute == base + 59)
        );
    }

    #[test]
    fn collector_loss_report_writes_gap_before_finding_and_survives_a_blocked_segment() {
        let (dir, history) = temp_history();
        let root = dir.path().join("telemetry");
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: Box::default(),
        }));
        drain(&history);
        let segment = root.join("w-w1").join(segment_name(base / 60));
        fs::remove_file(&segment).unwrap();
        fs::create_dir(&segment).unwrap();

        let reported_at = SystemTime::now();
        let records = 9;
        assert!(
            history
                .submit_loss(LossRange {
                    partition: partition.clone(),
                    from: base + 1,
                    to: base + 3,
                    records,
                    gap_written: false,
                    reported_at: Some(reported_at),
                })
                .is_ok()
        );
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        let blocked = history
            .query(Query::First {
                partition: partition.clone(),
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(now_minute() + 1),
                limit: Some(360),
            })
            .unwrap();
        assert!(
            blocked
                .findings
                .iter()
                .all(|entry| entry.finding.rule != "history_lost"),
            "no loss finding precedes its gap: {:?}",
            blocked.findings
        );

        fs::remove_dir(&segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 3,
            partition: partition.clone(),
            body: Box::default(),
        }));
        drain(&history);
        assert_eq!(history.health().state, "ok");

        let uid = uid_of(dir.path());
        drop(history);
        let reopened = History::spawn(Some(root), uid);
        let page = reopened
            .query(Query::First {
                partition,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(now_minute() + 1),
                limit: Some(360),
            })
            .unwrap();
        let storage_gaps: Vec<u64> = page
            .rows
            .iter()
            .filter_map(|row| match row {
                Row::Gap {
                    minute,
                    reason: "storage",
                } if *minute > base && *minute < base + 3 => Some(*minute),
                _ => None,
            })
            .collect();
        assert_eq!(storage_gaps, vec![base + 2, base + 1]);
        let loss_findings: Vec<_> = page
            .findings
            .iter()
            .filter(|entry| entry.finding.rule == "history_lost")
            .collect();
        assert_eq!(loss_findings.len(), 1);
        assert_eq!(loss_findings[0].finding.evidence["records"], records as i64);
        assert_eq!(loss_findings[0].finding.severity, "warning");
        assert_eq!(loss_findings[0].at, unix_seconds(reported_at));
        let persisted = fs::read_to_string(&segment).unwrap();
        assert_eq!(
            persisted
                .lines()
                .filter(|line| line.starts_with("g "))
                .count(),
            1,
            "one persisted gap record covers the lost range"
        );
    }

    #[test]
    fn late_same_extent_loss_keeps_a_durable_gap_written_marker() {
        let (dir, history) = temp_history();
        let root = dir.path().join("telemetry");
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: Box::default(),
        }));
        drain(&history);
        let gap_segment = root.join("w-w1").join(segment_name(base / 60));
        let finding_segment = root.join("w-w1").join(segment_name(now_minute() / 60));
        fs::create_dir(&finding_segment).unwrap();
        let gap_lines = || {
            fs::read_to_string(&gap_segment)
                .unwrap()
                .lines()
                .filter(|line| line.starts_with("g "))
                .count()
        };
        let report = |records| LossRange {
            partition: partition.clone(),
            from: base + 1,
            to: base + 3,
            records,
            gap_written: false,
            reported_at: None,
        };

        assert!(history.submit_loss(report(4)).is_ok());
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        assert_eq!(gap_lines(), 1);

        assert!(history.submit_loss(report(5)).is_ok());
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        assert_eq!(
            gap_lines(),
            1,
            "a late same-extent loss does not rewrite the gap"
        );

        assert!(
            history
                .submit_loss(LossRange {
                    partition: partition.clone(),
                    from: base + 3,
                    to: base + 5,
                    records: 2,
                    gap_written: false,
                    reported_at: None,
                })
                .is_ok()
        );
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        assert_eq!(gap_lines(), 2, "an extent growth rewrites the gap");

        fs::remove_dir(&finding_segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 3,
            partition: partition.clone(),
            body: Box::default(),
        }));
        drain(&history);
        assert_eq!(history.health().state, "ok");
        assert_eq!(gap_lines(), 2);
        let page = history
            .query(Query::First {
                partition: partition.clone(),
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(now_minute() + 1),
                limit: Some(360),
            })
            .unwrap();
        let loss: Vec<_> = page
            .findings
            .iter()
            .filter(|entry| entry.finding.rule == "history_lost")
            .collect();
        assert_eq!(loss.len(), 1);
        assert_eq!(loss[0].finding.evidence["records"], 11);
    }

    #[test]
    fn cursor_is_bound_to_scope_filter_and_retention() {
        let (dir, history) = temp_history();
        let base = (now_unix_secs() / 3600 - 5) * 60;
        for offset in 0..120u64 {
            history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody::default()),
            });
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 120),
                limit: Some(60),
            })
            .unwrap();
        assert_eq!(first.from, base + 60);
        assert_eq!(first.rows.len(), 60);
        let token = first.cursor.clone().expect("cursor expected");
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: Some("elsewhere".into()),
                source: None,
                agent: None,
                controller: None
            }),
            Err(HistoryError::ForeignCursor)
        );
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: None,
                source: Some("peer".into()),
                agent: None,
                controller: None
            }),
            Err(HistoryError::ForeignCursor)
        );
        fs::remove_file(
            dir.path()
                .join("telemetry/daemon")
                .join(segment_name(base / 60)),
        )
        .unwrap();
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: None,
                source: None,
                agent: None,
                controller: None
            }),
            Err(HistoryError::ExpiredCursor)
        );
        assert_eq!(
            history.query(Query::Next {
                cursor: token,
                cwd_key: None,
                source: None,
                agent: None,
                controller: None
            }),
            Err(HistoryError::ExpiredCursor)
        );
        assert!(
            history
                .query(Query::First {
                    partition: Partition::Daemon,
                    source: None,
                    agent: None,
                    controller: None,
                    from: Some(base + 60),
                    to: Some(base + 120),
                    limit: Some(60),
                })
                .is_ok()
        );
    }

    #[test]
    fn zero_gap_and_uncovered_states() {
        let (dir, history) = temp_history();
        let base = now_minute() - 100;
        let work = dir.path().join("work");
        fs::create_dir_all(&work).unwrap();
        history.register("wkey", &work, "own/acporter");
        drain(&history);
        assert!(history.submit(Record::Start {
            at: minute_time(base - 40)
        }));
        for minute in [base, base + 1] {
            history.submit(Record::Minute {
                minute,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody::default()),
            });
        }
        assert!(history.submit(Record::Gap {
            from: base + 2,
            to: base + 5,
            partition: Partition::Daemon,
            reason: "storage",
        }));
        assert!(history.submit(minute_record(
            base - 10,
            Partition::Workspace("wkey".into()),
            2
        )));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Workspace("wkey".into()),
                source: None,
                agent: None,
                controller: None,
                from: Some(base - 50),
                to: Some(base + 6),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 56);
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
        for row in &page.rows[1..4] {
            assert!(
                matches!(
                    row,
                    Row::Gap {
                        reason: "storage",
                        ..
                    }
                ),
                "rows: {:?}",
                page.rows
            );
        }
        assert!(matches!(&page.rows[4], Row::Zero { .. }));
        assert!(matches!(&page.rows[5], Row::Zero { .. }));
        assert!(matches!(
            &page.rows[10],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ));
        let Row::Data { body, .. } = &page.rows[15] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 2);
        assert!(matches!(
            &page.rows[55],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ));
        let now = now_minute();
        let current = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(now),
                to: Some(now + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(&current.rows[0], Row::Zero { .. }),
            "rows: {:?}",
            current.rows
        );
    }

    #[test]
    fn cursor_is_consumed_by_a_valid_page() {
        let (_dir, history) = temp_history();
        let base = (now_unix_secs() / 3600 - 5) * 60;
        for offset in 0..90u64 {
            history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody::default()),
            });
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 90),
                limit: Some(30),
            })
            .unwrap();
        assert_eq!(first.from, base + 60);
        let token = first.cursor.clone().expect("cursor expected");
        let second = history
            .query(Query::Next {
                cursor: token.clone(),
                cwd_key: None,
                source: None,
                agent: None,
                controller: None,
            })
            .unwrap();
        assert_eq!(second.from, base + 30);
        assert!(second.cursor.is_some());
        assert_eq!(
            history.query(Query::Next {
                cursor: token,
                cwd_key: None,
                source: None,
                agent: None,
                controller: None
            }),
            Err(HistoryError::ExpiredCursor)
        );
        let last_token = second.cursor.expect("cursor expected");
        let final_page = history
            .query(Query::Next {
                cursor: last_token.clone(),
                cwd_key: None,
                source: None,
                agent: None,
                controller: None,
            })
            .unwrap();
        assert_eq!(final_page.from, base);
        assert!(final_page.cursor.is_none());
        assert_eq!(
            history.query(Query::Next {
                cursor: last_token,
                cwd_key: None,
                source: None,
                agent: None,
                controller: None
            }),
            Err(HistoryError::ExpiredCursor)
        );
    }

    #[test]
    fn write_errors_are_preserved_in_health() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        let body = |turns: u64| {
            Box::new(MinuteBody {
                source: Some("peer".into()),
                turns,
                ..MinuteBody::default()
            })
        };
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: body(1)
        }));
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry")
            .join("w-w1")
            .join(segment_name(base / 60));
        fs::remove_file(&segment).unwrap();
        fs::create_dir(&segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 1,
            partition: partition.clone(),
            body: body(2)
        }));
        drain(&history);
        let health = history.health();
        assert_eq!(health.state, "degraded");
        let message = health.last_error.expect("error expected");
        assert!(
            message.contains("not a regular file"),
            "last_error: {message}"
        );
        assert!(history.submit(Record::Minute {
            minute: base + 60,
            partition: partition.clone(),
            body: body(3)
        }));
        drain(&history);
        let message = history.health().last_error.expect("error expected");
        assert!(
            message.contains("writing a history coverage gap failed"),
            "last_error: {message}"
        );
        fs::remove_dir(&segment).unwrap();
        assert!(history.submit(Record::Minute {
            minute: base + 61,
            partition: partition.clone(),
            body: body(4)
        }));
        drain(&history);
        assert_eq!(history.health().state, "ok");

        // A failed Start records no pending loss; the next success still recovers.
        let daemon_segment = dir
            .path()
            .join("telemetry/daemon")
            .join(segment_name(now_unix_secs() / 3600));
        fs::remove_file(&daemon_segment).unwrap();
        fs::create_dir(&daemon_segment).unwrap();
        assert!(history.submit(Record::Start {
            at: SystemTime::now()
        }));
        drain(&history);
        let failed = history.health();
        assert_eq!(failed.state, "degraded");
        let previous_error = failed.last_error.expect("error expected");
        fs::remove_dir(&daemon_segment).unwrap();
        assert!(history.submit(Record::Start {
            at: SystemTime::now()
        }));
        drain(&history);
        let recovered = history.health();
        assert_eq!(recovered.state, "ok");
        assert_eq!(
            recovered.last_error.as_deref(),
            Some(previous_error.as_str())
        );
    }

    #[test]
    fn invalid_partitions_and_linked_segments_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let minute = now_minute() - 120;
        let hour = minute / 60;
        let body = |source: &str, turns: u64| {
            format!(
                "m {minute} {}\n",
                MinuteBody {
                    source: Some(source.into()),
                    turns,
                    ..MinuteBody::default()
                }
                .to_record_json()
            )
        };
        let loose = root.join("w-loose");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&loose)
            .unwrap();
        fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(loose.join(segment_name(hour)), body("peer", 7)).unwrap();
        let real = root.join("real");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&real)
            .unwrap();
        fs::write(real.join(segment_name(hour)), body("other", 9)).unwrap();
        symlink(&real, root.join("w-linked")).unwrap();
        let good = root.join("w-good");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&good)
            .unwrap();
        symlink(
            loose.join(segment_name(hour)),
            good.join(segment_name(hour)),
        )
        .unwrap();
        let unsafe_file = root.join("w-unsafe-file");
        DirBuilder::new().mode(0o700).create(&unsafe_file).unwrap();
        let unsafe_segment = unsafe_file.join(segment_name(hour));
        let unsafe_bytes = format!("m {minute} {{\"v\":1,\"sour");
        write_private_file(&unsafe_segment, unsafe_bytes.as_bytes());
        fs::set_permissions(&unsafe_segment, fs::Permissions::from_mode(0o644)).unwrap();
        let empty_unaccepted = root.join("w-empty-unaccepted");
        DirBuilder::new()
            .mode(0o700)
            .create(&empty_unaccepted)
            .unwrap();
        fs::set_permissions(&empty_unaccepted, fs::Permissions::from_mode(0o755)).unwrap();
        let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
        drain(&history);
        for key in ["loose", "linked", "good", "unsafe-file", "empty-unaccepted"] {
            let page = history
                .query(Query::First {
                    partition: Partition::Workspace(key.into()),
                    source: None,
                    agent: None,
                    controller: None,
                    from: Some(minute),
                    to: Some(minute + 1),
                    limit: None,
                })
                .unwrap();
            assert!(
                matches!(
                    &page.rows[0],
                    Row::Gap {
                        reason: "uncovered",
                        ..
                    }
                ),
                "{key}: {:?}",
                page.rows
            );
        }
        assert!(loose.join(segment_name(hour)).exists());
        assert_eq!(fs::read(&unsafe_segment).unwrap(), unsafe_bytes.as_bytes());
        assert_eq!(
            fs::symlink_metadata(&unsafe_segment).unwrap().mode() & 0o777,
            0o644,
            "an unsafe regular segment is refused without chmod or truncation"
        );
        history.prune();
        drain(&history);
        assert!(unsafe_segment.exists(), "prune keeps an unsafe segment");
        assert_eq!(fs::read(&unsafe_segment).unwrap(), unsafe_bytes.as_bytes());
        assert_eq!(
            fs::symlink_metadata(&unsafe_segment).unwrap().mode() & 0o777,
            0o644
        );
        assert!(
            empty_unaccepted.is_dir(),
            "prune keeps an empty unaccepted partition"
        );
        assert_eq!(
            fs::symlink_metadata(&empty_unaccepted).unwrap().mode() & 0o777,
            0o755
        );
    }

    #[test]
    fn partial_first_record_is_marked_and_sparse_files_survive() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let hour = now_unix_secs() / 3600;
        let minute = hour * 60 + 30;
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let mut segment = create_private_file(&daemon.join(segment_name(hour)));
        write!(segment, "m {minute} {{\"v\":1,\"sour").unwrap();
        drop(segment);
        let sparse_dir = root.join("w-sparse");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&sparse_dir)
            .unwrap();
        let sparse = sparse_dir.join(segment_name(hour));
        create_private_file(&sparse).set_len(8192).unwrap();
        let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
        drain(&history);
        assert_eq!(fs::read(&sparse).unwrap().len(), 8192);
        let cut = daemon.join(segment_name(hour));
        let raw = String::from_utf8_lossy(&fs::read(&cut).unwrap()).into_owned();
        assert!(
            raw.ends_with('\n') && raw.lines().all(|line| line.starts_with(['g', 's'])),
            "cut file: {raw}"
        );
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "truncated",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
    }

    #[test]
    fn wrong_version_records_are_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let minute = now_minute() - 120;
        let hour = minute / 60;
        let secs = minute * 60;
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let body = MinuteBody {
            source: Some("peer".into()),
            turns: 5,
            ..MinuteBody::default()
        };
        let stale = body
            .to_record_json()
            .to_string()
            .replace("\"v\":1", "\"v\":2");
        let finding = Finding {
            detector: "collector".into(),
            rule: "lost".into(),
            severity: "warning",
            source: None,
            agent: None,
            controller: None,
            evidence: BTreeMap::from([("records".into(), 1)]),
            worker_ref: None,
        };
        let stale_finding = finding
            .to_record_json()
            .to_string()
            .replace("\"v\":1", "\"v\":2");
        let stale_segment = format!(
            "m {minute} {stale}\ns {secs} {{\"v\":2}}\ng {} {} {{\"v\":2,\"reason\":\"storage\"}}\nf {secs} {stale_finding}\n",
            minute - 5,
            minute - 3
        );
        write_private_file(&daemon.join(segment_name(hour)), stale_segment.as_bytes());
        let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
        let gaps = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute - 5),
                to: Some(minute - 3),
                limit: None,
            })
            .unwrap();
        assert_eq!(gaps.rows.len(), 2);
        for row in &gaps.rows {
            assert!(
                matches!(
                    row,
                    Row::Gap {
                        reason: "uncovered",
                        ..
                    }
                ),
                "rows: {:?}",
                gaps.rows
            );
        }
        let findings_page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute - 30),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        assert!(findings_page.findings.is_empty());
    }

    #[test]
    fn minute_bodies_merge_additively() {
        let mut left = MinuteBody {
            source: Some("a".into()),
            turns: 1,
            prompt_bytes: 10,
            workers_started: 1,
            decisions: [1, 0, 0, 0, 0],
            coverage_labels: 2,
            coverage_tools: 1,
            tools: BTreeMap::from([("read.completed".into(), 1)]),
            ..MinuteBody::default()
        };
        let right = MinuteBody {
            source: Some("b".into()),
            turns: 2,
            prompt_bytes: 5,
            workers_closed: 1,
            decisions: [0, 1, 0, 0, 0],
            coverage_labels: 3,
            coverage_tools: 2,
            tools: BTreeMap::from([("read.completed".into(), 2), ("edit.failed".into(), 1)]),
            ..MinuteBody::default()
        };
        left.merge(&right);
        assert_eq!(left.turns, 3);
        assert_eq!(left.prompt_bytes, 15);
        assert_eq!(left.workers_started, 1);
        assert_eq!(left.workers_closed, 1);
        assert_eq!(left.decisions, [1, 1, 0, 0, 0]);
        assert_eq!(left.coverage_labels, 5);
        assert_eq!(left.coverage_tools, 3);
        assert_eq!(left.tools["read.completed"], 3);
        assert_eq!(left.tools["edit.failed"], 1);
        assert_eq!(left.source.as_deref(), Some("a"), "merge keeps identity");
        assert_eq!(left.agent, None);
        assert_eq!(left.controller, None);
        assert!(!left.overflow);
    }

    #[test]
    fn legacy_rows_report_unavailable_counters_and_filters_merge_exactly() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let partition = Partition::Workspace("w1".into());
        let labeled = MinuteBody {
            source: Some("peer".into()),
            agent: Some("z-review-general".into()),
            controller: Some("main".into()),
            turns: 3,
            prompt_bytes: 42,
            ..MinuteBody::default()
        };
        let overflow = MinuteBody {
            overflow: true,
            turns: 5,
            coverage_labels: 4,
            ..MinuteBody::default()
        };
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: Box::new(labeled)
        }));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: partition.clone(),
            body: Box::new(overflow)
        }));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        }));
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry")
            .join("w-w1")
            .join(segment_name(base / 60));
        let legacy = format!("m {} {{\"v\":1,\"source\":\"peer\",\"turns\":7}}\n", base);
        let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
        file.write_all(legacy.as_bytes()).unwrap();
        drop(file);
        let page = history
            .query(Query::First {
                partition: partition.clone(),
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data {
            source,
            agent,
            controller,
            counters,
            body,
            ..
        } = &page.rows[0]
        else {
            panic!("data row expected")
        };
        assert_eq!(*source, None, "without a filter the labels stay null");
        assert_eq!(*agent, None);
        assert_eq!(*controller, None);
        assert!(
            !*counters,
            "a merged row with a legacy record is unavailable"
        );
        assert_eq!(body.turns, 15, "all records merge without a filter");
        assert_eq!(body.coverage_labels, 4);
        let filtered = history
            .query(Query::First {
                partition: partition.clone(),
                source: Some("peer".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data {
            source,
            agent,
            counters,
            body,
            ..
        } = &filtered.rows[0]
        else {
            panic!("data row expected")
        };
        assert_eq!(source.as_deref(), Some("peer"), "the filter echoes back");
        assert_eq!(*agent, None);
        assert!(!*counters);
        assert_eq!(body.turns, 10, "the overflow record is excluded");
        let by_agent = history
            .query(Query::First {
                partition,
                source: None,
                agent: Some("z-review-general".into()),
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data {
            agent,
            counters,
            body,
            ..
        } = &by_agent.rows[0]
        else {
            panic!("data row expected")
        };
        assert_eq!(agent.as_deref(), Some("z-review-general"));
        assert!(*counters, "a new record alone reports ok");
        assert_eq!(body.turns, 3);
        assert_eq!(body.prompt_bytes, 42);
        let empty = history
            .query(Query::First {
                partition: Partition::Workspace("w1".into()),
                source: Some("other".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert!(matches!(&empty.rows[0], Row::Zero { .. }));
    }

    #[test]
    fn history_cursors_bind_agent_and_controller() {
        let (_dir, history) = temp_history();
        let base = (now_unix_secs() / 3600 - 5) * 60;
        for offset in 0..120u64 {
            history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody::default()),
            });
            history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Workspace("w1".into()),
                body: Box::new(MinuteBody {
                    agent: Some("z-review-general".into()),
                    controller: Some("main".into()),
                    ..MinuteBody::default()
                }),
            });
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: Some("z-review-general".into()),
                controller: Some("main".into()),
                from: Some(base),
                to: Some(base + 120),
                limit: Some(60),
            })
            .unwrap();
        assert_eq!(first.rows.len(), 60);
        let Row::Data { agent, .. } = &first.rows[0] else {
            panic!("data row expected")
        };
        assert_eq!(agent.as_deref(), Some("z-review-general"));
        let token = first.cursor.clone().expect("cursor expected");
        for wrong in [
            (Some("other".into()), Some("main".into())),
            (Some("z-review-general".into()), None),
        ] {
            assert_eq!(
                history.query(Query::Next {
                    cursor: token.clone(),
                    cwd_key: None,
                    source: None,
                    agent: wrong.0,
                    controller: wrong.1,
                }),
                Err(HistoryError::ForeignCursor),
                "a mismatched label filter stays foreign"
            );
        }
        let second = history
            .query(Query::Next {
                cursor: token,
                cwd_key: None,
                source: None,
                agent: Some("z-review-general".into()),
                controller: Some("main".into()),
            })
            .unwrap();
        assert_eq!(
            second.from, base,
            "page two covers the window below page one"
        );
        assert_eq!(second.rows.len(), 60);
    }
}

#[cfg(test)]
mod properties {
    use super::tests::{
        create_private_file, drain, minute_record, minute_time, private_root, temp_history, uid_of,
        write_private_file,
    };
    use super::*;
    use ephyra::{Config, Source, check};
    use std::collections::{BTreeMap, BTreeSet};

    /// 0 to 12 ranges of at most seven minutes over three partitions.
    fn ranges(g: &mut Source) -> Vec<(Partition, u64, u64)> {
        let count: usize = g.int(0..=12);
        (0..count)
            .map(|_| {
                let partition = match g.index(3) {
                    0 => Partition::Daemon,
                    1 => Partition::Workspace(String::new()),
                    _ => Partition::Workspace("w".to_owned()),
                };
                let from: u64 = g.int(0..=20);
                (partition, from, g.int(from..=from + 6))
            })
            .collect()
    }

    fn covered(ranges: &[(Partition, u64, u64)]) -> BTreeMap<Partition, BTreeSet<u64>> {
        let mut set: BTreeMap<Partition, BTreeSet<u64>> = BTreeMap::new();
        for (partition, from, to) in ranges {
            set.entry(partition.clone()).or_default().extend(*from..*to);
        }
        set
    }

    /// Coalescing merges overlapping ranges and never changes which
    /// minutes each partition covers.
    #[test]
    fn coalescing_changes_shape_but_never_coverage() {
        let report = check(&Config::default().tests(300), ranges, |ranges| {
            let merged = coalesce(ranges.clone());
            assert!(merged.len() <= ranges.len());
            assert!(
                merged
                    .windows(2)
                    .all(|pair| pair[0].0 < pair[1].0 || pair[0].2 < pair[1].1),
                "merged ranges stay sorted and disjoint"
            );
            assert_eq!(covered(&merged), covered(&ranges));
        });
        report.assert_passed();
    }

    #[test]
    fn finding_worker_ref_round_trips_and_rejects_malformed() {
        let hex = "a".repeat(32);
        let finding = Finding {
            detector: "runtime".into(),
            rule: "unexpected_exit".into(),
            severity: "warning",
            source: Some("peer".into()),
            agent: None,
            controller: None,
            evidence: BTreeMap::from([("worker".into(), 3)]),
            worker_ref: Some(WorkerRef {
                instance: hex.clone(),
                id: 3,
            }),
        };
        let json = finding.to_record_json();
        assert_eq!(json["workerRef"], json!({"instance": hex, "id": 3}));
        assert_eq!(Finding::parse(&json), Some(finding.clone()));
        let mut bare = json.clone();
        bare.as_object_mut()
            .expect("the record is an object")
            .remove("workerRef");
        let mut unattributed = finding.clone();
        unattributed.worker_ref = None;
        assert_eq!(Finding::parse(&bare), Some(unattributed.clone()));
        let mut nulled = bare.clone();
        nulled["workerRef"] = Value::Null;
        assert_eq!(Finding::parse(&nulled), Some(unattributed));
        for (instance, id) in [("", 3u64), ("bad\ninstance", 3), (hex.as_str(), 0)] {
            let mut broken = bare.clone();
            broken["workerRef"] = json!({"instance": instance, "id": id});
            assert!(
                Finding::parse(&broken).is_none(),
                "a malformed reference rejects the record: {instance}:{id}"
            );
        }
        let mut missing_id = bare.clone();
        missing_id["workerRef"] = json!({"instance": hex});
        assert!(Finding::parse(&missing_id).is_none());
        let mut string_ref = bare;
        string_ref["workerRef"] = json!("worker 3");
        assert!(Finding::parse(&string_ref).is_none());
    }

    fn dense_finding(minute: u64, partition: Partition, tag: usize, size: usize) -> Record {
        Record::Finding {
            at: minute_time(minute) + Duration::from_secs(30),
            partition,
            finding: Finding {
                detector: "collector".into(),
                rule: format!("dense_{tag}_{}", "x".repeat(size)),
                severity: "warning",
                source: None,
                agent: None,
                controller: None,
                evidence: BTreeMap::from([("hits".into(), tag as i64)]),
                worker_ref: None,
            },
        }
    }

    /// The bytes a page accounts as the walk sizes them.
    fn accounted(page: &Page) -> usize {
        let mut used = super::super::history_fixed_bytes(
            page.key.as_deref(),
            page.label.as_deref(),
            page.from,
            page.to,
            &"0".repeat(32),
        );
        for row in &page.rows {
            used += crate::ipc::page_bytes(&super::super::row_json(row).to_string());
        }
        for entry in &page.findings {
            used += crate::ipc::page_bytes(&super::super::finding_json(entry, None).to_string());
        }
        used
    }

    fn next_page(history: &History, token: String) -> Page {
        history
            .query(Query::Next {
                cursor: token,
                cwd_key: None,
                source: None,
                agent: None,
                controller: None,
            })
            .expect("a continuation page")
    }

    fn minute_of(page: &Page, index: usize) -> u64 {
        match &page.rows[index] {
            Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => *minute,
        }
    }

    #[test]
    fn dense_minute_splits_into_finding_chunks_that_repeat_only_its_row() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        for tag in 0..6usize {
            assert!(history.submit(dense_finding(base, Partition::Daemon, tag, 90_000)));
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base - 10),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert_eq!(first.rows.len(), 1, "a dense page carries only its row");
        assert_eq!(minute_of(&first, 0), base);
        assert!(!first.findings.is_empty());
        assert!(first.findings.len() < 6, "the dense minute splits");
        let mut seen: Vec<i64> = first
            .findings
            .iter()
            .map(|entry| entry.finding.evidence["hits"])
            .collect();
        assert!(accounted(&first) <= crate::ipc::page_budget());
        let mut pages = 1;
        assert!(first.cursor.is_some(), "a dense split continues");
        let mut token = first.cursor.clone();
        while let Some(cursor) = token {
            let page = next_page(&history, cursor);
            if !page.findings.is_empty() {
                assert_eq!(
                    page.rows.len(),
                    1,
                    "continuations repeat only the split row"
                );
                assert_eq!(minute_of(&page, 0), base);
            }
            assert!(accounted(&page) <= crate::ipc::page_budget());
            seen.extend(
                page.findings
                    .iter()
                    .map(|entry| entry.finding.evidence["hits"]),
            );
            pages += 1;
            token = page.cursor;
        }
        seen.sort();
        assert_eq!(
            seen,
            vec![0, 1, 2, 3, 4, 5],
            "each finding appears exactly once"
        );
        assert!(pages >= 2, "the dense minute spanned {pages} pages");
    }

    #[test]
    fn dense_first_minute_after_fixed_wrapper_accounting_continues() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        assert!(history.submit(heartbeat_record(base, 1)));
        drain(&history);
        let row_page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let row_cost =
            crate::ipc::page_bytes(&super::super::row_json(&row_page.rows[0]).to_string());
        let used =
            super::super::history_fixed_bytes(None, None, base, base + 1, history.instance());
        let budget = crate::ipc::page_budget();
        assert!(used + row_cost < budget);
        let findings_total = budget - 1 - row_cost;
        let first_cost = findings_total / 2;
        let second_cost = findings_total - first_cost;
        let probe = match dense_finding(base, Partition::Daemon, 1, 0) {
            Record::Finding {
                at, mut finding, ..
            } => {
                finding.evidence.insert("hits".into(), 1);
                let entry = PageFinding {
                    finding,
                    at: unix_seconds(at),
                    workspace: None,
                };
                crate::ipc::page_bytes(&super::super::finding_json(&entry, None).to_string())
            }
            _ => unreachable!("dense_finding returns a finding"),
        };
        assert!(probe < first_cost && probe < second_cost);
        assert!(history.submit(dense_finding(
            base,
            Partition::Daemon,
            1,
            first_cost - probe
        )));
        assert!(history.submit(dense_finding(
            base,
            Partition::Daemon,
            2,
            second_cost - probe
        )));
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert_eq!(first.rows.len(), 1, "the dense minute keeps its row");
        assert!(!first.findings.is_empty(), "dense mode emits progress");
        let mut seen: Vec<i64> = first
            .findings
            .iter()
            .map(|entry| entry.finding.evidence["hits"])
            .collect();
        assert!(accounted(&first) <= budget);
        assert!(first.cursor.is_some(), "the dense minute continues");
        let mut token = first.cursor;
        let mut pages = 1;
        while let Some(cursor) = token {
            let page = next_page(&history, cursor);
            assert!(accounted(&page) <= budget);
            if !page.findings.is_empty() {
                assert_eq!(page.rows.len(), 1);
                assert_eq!(minute_of(&page, 0), base);
            }
            seen.extend(
                page.findings
                    .iter()
                    .map(|entry| entry.finding.evidence["hits"]),
            );
            pages += 1;
            token = page.cursor;
        }
        seen.sort();
        assert_eq!(seen, vec![1, 2]);
        assert!(pages >= 2, "the near-budget minute spanned {pages} pages");
    }

    #[test]
    fn dense_chunk_skips_unfit_findings_without_exceeding_budget_or_stranding() {
        let costs = [60usize, 15, 5];
        let mut cost = |idx: usize| costs[idx];
        let (chunk, with_row, consumed) = dense_chunk_indices(100, 70, 20, &[0, 1, 2], &mut cost);
        assert_eq!(chunk, vec![1]);
        assert!(!with_row);
        assert_eq!(consumed, 2, "the skipped and emitted findings both advance");
        assert!(70 + costs[chunk[0]] <= 100);
        let unfit = [60usize, 70];
        let mut cost = |idx: usize| unfit[idx];
        let (chunk, with_row, consumed) = dense_chunk_indices(100, 70, 20, &[0, 1], &mut cost);
        assert!(chunk.is_empty());
        assert!(with_row);
        assert_eq!(consumed, 2, "unfit findings advance the continuation");
    }

    #[test]
    fn workspace_continuation_validates_daemon_retention_without_workspace_segment() {
        let (dir, history) = temp_history();
        let work = dir.path().join("work");
        fs::create_dir_all(&work).unwrap();
        history.register("wkey", &work, "own/acporter");
        drain(&history);
        let base = (now_unix_secs() / 3600 - 5) * 60;
        for offset in 0..90u64 {
            assert!(history.submit(Record::Minute {
                minute: base + offset,
                partition: Partition::Daemon,
                body: Box::new(MinuteBody::default()),
            }));
        }
        drain(&history);
        assert!(
            !dir.path().join("telemetry/w-wkey").exists(),
            "the sparse workspace has no segment directory"
        );
        let first = history
            .query(Query::First {
                partition: Partition::Workspace("wkey".into()),
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 90),
                limit: Some(30),
            })
            .unwrap();
        assert_eq!(first.from, base + 60);
        let token = first.cursor.clone().expect("cursor expected");
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: Some("other".into()),
                source: None,
                agent: None,
                controller: None,
            }),
            Err(HistoryError::ForeignCursor)
        );
        let second = history
            .query(Query::Next {
                cursor: token,
                cwd_key: Some("wkey".into()),
                source: None,
                agent: None,
                controller: None,
            })
            .unwrap();
        assert_eq!(second.from, base + 30);
        assert_eq!(second.rows.len(), 30);
    }

    #[test]
    fn duplicate_disk_records_merge_bucket_and_skip_non_heartbeat_unlabeled() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let workspace = Partition::Workspace("w1".into());
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                agent: Some("z-review-general".into()),
                turns: 2,
                ..MinuteBody::default()
            }),
        }));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: workspace.clone(),
            body: Box::new(MinuteBody {
                overflow: true,
                turns: 2,
                coverage_labels: 1,
                ..MinuteBody::default()
            }),
        }));
        assert!(history.submit(Record::Minute {
            minute: base + 1,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                overflow: true,
                turns: 4,
                ..MinuteBody::default()
            }),
        }));
        drain(&history);
        let segment = dir
            .path()
            .join("telemetry/daemon")
            .join(segment_name(base / 60));
        let legacy = format!(
            "m {} {{\"v\":1,\"agent\":\"z-review-general\",\"turns\":3}}\n\
             m {} {{\"v\":1,\"overflow\":true,\"turns\":5}}\n",
            base,
            base + 1
        );
        let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
        file.write_all(legacy.as_bytes()).unwrap();
        drop(file);
        let workspace_legacy = format!(
            "m {} {}\n",
            base,
            MinuteBody {
                overflow: true,
                turns: 3,
                coverage_labels: 2,
                ..MinuteBody::default()
            }
            .to_record_json()
        );
        let workspace_segment = dir
            .path()
            .join("telemetry/w-w1")
            .join(segment_name(base / 60));
        let mut file = OpenOptions::new()
            .append(true)
            .open(&workspace_segment)
            .unwrap();
        file.write_all(workspace_legacy.as_bytes()).unwrap();
        drop(file);
        let unfiltered = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(
                &unfiltered.rows[0],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "a source-less labeled bucket is not a heartbeat: {:?}",
            unfiltered.rows
        );
        let overflow_heartbeat = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base + 1),
                to: Some(base + 2),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(
                &overflow_heartbeat.rows[0],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "an unlabeled overflow bucket is not a heartbeat: {:?}",
            overflow_heartbeat.rows
        );
        let filtered = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: Some("z-review-general".into()),
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data { body, counters, .. } = &filtered.rows[0] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 5, "duplicate bucket bodies merge");
        assert!(!*counters, "a legacy duplicate clears analyst counters");
        let overflow_row = history
            .query(Query::First {
                partition: workspace,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data { body, .. } = &overflow_row.rows[0] else {
            panic!("data row expected")
        };
        assert_eq!(body.turns, 5, "duplicate overflow buckets merge");
        assert_eq!(body.coverage_labels, 3);
    }

    #[test]
    fn ordinary_minutes_shrink_at_complete_minute_boundaries() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        for offset in 0..5u64 {
            for half in 0..2u64 {
                let tag = (offset * 2 + half) as usize;
                assert!(history.submit(dense_finding(
                    base + offset,
                    Partition::Daemon,
                    tag,
                    60_000
                )));
            }
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 5),
                limit: None,
            })
            .unwrap();
        let included: BTreeSet<u64> = first
            .rows
            .iter()
            .map(|row| match row {
                Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => {
                    *minute
                }
            })
            .collect();
        assert_eq!(first.rows.len(), included.len());
        for entry in &first.findings {
            assert!(
                included.contains(&(entry.at / 60)),
                "a page never carries findings of a minute its rows omit"
            );
        }
        assert!(
            first.findings.len() < 10,
            "the window shrinks, not truncates"
        );
        assert!(accounted(&first) <= crate::ipc::page_budget());
        let mut seen: Vec<i64> = first
            .findings
            .iter()
            .map(|entry| entry.finding.evidence["hits"])
            .collect();
        let mut minutes = included;
        assert!(first.cursor.is_some(), "the remaining minutes continue");
        let mut token = first.cursor;
        while let Some(cursor) = token {
            let page = next_page(&history, cursor);
            for row in &page.rows {
                match row {
                    Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => {
                        assert!(
                            minutes.insert(*minute),
                            "no minute repeats across the chain"
                        );
                    }
                }
            }
            assert!(accounted(&page) <= crate::ipc::page_budget());
            seen.extend(
                page.findings
                    .iter()
                    .map(|entry| entry.finding.evidence["hits"]),
            );
            token = page.cursor;
        }
        seen.sort();
        assert_eq!(
            seen,
            (0..10).collect::<Vec<i64>>(),
            "complete unique coverage"
        );
        assert_eq!(minutes.len(), 5, "the frozen window stays complete");
    }

    #[test]
    fn loss_recovery_respects_a_frozen_cursor() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        assert!(history.submit(dense_finding(base, Partition::Daemon, 1, 10)));
        drain(&history);
        let path = dir
            .path()
            .join("telemetry/daemon")
            .join(segment_name(base / 60 - 1));
        fs::create_dir(&path).unwrap();
        assert!(history.submit(dense_finding(base - 1, Partition::Daemon, 2, 10)));
        drain(&history);
        assert_eq!(history.health().state, "degraded");
        let query = || Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base - 1),
            to: Some(base + 1),
            limit: Some(1),
        };
        let first = history.query(query()).unwrap();
        fs::remove_dir(&path).unwrap();
        assert!(history.submit(dense_finding(base, Partition::Daemon, 3, 10)));
        drain(&history);
        assert_eq!(history.health().state, "ok");
        let fresh = next_page(&history, history.query(query()).unwrap().cursor.unwrap());
        assert_eq!(fresh.findings[0].finding.rule, "history_lost");
        let prior = next_page(&history, first.cursor.unwrap());
        assert!(
            prior.findings.is_empty(),
            "old cursor observed {:?}",
            prior.findings
        );
    }

    #[test]
    fn partial_tail_does_not_consume_the_next_complete_record() {
        let (dir, history) = temp_history();
        let base = (now_minute() / 60 - 1) * 60;
        let cut = base + 1;
        assert!(history.submit(dense_finding(base, Partition::Daemon, 1, 10)));
        drain(&history);
        let path = dir
            .path()
            .join("telemetry/daemon")
            .join(segment_name(base / 60));
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        write!(file, "f {} {{\"v\":", cut * 60).unwrap();
        drop(file);
        assert!(history.submit(dense_finding(base + 2, Partition::Daemon, 2, 10)));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 3),
                limit: None,
            })
            .unwrap();
        let tags: Vec<_> = page
            .findings
            .iter()
            .map(|entry| entry.finding.evidence["hits"])
            .collect();
        assert_eq!(tags, [1, 2]);
        assert!(page.rows.iter().any(|row| matches!(
            row,
            Row::Gap { minute, reason: "truncated" } if *minute == cut
        )));
    }

    #[test]
    fn continuation_freezes_visibility_against_late_appends() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        for tag in 0..6usize {
            assert!(history.submit(dense_finding(base, Partition::Daemon, tag, 90_000)));
        }
        drain(&history);
        let first = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base - 10),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let token = first.cursor.clone().expect("a dense split continues");
        assert!(history.submit(dense_finding(base, Partition::Daemon, 100, 1_000)));
        assert!(history.submit(dense_finding(base - 2, Partition::Daemon, 101, 1_000)));
        drain(&history);
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: None,
                source: Some("nope".into()),
                agent: None,
                controller: None,
            }),
            Err(HistoryError::ForeignCursor),
            "a mismatched filter keeps the token alive"
        );
        let mut seen: Vec<i64> = first
            .findings
            .iter()
            .map(|entry| entry.finding.evidence["hits"])
            .collect();
        let mut token = Some(token);
        while let Some(cursor) = token {
            let page = next_page(&history, cursor);
            seen.extend(
                page.findings
                    .iter()
                    .map(|entry| entry.finding.evidence["hits"]),
            );
            token = page.cursor;
        }
        seen.sort();
        assert_eq!(seen, vec![0, 1, 2, 3, 4, 5], "late appends stay invisible");
    }

    #[test]
    fn records_without_revisions_stay_eligible() {
        let (dir, history) = temp_history();
        drop(history);
        let segment_dir = dir.path().join("telemetry/daemon");
        fs::create_dir_all(&segment_dir).unwrap();
        fs::set_permissions(&segment_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let hour = now_minute() / 60;
        let minute = hour * 60;
        let finding = format!(
            "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"legacy\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}}}}\n",
            minute * 60 + 30
        );
        write_private_file(&segment_dir.join(segment_name(hour)), finding.as_bytes());
        let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.findings.len(), 1, "the old record is eligible");
        assert_eq!(page.findings[0].finding.rule, "legacy");
    }

    #[test]
    fn disk_records_allowlist_identity_maps_and_findings() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let minute = (now_minute() - 30) / 60 * 60;
        let hour = minute / 60;
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let lines = format!(
            "m {minute} {{\"v\":{VERSION},\"agent\":\"Bad Agent\",\"turns\":7}}\n\
             m {} {{\"v\":{VERSION},\"controller\":\"bad/controller\",\"turns\":8}}\n\
             m {} {{\"v\":{VERSION},\"agent\":\"z-review-general\",\"controller\":\"main\",\"overflow\":false,\"turns\":2,\"outcomes\":{{\"end_turn\":2,\"bogus\":5}},\"tools\":{{\"read.completed\":1,\"evil.tool\":4}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"Bad Detector\",\"rule\":\"valid_rule\",\"severity\":\"info\",\"evidence\":{{}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"runtime\",\"rule\":\"bad-rule\",\"severity\":\"info\",\"evidence\":{{}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"custom-detector\",\"rule\":\"custom_rule\",\"severity\":\"warning\",\"source\":\"peer\",\"agent\":\"Bad Agent\",\"controller\":\"bad/controller\",\"evidence\":{{\"hits\":3,\"bad-key\":9}},\"r\":1}}\n",
            minute + 1,
            minute + 2,
            minute * 60 + 31,
            minute * 60 + 32,
            minute * 60 + 33,
        );
        write_private_file(&daemon.join(segment_name(hour)), lines.as_bytes());
        let data = load_partition_range(&root, &Partition::Daemon, uid, (hour, hour), false);
        assert_eq!(
            data.minutes.keys().copied().collect::<Vec<_>>(),
            vec![minute + 2],
            "malformed identity records never populate a minute"
        );
        assert!(
            data.heartbeats.is_empty(),
            "malformed identity records never populate a heartbeat"
        );
        let records = &data.minutes[&(minute + 2)];
        assert_eq!(records.len(), 1, "one valid bucket survives");
        let (bucket, entry) = records.iter().next().unwrap();
        assert_eq!(bucket.0, None);
        assert_eq!(bucket.1.as_deref(), Some("z-review-general"));
        assert_eq!(bucket.2.as_deref(), Some("main"));
        assert!(!bucket.3);
        assert!(entry.counters);
        assert_eq!(entry.body.turns, 2);
        assert_eq!(
            entry.body.outcomes,
            BTreeMap::from([("end_turn".to_owned(), 2)])
        );
        assert_eq!(
            entry.body.tools,
            BTreeMap::from([("read.completed".to_owned(), 1)])
        );
        assert_eq!(data.findings.len(), 1, "findings: {:?}", data.findings);
        let retained = &data.findings[0];
        assert_eq!(retained.at, minute * 60 + 33);
        assert_eq!(retained.rev, Some(1));
        let finding = &retained.finding;
        assert_eq!(finding.detector, "custom-detector");
        assert_eq!(finding.rule, "custom_rule");
        assert_eq!(finding.severity, "warning");
        assert_eq!(finding.source.as_deref(), Some("peer"));
        assert_eq!(finding.agent, None);
        assert_eq!(finding.controller, None);
        assert_eq!(finding.worker_ref, None);
        assert_eq!(finding.evidence, BTreeMap::from([("hits".to_owned(), 3)]));
    }

    #[test]
    fn restart_restores_the_persisted_finding_watermark() {
        let (dir, history) = temp_history();
        drop(history);
        let segment_dir = dir.path().join("telemetry/daemon");
        fs::create_dir_all(&segment_dir).unwrap();
        fs::set_permissions(&segment_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let hour = now_minute() / 60;
        let minute = hour * 60;
        let findings = format!(
            "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"first\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}},\"r\":1796282530151}}\n\
             f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"second\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}},\"r\":1796282530982}}\n",
            minute * 60 + 30,
            minute * 60 + 31,
        );
        write_private_file(&segment_dir.join(segment_name(hour)), findings.as_bytes());
        let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        let mut rules: Vec<&str> = page
            .findings
            .iter()
            .map(|entry| entry.finding.rule.as_str())
            .collect();
        rules.sort();
        assert_eq!(
            rules,
            vec!["first", "second"],
            "persisted findings survive the restart watermark"
        );
    }

    #[test]
    fn sparse_windows_stay_whole_page_compatible() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        assert!(history.submit(heartbeat_record(base, 1)));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 5),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 5, "every minute of a sparse window fits");
        assert_eq!(minute_of(&page, 0), base + 4, "newest first");
        let Row::Data { minute, body, .. } = &page.rows[4] else {
            panic!("data row expected")
        };
        assert_eq!(*minute, base);
        assert_eq!(body.turns, 1);
        assert_eq!(page.cursor, None, "a whole window ends the chain");
    }

    fn heartbeat_record(minute: u64, turns: u64) -> Record {
        Record::Minute {
            minute,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                turns,
                ..MinuteBody::default()
            }),
        }
    }

    #[test]
    fn unfiltered_daemon_pages_count_the_heartbeat_once() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        assert!(history.submit(minute_record(base, Partition::Workspace("k".into()), 2)));
        // The heartbeat already sums the workspace bucket.
        assert!(history.submit(heartbeat_record(base, 3)));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 1, "the minute answers once");
        let Row::Data { body, counters, .. } = &page.rows[0] else {
            panic!("a data row")
        };
        assert_eq!(
            body.turns, 3,
            "the heartbeat counts every sample exactly once"
        );
        assert!(*counters, "the new heartbeat keeps analyst counters");
    }

    #[test]
    fn filtered_daemon_pages_merge_unattributed_labeled_rows() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        // The heartbeat sums everything an exact filter must never see.
        assert!(history.submit(heartbeat_record(base, 4)));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                source: Some("peer".into()),
                turns: 1,
                ..MinuteBody::default()
            }),
        }));
        assert!(history.submit(minute_record(base, Partition::Workspace("k".into()), 2)));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Workspace("k".into()),
            body: Box::new(MinuteBody {
                source: Some("peer".into()),
                overflow: true,
                turns: 7,
                ..MinuteBody::default()
            }),
        }));
        drain(&history);
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: Some("peer".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert_eq!(page.rows.len(), 1, "the minute answers once");
        let Row::Data { body, counters, .. } = &page.rows[0] else {
            panic!("a data row")
        };
        assert_eq!(
            body.turns, 3,
            "workspace plus unattributed, without heartbeat or overflow"
        );
        assert!(*counters, "exact matches keep analyst counters");
    }

    #[test]
    fn path_shaped_stored_sources_never_match_a_filter() {
        let (_dir, history) = temp_history();
        let base = now_minute() - 30;
        assert!(history.submit(minute_record(base, Partition::Daemon, 1)));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                source: Some("edge agent".into()),
                turns: 2,
                ..MinuteBody::default()
            }),
        }));
        assert!(history.submit(Record::Minute {
            minute: base,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                source: Some("retained/bin".into()),
                turns: 4,
                ..MinuteBody::default()
            }),
        }));
        assert!(history.submit(Record::Finding {
            at: minute_time(base),
            partition: Partition::Daemon,
            finding: Finding {
                detector: "collector".into(),
                rule: "rule".into(),
                severity: "info",
                source: Some("retained/bin".into()),
                agent: None,
                controller: None,
                evidence: BTreeMap::new(),
                worker_ref: None,
            },
        }));
        drain(&history);
        let unfiltered = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            unfiltered
                .findings
                .iter()
                .any(|entry| entry.finding.source.as_deref() == Some("retained/bin")),
            "the stored finding stays readable without a filter"
        );
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: Some("edge agent".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        let Row::Data { source, body, .. } = &page.rows[0] else {
            panic!("a data row")
        };
        assert_eq!(source.as_deref(), Some("edge agent"));
        assert_eq!(body.turns, 2, "only the matching safe label merges");
        let filtered = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: Some("retained/bin".into()),
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            !filtered
                .rows
                .iter()
                .any(|row| matches!(row, Row::Data { .. })),
            "a path-shaped filter merges no record and echoes nothing: {:?}",
            filtered.rows
        );
        assert!(
            filtered.findings.is_empty(),
            "a path-shaped filter matches no stored finding"
        );
    }

    #[test]
    fn private_directory_is_created_on_missing_and_unsafe_directories_stay() {
        let dir = tempfile::tempdir().unwrap();
        let uid = uid_of(dir.path());
        let fresh = dir.path().join("nested").join("state");
        ensure_private_dir(&fresh, uid).expect("the missing directory is created");
        let metadata = fs::symlink_metadata(&fresh).unwrap();
        assert_eq!(
            metadata.mode() & 0o077,
            0,
            "created private without a follow-up chmod"
        );
        ensure_private_dir(&fresh, uid).expect("the safe directory stays accepted");
        let loose = dir.path().join("loose");
        DirBuilder::new().mode(0o755).create(&loose).unwrap();
        fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            ensure_private_dir(&loose, uid).is_err(),
            "an existing unsafe directory is refused"
        );
        let metadata = fs::symlink_metadata(&loose).unwrap();
        assert_eq!(
            metadata.mode() & 0o777,
            0o755,
            "the unsafe directory keeps its mode"
        );
        let linked = dir.path().join("linked");
        std::os::unix::fs::symlink("loose", &linked).unwrap();
        assert!(
            ensure_private_dir(&linked, uid).is_err(),
            "a symlink is refused"
        );
        assert!(
            fs::symlink_metadata(&linked)
                .unwrap()
                .file_type()
                .is_symlink(),
            "the symlink stays untouched"
        );
    }

    fn test_writer(root: PathBuf, uid: u32) -> Writer {
        let available = Arc::new(AtomicBool::new(true));
        let health = Arc::new(Mutex::new(Health {
            state: "ok",
            retained_bytes: 0,
            last_error: None,
        }));
        let workspaces = Arc::new(Mutex::new(BTreeMap::new()));
        let cursors = Arc::new(Mutex::new(Cursors::new("test-instance".into())));
        Writer {
            root: Some(root),
            uid,
            unavailable: false,
            available,
            health,
            workspaces,
            lost: Vec::new(),
            finding_rev: 0,
            cursors,
            latest_start_minute: None,
            gaps: Vec::new(),
            recent_findings: Vec::new(),
            recent_findings_count: 0,
            cache_complete_from: None,
            last_wall_minute: None,
            retained_bytes: 0,
            written_since_prune: 0,
            last_pruned_hour: None,
            oldest_retained_hour: None,
            expiry_backoff: false,
            prune_sweeps: 0,
        }
    }

    #[test]
    fn compact_v1_records_round_trip_predecessor_and_streaming_parsers() {
        let idle = MinuteBody::default();
        let idle_line = format!("m {} {}", now_minute(), idle.to_record_json());
        assert!(
            idle_line.len() <= 40,
            "idle heartbeat must be <= 40 bytes, got {}: {idle_line}",
            idle_line.len()
        );
        let idle_json: Value = serde_json::from_str(&idle.to_record_json().to_string()).unwrap();
        assert!(idle_json.get("overflow").is_some());
        assert_eq!(MinuteBody::parse(&idle_json), Some(idle.clone()));
        assert_eq!(
            parse_minute_body_str(&idle.to_record_json().to_string()),
            Some((idle.clone(), true))
        );

        let mut populated_hist = Hist::default();
        populated_hist.buckets[2] = 3;
        populated_hist.count = 3;
        populated_hist.sum_ms = 27.5;
        let variants = vec![
            idle,
            MinuteBody {
                traffic: TrafficBody {
                    ipc: LinkTraffic {
                        inbound: Dir {
                            bytes: 120,
                            frames: 2,
                        },
                        outbound: Dir::default(),
                    },
                    acp: LinkTraffic::default(),
                },
                ..MinuteBody::default()
            },
            MinuteBody {
                source: Some("peer".into()),
                agent: Some("coder".into()),
                controller: Some("zcode".into()),
                overflow: true,
                turns: 4,
                outcomes: BTreeMap::from([("end_turn".into(), 4)]),
                cold: populated_hist,
                rejections: [1, 0, 0, 0],
                backpressure: [0, 2],
                tools: BTreeMap::from([("read.completed".into(), 5)]),
                decisions: [1, 0, 0, 1, 0],
                prompt_bytes: 100,
                answer_bytes: 200,
                workers_started: 1,
                workers_closed: 1,
                coverage_labels: 2,
                coverage_tools: 1,
                ..MinuteBody::default()
            },
        ];
        for body in variants {
            let text = body.to_record_json().to_string();
            let value: Value = serde_json::from_str(&text).unwrap();
            assert!(value.get("overflow").is_some(), "overflow always present");
            if body.cold.count > 0 {
                assert!(value["cold"].get("bounds").is_some());
                assert!(value["cold"].get("buckets").is_some());
            } else {
                assert!(value.get("cold").is_none());
            }
            let legacy = MinuteBody::parse(&value).expect("predecessor parses compact v1");
            let streaming = parse_minute_body_str(&text).expect("visitor parses compact v1");
            assert_eq!(legacy, body);
            assert_eq!(streaming, (body.clone(), true));
            assert_eq!(legacy.to_wire(), body.to_wire());
        }
    }

    #[test]
    fn writer_metadata_handles_pre_window_gaps_cache_eviction_and_watermark_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let mut writer = test_writer(root.clone(), uid);
        writer.recover();
        let initial_sweeps = writer.prune_sweeps;
        let now_min = now_minute();
        let old_gap_from = now_min - 180;
        let old_gap_to = now_min - 10;

        writer.write_record(Record::Gap {
            from: old_gap_from,
            to: old_gap_to,
            partition: Partition::Daemon,
            reason: "offline",
        });
        assert_eq!(
            writer.prune_sweeps, initial_sweeps,
            "in-hour write below watermark must not run full directory prune sweep"
        );
        writer.write_record(Record::Start {
            at: UNIX_EPOCH + Duration::from_secs((now_min - 300) * 60),
        });
        writer.write_record(Record::Finding {
            at: UNIX_EPOCH + Duration::from_secs((now_min - 10) * 60),
            partition: Partition::Workspace("ws1".into()),
            finding: Finding {
                detector: "d".into(),
                rule: "r1".into(),
                severity: "warning",
                source: Some("peer".into()),
                agent: Some("coder".into()),
                controller: Some("zcode".into()),
                evidence: BTreeMap::new(),
                worker_ref: None,
            },
        });
        let page = writer
            .page_first(
                Partition::Daemon,
                None,
                None,
                None,
                (Some(now_min - 20), Some(now_min - 15)),
                None,
            )
            .expect("page loads");
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "offline",
                    ..
                }
            ),
            "multi-hour gap starting before window must classify overlapping minute: {:?}",
            page.rows
        );
        // Simulate hour rollover triggering prune.
        writer.last_pruned_hour = writer.last_pruned_hour.map(|h| h.saturating_sub(1));
        writer.write_record(heartbeat_record(now_min - 1, 1));
        assert!(writer.prune_sweeps > initial_sweeps, "hour rollover prunes");

        // Whole-minute eviction when cache exceeds cap leaves no partial minute.
        for i in 0..=RECENT_FINDING_CAP {
            writer.record_finding_cached(
                &Partition::Daemon,
                FindingEntry {
                    at: (now_min - 5) * 60 + (i as u64 % 59),
                    finding: Finding {
                        detector: "d".into(),
                        rule: "burst".into(),
                        severity: "info",
                        source: None,
                        agent: None,
                        controller: None,
                        evidence: BTreeMap::new(),
                        worker_ref: None,
                    },
                    rev: Some(i as u64 + 1),
                },
                now_min,
            );
        }
        assert!(
            writer
                .cache_complete_from
                .is_some_and(|floor| floor > now_min - 5),
            "overflowing minute must be evicted whole"
        );
        assert!(
            writer
                .recent_findings
                .iter()
                .flat_map(|(_, q)| q.iter())
                .all(|e| e.at / 60 != now_min - 5),
            "no partial minute may remain in cache"
        );

        // Verify out-of-window corrupt segment is never read on in-window query.
        let ws_dir = root.join("w-ws2");
        fs::create_dir_all(&ws_dir).unwrap();
        fs::set_permissions(&ws_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let old_hour = (now_min / 60).saturating_sub(48);
        let old_seg = ws_dir.join(segment_name(old_hour));
        let old_finding = format!(
            "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"hist\",\"severity\":\"info\",\"evidence\":{{}}}}\n",
            old_hour * 3600 + 10
        );
        write_private_file(&old_seg, old_finding.as_bytes());
        let hist_page = writer
            .page_first(
                Partition::Daemon,
                None,
                None,
                None,
                (Some(now_min - 20), Some(now_min - 5)),
                None,
            )
            .expect("in-window page");
        assert!(
            hist_page.findings.iter().all(|f| f.finding.rule != "hist"),
            "out-of-window findings must not enter page"
        );
    }

    #[test]
    fn expiry_removal_failure_and_invalid_root_back_off_the_idle_retry() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let mut writer = test_writer(root.clone(), uid);
        writer.recover();
        let now_hour = now_unix_secs() / 3600;
        let expired_hour = now_hour.saturating_sub(RETENTION_DAYS * 24 + 1);
        let partition = root.join("daemon");
        let expired_path = partition.join(segment_name(expired_hour));
        write_private_file(&expired_path, b"m 0 {\"v\":1}\n");
        writer.oldest_retained_hour = Some(expired_hour);
        fs::set_permissions(&partition, fs::Permissions::from_mode(0o500)).unwrap();
        writer.prune();
        assert!(expired_path.exists(), "the expired segment stays on disk");
        assert!(
            writer.expiry_backoff,
            "a failed expiry removal backs off retries"
        );
        assert_eq!(writer.next_expiry_wait(), EXPIRY_BACKOFF_WAIT);
        fs::set_permissions(&partition, fs::Permissions::from_mode(0o700)).unwrap();
        writer.prune();
        assert!(!expired_path.exists(), "the restored root removes it");
        assert!(
            !writer.expiry_backoff,
            "a successful prune clears the backoff"
        );
        assert_eq!(writer.next_expiry_wait(), MAX_IDLE_WAIT);

        write_private_file(&expired_path, b"m 0 {\"v\":1}\n");
        writer.oldest_retained_hour = Some(expired_hour);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        writer.prune();
        assert!(
            writer.expiry_backoff,
            "an invalid root with expiry work backs off retries"
        );
        assert_eq!(writer.next_expiry_wait(), EXPIRY_BACKOFF_WAIT);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        writer.recover();
        assert!(
            !writer.expiry_backoff,
            "successful recovery clears the backoff"
        );
    }

    #[test]
    fn oversized_sparse_segment_is_rejected_by_scan_and_repair_and_reclaimed_by_prune() {
        let (_dir, root, uid) = private_root();
        let hour = now_minute() / 60;
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let path = daemon.join(segment_name(hour));
        let file = create_private_file(&path);
        file.set_len(RETENTION_BYTES + 1).unwrap();
        drop(file);

        let mut truncations = Vec::new();
        let mut latest = None;
        let mut gaps = Vec::new();
        let mut findings = Vec::new();
        let mut findings_count = 0usize;
        let (_, _, cache_ok) = scan_partition(
            &root,
            &Partition::Daemon,
            uid,
            hour * 60,
            Some(&mut truncations),
            &mut latest,
            &mut gaps,
            &mut findings,
            &mut findings_count,
        );
        assert!(!cache_ok, "an oversized segment fails the scan");
        assert!(
            truncations.is_empty(),
            "an oversized segment is not repaired"
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), RETENTION_BYTES + 1);

        let mut lines = 0usize;
        let error = stream_complete_lines(&path, uid, &mut |_| lines += 1)
            .expect_err("an oversized sparse segment is rejected by the reader");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(lines, 0, "no line is parsed from an oversized segment");

        let (mut file, _) = open_verified_segment(&path, uid, SegmentAccess::ReadWrite).unwrap();
        assert!(inspect_tail(&mut file, RETENTION_BYTES + 1).is_none());
        assert_eq!(
            repair_tail_before_append(&mut file, RETENTION_BYTES + 1, hour).unwrap(),
            None
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), RETENTION_BYTES + 1);

        let mut writer = test_writer(root.clone(), uid);
        writer.prune();
        assert!(!path.exists(), "the oversized sparse segment is reclaimed");
        assert_eq!(writer.retained_bytes, 0);
    }

    #[test]
    fn removal_guard_refuses_stale_enumerated_segment_identity() {
        let (_dir, root, uid) = private_root();
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let path = daemon.join(segment_name(now_minute() / 60));
        write_private_file(&path, b"m 0 {\"v\":1}\n");
        let held = daemon.join("held-link");
        fs::hard_link(&path, &held).unwrap();
        let enumerated = accepted_segments(&daemon, uid);
        assert_eq!(enumerated.len(), 1);

        fs::remove_file(&path).unwrap();
        let replacement = b"m 0 {\"v\":1,\"source\":\"peer\"}\n";
        write_private_file(&path, replacement);
        let observed = fs::metadata(&path).unwrap().len();
        assert_ne!(observed, enumerated[0].len);
        assert_eq!(
            remove_enumerated_segment(&enumerated[0], uid),
            Err(observed)
        );
        assert_eq!(fs::read(&path).unwrap(), replacement);
        assert!(held.exists(), "the held original inode survives");

        let refreshed = accepted_segments(&daemon, uid);
        assert_eq!(refreshed.len(), 1);
        assert_eq!(remove_enumerated_segment(&refreshed[0], uid), Ok(()));
        assert!(!path.exists());
        assert!(held.exists());
    }

    #[test]
    fn linked_segment_is_readable_but_refused_for_append_and_truncate() {
        let (dir, root, uid) = private_root();
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let minute = now_minute();
        let hour = minute / 60;
        let path = daemon.join(segment_name(hour));
        let line = format!("m {minute} {{\"v\":{VERSION}}}\n");
        write_private_file(&path, line.as_bytes());
        let alias = dir.path().join("alias.jsonl");
        fs::hard_link(&path, &alias).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().nlink(), 2);

        let mut seen = 0usize;
        stream_complete_lines(&path, uid, &mut |raw| {
            assert_eq!(raw, line.trim_end().as_bytes());
            seen += 1;
        })
        .expect("a linked segment stays readable");
        assert_eq!(seen, 1);

        let append = open_append_segment(&path, uid).expect_err("a linked segment refuses append");
        assert_eq!(append.kind(), ErrorKind::PermissionDenied);
        let truncate = open_verified_segment(&path, uid, SegmentAccess::ReadWrite)
            .expect_err("a linked segment refuses truncate access");
        assert_eq!(truncate.kind(), ErrorKind::PermissionDenied);

        let fresh = daemon.join(segment_name(hour + 1));
        let (_, metadata) = open_append_segment(&fresh, uid).expect("a new segment opens");
        assert_eq!(metadata.nlink(), 1);
        assert_eq!(metadata.mode() & 0o777, 0o600);
    }

    #[test]
    fn restart_offline_gap_starts_at_the_retention_floor() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let mut writer = test_writer(root.clone(), uid);
        let now = now_minute();
        let old_minute = now.saturating_sub(RETENTION_DAYS * 24 * 60 + 120);
        let daemon = root.join("daemon");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&daemon)
            .unwrap();
        let line = format!("m {old_minute} {{\"v\":{VERSION}}}\n");
        write_private_file(&daemon.join(segment_name(old_minute / 60)), line.as_bytes());
        writer.recover();
        let recovered_now = writer.last_wall_minute.expect("recover records the minute");
        let floor = recovered_now.saturating_sub(RETENTION_DAYS * 24 * 60);
        let offline: Vec<(u64, u64)> = writer
            .gaps
            .iter()
            .filter(|(partition, _, _, reason)| {
                *partition == Partition::Daemon && *reason == "offline"
            })
            .map(|(_, from, to, _)| (*from, *to))
            .collect();
        assert_eq!(offline, vec![(floor, recovered_now)]);
    }

    #[test]
    fn writer_prune_enforces_cap_handles_partial_and_tail_repair() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let mut writer = test_writer(root.clone(), uid);
        writer.recover();
        let hour = now_minute() / 60;
        let seg = root.join("daemon").join(segment_name(hour));
        // Seed a torn tail so append repairs and records a truncated gap.
        write_private_file(&seg, format!("m {} {{\"v\":1", now_minute()).as_bytes());
        writer.write_record(heartbeat_record(now_minute(), 1));
        assert!(
            writer
                .gaps
                .iter()
                .any(|(p, _, _, r)| *p == Partition::Daemon && *r == "truncated"),
            "tail repair must record truncated gap in metadata"
        );

        // Unremovable 64 MiB segment in a read-only private partition refuses writes
        // and records loss without blocking.
        let locked_dir = root.join("w-locked");
        fs::create_dir_all(&locked_dir).unwrap();
        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let big_file = locked_dir.join(segment_name(hour));
        let f = create_private_file(&big_file);
        f.set_len(RETENTION_BYTES).unwrap();
        drop(f);
        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o500)).unwrap();
        writer.retained_bytes = RETENTION_BYTES;
        let before_lost = writer.lost.len();
        writer.write_record(heartbeat_record(now_minute(), 2));
        let degraded = writer.health.lock().unwrap().state == "degraded";
        let lost_after = writer.lost.len();
        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            lost_after > before_lost && degraded,
            "unfreeable cap pressure must degrade and record loss without blocking (lost={lost_after}, degraded={degraded})"
        );
    }

    #[test]
    fn delayed_cache_insertion_keeps_hour_order_and_same_hour_insertion_order() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let mut writer = test_writer(root, uid);
        let now_min = 60_000;
        writer.cache_complete_from = Some(now_min - 60);
        writer.last_wall_minute = Some(now_min);
        let entry = |minute: u64, rule: &str, rev: u64| FindingEntry {
            at: minute * 60,
            finding: Finding {
                detector: "d".into(),
                rule: rule.into(),
                severity: "info",
                source: None,
                agent: None,
                controller: None,
                evidence: BTreeMap::new(),
                worker_ref: None,
            },
            rev: Some(rev),
        };
        writer.record_finding_cached(&Partition::Daemon, entry(60_010, "later-first", 1), now_min);
        writer.record_finding_cached(
            &Partition::Daemon,
            entry(60_000, "later-second", 2),
            now_min,
        );
        writer.record_finding_cached(
            &Partition::Daemon,
            entry(now_min - 50, "earlier-first", 3),
            now_min,
        );
        writer.record_finding_cached(
            &Partition::Daemon,
            entry(now_min - 60, "earlier-second", 4),
            now_min,
        );
        let daemon = writer
            .recent_findings
            .iter()
            .find(|(partition, _)| *partition == Partition::Daemon)
            .map(|(_, entries)| entries.clone())
            .expect("daemon findings cached");
        let rules: Vec<&str> = daemon
            .iter()
            .map(|entry| entry.finding.rule.as_str())
            .collect();
        assert_eq!(
            rules,
            vec![
                "earlier-first",
                "earlier-second",
                "later-first",
                "later-second"
            ]
        );
        assert_eq!(writer.recent_findings_count, 4);
    }

    #[test]
    fn register_reports_full_queue_in_health_without_degrading_unavailable() {
        let build =
            |commands: SyncSender<Command>, available: bool, health: Arc<Mutex<Health>>| History {
                commands,
                available: Arc::new(AtomicBool::new(available)),
                health,
                workspaces: Arc::new(Mutex::new(BTreeMap::new())),
                cursors: Arc::new(Mutex::new(Cursors::new("test-instance".into()))),
                instance: "test-instance".into(),
            };

        let (commands, incoming) = sync_channel(1);
        commands.try_send(Command::Prune).expect("fill the queue");
        let health = Arc::new(Mutex::new(Health {
            state: "ok",
            retained_bytes: 0,
            last_error: None,
        }));
        let history = build(commands, true, Arc::clone(&health));
        history.register("secret-key", Path::new("/private/work"), "secret-label");
        {
            let snapshot = health.lock().expect("history health");
            assert_eq!(snapshot.state, "degraded");
            assert_eq!(
                snapshot.last_error.as_deref(),
                Some("history workspace registration was not queued")
            );
        }
        drop(incoming);

        let (commands, incoming) = sync_channel(1);
        commands.try_send(Command::Prune).expect("fill the queue");
        let health = Arc::new(Mutex::new(Health {
            state: "unavailable",
            retained_bytes: 0,
            last_error: Some("history storage is disabled".into()),
        }));
        let history = build(commands, false, Arc::clone(&health));
        history.register("secret-key", Path::new("/private/work"), "secret-label");
        let snapshot = health.lock().expect("history health");
        assert_eq!(snapshot.state, "unavailable");
        assert_eq!(
            snapshot.last_error.as_deref(),
            Some("history storage is disabled")
        );
        drop(incoming);
    }

    #[ignore]
    #[test]
    fn bench_14d_synthetic_history_60m_window() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("telemetry");
        let uid = uid_of(dir.path());
        let daemon_dir = root.join("daemon");
        let ws_dirs = [
            root.join("w-aaaa"),
            root.join("w-bbbb"),
            root.join("w-cccc"),
        ];
        fs::create_dir_all(&daemon_dir).unwrap();
        fs::set_permissions(&daemon_dir, fs::Permissions::from_mode(0o700)).unwrap();
        for ws in &ws_dirs {
            fs::create_dir_all(ws).unwrap();
            fs::set_permissions(ws, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let now_min = now_minute();
        let now_hour = now_min / 60;
        let hours = 14 * 24u64;
        for h in (now_hour - hours + 1)..=now_hour {
            let mut d_buf = String::with_capacity(4096);
            for m in 0..60u64 {
                let min = h * 60 + m;
                d_buf.push_str(&format!("m {min} {{\"v\":1,\"overflow\":false}}\n"));
            }
            write_private_file(&daemon_dir.join(segment_name(h)), d_buf.as_bytes());
            for ws in &ws_dirs {
                let mut w_buf = String::with_capacity(2048);
                for m in (0..60u64).step_by(10) {
                    let min = h * 60 + m;
                    w_buf.push_str(&format!(
                        "m {min} {{\"v\":1,\"source\":\"peer\",\"agent\":\"coder\",\"overflow\":false,\"turns\":1}}\n"
                    ));
                }
                write_private_file(&ws.join(segment_name(h)), w_buf.as_bytes());
            }
        }
        let mut writer = test_writer(root.clone(), uid);
        writer.recover();
        let t0 = Instant::now();
        let page = writer
            .page_first(
                Partition::Daemon,
                None,
                None,
                None,
                (Some(now_min - 60), Some(now_min)),
                Some(60),
            )
            .expect("60m query");
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
        let vm_hwm_kb: u64 = status
            .lines()
            .find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse()
                    .ok()
            })
            .unwrap_or(0);
        println!(
            "HISTORY_BENCH | hours={hours} partitions=4 rows={} elapsed_ms={elapsed_ms:.2} vm_hwm_kb={vm_hwm_kb}",
            page.rows.len()
        );
        assert_eq!(page.rows.len(), 60);
        assert!(
            elapsed_ms < 50.0,
            "60m history took {elapsed_ms:.2} ms >= 50 ms"
        );
        assert!(
            vm_hwm_kb < 20_480,
            "60m history peak RSS {vm_hwm_kb} KiB >= 20480 KiB"
        );
    }
}
