//! Private minute history: append-only JSONL segments with retention,
//! coverage gaps and paged queries.
//!
//! Conversion contract for the collector: a minute record is
//! `Record::Minute { minute, partition, body }` and the body carries its own
//! `source`; histograms persist as [`Hist`] with the fixed [`BOUNDS`], which
//! are the collector's `HISTOGRAM_BOUNDS`, over 16 buckets and 15 bounds.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use session::random_hex;

pub(crate) const RETENTION_DAYS: u64 = 14;
pub(crate) const RETENTION_BYTES: u64 = 64 << 20;
pub(crate) const BOUNDS: [f64; 15] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0,
    60000.0, 300000.0,
];

const WRITER_QUEUE: usize = 256;
const CURSOR_CAP: usize = 256;
const WORKSPACE_CAP: usize = 1024;
const VERSION: u64 = 1;
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const GAP_REASONS: [&str; 4] = ["offline", "storage", "truncated", "uncovered"];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Partition {
    Daemon,
    Workspace(String),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Finding {
    pub detector: String,
    pub rule: String,
    pub severity: &'static str,
    pub source: Option<String>,
    pub evidence: BTreeMap<String, i64>,
}

impl Finding {
    fn to_record_json(&self) -> Value {
        json!({
            "v": VERSION,
            "detector": self.detector,
            "rule": self.rule,
            "severity": self.severity,
            "source": self.source,
            "evidence": self.evidence,
        })
    }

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
            evidence,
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
    /// `<kind>.<status>` counts.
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
    }

    /// The line body of a segment record: `v` first, then `source`, then the
    /// wire payload.
    pub fn to_record_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("v".into(), Value::from(VERSION));
        out.insert(
            "source".into(),
            match &self.source {
                Some(source) => json!(source),
                None => Value::Null,
            },
        );
        if let Value::Object(rest) = self.to_wire() {
            out.extend(rest);
        }
        Value::Object(out)
    }

    /// The row payload of a history reply: the minute body without `v` and
    /// `source`.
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
        })
    }

    fn parse(value: &Value) -> Option<MinuteBody> {
        let object = value.as_object()?;
        if object.get("v").and_then(Value::as_u64) != Some(VERSION) {
            return None;
        }
        let mut body = MinuteBody {
            source: object
                .get("source")
                .and_then(Value::as_str)
                .map(str::to_owned),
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
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Row {
    Data {
        minute: u64,
        source: Option<String>,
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
            cursors: Arc::clone(&cursors),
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

    pub(crate) fn prune(&self) {
        let _ = self.send(Command::Prune);
    }

    pub(crate) fn register(&self, key: &str, path: &Path, label: &str) {
        let _ = self.send(Command::Register {
            key: key.to_owned(),
            path: path.to_owned(),
            label: label.to_owned(),
        });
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
    lost: Vec<LostRange>,
    cursors: Arc<Mutex<Cursors>>,
}

struct LostRange {
    partition: Partition,
    from: u64,
    to: u64,
    records: u64,
    gap_written: bool,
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
    pub seq: u64,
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
    pub floor: u64,
    pub limit: u64,
    pub position: Option<EventPosition>,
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

    /// Stores one continuation and returns its token. A failure to gather
    /// entropy yields no token, so the page ends without a cursor.
    pub(crate) fn insert(&mut self, cursor: Cursor) -> Option<String> {
        let suffix = random_hex(16)?;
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

#[derive(Debug, Default)]
struct PartitionData {
    minutes: BTreeMap<u64, BTreeMap<Option<String>, MinuteBody>>,
    gaps: Vec<(u64, u64, &'static str)>,
    starts: BTreeSet<u64>,
    heartbeats: BTreeSet<u64>,
    findings: Vec<(u64, Finding)>,
    oldest_hour: Option<u64>,
}

impl Writer {
    fn serve(mut self, incoming: Receiver<Command>) {
        while let Ok(command) = incoming.recv() {
            match command {
                Command::Submit(record) => self.write_record(record),
                Command::Prune => self.prune(),
                Command::Register { key, path, label } => self.register(key, path, label),
                Command::Query { query, reply } => {
                    let result = self.run_query(query);
                    let _ = reply.send(result);
                }
            }
        }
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
        self.load_workspaces(&root);
        let mut truncations: Vec<(Partition, u64, u64)> = Vec::new();
        let mut daemon_latest = None;
        for partition in list_partitions(&root) {
            if !partition_accepted(&root.join(partition_name(&partition)), self.uid) {
                continue;
            }
            let latest = scan_partition(&root, &partition, &mut truncations);
            if partition == Partition::Daemon {
                daemon_latest = latest;
            }
        }
        for (partition, from, to) in coalesce(truncations) {
            self.write_record(Record::Gap {
                from,
                to,
                partition,
                reason: "truncated",
            });
        }
        let now = now_minute();
        if let Some(latest) = daemon_latest
            && latest + 1 < now
        {
            self.write_record(Record::Gap {
                from: latest + 1,
                to: now,
                partition: Partition::Daemon,
                reason: "offline",
            });
        }
        self.prune();
        self.write_record(Record::Start {
            at: SystemTime::now(),
        });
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

    fn write_record(&mut self, record: Record) {
        if self.unavailable {
            return;
        }
        let (partition, hour, line) = record_wire(&record);
        if let Err(error) = self.append(&partition, hour, &line) {
            self.degrade(&format!("writing a history record failed: {error}"));
            match record {
                Record::Minute {
                    minute, partition, ..
                } => self.note_loss(partition, minute),
                Record::Finding { at, partition, .. } => self.note_loss(partition, unix_minute(at)),
                Record::Start { .. } | Record::Gap { .. } => {}
            }
            return;
        }
        self.flush_lost();
    }

    fn note_loss(&mut self, partition: Partition, minute: u64) {
        if let Some(last) = self
            .lost
            .iter_mut()
            .rev()
            .find(|range| range.partition == partition && range.to == minute)
        {
            last.to = minute + 1;
            last.records += 1;
            return;
        }
        self.lost.push(LostRange {
            partition,
            from: minute,
            to: minute + 1,
            records: 1,
            gap_written: false,
        });
    }

    fn flush_lost(&mut self) {
        if self.lost.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.lost);
        let mut remaining = Vec::new();
        for mut range in pending {
            if !range.gap_written {
                let line = format!(
                    "g {} {} {{\"v\":{VERSION},\"reason\":\"storage\"}}",
                    range.from, range.to
                );
                match self.append(&range.partition, range.from / 60, &line) {
                    Ok(()) => range.gap_written = true,
                    Err(error) => {
                        self.degrade(&format!("writing a history coverage gap failed: {error}"));
                        remaining.push(range);
                        continue;
                    }
                }
            }
            let finding = Finding {
                detector: "collector".into(),
                rule: "history_lost".into(),
                severity: "warning",
                source: None,
                evidence: BTreeMap::from([
                    ("records".into(), range.records as i64),
                    ("minutes".into(), range.to.saturating_sub(range.from) as i64),
                ]),
            };
            let line = format!("f {} {}", range.from * 60, finding.to_record_json());
            if let Err(error) = self.append(&range.partition, range.from / 60, &line) {
                self.degrade(&format!("writing a history loss finding failed: {error}"));
                remaining.push(range);
            }
        }
        if remaining.is_empty() {
            self.health.lock().expect("history health").state = "ok";
        }
        self.lost = remaining;
    }

    fn append(&self, partition: &Partition, hour: u64, line: &str) -> io::Result<()> {
        let Some(root) = self.root.as_ref() else {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "history storage is disabled",
            ));
        };
        let dir = root.join(partition_name(partition));
        match fs::symlink_metadata(&dir) {
            Ok(metadata) => check_private_dir(&metadata, self.uid)?,
            Err(_) => {
                DirBuilder::new().mode(0o700).create(&dir)?;
                fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
            }
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(dir.join(segment_name(hour)))?;
        enforce_owner_mode(&file)?;
        file.write_all(line.as_bytes())?;
        file.write_all(b"\n")
    }

    fn prune(&mut self) {
        if self.unavailable {
            return;
        }
        let Some(root) = self.root.clone() else {
            return;
        };
        let cutoff = now_unix_secs().saturating_sub(RETENTION_DAYS * 86400);
        let mut retained: Vec<(u64, PathBuf, u64)> = Vec::new();
        for partition in list_partitions(&root) {
            let dir = root.join(partition_name(&partition));
            if !partition_accepted(&dir, self.uid) {
                continue;
            }
            for hour in segment_hours(&dir) {
                let path = dir.join(segment_name(hour));
                let Ok(metadata) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if !metadata.is_file() {
                    continue;
                }
                if hour.saturating_add(1).saturating_mul(3600) <= cutoff {
                    let _ = fs::remove_file(&path);
                } else {
                    retained.push((hour, path, metadata.len()));
                }
            }
        }
        let mut total: u64 = retained.iter().map(|(_, _, len)| len).sum();
        while total > RETENTION_BYTES && !retained.is_empty() {
            let index = oldest_index(&retained);
            let (_, path, len) = retained.remove(index);
            let _ = fs::remove_file(&path);
            total -= len;
        }
        for partition in list_partitions(&root) {
            let dir = root.join(partition_name(&partition));
            if is_dir_empty(&dir) {
                let _ = fs::remove_dir(&dir);
            }
        }
        self.health.lock().expect("history health").retained_bytes = total;
    }

    fn register(&mut self, key: String, path: PathBuf, label: String) {
        if self.unavailable {
            return;
        }
        {
            let mut workspaces = self.workspaces.lock().expect("history workspaces");
            if workspaces.contains_key(&key) || workspaces.len() >= WORKSPACE_CAP {
                return;
            }
            workspaces.insert(key, (path, label));
            let body = workspaces_json(&workspaces);
            drop(workspaces);
            let Some(root) = self.root.as_ref() else {
                return;
            };
            let file = root.join("workspaces.json");
            let temp = root.join("workspaces.json.new");
            let written = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(&temp)
                .and_then(|mut file| {
                    enforce_owner_mode(&file)?;
                    file.write_all(body.as_bytes())
                });
            if written.and_then(|()| fs::rename(&temp, &file)).is_err() {
                self.degrade("writing workspaces.json failed");
            }
        }
    }

    fn load_workspaces(&mut self, root: &Path) {
        let Ok(text) = fs::read_to_string(root.join("workspaces.json")) else {
            return;
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            return;
        };
        let Some(object) = value.as_object() else {
            return;
        };
        let mut workspaces = self.workspaces.lock().expect("history workspaces");
        workspaces.clear();
        for (key, entry) in object {
            let path = entry.get("path").and_then(Value::as_str);
            let label = entry.get("label").and_then(Value::as_str);
            if let (Some(path), Some(label)) = (path, label) {
                workspaces.insert(key.clone(), (PathBuf::from(path), label.to_owned()));
            }
        }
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
            } => self.page_first(partition, source, agent, controller, from, to, limit),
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
        from: Option<u64>,
        to: Option<u64>,
        limit: Option<u64>,
    ) -> Result<Page, HistoryError> {
        if agent.is_some() || controller.is_some() {
            return Err(HistoryError::Unavailable);
        }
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
                cursor: None,
            });
        }
        let Some(root) = self.root.clone() else {
            return Err(HistoryError::Unavailable);
        };
        let rows = rows_between(
            &root,
            &partition,
            source.as_deref(),
            start,
            to_limit,
            self.uid,
        );
        let findings = findings_between(&root, &partition, start, to_limit, self.uid);
        let cursor = if start > floor {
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
                    from: start,
                    to: to_limit,
                    floor,
                    limit,
                    position: None,
                })
        } else {
            None
        };
        Ok(Page {
            key,
            label,
            from: start,
            to: to_limit,
            rows,
            findings,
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
        let Some(root) = self.root.clone() else {
            return Err(HistoryError::Unavailable);
        };
        let partition = match &cursor.key {
            Some(key) => Partition::Workspace(key.clone()),
            None => Partition::Daemon,
        };
        let limit = cursor.limit.clamp(1, 360);
        let to_limit = cursor.from;
        let start = cursor.floor.max(to_limit.saturating_sub(limit));
        let oldest = oldest_segment_hour(&root, &partition);
        if oldest.is_none_or(|hour| start / 60 < hour) {
            return Err(HistoryError::ExpiredCursor);
        }
        let (key, label) = match &partition {
            Partition::Workspace(key) => (Some(key.clone()), self.label_of(key)),
            Partition::Daemon => (None, None),
        };
        let (rows, findings) = if start >= to_limit {
            (Vec::new(), Vec::new())
        } else {
            (
                rows_between(
                    &root,
                    &partition,
                    cursor.source.as_deref(),
                    start,
                    to_limit,
                    self.uid,
                ),
                findings_between(&root, &partition, start, to_limit, self.uid),
            )
        };
        let next = if start > cursor.floor && start < to_limit {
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
                    from: start,
                    to: to_limit,
                    floor: cursor.floor,
                    limit,
                    position: None,
                })
        } else {
            None
        };
        Ok(Page {
            key,
            label,
            from: start,
            to: to_limit,
            rows,
            findings,
            cursor: next,
        })
    }
}

fn rows_between(
    root: &Path,
    partition: &Partition,
    source: Option<&str>,
    start: u64,
    end: u64,
    uid: u32,
) -> Vec<Row> {
    let target = load_partition(root, partition, uid);
    let extra = (!matches!(partition, Partition::Daemon))
        .then(|| load_partition(root, &Partition::Daemon, uid));
    let daemon: &PartitionData = extra.as_ref().unwrap_or(&target);
    let now = now_minute();
    let covered_since = daemon.starts.iter().next_back().copied();
    let mut rows = Vec::with_capacity((end - start) as usize);
    for minute in (start..end).rev() {
        if let Some(body) = minute_body(&target, source, minute) {
            rows.push(Row::Data {
                minute,
                source: source.map(str::to_owned),
                body: Box::new(body),
            });
            continue;
        }
        if let Some(reason) = gap_at(&target, minute).or_else(|| gap_at(daemon, minute)) {
            rows.push(Row::Gap { minute, reason });
            continue;
        }
        let covered = daemon.heartbeats.contains(&minute)
            || covered_since.is_some_and(|begin| minute >= begin && minute <= now);
        rows.push(if covered {
            Row::Zero { minute }
        } else {
            Row::Gap {
                minute,
                reason: "uncovered",
            }
        });
    }
    rows
}

fn minute_body(data: &PartitionData, source: Option<&str>, minute: u64) -> Option<MinuteBody> {
    let records = data.minutes.get(&minute)?;
    match source {
        Some(name) => records.get(&Some(name.to_owned())).cloned(),
        None => {
            let mut merged = MinuteBody::default();
            for body in records.values() {
                merged.merge(body);
            }
            (!records.is_empty()).then_some(merged)
        }
    }
}

fn gap_at(data: &PartitionData, minute: u64) -> Option<&'static str> {
    data.gaps
        .iter()
        .find(|(from, to, _)| *from <= minute && minute < *to)
        .map(|(_, _, reason)| *reason)
}

fn findings_between(
    root: &Path,
    partition: &Partition,
    start: u64,
    end: u64,
    uid: u32,
) -> Vec<PageFinding> {
    let mut partitions = match partition {
        Partition::Workspace(_) => vec![partition.clone()],
        Partition::Daemon => list_partitions(root),
    };
    partitions.sort_by_key(|entry| match entry {
        Partition::Daemon => (0, String::new()),
        Partition::Workspace(key) => (1, key.clone()),
    });
    let mut out = Vec::new();
    for entry in &partitions {
        let data = load_partition(root, entry, uid);
        for (at, finding) in data.findings {
            let minute = at / 60;
            if minute < start || minute >= end {
                continue;
            }
            out.push(PageFinding {
                finding,
                at,
                workspace: match entry {
                    Partition::Workspace(key) => Some(key.clone()),
                    Partition::Daemon => None,
                },
            });
        }
    }
    out
}

fn load_partition(root: &Path, partition: &Partition, uid: u32) -> PartitionData {
    let mut data = PartitionData::default();
    let dir = root.join(partition_name(partition));
    if !partition_accepted(&dir, uid) {
        return data;
    }
    let hours = segment_hours(&dir);
    data.oldest_hour = hours.first().copied();
    for hour in hours {
        let path = dir.join(segment_name(hour));
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        let Some(end) = bytes.iter().rposition(|&byte| byte == b'\n') else {
            continue;
        };
        for line in String::from_utf8_lossy(&bytes[..=end]).lines() {
            let Some((kind, numbers, body)) = parse_line(line) else {
                continue;
            };
            let Some(first) = numbers.first().and_then(|entry| entry.parse::<u64>().ok()) else {
                continue;
            };
            match kind {
                "m" => {
                    let Ok(value) = serde_json::from_str::<Value>(body) else {
                        continue;
                    };
                    let Some(parsed) = MinuteBody::parse(&value) else {
                        continue;
                    };
                    let source = parsed.source.clone();
                    if source.is_none() {
                        data.heartbeats.insert(first);
                    }
                    data.minutes
                        .entry(first)
                        .or_default()
                        .insert(source, parsed);
                }
                "s" => {
                    if body_version(body) != Some(VERSION) {
                        continue;
                    }
                    data.starts.insert(first / 60);
                }
                "f" => {
                    let Ok(value) = serde_json::from_str::<Value>(body) else {
                        continue;
                    };
                    if let Some(finding) = Finding::parse(&value) {
                        data.findings.push((first, finding));
                    }
                }
                "g" => {
                    let Some(second) = numbers.get(1).and_then(|entry| entry.parse::<u64>().ok())
                    else {
                        continue;
                    };
                    let Ok(value) = serde_json::from_str::<Value>(body) else {
                        continue;
                    };
                    if value.get("v").and_then(Value::as_u64) != Some(VERSION) {
                        continue;
                    }
                    let Some(reason) = value.get("reason").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(reason) = GAP_REASONS.iter().find(|known| **known == reason) else {
                        continue;
                    };
                    data.gaps.push((first, second, reason));
                }
                _ => {}
            }
        }
    }
    data
}

fn scan_partition(
    root: &Path,
    partition: &Partition,
    truncations: &mut Vec<(Partition, u64, u64)>,
) -> Option<u64> {
    let dir = root.join(partition_name(partition));
    let mut latest = None;
    for hour in segment_hours(&dir) {
        let path = dir.join(segment_name(hour));
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else { continue };
        let complete = bytes
            .iter()
            .rposition(|&byte| byte == b'\n')
            .map_or(0, |end| end + 1);
        if complete < bytes.len() {
            if bytes[complete..].iter().all(|&byte| byte == 0) {
                continue;
            }
            if let Ok(handle) = OpenOptions::new().write(true).open(&path) {
                let _ = handle.set_len(complete as u64);
            }
            let tail = String::from_utf8_lossy(&bytes[complete..]);
            let minute = tail
                .split(' ')
                .nth(1)
                .and_then(|entry| entry.parse::<u64>().ok());
            let (from, to) = match minute {
                Some(minute) => (minute, minute + 1),
                None => (hour * 60, hour.saturating_mul(60) + 60),
            };
            truncations.push((partition.clone(), from, to));
        }
        for line in String::from_utf8_lossy(&bytes[..complete]).lines() {
            if let Some(minute) = line_minute(line) {
                latest = Some(latest.map_or(minute, |seen: u64| seen.max(minute)));
            }
        }
    }
    latest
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

fn line_minute(line: &str) -> Option<u64> {
    let (kind, rest) = line.split_once(' ')?;
    let (number, body) = rest.split_once(' ')?;
    if body_version(body) != Some(VERSION) {
        return None;
    }
    match kind {
        "m" => number.parse().ok(),
        "s" => number.parse::<u64>().ok().map(|secs| secs / 60),
        _ => None,
    }
}

fn body_version(body: &str) -> Option<u64> {
    serde_json::from_str::<Value>(body).ok()?.get("v")?.as_u64()
}

fn record_wire(record: &Record) -> (Partition, u64, String) {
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
            (
                partition.clone(),
                secs / 3600,
                format!("f {secs} {}", finding.to_record_json()),
            )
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

fn ensure_private_dir(path: &Path, uid: u32) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(_) => {
            DirBuilder::new().mode(0o700).recursive(true).create(path)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
            return Ok(());
        }
    };
    check_private_dir(&metadata, uid)
}

fn check_private_dir(metadata: &fs::Metadata, uid: u32) -> io::Result<()> {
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

fn enforce_owner_mode(file: &fs::File) -> io::Result<()> {
    if file.metadata()?.mode() & 0o077 != 0 {
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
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

fn segment_hours(dir: &Path) -> Vec<u64> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut hours = Vec::new();
    for entry in entries.flatten() {
        if let Some(hour) = parse_segment_name(&entry.file_name().to_string_lossy()) {
            hours.push(hour);
        }
    }
    hours.sort_unstable();
    hours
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

fn oldest_segment_hour(root: &Path, partition: &Partition) -> Option<u64> {
    segment_hours(&root.join(partition_name(partition)))
        .into_iter()
        .next()
}

fn oldest_index(segments: &[(u64, PathBuf, u64)]) -> usize {
    let mut best = 0;
    for (index, (hour, _, _)) in segments.iter().enumerate() {
        if *hour < segments[best].0 {
            best = index;
        }
    }
    best
}

fn is_dir_empty(dir: &Path) -> bool {
    fs::read_dir(dir)
        .map(|mut entries| entries.next().is_none())
        .unwrap_or(true)
}

fn workspaces_json(workspaces: &BTreeMap<String, (PathBuf, String)>) -> String {
    let mut out = Map::new();
    for (key, (path, label)) in workspaces {
        out.insert(
            key.clone(),
            json!({ "path": path.display().to_string(), "label": label }),
        );
    }
    Value::Object(out).to_string()
}

fn u64_array(value: Option<&Value>, len: usize) -> Option<Vec<u64>> {
    let items = value?.as_array()?;
    if items.len() != len {
        return None;
    }
    items.iter().map(Value::as_u64).collect()
}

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

    fn uid_of(path: &Path) -> u32 {
        fs::metadata(path).unwrap().uid()
    }

    fn temp_history() -> (tempfile::TempDir, Arc<History>) {
        let dir = tempfile::tempdir().unwrap();
        let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
        (dir, history)
    }

    /// Runs as a barrier: the writer answers only after earlier commands.
    fn drain(history: &History) {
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
            floor: 0,
            limit: 60,
            position: None,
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

    fn minute_time(minute: u64) -> SystemTime {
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

    fn minute_record(minute: u64, partition: Partition, turns: u64) -> Record {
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
                evidence: BTreeMap::from([("hits".into(), 3)]),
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
        fs::write(&segment, &bytes[..bytes.len() - 10]).unwrap();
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
        fs::write(
            root.join("daemon").join(segment_name(old)),
            "s 1 {\"v\":1}\n",
        )
        .unwrap();
        let file = File::create(root.join("w-a").join(segment_name(first))).unwrap();
        file.set_len(33 << 20).unwrap();
        let file = File::create(root.join("w-b").join(segment_name(second))).unwrap();
        file.set_len(33 << 20).unwrap();
        fs::write(
            root.join("w-c").join(segment_name(fresh)),
            "m 1 {\"v\":1}\n",
        )
        .unwrap();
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
        assert!(message.contains("Is a directory"), "last_error: {message}");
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
        let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
        drain(&history);
        for key in ["loose", "linked", "good"] {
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
        let mut segment = File::create(daemon.join(segment_name(hour))).unwrap();
        write!(segment, "m {minute} {{\"v\":1,\"sour").unwrap();
        drop(segment);
        let sparse_dir = root.join("w-sparse");
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&sparse_dir)
            .unwrap();
        let sparse = sparse_dir.join(segment_name(hour));
        File::create(&sparse).unwrap().set_len(8192).unwrap();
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
            evidence: BTreeMap::from([("records".into(), 1)]),
        };
        let stale_finding = finding
            .to_record_json()
            .to_string()
            .replace("\"v\":1", "\"v\":2");
        fs::write(
            daemon.join(segment_name(hour)),
            format!(
                "m {minute} {stale}\ns {secs} {{\"v\":2}}\ng {} {} {{\"v\":2,\"reason\":\"storage\"}}\nf {secs} {stale_finding}\n",
                minute - 5,
                minute - 3
            ),
        )
        .unwrap();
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
}

#[cfg(test)]
mod properties {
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
}
