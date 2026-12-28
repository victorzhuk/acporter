//! Content-free workload telemetry: the fact collector, the private minute
//! history and OTLP/HTTP export.
//!
//! The collector turns supervised-session facts into workspace-scoped
//! counters and histograms, serves scoped snapshots and paged history over
//! the private socket, and exports cumulative metrics to a loopback
//! Collector. No payload, path, prompt, answer or handle enters a record:
//! workspaces are named by a one-way key derived from the canonical path.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{
    Receiver, RecvTimeoutError, Sender, SyncSender, TryRecvError, TrySendError, sync_channel,
};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use session::observe::{
    DeadlinePhase, Direction, Fact, Observer, Outcome, PermissionOutcome, ToolKind, ToolStatus,
    WorkerId,
};
use session::registry::{Export, Telemetry};
use session::supervisor::{IdentityApproval, IdentitySlot, Limits};

pub(crate) mod detect;
pub(crate) mod engine;
pub(crate) mod export;
pub(crate) mod history;
pub(crate) mod journal;
mod json_de;

pub(crate) use history::BOUNDS as HISTOGRAM_BOUNDS;

/// Queued observations per subscriber; further ones are dropped and later
/// reported as a gap.
pub(crate) const QUEUE_CAP: usize = 256;
/// Observation subscribers the daemon serves.
pub(crate) const OBSERVER_CAP: usize = 64;
/// Distinct workspace keys; further workloads stay unattributed.
pub(crate) const GROUP_CAP: usize = 1024;

const HISTORY_LOST_RULE: &str = "history_lost";
const ERROR_TEXT_CAP: usize = 200;

/// The IPC operation a counted frame belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Operation {
    Spawn,
    Send,
    Close,
    Status,
    Claim,
    Interrupt,
    Unclassified,
}

impl Operation {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Spawn => "spawn",
            Self::Send => "send",
            Self::Close => "close",
            Self::Status => "status",
            Self::Claim => "claim",
            Self::Interrupt => "interrupt",
            Self::Unclassified => "unclassified",
        }
    }
}

/// The wire a transfer moved on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Link {
    Ipc,
    Acp,
}

impl Link {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ipc => "ipc",
            Self::Acp => "acp",
        }
    }
}

/// Direction of a counted transfer, from the daemon's perspective.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Way {
    In,
    Out,
}

impl Way {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::In => "in",
            Self::Out => "out",
        }
    }
}

/// A refused request the daemon counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rejection {
    Capacity,
    Busy,
    Connections,
    InFlight,
}

impl Rejection {
    fn index(self) -> usize {
        match self {
            Self::Capacity => 0,
            Self::Busy => 1,
            Self::Connections => 2,
            Self::InFlight => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::Busy => "busy",
            Self::Connections => "connections",
            Self::InFlight => "in_flight",
        }
    }
}

/// Lengths counted for one traffic key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Traffic {
    pub bytes: u64,
    pub frames: u64,
}

/// The scope a read operation addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Scope {
    Workspace { key: String, label: String },
    Daemon,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn cancelled(stop: &Receiver<()>) -> bool {
    !matches!(stop.try_recv(), Err(TryRecvError::Empty))
}

fn outcome_name(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::EndTurn => "end_turn",
        Outcome::Cancelled => "cancelled",
        Outcome::Other => "other",
        Outcome::Timeout => "timeout",
        Outcome::OutputLimit => "output_limit",
        Outcome::WorkerError => "worker_error",
        Outcome::Protocol => "protocol",
        Outcome::Failed => "failed",
    }
}

fn tool_kind_name(kind: ToolKind) -> &'static str {
    match kind {
        ToolKind::Read => "read",
        ToolKind::Edit => "edit",
        ToolKind::Execute => "execute",
        ToolKind::Other => "other",
        ToolKind::Unknown => "unknown",
    }
}

fn tool_status_name(status: ToolStatus) -> &'static str {
    match status {
        ToolStatus::Pending => "pending",
        ToolStatus::Completed => "completed",
        ToolStatus::Failed => "failed",
        ToolStatus::Other => "other",
    }
}

/// One-way 32-hex workspace name: two FNV-1a 64 hashes over the canonical
/// path bytes, the second over the reversed byte order.
pub(crate) fn workspace_key(canonical: &Path) -> String {
    let text = canonical.to_string_lossy();
    let bytes = text.as_bytes();
    let forward = fnv1a(bytes);
    let mut reversed = bytes.to_vec();
    reversed.reverse();
    format!("{forward:016x}{:016x}", fnv1a(&reversed))
}

pub(crate) fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 14_695_981_039_346_656_037;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

/// The last two path components, or the single component at the root.
pub(crate) fn workspace_label(canonical: &Path) -> String {
    let name = |path: &Path| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
    };
    match canonical.parent() {
        Some(parent) if parent != Path::new("/") => match (name(parent), name(canonical)) {
            (Some(parent_name), Some(name)) => format!("{parent_name}/{name}"),
            _ => name(canonical).unwrap_or_else(|| "/".to_owned()),
        },
        _ => name(canonical).unwrap_or_else(|| "/".to_owned()),
    }
}

/// UTC RFC 3339 with milliseconds and a `Z` suffix.
pub(crate) fn rfc3339(unix_millis: u128) -> String {
    let secs = u64::try_from(unix_millis / 1000).unwrap_or(u64::MAX);
    let millis = (unix_millis % 1000) as u32;
    let (year, month, day, hour, minute, second) = civil_from_unix(secs);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// UTC RFC 3339 at second precision.
fn rfc3339_secs(unix_secs: u64) -> String {
    let (year, month, day, hour, minute, second) = civil_from_unix(unix_secs);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn system_time_millis(at: SystemTime) -> u128 {
    at.duration_since(UNIX_EPOCH)
        .map(|delta| delta.as_millis())
        .unwrap_or(0)
}

fn unix_minute_of(at: SystemTime) -> u64 {
    (system_time_millis(at) / 1000 / 60) as u64
}

fn now_rfc3339() -> String {
    rfc3339(system_time_millis(SystemTime::now()))
}

/// Days-from-civil inverse (Howard Hinnant's algorithm).
fn civil_from_unix(secs: u64) -> (i64, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let rest = secs % 86_400;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = if month <= 2 { year + 1 } else { year };
    (
        year,
        month,
        day,
        (rest / 3600) as u32,
        ((rest % 3600) / 60) as u32,
        (rest % 60) as u32,
    )
}

/// Records one sample into the fixed [`HISTOGRAM_BOUNDS`] buckets: bucket
/// `i` holds values in `(bounds[i-1], bounds[i]]`, the last bucket holds
/// the overflow.
fn record_hist(hist: &mut history::Hist, ms: f64) {
    hist.count += 1;
    hist.sum_ms += ms;
    let slot = HISTOGRAM_BOUNDS.iter().filter(|&&bound| bound < ms).count();
    hist.buckets[slot] += 1;
}

fn elapsed_ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn truncate_text(text: &str) -> String {
    text.chars().take(ERROR_TEXT_CAP).collect()
}

/// A workspace a fact or transfer belongs to, once group capacity is
/// respected: past [`GROUP_CAP`] distinct keys new workloads stay
/// unattributed and coverage records the overflow.
fn attribute(state: &mut State, key: Option<String>) -> Option<String> {
    match key {
        Some(key) if state.known_keys.contains(&key) => Some(key),
        Some(key) if state.known_keys.len() < GROUP_CAP => {
            state.known_keys.insert(key.clone());
            Some(key)
        }
        Some(_) => {
            state.coverage.overflow += 1;
            None
        }
        None => None,
    }
}

type GroupKey = (Option<String>, Option<String>);

/// One minute bucket: workspace key, source, agent, controller and
/// whether the bucket collects samples past the labeled-tuple cap.
type MinuteKey = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
);

/// Labeled tuples one workspace minute keeps; the next new tuple and
/// every later one land in the reserved overflow bucket.
const MINUTE_TUPLES: usize = 63;

type LabelTuple = (Option<String>, Option<String>, Option<String>);

/// A detector finding awaiting retention, with the labels of the
/// observation that produced it.
type Detection = (
    detect::Detection,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    WorkerId,
);

/// Distinct terminal tool keys one turn tracks per worker before further
/// calls lose their identity.
const TURN_TOOL_KEYS: usize = 256;

/// Minute accounting for one terminal tool call of an active turn.
enum ToolCount {
    Tracked(String),
    Coverage,
}

/// The slot of a permission decision: allow, reject, expiry, cancel, other.
fn permission_index(outcome: PermissionOutcome) -> usize {
    match outcome {
        PermissionOutcome::Allow => 0,
        PermissionOutcome::Reject => 1,
        PermissionOutcome::Expired => 2,
        PermissionOutcome::Cancel => 3,
        PermissionOutcome::Other => 4,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct TrafficKey {
    key: Option<String>,
    source: Option<String>,
    op: Operation,
    link: Link,
    way: Way,
}

#[derive(Default)]
struct Aggregate {
    turns: u64,
    outcomes: BTreeMap<&'static str, u64>,
    cold: history::Hist,
    first_answer: history::Hist,
    turn: history::Hist,
    permission: history::Hist,
    rejections: [u64; 4],
    backpressure: [u64; 2],
    tools: BTreeMap<String, u64>,
    decisions: [u64; 5],
    prompt_bytes: u64,
    answer_bytes: u64,
    workers_started: u64,
    workers_closed: u64,
    coverage_labels: u64,
    coverage_tools: u64,
    traffic: history::TrafficBody,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerState {
    Starting,
    Idle,
    Busy,
}

impl WorkerState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Busy => "busy",
        }
    }
}

/// The last resource sample of one worker. A failed read keeps the last
/// good values and marks the state unavailable; it never fabricates a zero.
/// The state starts unavailable, and a partial read keeps the sample age
/// of the last complete read.
#[derive(Debug)]
struct ResourceState {
    memory: Option<u64>,
    cpu: Option<u64>,
    cpu_util: Option<f64>,
    unavailable: bool,
    sampled: Option<Instant>,
    previous: Option<(Instant, u64)>,
}

impl Default for ResourceState {
    fn default() -> Self {
        Self {
            memory: None,
            cpu: None,
            cpu_util: None,
            unavailable: true,
            sampled: None,
            previous: None,
        }
    }
}

fn update_resources(
    resource: &mut ResourceState,
    memory: Option<u64>,
    cpu: Option<u64>,
    now: Instant,
) {
    match (memory, cpu) {
        (Some(memory), Some(cpu)) => {
            resource.cpu_util = match resource.previous {
                Some((at, previous_cpu)) => {
                    let elapsed_us = now.saturating_duration_since(at).as_micros();
                    if elapsed_us > 0 && cpu >= previous_cpu {
                        Some((cpu - previous_cpu) as f64 / elapsed_us as f64)
                    } else {
                        None
                    }
                }
                None => None,
            };
            resource.memory = Some(memory);
            resource.cpu = Some(cpu);
            resource.previous = Some((now, cpu));
            resource.unavailable = false;
            resource.sampled = Some(now);
        }
        (memory, cpu) => {
            if let Some(memory) = memory {
                resource.memory = Some(memory);
            }
            if let Some(cpu) = cpu {
                resource.cpu = Some(cpu);
                resource.previous = Some((now, cpu));
            }
            resource.cpu_util = None;
            resource.unavailable = true;
        }
    }
}

struct Worker {
    key: Option<String>,
    source: Option<String>,
    label: Option<String>,
    controller: Option<String>,
    model: Option<String>,
    agent: Option<String>,
    role: Option<String>,
    provider: Option<String>,
    effort: Option<String>,
    mode: Option<String>,
    read_only: Option<bool>,
    warm: bool,
    state: WorkerState,
    op: Operation,
    started_at: Instant,
    began: Option<Instant>,
    permission_since: Option<Instant>,
    last_activity: Option<Instant>,
    last_outcome: Option<&'static str>,
    turns: u64,
    last_turn_ms: Option<u64>,
    tools: BTreeMap<String, u64>,
    active_turn: Option<u64>,
    turn_tools: BTreeSet<u32>,
    traffic_in: Traffic,
    traffic_out: Traffic,
    resource: ResourceState,
    runtime: Arc<CollectorRuntime>,
}

#[derive(Debug, Default)]
struct Coverage {
    lost: u64,
    overflow: u64,
    /// Samples redirected to a minute overflow bucket.
    labels: u64,
}

/// Minutes of one workspace partition whose records the history refused,
/// reported as a storage gap plus a finding once writes work again.
/// Adjacent and overlapping refused minutes join one range; a range whose
/// extent changes rewrites its gap.
const LOSS_RANGE_CAP: usize = 8;

struct LossRange {
    partition: history::Partition,
    from: u64,
    to: u64,
    records: u64,
    gap_written: bool,
    /// Collector report time; `None` attributes a storage write failure to
    /// the start of its lost interval.
    reported_at: Option<SystemTime>,
}

impl LossRange {
    fn merge_report_time(
        left: Option<SystemTime>,
        right: Option<SystemTime>,
    ) -> Option<SystemTime> {
        match (left, right) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (Some(at), None) | (None, Some(at)) => Some(at),
            (None, None) => None,
        }
    }

    fn merge(ranges: &mut Vec<Self>, incoming: Self) {
        let incoming_from = incoming.from;
        let incoming_to = incoming.to;
        let incoming_gap = incoming.gap_written;
        let mut merged = incoming;
        let mut matched: Option<(u64, u64, bool)> = None;
        let mut matched_count = 0usize;
        ranges.retain(|range| {
            if range.partition != merged.partition
                || merged.to < range.from
                || merged.from > range.to
            {
                return true;
            }
            matched_count += 1;
            matched = Some((range.from, range.to, range.gap_written));
            merged.from = merged.from.min(range.from);
            merged.to = merged.to.max(range.to);
            merged.records += range.records;
            merged.reported_at = Self::merge_report_time(merged.reported_at, range.reported_at);
            false
        });
        merged.gap_written = match (matched_count, matched) {
            (0, _) => incoming_gap,
            (1, Some((from, to, gap_written))) => {
                merged.from == from
                    && merged.to == to
                    && (gap_written
                        || (incoming_from == merged.from
                            && incoming_to == merged.to
                            && incoming_gap))
            }
            _ => false,
        };
        ranges.push(merged);
    }

    fn bound(ranges: &mut Vec<Self>, partition: &history::Partition) {
        let count = ranges
            .iter()
            .filter(|range| &range.partition == partition)
            .count();
        if count <= LOSS_RANGE_CAP {
            return;
        }
        let mut merged: Option<Self> = None;
        ranges.retain_mut(|range| {
            if &range.partition != partition {
                return true;
            }
            match &mut merged {
                Some(merged) => {
                    merged.from = merged.from.min(range.from);
                    merged.to = merged.to.max(range.to);
                    merged.records += range.records;
                    merged.gap_written = false;
                    merged.reported_at =
                        Self::merge_report_time(merged.reported_at, range.reported_at);
                    false
                }
                slot @ None => {
                    *slot = Some(Self {
                        partition: range.partition.clone(),
                        from: range.from,
                        to: range.to,
                        records: range.records,
                        gap_written: false,
                        reported_at: range.reported_at,
                    });
                    false
                }
            }
        });
        if let Some(merged) = merged {
            ranges.push(merged);
        }
    }
}

#[derive(Default)]
struct State {
    workers: HashMap<WorkerId, Worker>,
    known_keys: BTreeSet<String>,
    groups: BTreeMap<GroupKey, Aggregate>,
    minute_groups: BTreeMap<MinuteKey, Aggregate>,
    /// Labeled tuples of the open minute, per workspace key.
    minute_tuples: BTreeMap<String, BTreeSet<LabelTuple>>,
    traffic: BTreeMap<TrafficKey, Traffic>,
    coverage: Coverage,
    open_minute: Option<u64>,
    last_sample: Option<(Instant, SystemTime)>,
    loss: Vec<LossRange>,
    loops: detect::Loops,
}

struct Subscriber {
    id: u64,
    key: Option<String>,
    sender: SyncSender<Value>,
    last_seq: u64,
    lost: u64,
}

struct Exporter {
    stop: Sender<()>,
    handle: thread::JoinHandle<()>,
}

#[derive(Debug, Default)]
struct ExportHealth {
    attempted: u64,
    succeeded: u64,
    failed: u64,
    rejected: u64,
    partial: u64,
    last_success: Option<SystemTime>,
    last_error: Option<String>,
}

pub(crate) struct CollectorRuntime {
    known_sources: BTreeSet<String>,
    approval: IdentityApproval,
    limits: Limits,
}

struct WorkerAtomics {
    last_activity_ns: AtomicU64,
    acp_in_bytes: AtomicU64,
    acp_in_frames: AtomicU64,
    acp_in_events: AtomicU64,
    acp_out_bytes: AtomicU64,
    acp_out_frames: AtomicU64,
    acp_out_events: AtomicU64,
}

impl Default for WorkerAtomics {
    fn default() -> Self {
        Self {
            last_activity_ns: AtomicU64::new(0),
            acp_in_bytes: AtomicU64::new(0),
            acp_in_frames: AtomicU64::new(0),
            acp_in_events: AtomicU64::new(0),
            acp_out_bytes: AtomicU64::new(0),
            acp_out_frames: AtomicU64::new(0),
            acp_out_events: AtomicU64::new(0),
        }
    }
}

pub(crate) struct Collector {
    state: Mutex<State>,
    /// Lock order: `state` outer, `worker_atomics` inner. Hot-path
    /// `Fact::Activity` and `Fact::Transfer` take shared read access only.
    worker_atomics: RwLock<HashMap<WorkerId, Arc<WorkerAtomics>>>,
    epoch: Instant,
    publish: Mutex<()>,
    subscribers: Mutex<Vec<Subscriber>>,
    next_subscriber: AtomicU64,
    seq: AtomicU64,
    history: Arc<history::History>,
    journal: Arc<journal::Journal>,
    instance: String,
    started: SystemTime,
    settings: Telemetry,
    export: Mutex<ExportHealth>,
    exporter: Mutex<Option<Exporter>>,
    engines: Arc<engine::Engines>,
    engine_findings: Mutex<Receiver<engine::EngineFinding>>,
    runtime: RwLock<Arc<CollectorRuntime>>,
}

pub(crate) fn export_endpoint(settings: &Telemetry) -> Result<Option<export::Endpoint>, String> {
    match settings.export {
        Export::Noop => Ok(None),
        Export::Otlp => export::parse_endpoint(settings.endpoint.as_deref().unwrap_or_default())
            .map(Some)
            .map_err(|reason| format!("telemetry.endpoint: {reason}")),
    }
}

impl Collector {
    /// Starts the collector. An `Otlp` export with an unusable endpoint or an
    /// exporter thread that cannot spawn is a configuration error; `Noop`
    /// starts no exporter thread. The journal lives beside the history under
    /// `<history dir>/journal`, or stays unavailable without a state
    /// directory. `approval` rechecks every published identity label.
    pub(crate) fn start(
        settings: Telemetry,
        limits: Limits,
        history: Arc<history::History>,
        mut known_sources: BTreeSet<String>,
        journal_dir: Option<PathBuf>,
        uid: u32,
        approval: IdentityApproval,
    ) -> Result<Arc<Collector>, String> {
        let endpoint = export_endpoint(&settings)?;
        let interval = Duration::from_secs(settings.interval_secs.max(1));
        let (findings, engine_findings) = sync_channel(engine::FINDING_QUEUE);
        let engines = engine::Engines::start(&settings.detectors, findings);
        let journal = journal::Journal::start(history.instance(), journal_dir, uid);
        known_sources.retain(|source| safe_source(source));
        let runtime = Arc::new(CollectorRuntime {
            known_sources,
            approval,
            limits,
        });
        let collector = Arc::new(Self {
            state: Mutex::new(State::default()),
            worker_atomics: RwLock::new(HashMap::new()),
            epoch: Instant::now(),
            publish: Mutex::new(()),
            subscribers: Mutex::new(Vec::new()),
            next_subscriber: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            instance: history.instance().to_owned(),
            history,
            journal,
            started: SystemTime::now(),
            settings,
            export: Mutex::new(ExportHealth::default()),
            exporter: Mutex::new(None),
            engines,
            engine_findings: Mutex::new(engine_findings),
            runtime: RwLock::new(runtime),
        });
        if let Some(endpoint) = endpoint {
            let (stop, stopped) = std::sync::mpsc::channel();
            let worker = Arc::downgrade(&collector);
            let handle = match thread::Builder::new()
                .name("telemetry-export".into())
                .spawn(move || Self::export_loop(worker, endpoint, stopped, interval))
            {
                Ok(handle) => handle,
                Err(error) => {
                    collector.stop();
                    return Err(format!("cannot start the telemetry exporter: {error}"));
                }
            };
            *lock(&collector.exporter) = Some(Exporter { stop, handle });
        }
        Ok(collector)
    }

    pub(crate) fn runtime(&self) -> Arc<CollectorRuntime> {
        Arc::clone(&self.runtime.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Atomically replaces reloadable telemetry configuration. Export mode,
    /// endpoint, and detector processes stay restart-only.
    pub(crate) fn reload(
        &self,
        mut known_sources: BTreeSet<String>,
        approval: IdentityApproval,
        limits: Limits,
    ) {
        known_sources.retain(|source| safe_source(source));
        let next = Arc::new(CollectorRuntime {
            known_sources,
            approval,
            limits,
        });
        *self.runtime.write().unwrap_or_else(PoisonError::into_inner) = next;
    }

    /// Resolves a read scope without registering it. Analyst reads use
    /// this half only: an unknown directory resolves but never enters the
    /// workspace index. `None` is the daemon scope; a workspace must be an
    /// existing directory named by an absolute path.
    pub(crate) fn resolve(&self, cwd: Option<&str>) -> Result<Scope, ()> {
        Ok(Self::canonical_scope(cwd)?.0)
    }

    /// Resolves a scope and registers an unknown workspace, so workload
    /// telemetry attributes it later. Native callers only.
    pub(crate) fn scope(&self, cwd: Option<&str>) -> Result<Scope, ()> {
        let (scope, canonical) = Self::canonical_scope(cwd)?;
        if let (Scope::Workspace { key, label }, Some(path)) = (&scope, canonical) {
            self.register_workspace(key, &path, label);
        }
        Ok(scope)
    }

    /// Registers and scopes an already-canonicalized workspace directory.
    pub(crate) fn scope_canonical(&self, canonical: &Path) -> Scope {
        let key = workspace_key(canonical);
        let label = workspace_label(canonical);
        self.register_workspace(&key, canonical, &label);
        Scope::Workspace { key, label }
    }

    fn register_workspace(&self, key: &str, canonical: &Path, label: &str) {
        let workspaces = self.history.workspaces();
        let known = {
            let table = lock(&workspaces);
            table.contains_key(key)
        };
        if !known {
            self.history.register(key, canonical, label);
        }
    }

    /// The pure half of scope resolution, carrying the canonical path so
    /// the registering caller can index it.
    fn canonical_scope(cwd: Option<&str>) -> Result<(Scope, Option<PathBuf>), ()> {
        let Some(cwd) = cwd else {
            return Ok((Scope::Daemon, None));
        };
        let path = Path::new(cwd);
        if !path.is_absolute() {
            return Err(());
        }
        let canonical = path.canonicalize().map_err(|_| ())?;
        if !canonical.is_dir() {
            return Err(());
        }
        Ok((
            Scope::Workspace {
                key: workspace_key(&canonical),
                label: workspace_label(&canonical),
            },
            Some(canonical),
        ))
    }

    /// True when the history workspace table knows the key.
    pub(crate) fn known_workspace(&self, key: &str) -> bool {
        let workspaces = self.history.workspaces();
        lock(&workspaces).contains_key(key)
    }

    /// Registers an observation stream. `None` receives every observation;
    /// `Some(key)` receives that workspace and unattributed ones.
    pub(crate) fn subscribe(&self, key: Option<String>) -> Result<(u64, Receiver<Value>), ()> {
        let (sender, receiver) = sync_channel(QUEUE_CAP);
        let mut subscribers = lock(&self.subscribers);
        if subscribers.len() >= OBSERVER_CAP {
            return Err(());
        }
        let id = self.next_subscriber.fetch_add(1, Ordering::SeqCst) + 1;
        subscribers.push(Subscriber {
            id,
            key,
            sender,
            last_seq: self.seq.load(Ordering::SeqCst),
            lost: 0,
        });
        Ok((id, receiver))
    }

    pub(crate) fn unsubscribe(&self, id: u64) {
        lock(&self.subscribers).retain(|subscriber| subscriber.id != id);
    }

    /// The last history writer error, for the unavailable reply.
    pub(crate) fn history_last_error(&self) -> Option<String> {
        self.history.health().last_error
    }

    /// Counts one wire transfer of lengths only.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn traffic(
        &self,
        link: Link,
        way: Way,
        op: Operation,
        key: Option<&str>,
        source: Option<&str>,
        agent: Option<&str>,
        controller: Option<&str>,
        amount: Traffic,
    ) {
        // Invalid labels are stripped at the boundary; the sample stays and
        // counts as unattributed for that label slot.
        let source = source.filter(|source| safe_source(source));
        let agent = agent.filter(|agent| journal::safe_agent(agent));
        let controller = controller.filter(|controller| journal::safe_controller(controller));
        let mut state = lock(&self.state);
        let key = attribute(&mut state, key.map(str::to_owned));
        let source = source.map(str::to_owned);
        let traffic_key = TrafficKey {
            key: key.clone(),
            source: source.clone(),
            op,
            link,
            way,
        };
        let cumulative = state.traffic.entry(traffic_key).or_default();
        cumulative.bytes += amount.bytes;
        cumulative.frames += amount.frames;
        record_minute_traffic(
            &mut state, &key, &source, agent, controller, link, way, amount,
        );
    }

    /// Counts a refused request at the daemon boundary.
    pub(crate) fn rejection(&self, rejection: Rejection) {
        let mut state = lock(&self.state);
        let index = rejection.index();
        sample_update(&mut state, &None, &None, None, None, |group| {
            group.rejections[index] += 1;
        });
    }

    /// Counts a write that blocked on a stalled reader.
    pub(crate) fn backpressure(&self, link: Link) {
        let index = match link {
            Link::Ipc => 0,
            Link::Acp => 1,
        };
        let mut state = lock(&self.state);
        sample_update(&mut state, &None, &None, None, None, |group| {
            group.backpressure[index] += 1;
        });
    }

    /// Records one resource sample for every worker and closes the minute
    /// that ended, if any.
    pub(crate) fn sample(
        &self,
        samples: Vec<(WorkerId, Option<u64>, Option<u64>)>,
        now: SystemTime,
    ) {
        let sampled = Instant::now();
        let minute = unix_minute_of(now);
        let mut records: Vec<history::Record> = Vec::new();
        {
            let mut state = lock(&self.state);
            self.drain_worker_atomics_locked(&mut state, None, false);
            for (worker, memory, cpu) in samples {
                if let Some(entry) = state.workers.get_mut(&worker) {
                    update_resources(&mut entry.resource, memory, cpu, sampled);
                }
            }
            state.last_sample = Some((sampled, now));
            match state.open_minute {
                None => state.open_minute = Some(minute),
                Some(open) if open < minute => {
                    records = close_minute(&mut state, open);
                    state.open_minute = Some(minute);
                }
                Some(_) => {}
            }
            for record in records.drain(..) {
                self.submit_record(&mut state, record);
            }
        }
    }

    /// Submits a minute or finding record, first reporting any pending
    /// write loss; a refused record joins the loss range instead.
    fn submit_record(&self, state: &mut State, record: history::Record) {
        let target = match &record {
            history::Record::Minute {
                minute, partition, ..
            } => Some((partition.clone(), *minute)),
            history::Record::Finding { at, partition, .. } => {
                Some((partition.clone(), unix_minute_of(*at)))
            }
            _ => None,
        };
        if target.is_some() {
            self.flush_loss(state);
        }
        if self.history.submit(record) {
            return;
        }
        if let Some((partition, minute)) = target {
            LossRange::merge(
                &mut state.loss,
                LossRange {
                    partition: partition.clone(),
                    from: minute,
                    to: minute + 1,
                    records: 1,
                    gap_written: false,
                    reported_at: None,
                },
            );
            LossRange::bound(&mut state.loss, &partition);
        }
    }

    /// Stores the findings validated engines returned since the last drain.
    pub(crate) fn collect_engine_findings(&self) {
        loop {
            let finding = match lock(&self.engine_findings).try_recv() {
                Ok(finding) => finding,
                Err(_) => break,
            };
            let record = history::Record::Finding {
                at: finding.at,
                partition: partition_of(&finding.key),
                finding: history::Finding {
                    detector: finding.detector,
                    rule: finding.rule,
                    severity: finding.severity,
                    source: finding.source,
                    agent: finding.agent,
                    controller: finding.controller,
                    evidence: finding.evidence,
                    worker_ref: finding.worker.map(|id| history::WorkerRef {
                        instance: self.instance.clone(),
                        id,
                    }),
                },
            };
            let mut state = lock(&self.state);
            self.submit_record(&mut state, record);
        }
    }

    fn flush_loss(&self, state: &mut State) {
        if state.loss.is_empty() {
            return;
        }
        let mut remaining = Vec::new();
        for loss in std::mem::take(&mut state.loss) {
            if let Err(loss) = self.history.submit_loss(loss) {
                remaining.push(loss);
            }
        }
        state.loss = remaining;
    }

    /// Stops the exporter and drains the journal on the daemon's signal stop
    /// path: the queue and the pending gap reach the segments before the
    /// process exits. An in-progress bounded export post finishes before the
    /// worker is joined outside all collector and export health locks.
    pub(crate) fn stop(&self) {
        let exporter = lock(&self.exporter).take();
        if let Some(Exporter { stop, handle }) = exporter {
            let _ = stop.send(());
            drop(stop);
            let _ = handle.join();
        }
        self.journal.stop();
    }

    /// One coherent health sample of the collector state, under one lock.
    pub(crate) fn snapshot(&self, scope: &Scope) -> Value {
        let (key_filter, scope_json) = match scope {
            Scope::Workspace { key, label } => (
                Some(key.clone()),
                json!({ "workspace": key, "label": label }),
            ),
            Scope::Daemon => (None, json!({ "workspace": Value::Null, "label": "*" })),
        };
        let health = self.history.health();
        let history = json!({
            "state": health.state,
            "retainedBytes": health.retained_bytes,
            "lastError": health.last_error,
            "journal": self.journal.health().value(),
        });
        let exporter = self.export_health_json();
        let runtime = self.runtime();
        let (sample_age, sampled_at, members) = {
            let mut state = lock(&self.state);
            self.drain_worker_atomics_locked(&mut state, None, false);
            let members = self.snapshot_state(&state, &runtime, key_filter.as_deref());
            let sample_age = state
                .last_sample
                .as_ref()
                .map(|(at, _)| Value::from(elapsed_ms(at.elapsed())));
            let sampled_at = state
                .last_sample
                .as_ref()
                .map(|(_, at)| Value::String(rfc3339(system_time_millis(*at))));
            (sample_age, sampled_at, members)
        };
        let mut object = Map::new();
        object.insert("v".into(), json!(1));
        object.insert("instance".into(), json!(self.instance));
        object.insert(
            "startedAt".into(),
            json!(rfc3339_secs(system_time_seconds(self.started))),
        );
        object.insert("sampledAt".into(), sampled_at.unwrap_or(Value::Null));
        object.insert("sampleAgeMs".into(), sample_age.unwrap_or(Value::Null));
        object.insert("scope".into(), scope_json);
        object.insert("limits".into(), Self::limits_json(&runtime.limits));
        object.extend(members);
        object.insert("history".into(), history);
        object.insert("exporter".into(), exporter);
        object.insert("engines".into(), self.engines.health());
        Value::Object(object)
    }

    /// The state-derived snapshot members, computed under one lock.
    fn snapshot_state(
        &self,
        state: &State,
        runtime: &CollectorRuntime,
        key_filter: Option<&str>,
    ) -> Map<String, Value> {
        let in_scope = |key: &Option<String>| match key_filter {
            Some(wanted) => key.as_deref() == Some(wanted),
            None => true,
        };
        let mut slots_used = 0u64;
        let mut pending_starts = 0u64;
        let mut workers: Vec<(&WorkerId, &Worker)> = state
            .workers
            .iter()
            .filter(|(_, worker)| in_scope(&worker.key))
            .collect();
        workers.sort_by_key(|(id, _)| **id);
        let worker_json: Vec<Value> = workers
            .iter()
            .map(|(id, worker)| {
                slots_used += 1;
                if worker.state == WorkerState::Starting {
                    pending_starts += 1;
                }
                let resources = &worker.resource;
                json!({
                    "id": id,
                    "source": worker.source,
                    "workspace": worker.key,
                    "label": worker.label,
                    "controller": worker.controller,
                    "state": worker.state.as_str(),
                    "model": worker.model,
                    "agent": worker.agent,
                    "role": worker.role,
                    "provider": worker.provider,
                    "effort": worker.effort,
                    "mode": worker.mode,
                    "readOnly": worker.read_only,
                    "turnAgeMs": worker.began.map(|at| elapsed_ms(at.elapsed())),
                    "permissionWaitMs": worker.permission_since.map(|at| elapsed_ms(at.elapsed())),
                    "lastActivityMs": worker.last_activity.map(|at| elapsed_ms(at.elapsed())),
                    "lastOutcome": worker.last_outcome,
                    "uptimeMs": elapsed_ms(worker.started_at.elapsed()),
                    "turns": worker.turns,
                    "lastTurnMs": worker.last_turn_ms,
                    "tools": worker.tools,
                    "traffic": {
                        "acp": {
                            "in": {
                                "bytes": worker.traffic_in.bytes,
                                "frames": worker.traffic_in.frames,
                            },
                            "out": {
                                "bytes": worker.traffic_out.bytes,
                                "frames": worker.traffic_out.frames,
                            },
                        },
                    },
                    "resources": {
                        "memoryBytes": resources.memory,
                        "cpuUsec": resources.cpu,
                        "cpuUtil": resources.cpu_util,
                        "ageMs": resources.sampled.map(|at| elapsed_ms(at.elapsed())),
                        "state": if resources.unavailable { "unavailable" } else { "ok" },
                    },
                })
            })
            .collect();
        let mut traffic = history::TrafficBody::default();
        for (entry, amount) in &state.traffic {
            if !in_scope(&entry.key) {
                continue;
            }
            let link = match entry.link {
                Link::Ipc => &mut traffic.ipc,
                Link::Acp => &mut traffic.acp,
            };
            let dir = match entry.way {
                Way::In => &mut link.inbound,
                Way::Out => &mut link.outbound,
            };
            dir.bytes += amount.bytes;
            dir.frames += amount.frames;
        }
        let mut turns = 0u64;
        let mut outcomes: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut cold = history::Hist::default();
        let mut first_answer = history::Hist::default();
        let mut turn = history::Hist::default();
        let mut permission = history::Hist::default();
        let mut rejections = [0u64; 4];
        let mut backpressure = [0u64; 2];
        for ((key, _), aggregate) in &state.groups {
            if !in_scope(key) {
                continue;
            }
            turns += aggregate.turns;
            for (outcome, count) in &aggregate.outcomes {
                *outcomes.entry(outcome).or_default() += count;
            }
            cold.merge(&aggregate.cold);
            first_answer.merge(&aggregate.first_answer);
            turn.merge(&aggregate.turn);
            permission.merge(&aggregate.permission);
            for (slot, entry) in rejections.iter_mut().zip(aggregate.rejections) {
                *slot += entry;
            }
            for (slot, entry) in backpressure.iter_mut().zip(aggregate.backpressure) {
                *slot += entry;
            }
        }
        let mut rejections_json = Map::new();
        rejections_json.insert("capacity".into(), json!(rejections[0]));
        rejections_json.insert("busy".into(), json!(rejections[1]));
        if key_filter.is_none() {
            rejections_json.insert("connections".into(), json!(rejections[2]));
            rejections_json.insert("inFlight".into(), json!(rejections[3]));
        }
        let mut object = Map::new();
        object.insert(
            "slots".into(),
            json!({ "used": slots_used, "pendingStarts": pending_starts }),
        );
        object.insert("workers".into(), Value::Array(worker_json));
        object.insert(
            "traffic".into(),
            json!({
                "ipc": {
                    "in": dir_json(traffic.ipc.inbound),
                    "out": dir_json(traffic.ipc.outbound),
                },
                "acp": {
                    "in": dir_json(traffic.acp.inbound),
                    "out": dir_json(traffic.acp.outbound),
                },
            }),
        );
        object.insert(
            "turns".into(),
            json!({
                "completed": turns,
                "outcomes": outcomes,
            }),
        );
        object.insert(
            "histograms".into(),
            json!({
                "cold": cold.to_value(),
                "firstAnswer": first_answer.to_value(),
                "turn": turn.to_value(),
                "permission": permission.to_value(),
            }),
        );
        object.insert("rejections".into(), Value::Object(rejections_json));
        object.insert(
            "backpressure".into(),
            json!({ "ipc": backpressure[0], "acp": backpressure[1] }),
        );
        object.insert(
            "coverage".into(),
            json!({
                "lost": state.coverage.lost,
                "overflow": state.coverage.overflow,
                "labels": state.coverage.labels,
                "sequence": self.seq.load(Ordering::SeqCst),
            }),
        );
        object.insert(
            "sources".into(),
            json!(runtime.known_sources.iter().collect::<Vec<_>>()),
        );
        if key_filter.is_none() {
            let table_lock = self.history.workspaces();
            let table = lock(&table_lock);
            let mut merged: BTreeMap<String, Value> = BTreeMap::new();
            for (key, (_, label)) in table.iter() {
                merged.insert(key.clone(), Value::String(label.clone()));
            }
            for worker in state.workers.values() {
                let Some(key) = worker.key.as_ref() else {
                    continue;
                };
                let label = match worker.label.as_ref() {
                    Some(label) => Value::String(label.clone()),
                    None => merged.get(key).cloned().unwrap_or(Value::Null),
                };
                merged.insert(key.clone(), label);
            }
            let workspaces: Vec<Value> = merged
                .into_iter()
                .map(|(key, label)| json!({ "key": key, "label": label }))
                .collect();
            object.insert("workspaces".into(), Value::Array(workspaces));
        }
        object
    }

    fn limits_json(limits: &Limits) -> Value {
        json!({
            "maxSessions": limits.max_sessions,
            "maxPendingStarts": limits.max_pending_starts,
            "maxConnections": limits.max_connections,
            "memoryMax": limits.memory_max,
            "memorySwapMax": limits.memory_swap_max,
            "tasksMax": limits.tasks_max,
            "startTimeoutMs": limits.start_timeout.as_millis() as u64,
            "turnTimeoutMs": limits.turn_timeout.as_millis() as u64,
            "permissionTimeoutMs": limits.permission_timeout.as_millis() as u64,
        })
    }

    fn export_health_json(&self) -> Value {
        let health = lock(&self.export);
        let last_success = health
            .last_success
            .map(|at| Value::String(rfc3339(system_time_millis(at))))
            .unwrap_or(Value::Null);
        let last_error = health
            .last_error
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null);
        json!({
            "mode": export_mode(self.settings.export),
            "lastSuccess": last_success,
            "attempted": health.attempted,
            "succeeded": health.succeeded,
            "failed": health.failed,
            "rejected": health.rejected,
            "partial": health.partial,
            "lastError": last_error,
        })
    }

    /// One history page as a reply value.
    #[inline(never)]
    pub(crate) fn history(&self, query: history::Query) -> Result<Value, history::HistoryError> {
        let page = self.history.query(query)?;
        let workspace = match &page.key {
            None => Value::Null,
            Some(key) => json!({
                "key": key,
                "label": page.label.clone().unwrap_or_default(),
            }),
        };
        let rows: Vec<Value> = page.rows.iter().map(row_json).collect();
        let workspaces = self.history.workspaces();
        let table = lock(&workspaces);
        let findings: Vec<Value> = page
            .findings
            .iter()
            .map(|entry| {
                let label = entry
                    .workspace
                    .as_ref()
                    .and_then(|key| table.get(key))
                    .map(|(_, label)| label.clone());
                finding_json(entry, label.as_deref())
            })
            .collect();
        Ok(json!({
            "v": 1,
            "workspace": workspace,
            "from": page.from,
            "to": page.to,
            "rows": rows,
            "findings": findings,
            "cursor": page.cursor,
        }))
    }

    /// Encodes one non-analyst history reply directly from the page's
    /// single-pass pre-serialized rows and findings.
    #[inline(never)]
    pub(crate) fn history_frame(
        &self,
        id: u64,
        query: history::Query,
    ) -> Result<String, history::HistoryError> {
        let page = self.history.query(query)?;
        let workspace = match &page.key {
            None => Value::Null,
            Some(key) => json!({
                "key": key,
                "label": page.label.clone().unwrap_or_default(),
            }),
        };
        let ws_json = serde_json::to_string(&workspace).unwrap_or_else(|_| "null".to_owned());
        let cursor_json = match &page.cursor {
            None => "null".to_owned(),
            Some(token) => serde_json::to_string(token).unwrap_or_else(|_| "null".to_owned()),
        };
        let rows_len: usize = page.encoded_rows.iter().map(|s| s.len() + 1).sum();
        let findings_len: usize = page.encoded_findings.iter().map(|s| s.len() + 1).sum();
        let mut out = String::with_capacity(
            128 + ws_json.len() + cursor_json.len() + rows_len + findings_len,
        );
        use std::fmt::Write as _;
        let _ = write!(
            out,
            "{{\"id\":{id},\"ok\":{{\"v\":1,\"workspace\":{ws_json},\"from\":{},\"to\":{},\"rows\":[",
            page.from, page.to
        );
        for (idx, row) in page.encoded_rows.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(row);
        }
        out.push_str("],\"findings\":[");
        for (idx, finding) in page.encoded_findings.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(finding);
        }
        let _ = writeln!(out, "],\"cursor\":{cursor_json}}}}}");
        Ok(out)
    }

    /// The analyst projection of the scoped snapshot: labels that name
    /// filesystem components collapse to opaque stand-ins and runtime
    /// error detail collapses to null. The operator shape stays the
    /// single source of truth; this pass only removes members.
    pub(crate) fn analyst_snapshot(&self, scope: &Scope) -> Value {
        mask_snapshot_for_analyst(self.snapshot(scope))
    }

    /// The analyst projection of one history page.
    pub(crate) fn analyst_history_page(&self, page: Value) -> Value {
        mask_history_for_analyst(page)
    }

    /// One replay page of the event journal over its committed prefix.
    pub(crate) fn replay(
        &self,
        request: &journal::ReplayRequest,
    ) -> Result<journal::ReplayPage, journal::ReplayError> {
        self.journal.replay(request)
    }

    /// The shared continuation table of history and events chains.
    pub(crate) fn cursors(&self) -> Arc<Mutex<history::Cursors>> {
        self.history.cursors()
    }

    /// Delivers one observation in publication order: sequence numbers are
    /// assigned under the publish guard, so a subscriber never sees a later
    /// observation before an earlier one.
    fn publish(&self, observation: &mut Value, key: Option<String>) {
        let _order = lock(&self.publish);
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        observation["seq"] = json!(seq);
        observation["instance"] = json!(self.instance);
        observation["atMs"] = json!(system_time_millis(SystemTime::now()));
        self.engines.publish(observation);
        self.journal.publish(observation);
        let mut dropped = false;
        let mut subscribers = lock(&self.subscribers);
        subscribers.retain_mut(|subscriber| {
            let relevant = subscriber.key.is_none() || subscriber.key == key || key.is_none();
            if !relevant {
                return true;
            }
            if subscriber.lost > 0 {
                let gap = json!({
                    "seq": seq - 1,
                    "kind": "gap",
                    "measure": {
                        "afterSeq": subscriber.last_seq,
                        "lost": subscriber.lost,
                    },
                });
                match subscriber.sender.try_send(gap) {
                    Ok(()) => subscriber.lost = 0,
                    Err(TrySendError::Full(_)) => {
                        subscriber.lost += 1;
                        dropped = true;
                        return true;
                    }
                    Err(TrySendError::Disconnected(_)) => return false,
                }
            }
            match subscriber.sender.try_send(observation.clone()) {
                Ok(()) => subscriber.last_seq = seq,
                Err(TrySendError::Full(_)) => {
                    subscriber.lost += 1;
                    dropped = true;
                }
                Err(TrySendError::Disconnected(_)) => return false,
            }
            true
        });
        drop(subscribers);
        if dropped {
            lock(&self.state).coverage.lost += 1;
        }
    }

    /// The cumulative metric batch of one export interval.
    pub(crate) fn export_batch(&self, now: SystemTime) -> export::Batch {
        let mut state = lock(&self.state);
        self.drain_worker_atomics_locked(&mut state, None, false);
        let mut metrics = Vec::new();
        let mut traffic_sums: BTreeMap<(Option<String>, Operation, Link, Way), Traffic> =
            BTreeMap::new();
        for (entry, amount) in &state.traffic {
            let slot = traffic_sums
                .entry((entry.source.clone(), entry.op, entry.link, entry.way))
                .or_default();
            slot.bytes += amount.bytes;
            slot.frames += amount.frames;
        }
        let mut byte_points = Vec::new();
        let mut frame_points = Vec::new();
        for ((source, op, link, way), amount) in traffic_sums {
            let mut attributes = vec![
                ("link", link.as_str().to_owned()),
                ("direction", way.as_str().to_owned()),
                ("operation", op.as_str().to_owned()),
            ];
            if let Some(source) = source {
                attributes.push(("source", source));
            }
            if amount.bytes > 0 {
                byte_points.push(export::Point {
                    attributes: attributes.clone(),
                    value: export::PointValue::Int(amount.bytes as i64),
                });
            }
            if amount.frames > 0 {
                frame_points.push(export::Point {
                    attributes,
                    value: export::PointValue::Int(amount.frames as i64),
                });
            }
        }
        push_metric(
            &mut metrics,
            "acporter_traffic_bytes_total",
            "Wire bytes the daemon moved",
            "By",
            export::MetricKind::Sum,
            byte_points,
        );
        push_metric(
            &mut metrics,
            "acporter_frames_total",
            "Wire frames the daemon moved",
            "",
            export::MetricKind::Sum,
            frame_points,
        );
        let mut turn_sums: BTreeMap<(Option<String>, &'static str), u64> = BTreeMap::new();
        let mut rejections = [0u64; 4];
        let mut backpressure = [0u64; 2];
        let mut cold: BTreeMap<Option<String>, history::Hist> = BTreeMap::new();
        let mut first_answer: BTreeMap<Option<String>, history::Hist> = BTreeMap::new();
        let mut turn: BTreeMap<Option<String>, history::Hist> = BTreeMap::new();
        let mut permission: BTreeMap<Option<String>, history::Hist> = BTreeMap::new();
        for ((_, source), aggregate) in &state.groups {
            for (outcome, count) in &aggregate.outcomes {
                *turn_sums.entry((source.clone(), outcome)).or_default() += count;
            }
            for (slot, entry) in rejections.iter_mut().zip(aggregate.rejections) {
                *slot += entry;
            }
            for (slot, entry) in backpressure.iter_mut().zip(aggregate.backpressure) {
                *slot += entry;
            }
            merge_hist(&mut cold, source, &aggregate.cold);
            merge_hist(&mut first_answer, source, &aggregate.first_answer);
            merge_hist(&mut turn, source, &aggregate.turn);
            merge_hist(&mut permission, source, &aggregate.permission);
        }
        let turn_points = turn_sums
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .map(|((source, outcome), count)| {
                let mut attributes = vec![("outcome", outcome.to_owned())];
                if let Some(source) = source {
                    attributes.push(("source", source));
                }
                export::Point {
                    attributes,
                    value: export::PointValue::Int(count as i64),
                }
            })
            .collect();
        push_metric(
            &mut metrics,
            "acporter_turns_total",
            "Completed turns",
            "",
            export::MetricKind::Sum,
            turn_points,
        );
        let rejection_points = [
            (Rejection::Capacity, 0usize),
            (Rejection::Busy, 1),
            (Rejection::Connections, 2),
            (Rejection::InFlight, 3),
        ]
        .into_iter()
        .filter(|(_, index)| rejections[*index] > 0)
        .map(|(rejection, index)| export::Point {
            attributes: vec![("reason", rejection.as_str().to_owned())],
            value: export::PointValue::Int(rejections[index] as i64),
        })
        .collect();
        push_metric(
            &mut metrics,
            "acporter_rejections_total",
            "Requests the daemon refused",
            "",
            export::MetricKind::Sum,
            rejection_points,
        );
        let backpressure_points = [(Link::Ipc, 0usize), (Link::Acp, 1)]
            .into_iter()
            .filter(|(_, index)| backpressure[*index] > 0)
            .map(|(link, index)| export::Point {
                attributes: vec![("link", link.as_str().to_owned())],
                value: export::PointValue::Int(backpressure[index] as i64),
            })
            .collect();
        push_metric(
            &mut metrics,
            "acporter_backpressure_total",
            "Writes that blocked on a stalled reader",
            "",
            export::MetricKind::Sum,
            backpressure_points,
        );
        let workers = state.workers.len() as u64;
        let pending_starts = state
            .workers
            .values()
            .filter(|worker| worker.state == WorkerState::Starting)
            .count() as u64;
        for (name, description, value) in [
            ("acporter_workers", "Supervised workers", workers),
            (
                "acporter_session_slots_used",
                "Session slots in use",
                workers,
            ),
            (
                "acporter_pending_starts",
                "Worker starts in flight",
                pending_starts,
            ),
        ] {
            push_metric(
                &mut metrics,
                name,
                description,
                "",
                export::MetricKind::Gauge,
                vec![export::Point {
                    attributes: Vec::new(),
                    value: export::PointValue::Int(value as i64),
                }],
            );
        }
        histogram_metric(
            &mut metrics,
            "acporter_cold_readiness_ms",
            "From start request to the first ready worker",
            cold,
        );
        histogram_metric(
            &mut metrics,
            "acporter_first_answer_ms",
            "Warm turn time to the first answer text",
            first_answer,
        );
        histogram_metric(
            &mut metrics,
            "acporter_turn_duration_ms",
            "Turn duration",
            turn,
        );
        histogram_metric(
            &mut metrics,
            "acporter_permission_wait_ms",
            "Permission wait duration",
            permission,
        );
        export::Batch {
            start_unix_nano: (system_time_millis(self.started) as u64) * 1_000_000,
            time_unix_nano: (system_time_millis(now) as u64) * 1_000_000,
            metrics,
        }
    }

    /// The exporter thread: one batch per interval, up to three attempts on
    /// the same body, bounded retry delays. It upgrades the weak collector
    /// only to sample and record, never across a wait or a post, and every
    /// wait observes cancellation.
    fn export_loop(
        collector: Weak<Self>,
        endpoint: export::Endpoint,
        stop: Receiver<()>,
        interval: Duration,
    ) {
        loop {
            match stop.recv_timeout(interval) {
                Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {}
            }
            let body = {
                let Some(collector) = collector.upgrade() else {
                    return;
                };
                let batch = collector.export_batch(SystemTime::now());
                export::encode(&batch)
            };
            let mut attempt = 0usize;
            loop {
                if cancelled(&stop) {
                    return;
                }
                let response = export::post(
                    &endpoint,
                    &body,
                    export::EXPORT_BUDGET,
                    export::CONNECT_BUDGET,
                );
                let Some(collector) = collector.upgrade() else {
                    return;
                };
                collector.record_export(&response);
                drop(collector);
                if cancelled(&stop) {
                    return;
                }
                match response {
                    export::Response::Retryable { .. } if attempt < export::RETRY_DELAYS.len() => {
                        match stop.recv_timeout(export::RETRY_DELAYS[attempt]) {
                            Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
                            Err(RecvTimeoutError::Timeout) => attempt += 1,
                        }
                    }
                    _ => break,
                }
            }
        }
    }

    fn drain_worker_atomics_locked(&self, state: &mut State, only: Option<WorkerId>, remove: bool) {
        let mut map = self
            .worker_atomics
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let drain_one = |state: &mut State, worker: WorkerId, atomics: &WorkerAtomics| {
            let ns = atomics.last_activity_ns.load(Ordering::Relaxed);
            let in_bytes = atomics.acp_in_bytes.swap(0, Ordering::Relaxed);
            let in_frames = atomics.acp_in_frames.swap(0, Ordering::Relaxed);
            let in_events = atomics.acp_in_events.swap(0, Ordering::Relaxed);
            let out_bytes = atomics.acp_out_bytes.swap(0, Ordering::Relaxed);
            let out_frames = atomics.acp_out_frames.swap(0, Ordering::Relaxed);
            let out_events = atomics.acp_out_events.swap(0, Ordering::Relaxed);
            let context = state.workers.get_mut(&worker).map(|entry| {
                if ns > 0 {
                    let at = self.epoch + Duration::from_nanos(ns);
                    if entry.last_activity.is_none_or(|prev| at > prev) {
                        entry.last_activity = Some(at);
                    }
                }
                entry.traffic_in.bytes += in_bytes;
                entry.traffic_in.frames += in_frames;
                entry.traffic_out.bytes += out_bytes;
                entry.traffic_out.frames += out_frames;
                (
                    entry.key.clone(),
                    entry.source.clone(),
                    entry.agent.clone(),
                    entry.controller.clone(),
                    entry.op,
                )
            });
            if let Some((key, source, agent, controller, op)) = context {
                let key = attribute(state, key);
                for (way, bytes, frames, events) in [
                    (Way::In, in_bytes, in_frames, in_events),
                    (Way::Out, out_bytes, out_frames, out_events),
                ] {
                    if events == 0 && bytes == 0 && frames == 0 {
                        continue;
                    }
                    let traffic_key = TrafficKey {
                        key: key.clone(),
                        source: source.clone(),
                        op,
                        link: Link::Acp,
                        way,
                    };
                    let amount = Traffic { bytes, frames };
                    let cumulative = state.traffic.entry(traffic_key).or_default();
                    cumulative.bytes += amount.bytes;
                    cumulative.frames += amount.frames;
                    record_minute_traffic_events(
                        state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        Link::Acp,
                        way,
                        amount,
                        events.max(1),
                    );
                }
            }
        };
        match only {
            Some(worker) => {
                if remove {
                    if let Some(atomics) = map.remove(&worker) {
                        drain_one(state, worker, &atomics);
                    }
                } else if let Some(atomics) = map.get(&worker) {
                    drain_one(state, worker, atomics);
                }
            }
            None => {
                for (&worker, atomics) in map.iter() {
                    drain_one(state, worker, atomics);
                }
            }
        }
    }

    fn record_activity_atomic(&self, worker: WorkerId) {
        let ns = self.epoch.elapsed().as_nanos().clamp(1, u64::MAX as u128) as u64;
        let map = self
            .worker_atomics
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(atomics) = map.get(&worker) {
            atomics.last_activity_ns.fetch_max(ns, Ordering::Relaxed);
        }
    }

    fn record_transfer_atomic(
        &self,
        worker: WorkerId,
        direction: Direction,
        bytes: u64,
        frames: u64,
    ) {
        let map = self
            .worker_atomics
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(atomics) = map.get(&worker) {
            match direction {
                Direction::In => {
                    atomics.acp_in_bytes.fetch_add(bytes, Ordering::Relaxed);
                    atomics.acp_in_frames.fetch_add(frames, Ordering::Relaxed);
                    atomics.acp_in_events.fetch_add(1, Ordering::Relaxed);
                }
                Direction::Out => {
                    atomics.acp_out_bytes.fetch_add(bytes, Ordering::Relaxed);
                    atomics.acp_out_frames.fetch_add(frames, Ordering::Relaxed);
                    atomics.acp_out_events.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn record_export(&self, response: &export::Response) {
        let now = SystemTime::now();
        let mut health = lock(&self.export);
        health.attempted += 1;
        match response {
            export::Response::Success => {
                health.succeeded += 1;
                health.last_success = Some(now);
                health.last_error = None;
            }
            export::Response::Partial { message } => {
                health.partial += 1;
                health.last_success = Some(now);
                health.last_error = Some(truncate_text(message));
            }
            export::Response::Rejected { status } => {
                health.rejected += 1;
                health.last_error =
                    Some(truncate_text(&format!("the collector answered {status}")));
            }
            export::Response::Retryable { detail } | export::Response::Failed { detail } => {
                health.failed += 1;
                health.last_error = Some(truncate_text(detail));
            }
        }
    }
}

fn merge_hist(
    sums: &mut BTreeMap<Option<String>, history::Hist>,
    source: &Option<String>,
    hist: &history::Hist,
) {
    if hist.count == 0 {
        return;
    }
    sums.entry(source.clone()).or_default().merge(hist);
}

fn histogram_metric(
    metrics: &mut Vec<export::Metric>,
    name: &'static str,
    description: &'static str,
    sums: BTreeMap<Option<String>, history::Hist>,
) {
    let points: Vec<export::Point> = sums
        .into_iter()
        .map(|(source, hist)| {
            let mut attributes = Vec::new();
            if let Some(source) = source {
                attributes.push(("source", source));
            }
            export::Point {
                attributes,
                value: export::PointValue::Histogram {
                    count: hist.count,
                    sum: hist.sum_ms,
                    bucket_counts: hist.buckets.to_vec(),
                    bounds: HISTOGRAM_BOUNDS.to_vec(),
                },
            }
        })
        .collect();
    push_metric(
        metrics,
        name,
        description,
        "ms",
        export::MetricKind::Histogram,
        points,
    );
}

fn push_metric(
    metrics: &mut Vec<export::Metric>,
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    kind: export::MetricKind,
    points: Vec<export::Point>,
) {
    if points.is_empty() {
        return;
    }
    metrics.push(export::Metric {
        name,
        description,
        unit,
        kind,
        points,
    });
}

pub(crate) fn export_mode(mode: Export) -> &'static str {
    match mode {
        Export::Noop => "noop",
        Export::Otlp => "otlp",
    }
}

fn system_time_seconds(at: SystemTime) -> u64 {
    (system_time_millis(at) / 1000) as u64
}

fn dir_json(dir: history::Dir) -> Value {
    json!({ "bytes": dir.bytes, "frames": dir.frames })
}

fn partition_of(key: &Option<String>) -> history::Partition {
    match key {
        Some(key) => history::Partition::Workspace(key.clone()),
        None => history::Partition::Daemon,
    }
}

/// The minute body of one admitted bucket, combining its aggregate counters
/// and any ACP/IPC traffic recorded under the exact same bucket key.
fn bucket_body(bucket: &MinuteKey, aggregate: &Aggregate) -> history::MinuteBody {
    let (_, source, agent, controller, overflow) = bucket;
    let mut body = history::MinuteBody {
        source: source.clone(),
        agent: agent.clone(),
        controller: controller.clone(),
        overflow: *overflow,
        turns: aggregate.turns,
        cold: aggregate.cold.clone(),
        first_answer: aggregate.first_answer.clone(),
        turn: aggregate.turn.clone(),
        permission: aggregate.permission.clone(),
        rejections: aggregate.rejections,
        backpressure: aggregate.backpressure,
        tools: aggregate.tools.clone(),
        decisions: aggregate.decisions,
        prompt_bytes: aggregate.prompt_bytes,
        answer_bytes: aggregate.answer_bytes,
        workers_started: aggregate.workers_started,
        workers_closed: aggregate.workers_closed,
        coverage_labels: aggregate.coverage_labels,
        coverage_tools: aggregate.coverage_tools,
        traffic: aggregate.traffic,
        ..Default::default()
    };
    for (outcome, count) in &aggregate.outcomes {
        body.outcomes.insert((*outcome).to_owned(), *count);
    }
    body
}

fn minute_body_is_zero(body: &history::MinuteBody) -> bool {
    body.turns == 0
        && body.outcomes.is_empty()
        && body.traffic.ipc.inbound == history::Dir::default()
        && body.traffic.ipc.outbound == history::Dir::default()
        && body.traffic.acp.inbound == history::Dir::default()
        && body.traffic.acp.outbound == history::Dir::default()
        && body.cold.count == 0
        && body.first_answer.count == 0
        && body.turn.count == 0
        && body.permission.count == 0
        && body.rejections == [0; 4]
        && body.backpressure == [0; 2]
        && body.tools.is_empty()
        && body.decisions == [0; 5]
        && body.prompt_bytes == 0
        && body.answer_bytes == 0
        && body.workers_started == 0
        && body.workers_closed == 0
        && body.coverage_labels == 0
        && body.coverage_tools == 0
}

/// Drains the minute buckets of the minute that ended into one heartbeat
/// record, one daemon record per labeled unattributed bucket, and one
/// workspace record per attributed bucket with any non-zero counter.
fn close_minute(state: &mut State, minute: u64) -> Vec<history::Record> {
    let mut heartbeat = history::MinuteBody::default();
    let mut records = Vec::new();
    for (bucket, aggregate) in &state.minute_groups {
        let body = bucket_body(bucket, aggregate);
        heartbeat.merge(&body);
        let (key, source, agent, controller, _) = bucket;
        if key.is_some() && !minute_body_is_zero(&body) {
            records.push(history::Record::Minute {
                minute,
                partition: partition_of(key),
                body: Box::new(body),
            });
        } else if key.is_none()
            && (source.is_some() || agent.is_some() || controller.is_some())
            && !minute_body_is_zero(&body)
        {
            // Exact filters never read the heartbeat, so the labels it
            // sums persist beside it as their own daemon records.
            records.push(history::Record::Minute {
                minute,
                partition: history::Partition::Daemon,
                body: Box::new(body),
            });
        }
    }
    records.insert(
        0,
        history::Record::Minute {
            minute,
            partition: history::Partition::Daemon,
            body: Box::new(heartbeat),
        },
    );
    state.minute_groups.clear();
    state.minute_tuples.clear();
    records
}

/// The analyst projection of one snapshot: filesystem-derived labels
/// collapse to opaque stand-ins and runtime error detail collapses to
/// null. Approved display labels, opaque keys and every counter stay.
fn mask_snapshot_for_analyst(mut snapshot: Value) -> Value {
    let Some(object) = snapshot.as_object_mut() else {
        return snapshot;
    };
    if let Some(scope) = object.get_mut("scope").and_then(Value::as_object_mut) {
        // The daemon scope keeps its `*` sentinel; only a workspace
        // scope carries a key to mask.
        if scope
            .get("workspace")
            .map(Value::is_string)
            .unwrap_or(false)
        {
            mask_key(scope, "workspace");
        }
    }
    for worker in members_mut(object, "workers") {
        mask_key(worker, "workspace");
    }
    for workspace in members_mut(object, "workspaces") {
        mask_key(workspace, "key");
    }
    for member in ["history", "exporter"] {
        if let Some(health) = object.get_mut(member).and_then(Value::as_object_mut) {
            health.insert("lastError".into(), Value::Null);
        }
    }
    for engine in members_mut(object, "engines") {
        engine.insert("lastError".into(), Value::Null);
    }
    snapshot
}

/// The analyst projection of one history page: the page workspace and
/// finding labels collapse to opaque stand-ins; rows keep their
/// registered source, agent and controller labels. A retained row or
/// finding whose source label is path-shaped reports it as null; the
/// stored record stays untouched.
fn mask_history_for_analyst(mut page: Value) -> Value {
    let Some(object) = page.as_object_mut() else {
        return page;
    };
    if let Some(workspace) = object.get_mut("workspace").and_then(Value::as_object_mut) {
        mask_key(workspace, "key");
    }
    for row in members_mut(object, "rows") {
        mask_labels(row);
        mask_counts(row, "outcomes", history::safe_outcome);
        mask_counts(row, "tools", history::safe_tool);
    }
    for finding in members_mut(object, "findings") {
        mask_key(finding, "workspace");
        mask_labels(finding);
        mask_evidence(finding);
        finding.remove("workerRef");
    }
    page
}

/// Nulls retained labels whose shape the analyst projection cannot publish.
/// Safe and absent labels stay.
fn mask_labels(object: &mut Map<String, Value>) {
    mask_label(object, "source", safe_source);
    mask_label(object, "agent", journal::safe_agent);
    mask_label(object, "controller", journal::safe_controller);
    mask_label(object, "detector", history::safe_detector);
    mask_label(object, "rule", history::safe_rule);
}

fn mask_label(object: &mut Map<String, Value>, member: &str, safe: impl Fn(&str) -> bool) {
    if let Some(value) = object.get_mut(member)
        && !value.as_str().is_some_and(safe)
    {
        *value = Value::Null;
    }
}

/// Keeps only allowlisted keys with unsigned counts in a row map.
fn mask_counts(object: &mut Map<String, Value>, member: &str, safe: impl Fn(&str) -> bool) {
    mask_map(object, member, safe, |value| value.as_u64().is_some());
}

/// Keeps only allowlisted keys with signed counts in a finding evidence map.
fn mask_evidence(object: &mut Map<String, Value>) {
    mask_map(object, "evidence", history::safe_evidence_key, |value| {
        value.as_i64().is_some()
    });
}

fn mask_map(
    object: &mut Map<String, Value>,
    member: &str,
    safe: impl Fn(&str) -> bool,
    numeric: impl Fn(&Value) -> bool,
) {
    match object.get_mut(member) {
        Some(Value::Object(entries)) => {
            entries.retain(|key, value| safe(key) && numeric(value));
        }
        Some(value) => *value = json!({}),
        None => {}
    }
}

/// The mutable objects of one array member.
fn members_mut<'a>(
    object: &'a mut Map<String, Value>,
    member: &str,
) -> impl Iterator<Item = &'a mut Map<String, Value>> + 'a {
    object
        .get_mut(member)
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
}

/// Whether a workspace key is a well-formed opaque identifier: hex
/// text only, so a key retained from a foreign store cannot carry
/// content into an analyst field.
pub(crate) fn analyst_key(key: &str) -> bool {
    !key.is_empty() && key.chars().all(|c| c.is_ascii_hexdigit())
}

/// The source label shape telemetry admits and analyst projections keep:
/// the source registry permits long multiword names, so structural hygiene
/// applies — non-empty, control-free, no path separators, and at most
/// `SOURCE_LABEL_LIMIT` encoded bytes. The journal replay projection shares
/// this rule.
pub(crate) fn safe_source(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= SOURCE_LABEL_LIMIT
        && text
            .chars()
            .all(|ch| !ch.is_control() && ch != '/' && ch != '\\')
}

const SOURCE_LABEL_LIMIT: usize = 128;

/// Masks one keyed row for the analyst: the label becomes a short
/// prefix of a well-formed key, and a missing or malformed key nulls
/// the label and the key together; never filesystem-derived text.
fn mask_key(object: &mut Map<String, Value>, key_member: &str) {
    let key = object
        .get(key_member)
        .and_then(Value::as_str)
        .filter(|key| analyst_key(key))
        .map(str::to_owned);
    let label = key
        .as_deref()
        .map(|key| {
            let head: String = key.chars().take(8).collect();
            Value::String(format!("ws-{head}"))
        })
        .unwrap_or(Value::Null);
    object.insert("label".into(), label);
    if key.is_none() {
        object.insert(key_member.into(), Value::Null);
    }
}

/// The analyst projection of one events-reply workspace member: the same
/// validated opaque `ws-` stand-in as the private history page, never a
/// raw label or path.
pub(crate) fn analyst_workspace(key: &str) -> Value {
    let mut object = Map::new();
    object.insert("key".into(), json!(key));
    object.insert("label".into(), Value::Null);
    mask_key(&mut object, "key");
    Value::Object(object)
}

/// One finding of a history reply with its workspace display label.
pub(crate) fn finding_json(entry: &history::PageFinding, label: Option<&str>) -> Value {
    let mut object = Map::new();
    object.insert("at".into(), json!(entry.at));
    object.insert("detector".into(), json!(entry.finding.detector));
    object.insert("rule".into(), json!(entry.finding.rule));
    object.insert("severity".into(), json!(entry.finding.severity));
    object.insert("source".into(), json!(entry.finding.source));
    object.insert("agent".into(), json!(entry.finding.agent));
    object.insert("controller".into(), json!(entry.finding.controller));
    object.insert("workspace".into(), json!(entry.workspace));
    object.insert("label".into(), json!(label));
    object.insert("evidence".into(), json!(entry.finding.evidence));
    if let Some(worker_ref) = &entry.finding.worker_ref {
        object.insert(
            "workerRef".into(),
            json!({ "instance": worker_ref.instance, "id": worker_ref.id }),
        );
    }
    Value::Object(object)
}

/// The accounted bytes of the fixed reply members around the row and
/// finding arrays: the skeleton is measured with a worst-case cursor
/// token, so the real page never accounts more fixed cost than this.
pub(crate) fn history_fixed_bytes(
    key: Option<&str>,
    label: Option<&str>,
    from: u64,
    to: u64,
    instance: &str,
) -> usize {
    let token = format!("{instance}-{}", "0".repeat(32));
    let workspace = match key {
        None => Value::Null,
        Some(key) => json!({"key": key, "label": label.unwrap_or_default()}),
    };
    let skeleton = json!({
        "v": 1,
        "workspace": workspace,
        "from": from,
        "to": to,
        "rows": [],
        "findings": [],
        "cursor": token,
    });
    crate::ipc::page_bytes(&skeleton.to_string())
}

/// One history row of a reply: data and zero rows carry the minute body,
/// gap rows carry the reason.
fn row_json(row: &history::Row) -> Value {
    match row {
        history::Row::Data {
            minute,
            source,
            agent,
            controller,
            counters,
            body,
        } => {
            let mut object = Map::new();
            object.insert("at".into(), json!(minute * 60));
            object.insert("state".into(), json!("data"));
            object.insert(
                "source".into(),
                source.clone().map(Value::String).unwrap_or(Value::Null),
            );
            object.insert(
                "agent".into(),
                agent.clone().map(Value::String).unwrap_or(Value::Null),
            );
            object.insert(
                "controller".into(),
                controller.clone().map(Value::String).unwrap_or(Value::Null),
            );
            if let Value::Object(rest) = body.to_wire() {
                let mut rest = rest;
                if let Some(coverage) = rest.get_mut("coverage") {
                    coverage["counters"] = json!(if *counters { "ok" } else { "unavailable" });
                }
                object.extend(rest);
            }
            Value::Object(object)
        }
        history::Row::Zero { minute } => {
            let mut object = Map::new();
            object.insert("at".into(), json!(minute * 60));
            object.insert("state".into(), json!("zero"));
            object.insert("source".into(), Value::Null);
            object.insert("agent".into(), Value::Null);
            object.insert("controller".into(), Value::Null);
            let body = history::MinuteBody::default();
            if let Value::Object(rest) = body.to_wire() {
                let mut rest = rest;
                if let Some(coverage) = rest.get_mut("coverage") {
                    coverage["counters"] = json!("unavailable");
                }
                object.extend(rest);
            }
            Value::Object(object)
        }
        history::Row::Gap { minute, reason } => json!({
            "at": minute * 60,
            "state": "gap",
            "reason": reason,
        }),
    }
}

fn observation_base(
    kind: &'static str,
    workspace: Option<&str>,
    source: Option<&str>,
    worker: Option<WorkerId>,
    agent: Option<&str>,
    controller: Option<&str>,
    turn: u64,
) -> Value {
    json!({
        "seq": 0,
        "kind": kind,
        "at": now_rfc3339(),
        "workspace": workspace,
        "source": source,
        "worker": worker,
        "agent": agent,
        "controller": controller,
        "turn": if turn == 0 { Value::Null } else { json!(turn) },
        "measure": {},
        "outcome": Value::Null,
        "tool": Value::Null,
    })
}

/// Updates one worker and its group aggregates under the state lock: the
/// worker snapshot is taken first, so the aggregate maps never alias the
/// worker entry.
fn worker_context(
    state: &State,
    worker: WorkerId,
) -> (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
) {
    state.workers.get(&worker).map_or_else(
        || (None, None, None, None),
        |entry| {
            (
                entry.key.clone(),
                entry.source.clone(),
                entry.agent.clone(),
                entry.controller.clone(),
            )
        },
    )
}

fn group_update(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    update: impl Fn(&mut Aggregate),
) {
    let group_key = (key.clone(), source.clone());
    update(state.groups.entry(group_key).or_default());
}

/// Admits one labeled tuple into the open minute's per-workspace budget.
/// Past [`MINUTE_TUPLES`] distinct tuples in a workspace-minute, the sample
/// redirects to the shared overflow bucket and increments `coverage.labels`
/// once.
fn admit_minute_bucket(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
) -> MinuteKey {
    admit_minute_bucket_n(state, key, source, agent, controller, 1)
}

fn admit_minute_bucket_n(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
    events: u64,
) -> MinuteKey {
    let tuple: LabelTuple = (
        source.clone(),
        agent.map(str::to_owned),
        controller.map(str::to_owned),
    );
    match key {
        None => (None, tuple.0, tuple.1, tuple.2, false),
        Some(key) => {
            let tuples = state.minute_tuples.entry(key.clone()).or_default();
            if tuples.contains(&tuple) || tuples.len() < MINUTE_TUPLES {
                tuples.insert(tuple.clone());
                (Some(key.clone()), tuple.0, tuple.1, tuple.2, false)
            } else {
                state.coverage.labels += events;
                let overflow = state
                    .minute_groups
                    .entry((Some(key.clone()), None, None, None, true))
                    .or_default();
                overflow.coverage_labels += events;
                (Some(key.clone()), None, None, None, true)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_minute_traffic(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
    link: Link,
    way: Way,
    amount: Traffic,
) {
    record_minute_traffic_events(state, key, source, agent, controller, link, way, amount, 1);
}

#[allow(clippy::too_many_arguments)]
fn record_minute_traffic_events(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
    link: Link,
    way: Way,
    amount: Traffic,
    events: u64,
) {
    let bucket = admit_minute_bucket_n(state, key, source, agent, controller, events);
    let group = state.minute_groups.entry(bucket).or_default();
    let target_link = match link {
        Link::Ipc => &mut group.traffic.ipc,
        Link::Acp => &mut group.traffic.acp,
    };
    let target_dir = match way {
        Way::In => &mut target_link.inbound,
        Way::Out => &mut target_link.outbound,
    };
    target_dir.bytes += amount.bytes;
    target_dir.frames += amount.frames;
}

/// Applies one labeled sample to the cumulative group and to its minute
/// bucket. A workspace sample whose label tuple is new past
/// [`MINUTE_TUPLES`] lands in the reserved overflow bucket instead and
/// coverage records the redirect.
fn minute_update(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
    update: impl Fn(&mut Aggregate),
) {
    let bucket = admit_minute_bucket(state, key, source, agent, controller);
    update(state.minute_groups.entry(bucket).or_default());
}

/// One fact sample: the cumulative `(key, source)` group and the labeled
/// minute bucket both advance.
fn sample_update(
    state: &mut State,
    key: &Option<String>,
    source: &Option<String>,
    agent: Option<&str>,
    controller: Option<&str>,
    update: impl Fn(&mut Aggregate),
) {
    group_update(state, key, source, &update);
    minute_update(state, key, source, agent, controller, update);
}

impl Observer for Collector {
    fn fact(&self, fact: Fact) {
        match fact {
            Fact::Activity { worker } => {
                self.record_activity_atomic(worker);
                return;
            }
            Fact::Transfer {
                worker,
                direction,
                bytes,
                frames,
            } => {
                self.record_transfer_atomic(worker, direction, bytes, frames);
                return;
            }
            _ => {}
        }
        let mut observation: Option<(Value, Option<String>)> = None;
        let mut detections: Vec<Detection> = Vec::new();
        {
            let mut state = lock(&self.state);
            match fact {
                Fact::Capacity { workspace } => {
                    let key = attribute(&mut state, Some(workspace_key(&workspace)));
                    let index = Rejection::Capacity.index();
                    sample_update(&mut state, &key, &None, None, None, |group| {
                        group.rejections[index] += 1;
                    });
                    observation = Some((
                        observation_base("capacity", key.as_deref(), None, None, None, None, 0),
                        key,
                    ));
                }
                Fact::Busy { worker } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    let index = Rejection::Busy.index();
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            group.rejections[index] += 1;
                        },
                    );
                    observation = Some((
                        observation_base(
                            "busy",
                            key.as_deref(),
                            source.as_deref(),
                            Some(worker),
                            agent.as_deref(),
                            controller.as_deref(),
                            0,
                        ),
                        key,
                    ));
                }
                Fact::Starting {
                    worker,
                    source,
                    workspace,
                    controller,
                    agent,
                } => {
                    let runtime = self.runtime();
                    let key = attribute(&mut state, Some(workspace_key(&workspace)));
                    let source = runtime
                        .known_sources
                        .contains(source.as_str())
                        .then_some(source);
                    let agent = agent.filter(|name| journal::safe_agent(name));
                    let controller = controller.filter(|text| journal::safe_controller(text));
                    self.worker_atomics
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(worker, Arc::new(WorkerAtomics::default()));
                    state.workers.insert(
                        worker,
                        Worker {
                            key: key.clone(),
                            label: key.as_ref().map(|_| workspace_label(&workspace)),
                            source: source.clone(),
                            controller: controller.clone(),
                            model: None,
                            agent: agent.clone(),
                            role: None,
                            provider: None,
                            effort: None,
                            mode: None,
                            read_only: None,
                            warm: false,
                            state: WorkerState::Starting,
                            op: Operation::Spawn,
                            started_at: Instant::now(),
                            began: None,
                            permission_since: None,
                            last_activity: None,
                            last_outcome: None,
                            turns: 0,
                            last_turn_ms: None,
                            tools: BTreeMap::new(),
                            active_turn: None,
                            turn_tools: BTreeSet::new(),
                            traffic_in: Traffic::default(),
                            traffic_out: Traffic::default(),
                            resource: ResourceState::default(),
                            runtime,
                        },
                    );
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            group.workers_started += 1;
                        },
                    );
                    observation = Some((
                        observation_base(
                            "worker_started",
                            key.as_deref(),
                            source.as_deref(),
                            Some(worker),
                            agent.as_deref(),
                            controller.as_deref(),
                            0,
                        ),
                        key,
                    ));
                }
                Fact::Ready {
                    worker,
                    elapsed,
                    identity,
                    read_only,
                } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    let ms = elapsed.as_secs_f64() * 1000.0;
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            record_hist(&mut group.cold, ms);
                        },
                    );
                    if let Some(entry) = state.workers.get_mut(&worker) {
                        entry.state = WorkerState::Idle;
                        let origin = source.as_deref().unwrap_or("");
                        let approval = &entry.runtime.approval;
                        let approved = |slot: IdentitySlot, label: &Option<String>| {
                            label
                                .clone()
                                .filter(|name| approval.allows_label(origin, slot, name))
                        };
                        entry.model = approved(IdentitySlot::Model, &identity.model);
                        entry.role = approved(IdentitySlot::Role, &identity.role);
                        entry.provider = approved(IdentitySlot::Provider, &identity.provider);
                        entry.effort = approved(IdentitySlot::Effort, &identity.effort);
                        entry.mode = approved(IdentitySlot::Mode, &identity.mode);
                        entry.read_only = Some(read_only);
                    }
                    let mut value = observation_base(
                        "worker_ready",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        0,
                    );
                    value["measure"] = json!({ "elapsedMs": elapsed_ms(elapsed) });
                    observation = Some((value, key));
                }
                Fact::TurnBegan {
                    worker,
                    turn,
                    warm,
                    prompt_bytes,
                } => {
                    // Drain pending ACP transfers under the previous op before switching.
                    self.drain_worker_atomics_locked(&mut state, Some(worker), false);
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    if let Some(entry) = state.workers.get_mut(&worker) {
                        entry.state = WorkerState::Busy;
                        entry.warm = warm;
                        entry.began = Some(Instant::now());
                        entry.op = if warm {
                            Operation::Send
                        } else {
                            Operation::Spawn
                        };
                        entry.active_turn = Some(turn);
                        entry.turn_tools.clear();
                    }
                    state.loops.turn_began(worker);
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            group.prompt_bytes += prompt_bytes;
                        },
                    );
                    let mut value = observation_base(
                        "turn_started",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["measure"] = json!({ "warm": warm });
                    observation = Some((value, key));
                }
                Fact::FirstAnswer {
                    worker,
                    turn,
                    elapsed,
                } => {
                    let warm = state
                        .workers
                        .get(&worker)
                        .map(|entry| entry.warm)
                        .unwrap_or(false);
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    if warm {
                        let ms = elapsed.as_secs_f64() * 1000.0;
                        sample_update(
                            &mut state,
                            &key,
                            &source,
                            agent.as_deref(),
                            controller.as_deref(),
                            |group| {
                                record_hist(&mut group.first_answer, ms);
                            },
                        );
                    }
                    let mut value = observation_base(
                        "first_answer",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["measure"] = json!({ "elapsedMs": elapsed_ms(elapsed) });
                    observation = Some((value, key));
                }
                Fact::PermissionBegan { worker, turn } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    if let Some(entry) = state.workers.get_mut(&worker) {
                        entry.permission_since = Some(Instant::now());
                    }
                    observation = Some((
                        observation_base(
                            "permission_wait",
                            key.as_deref(),
                            source.as_deref(),
                            Some(worker),
                            agent.as_deref(),
                            controller.as_deref(),
                            turn,
                        ),
                        key,
                    ));
                }
                Fact::PermissionEnded {
                    worker,
                    turn,
                    elapsed,
                    outcome,
                } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    let ms = elapsed.as_secs_f64() * 1000.0;
                    let slot = permission_index(outcome);
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            record_hist(&mut group.permission, ms);
                            group.decisions[slot] += 1;
                        },
                    );
                    if let Some(entry) = state.workers.get_mut(&worker) {
                        entry.permission_since = None;
                    }
                    let mut value = observation_base(
                        "permission_decided",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["measure"] = json!({ "elapsedMs": elapsed_ms(elapsed) });
                    observation = Some((value, key));
                }
                Fact::ToolCall {
                    worker,
                    turn,
                    key,
                    kind,
                    status,
                } => {
                    let (workspace, source, agent, controller) = worker_context(&state, worker);
                    if matches!(status, ToolStatus::Completed | ToolStatus::Failed) {
                        let count_decision = state.workers.get_mut(&worker).and_then(|entry| {
                            if entry.active_turn != Some(turn) {
                                return None;
                            }
                            if key == 0 {
                                return Some(ToolCount::Coverage);
                            }
                            if entry.turn_tools.contains(&key) {
                                return None;
                            }
                            if entry.turn_tools.len() >= TURN_TOOL_KEYS {
                                return Some(ToolCount::Coverage);
                            }
                            entry.turn_tools.insert(key);
                            let name =
                                format!("{}.{}", tool_kind_name(kind), tool_status_name(status));
                            *entry.tools.entry(name.clone()).or_default() += 1;
                            Some(ToolCount::Tracked(name))
                        });
                        match count_decision {
                            Some(ToolCount::Coverage) => {
                                sample_update(
                                    &mut state,
                                    &workspace,
                                    &source,
                                    agent.as_deref(),
                                    controller.as_deref(),
                                    |group| {
                                        group.coverage_tools += 1;
                                    },
                                );
                            }
                            Some(ToolCount::Tracked(name)) => {
                                sample_update(
                                    &mut state,
                                    &workspace,
                                    &source,
                                    agent.as_deref(),
                                    controller.as_deref(),
                                    |group| {
                                        *group.tools.entry(name.clone()).or_default() += 1;
                                    },
                                );
                            }
                            None => {}
                        }
                    }
                    let mut value = observation_base(
                        "tool_call",
                        workspace.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["tool"] = json!({
                        "key": key,
                        "kind": tool_kind_name(kind),
                        "status": tool_status_name(status),
                    });
                    let active_turn = state
                        .workers
                        .get(&worker)
                        .is_some_and(|entry| entry.active_turn == Some(turn));
                    if active_turn
                        && let Some(detection) =
                            state
                                .loops
                                .tool_call(worker, key, kind, status, Instant::now())
                    {
                        detections.push((
                            detection,
                            workspace.clone(),
                            source.clone(),
                            agent.clone(),
                            controller.clone(),
                            worker,
                        ));
                    }
                    observation = Some((value, workspace));
                }
                Fact::Activity { .. } | Fact::Transfer { .. } => {}
                Fact::Backpressure { worker, turn } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            group.backpressure[1] += 1;
                        },
                    );
                    observation = Some((
                        observation_base(
                            "backpressure",
                            key.as_deref(),
                            source.as_deref(),
                            Some(worker),
                            agent.as_deref(),
                            controller.as_deref(),
                            turn,
                        ),
                        key,
                    ));
                }
                Fact::TurnEnded {
                    worker,
                    turn,
                    elapsed,
                    permissions,
                    outcome,
                    answer_bytes,
                } => {
                    self.drain_worker_atomics_locked(&mut state, Some(worker), false);
                    state.loops.turn_ended(worker);
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    let ms = elapsed.as_secs_f64() * 1000.0;
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            record_hist(&mut group.turn, ms);
                            group.turns += 1;
                            *group.outcomes.entry(outcome_name(outcome)).or_default() += 1;
                            group.answer_bytes += answer_bytes;
                        },
                    );
                    if let Some(entry) = state.workers.get_mut(&worker) {
                        entry.state = WorkerState::Idle;
                        entry.began = None;
                        entry.last_outcome = Some(outcome_name(outcome));
                        entry.turns += 1;
                        entry.last_turn_ms = Some(elapsed_ms(elapsed));
                        entry.active_turn = None;
                        entry.turn_tools.clear();
                    }
                    let mut value = observation_base(
                        "turn_ended",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["measure"] = json!({
                        "elapsedMs": elapsed_ms(elapsed),
                        "permissionMs": elapsed_ms(permissions),
                    });
                    value["outcome"] = json!(outcome_name(outcome));
                    observation = Some((value, key));
                }
                Fact::Closed {
                    worker,
                    expected,
                    exit,
                } => {
                    self.drain_worker_atomics_locked(&mut state, Some(worker), true);
                    state.loops.turn_ended(worker);
                    let (key, source, agent, controller) = state
                        .workers
                        .remove(&worker)
                        .map(|entry| (entry.key, entry.source, entry.agent, entry.controller))
                        .unwrap_or((None, None, None, None));
                    sample_update(
                        &mut state,
                        &key,
                        &source,
                        agent.as_deref(),
                        controller.as_deref(),
                        |group| {
                            group.workers_closed += 1;
                        },
                    );
                    let mut value = observation_base(
                        "worker_closed",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        0,
                    );
                    value["measure"] = json!({
                        "expected": expected,
                        "oom": exit.oom,
                        "exitCode": exit.code,
                        "exitStatus": exit.status,
                    });
                    if let Some(detection) = detect::exit(expected, exit, worker) {
                        detections.push((
                            detection,
                            key.clone(),
                            source.clone(),
                            agent.clone(),
                            controller.clone(),
                            worker,
                        ));
                    }
                    observation = Some((value, key));
                }
                Fact::Deadline {
                    worker,
                    turn,
                    phase,
                    elapsed,
                } => {
                    let (key, source, agent, controller) = worker_context(&state, worker);
                    let limits = self.runtime().limits.clone();
                    let limit = match phase {
                        DeadlinePhase::Startup => limits.start_timeout,
                        DeadlinePhase::Turn => limits.turn_timeout,
                        DeadlinePhase::Permission => limits.permission_timeout,
                    };
                    detections.push((
                        detect::deadline(phase, elapsed, &limits, worker),
                        key.clone(),
                        source.clone(),
                        agent.clone(),
                        controller.clone(),
                        worker,
                    ));
                    let mut value = observation_base(
                        "deadline_expired",
                        key.as_deref(),
                        source.as_deref(),
                        Some(worker),
                        agent.as_deref(),
                        controller.as_deref(),
                        turn,
                    );
                    value["measure"] = json!({
                        "elapsedMs": elapsed_ms(elapsed),
                        "limitMs": elapsed_ms(limit),
                    });
                    value["outcome"] = json!(detect::phase_name(phase));
                    observation = Some((value, key));
                }
                Fact::Fallback {
                    workspace,
                    agent,
                    controller,
                    from_source,
                    to_source,
                    reason,
                } => {
                    let runtime = self.runtime();
                    let known_source = |candidate: &str| {
                        (safe_source(candidate) && runtime.known_sources.contains(candidate))
                            .then(|| candidate.to_owned())
                    };
                    let from_source = known_source(&from_source);
                    let to_source = known_source(&to_source);
                    let controller =
                        controller.filter(|controller| journal::safe_controller(controller));
                    let reason = journal::fallback_reason_allowed(&reason).then_some(reason);
                    let agent = journal::safe_agent(&agent).then_some(agent.as_str());
                    let key = attribute(&mut state, Some(workspace_key(&workspace)));
                    let mut value = observation_base(
                        "fallback",
                        key.as_deref(),
                        from_source.as_deref(),
                        None,
                        agent,
                        controller.as_deref(),
                        0,
                    );
                    value["fromSource"] = json!(from_source);
                    value["toSource"] = json!(to_source);
                    value["outcome"] = json!(reason);
                    observation = Some((value, key));
                }
            }
            for (detection, key, source, agent, controller, worker) in detections {
                let record = history::Record::Finding {
                    at: SystemTime::now(),
                    partition: partition_of(&key),
                    finding: history::Finding {
                        detector: detection.detector.to_owned(),
                        rule: detection.rule,
                        severity: detection.severity,
                        source,
                        agent,
                        controller,
                        evidence: detection.evidence,
                        worker_ref: Some(history::WorkerRef {
                            instance: self.instance.clone(),
                            id: worker,
                        }),
                    },
                };
                self.submit_record(&mut state, record);
            }
        }
        if let Some((mut value, key)) = observation {
            self.publish(&mut value, key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use session::observe::WorkerIdentity;
    use session::registry::Detector;
    use session::supervisor::IdentityApproval;

    fn noop_collector() -> Arc<Collector> {
        let history = history::History::spawn(None, 0);
        Collector::start(
            Telemetry::default(),
            Limits::default(),
            history,
            BTreeSet::from(["peer".to_owned()]),
            None,
            0,
            IdentityApproval::default(),
        )
        .expect("the collector starts")
    }

    #[test]
    fn safe_source_caps_encoded_bytes() {
        assert!(safe_source(&"s".repeat(128)));
        assert!(!safe_source(&"s".repeat(129)));
        let boundary = format!("{}ab", "é".repeat(63));
        assert_eq!(boundary.len(), 128);
        assert!(safe_source(&boundary));
        let over = format!("{}abc", "é".repeat(63));
        assert_eq!(over.len(), 129);
        assert!(!safe_source(&over));
    }

    #[test]
    fn fallback_observation_validates_sources_controller_and_reason() {
        let history = history::History::spawn(None, 0);
        let collector = Collector::start(
            Telemetry::default(),
            Limits::default(),
            history,
            BTreeSet::from(["peer".to_owned(), "peer3".to_owned()]),
            None,
            0,
            IdentityApproval::default(),
        )
        .expect("the collector starts");
        let (_, receiver) = collector.subscribe(None).expect("the observer slot");
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("canonical");
        collector.fact(Fact::Fallback {
            workspace: canonical.clone(),
            agent: "flaky".into(),
            controller: Some("zcode".into()),
            from_source: "peer".into(),
            to_source: "peer3".into(),
            reason: "start_failed".into(),
        });
        let value = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the observation");
        assert_eq!(value["kind"], json!("fallback"));
        assert_eq!(value["workspace"], json!(key));
        assert_eq!(value["source"], json!("peer"));
        assert_eq!(value["fromSource"], json!("peer"));
        assert_eq!(value["toSource"], json!("peer3"));
        assert_eq!(value["agent"], json!("flaky"));
        assert_eq!(value["controller"], json!("zcode"));
        assert_eq!(value["outcome"], json!("start_failed"));

        collector.fact(Fact::Fallback {
            workspace: canonical,
            agent: "../escape/agent".into(),
            controller: Some("/usr/bin/host".into()),
            from_source: "unknown".into(),
            to_source: "../escape".into(),
            reason: "cancelled".into(),
        });
        let value = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the rejected observation");
        assert_eq!(value["source"], Value::Null);
        assert_eq!(value["fromSource"], Value::Null);
        assert_eq!(value["toSource"], Value::Null);
        assert_eq!(value["agent"], Value::Null);
        assert_eq!(value["controller"], Value::Null);
        assert_eq!(value["outcome"], Value::Null);
    }

    fn workspace_dir() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().expect("the workspace directory is created");
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        (dir, workspace_key(&canonical))
    }

    #[test]
    fn histogram_buckets_follow_bounds_and_merge() {
        let mut hist = history::Hist::default();
        record_hist(&mut hist, 0.5);
        record_hist(&mut hist, 1.0);
        record_hist(&mut hist, 1.2);
        record_hist(&mut hist, 1_000_000.0);
        assert_eq!(hist.count, 4);
        assert_eq!(hist.buckets[0], 2);
        assert_eq!(hist.buckets[1], 1);
        assert_eq!(hist.buckets[15], 1);
        assert_eq!(hist.buckets[2], 0);
        let mut merged = hist.clone();
        merged.merge(&hist);
        assert_eq!(merged.count, 8);
        assert_eq!(merged.buckets[0], 4);
        assert_eq!(merged.buckets[15], 2);
    }

    #[test]
    fn workspace_key_is_stable_and_label_names_two_components() {
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        assert_eq!(key.len(), 32);
        assert!(
            key.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "the key is lowercase hex: {key}"
        );
        assert_eq!(workspace_key(&canonical), key);
        let label = workspace_label(&canonical);
        assert_eq!(label.matches('/').count(), 1, "the label names two parts");
        let leaf = canonical.join("leaf");
        std::fs::create_dir(&leaf).expect("the leaf directory is created");
        let leaf = leaf.canonicalize().expect("the leaf path is canonical");
        let expected = format!(
            "{}/{}",
            leaf.parent()
                .unwrap()
                .file_name()
                .unwrap()
                .to_string_lossy(),
            leaf.file_name().unwrap().to_string_lossy()
        );
        assert_eq!(workspace_label(&leaf), expected);
    }

    #[test]
    fn rfc3339_formats_utc_millis() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(rfc3339(1_764_200_060_123), "2025-11-26T23:34:20.123Z");
    }

    #[test]
    fn resource_state_never_fabricates_zero() {
        let mut resource = ResourceState::default();
        assert!(resource.unavailable, "the state starts unavailable");
        let first = Instant::now();
        update_resources(&mut resource, None, None, first);
        assert!(resource.unavailable);
        assert_eq!(resource.memory, None);
        assert_eq!(resource.cpu, None);
        update_resources(
            &mut resource,
            Some(1000),
            Some(5_000_000),
            first + Duration::from_secs(1),
        );
        assert!(!resource.unavailable);
        assert_eq!(resource.memory, Some(1000));
        assert_eq!(resource.cpu_util, None);
        update_resources(
            &mut resource,
            Some(1500),
            Some(6_000_000),
            first + Duration::from_secs(2),
        );
        assert_eq!(resource.cpu_util, Some(1.0));
        let sampled_at = resource.sampled;
        update_resources(
            &mut resource,
            Some(1800),
            None,
            first + Duration::from_secs(2) + Duration::from_millis(500),
        );
        assert!(resource.unavailable, "a partial read is unavailable");
        assert_eq!(resource.memory, Some(1800));
        assert_eq!(resource.cpu, Some(6_000_000), "the last good cpu stays");
        assert_eq!(
            resource.cpu_util, None,
            "no utilization crosses a partial read"
        );
        assert_eq!(resource.sampled, sampled_at, "the sample age stays honest");
        update_resources(&mut resource, None, None, first + Duration::from_secs(3));
        assert!(resource.unavailable);
        assert_eq!(resource.memory, Some(1800), "the last good memory stays");
        assert_eq!(resource.cpu, Some(6_000_000));
        update_resources(
            &mut resource,
            Some(2000),
            Some(100),
            first + Duration::from_secs(4),
        );
        assert_eq!(resource.cpu_util, None, "a backwards counter reads as none");
    }

    #[test]
    fn facts_drive_scopes_slots_and_histograms() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(500),
            identity: WorkerIdentity::default(),
            read_only: false,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        collector.fact(Fact::FirstAnswer {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(200),
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 1,
            kind: ToolKind::Execute,
            status: ToolStatus::Pending,
        });
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(1500),
            permissions: Duration::from_millis(100),
            outcome: Outcome::EndTurn,
            answer_bytes: 0,
        });
        let snapshot = collector.snapshot(&scope);
        assert_eq!(snapshot["scope"]["workspace"], json!(key));
        assert_eq!(snapshot["turns"]["completed"], json!(1));
        assert_eq!(snapshot["turns"]["outcomes"]["end_turn"], json!(1));
        assert_eq!(snapshot["histograms"]["cold"]["count"], json!(1));
        assert_eq!(
            snapshot["histograms"]["firstAnswer"]["count"],
            json!(0),
            "a cold turn records no first answer"
        );
        assert_eq!(snapshot["slots"]["used"], json!(1));
        assert_eq!(snapshot["workers"].as_array().map(Vec::len), Some(1));
        assert_eq!(snapshot["rejections"]["busy"], json!(0));
        let worker_row = snapshot["workers"]
            .as_array()
            .and_then(|rows| rows.first())
            .expect("the worker is listed");
        assert_eq!(
            worker_row["workspace"],
            json!(key),
            "worker key: {snapshot}"
        );
        assert_eq!(
            worker_row["label"],
            json!(workspace_label(&canonical)),
            "worker label: {snapshot}"
        );
        assert_eq!(snapshot["sources"], json!(["peer"]), "sources: {snapshot}");
        assert!(
            snapshot.get("workspaces").is_none(),
            "workspace scope lists no workspaces: {snapshot}"
        );
        let daemon_scope = collector.scope(None).expect("the daemon scope resolves");
        let all_snapshot = collector.snapshot(&daemon_scope);
        assert_eq!(
            all_snapshot["sources"],
            json!(["peer"]),
            "daemon sources: {all_snapshot}"
        );
        assert_eq!(
            all_snapshot["workspaces"],
            json!([{ "key": key, "label": workspace_label(&canonical) }]),
            "daemon workspaces: {all_snapshot}"
        );
        collector.fact(Fact::Closed {
            worker: 1,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        let snapshot = collector.snapshot(&scope);
        assert_eq!(snapshot["slots"]["used"], json!(0));
        let daemon = collector.scope(None).expect("the daemon scope resolves");
        let snapshot = collector.snapshot(&daemon);
        assert_eq!(snapshot["turns"]["completed"], json!(1));
        assert_eq!(snapshot["scope"]["label"], json!("*"));
    }

    #[test]
    fn observations_carry_only_allowlisted_fields() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let (_, receiver) = collector
            .subscribe(Some(key.clone()))
            .expect("the subscriber registers");
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 7,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        let observation = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the observation arrives");
        let fields: BTreeSet<&str> = observation
            .as_object()
            .expect("the observation is an object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            fields,
            [
                "agent",
                "at",
                "atMs",
                "controller",
                "instance",
                "kind",
                "measure",
                "outcome",
                "seq",
                "source",
                "tool",
                "turn",
                "workspace",
                "worker"
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(observation["kind"], json!("worker_started"));
        assert_eq!(observation["workspace"], json!(key));
        assert_eq!(observation["source"], json!("peer"));
        assert_eq!(observation["worker"], json!(7));
        assert_eq!(observation["agent"], Value::Null);
        assert_eq!(observation["controller"], Value::Null);
        assert_eq!(observation["turn"], Value::Null);
        assert_eq!(observation["instance"], collector.instance);
        assert!(observation["atMs"].is_u64());
        assert_eq!(observation["measure"], json!({}));
    }

    #[test]
    fn observations_carry_the_agent() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let (_, receiver) = collector
            .subscribe(Some(key.clone()))
            .expect("the subscriber registers");
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 9,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: Some("z-review-general".into()),
        });
        let observation = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the observation arrives");
        assert_eq!(observation["agent"], json!("z-review-general"));
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let snapshot = collector.snapshot(&scope);
        let row = snapshot["workers"]
            .as_array()
            .and_then(|rows| rows.first())
            .expect("the worker is listed");
        assert_eq!(row["agent"], json!("z-review-general"), "{snapshot}");
    }

    #[test]
    fn subscriber_loss_is_reported_as_a_gap() {
        let collector = noop_collector();
        let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
        for worker in 1..=300u64 {
            let mut value = observation_base("tool_call", None, None, Some(worker), None, None, 0);
            collector.publish(&mut value, None);
        }
        let mut value = observation_base("tool_call", None, None, Some(301), None, None, 0);
        collector.publish(&mut value, None);
        for _ in 0..QUEUE_CAP {
            let value = receiver
                .recv_timeout(Duration::from_secs(1))
                .expect("the queued observation arrives");
            assert_eq!(value["kind"], json!("tool_call"));
        }
        let mut value = observation_base("tool_call", None, None, Some(302), None, None, 0);
        collector.publish(&mut value, None);
        let gap = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the gap arrives");
        assert_eq!(gap["kind"], json!("gap"));
        assert_eq!(gap["measure"]["lost"], json!(45));
        assert_eq!(gap["measure"]["afterSeq"], json!(QUEUE_CAP as u64));
        assert_eq!(gap["seq"], json!(301));
        let next = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the next observation arrives");
        assert_eq!(next["seq"], json!(302));
        let daemon = collector.scope(None).expect("the daemon scope resolves");
        let snapshot = collector.snapshot(&daemon);
        assert_eq!(snapshot["coverage"]["lost"], json!(45));
    }

    fn submit_refused_minute(collector: &Collector, state: &mut State, minute: u64) {
        collector.submit_record(
            state,
            history::Record::Minute {
                minute,
                partition: history::Partition::Daemon,
                body: Box::default(),
            },
        );
    }

    #[test]
    fn refused_minutes_join_only_overlapping_or_adjacent_ranges() {
        let collector = noop_collector();
        let mut state = lock(&collector.state);
        for minute in [10u64, 14, 8] {
            submit_refused_minute(&collector, &mut state, minute);
        }
        let ranges: Vec<(u64, u64, u64, bool)> = state
            .loss
            .iter()
            .map(|loss| (loss.from, loss.to, loss.records, loss.gap_written))
            .collect();
        assert_eq!(
            ranges,
            vec![(10, 11, 1, false), (14, 15, 1, false), (8, 9, 1, false)]
        );

        submit_refused_minute(&collector, &mut state, 9);
        let ranges: Vec<(u64, u64, u64, bool)> = state
            .loss
            .iter()
            .map(|loss| (loss.from, loss.to, loss.records, loss.gap_written))
            .collect();
        assert_eq!(ranges, vec![(14, 15, 1, false), (8, 11, 3, false)]);
    }

    #[test]
    fn gap_written_survives_same_extent_and_clears_on_extension() {
        let collector = noop_collector();
        let mut state = lock(&collector.state);
        submit_refused_minute(&collector, &mut state, 10);
        state.loss[0].gap_written = true;

        submit_refused_minute(&collector, &mut state, 10);
        let loss = &state.loss[0];
        assert_eq!(
            (loss.from, loss.to, loss.records, loss.gap_written),
            (10, 11, 2, true)
        );

        submit_refused_minute(&collector, &mut state, 11);
        let loss = &state.loss[0];
        assert_eq!(
            (loss.from, loss.to, loss.records, loss.gap_written),
            (10, 12, 3, false)
        );

        state.loss[0].gap_written = true;
        submit_refused_minute(&collector, &mut state, 9);
        let loss = &state.loss[0];
        assert_eq!(
            (loss.from, loss.to, loss.records, loss.gap_written),
            (9, 12, 4, false)
        );

        submit_refused_minute(&collector, &mut state, 7);
        assert_eq!(state.loss.len(), 2);
        let far = state
            .loss
            .iter()
            .find(|loss| loss.from == 7)
            .expect("the far refused minute starts its own range");
        assert_eq!(
            (far.to, far.records, far.gap_written),
            (8, 1, false),
            "a delayed far-left minute never bridges the gap"
        );
    }

    #[test]
    fn refused_loss_transfer_keeps_the_range_pending() {
        let collector = noop_collector();
        let mut state = lock(&collector.state);
        submit_refused_minute(&collector, &mut state, 20);

        collector.flush_loss(&mut state);
        assert_eq!(state.loss.len(), 1);
        let loss = &state.loss[0];
        assert_eq!(
            (loss.from, loss.to, loss.records, loss.gap_written),
            (20, 21, 1, false),
            "a refused transfer retains the range before any finding"
        );

        state.loss[0].gap_written = true;
        collector.flush_loss(&mut state);
        assert_eq!(state.loss.len(), 1);
        let loss = &state.loss[0];
        assert_eq!(
            (loss.from, loss.to, loss.records, loss.gap_written),
            (20, 21, 1, true),
            "a refused transfer keeps the written gap marker"
        );
    }

    #[test]
    fn traffic_keys_split_by_operation_and_scope() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Spawn,
            Some(&key),
            Some("peer"),
            None,
            None,
            Traffic {
                bytes: 100,
                frames: 1,
            },
        );
        collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Spawn,
            Some(&key),
            Some("peer"),
            None,
            None,
            Traffic {
                bytes: 10,
                frames: 1,
            },
        );
        collector.traffic(
            Link::Acp,
            Way::Out,
            Operation::Send,
            Some(&key),
            Some("peer"),
            None,
            None,
            Traffic {
                bytes: 50,
                frames: 2,
            },
        );
        collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Status,
            None,
            None,
            None,
            None,
            Traffic {
                bytes: 7,
                frames: 1,
            },
        );
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let snapshot = collector.snapshot(&scope);
        assert_eq!(snapshot["traffic"]["ipc"]["in"]["bytes"], json!(110));
        assert_eq!(snapshot["traffic"]["ipc"]["in"]["frames"], json!(2));
        assert_eq!(snapshot["traffic"]["acp"]["out"]["bytes"], json!(50));
        assert_eq!(snapshot["traffic"]["acp"]["out"]["frames"], json!(2));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(0));
        let daemon = collector.scope(None).expect("the daemon scope resolves");
        let snapshot = collector.snapshot(&daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["in"]["bytes"], json!(117));
        assert_eq!(snapshot["traffic"]["ipc"]["in"]["frames"], json!(3));
    }

    #[test]
    fn source_admission_keeps_multiword_labels_and_drops_path_shapes() {
        let history = history::History::spawn(None, 0);
        let collector = Collector::start(
            Telemetry::default(),
            Limits::default(),
            history,
            BTreeSet::from(["edge agent".to_owned(), "bin/acp".to_owned()]),
            None,
            0,
            IdentityApproval::default(),
        )
        .expect("the collector starts");
        let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "edge agent".into(),
            workspace: canonical.clone(),
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        collector.fact(Fact::Starting {
            worker: 2,
            source: "bin/acp".into(),
            workspace: canonical.clone(),
            controller: Some("Bad/Controller".into()),
            agent: Some("Bad Agent".into()),
        });
        collector.traffic(
            Link::Acp,
            Way::In,
            Operation::Spawn,
            Some(&key),
            Some("bin/acp"),
            None,
            None,
            Traffic {
                bytes: 90,
                frames: 3,
            },
        );
        let first = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("worker one arrives");
        assert_eq!(first["source"], json!("edge agent"));
        assert_eq!(first["agent"], json!("coder"));
        assert_eq!(first["controller"], json!("zcode"));
        let second = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("worker two arrives");
        assert_eq!(second["source"], Value::Null);
        assert_eq!(second["agent"], Value::Null);
        assert_eq!(second["controller"], Value::Null);
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let snapshot = collector.snapshot(&scope);
        assert_eq!(
            snapshot["sources"],
            json!(["edge agent"]),
            "the source list keeps the multiword label only: {snapshot}"
        );
        let workers = snapshot["workers"].as_array().expect("the worker list");
        assert_eq!(workers.len(), 2, "the redirected worker still counts");
        assert!(
            workers
                .iter()
                .any(|worker| worker["source"] == json!("edge agent")),
            "the multiword label survives: {snapshot}"
        );
        assert!(
            workers
                .iter()
                .all(|worker| worker["source"] != json!("bin/acp")),
            "the path-shaped label never appears: {snapshot}"
        );
        assert!(
            workers.iter().any(|worker| worker["source"] == Value::Null),
            "the redirected worker stays counted as unattributed: {snapshot}"
        );
        assert!(
            workers
                .iter()
                .any(|worker| worker["agent"] == json!("coder")
                    && worker["controller"] == json!("zcode")),
            "the admitted agent and controller labels survive: {snapshot}"
        );
        assert!(
            workers.iter().any(|worker| worker["source"] == Value::Null
                && worker["agent"] == Value::Null
                && worker["controller"] == Value::Null),
            "the redirected worker keeps null agent and controller: {snapshot}"
        );
        assert_eq!(
            snapshot["traffic"]["acp"]["in"]["bytes"],
            json!(90),
            "the redirected sample keeps its totals"
        );
    }

    #[test]
    fn zero_rows_wire_null_agent_and_controller() {
        let zero = row_json(&history::Row::Zero { minute: 4 });
        let zero = zero.as_object().expect("a row object");
        assert_eq!(zero.get("state"), Some(&json!("zero")));
        assert_eq!(zero.get("source"), Some(&Value::Null));
        assert_eq!(zero.get("agent"), Some(&Value::Null));
        assert_eq!(zero.get("controller"), Some(&Value::Null));
        let gap = row_json(&history::Row::Gap {
            minute: 5,
            reason: "offline",
        });
        let gap = gap.as_object().expect("a gap object");
        assert!(
            gap.get("agent").is_none() && gap.get("controller").is_none(),
            "gap rows keep their shape"
        );
    }

    #[test]
    fn analyst_history_masks_retained_path_shaped_source_labels() {
        let page = json!({
            "v": 1,
            "workspace": {"key": "00000000000000000000000000000000", "label": "old"},
            "from": 0,
            "to": 60,
            "rows": [
                {"at": 0, "state": "data", "source": "edge agent",
                 "agent": "coder", "controller": "zcode",
                 "outcomes": {"end_turn": 2, "bad key": 1, "timeout": -1},
                 "tools": {"read.completed": 3, "bad key": 4, "edit.failed": "1"}},
                {"at": 60, "state": "data", "source": "retained/bin",
                 "agent": "Bad/Agent", "controller": "bad controller",
                 "outcomes": {"end_turn": 1}},
                {"at": 120, "state": "data", "source": "edge agent"}
            ],
            "findings": [
                {"at": 0, "detector": "collector", "rule": "rule", "severity": "info",
                 "source": "edge agent", "agent": "coder", "controller": "zcode",
                 "workspace": "00000000000000000000000000000000", "label": "old",
                 "workerRef": {"instance": "a".repeat(32), "id": 1},
                 "evidence": {"hits": 5, "delta": -2, "bad key": 1, "ratio": 1.5, "text": "x"}},
                {"at": 60, "detector": "Bad/Detector", "rule": "Bad-Rule",
                 "source": "retained/bin", "agent": "Bad Agent",
                 "controller": "Bad/Controller", "evidence": {"hits": 1}}
            ],
            "cursor": null
        });
        let masked = mask_history_for_analyst(page);
        assert_eq!(masked["rows"][0]["source"], json!("edge agent"));
        assert_eq!(masked["rows"][0]["agent"], json!("coder"));
        assert_eq!(masked["rows"][0]["controller"], json!("zcode"));
        assert_eq!(
            masked["rows"][0]["outcomes"],
            json!({"end_turn": 2}),
            "row outcome counts keep only allowlisted unsigned entries"
        );
        assert_eq!(
            masked["rows"][0]["tools"],
            json!({"read.completed": 3}),
            "row tool counts keep only allowlisted unsigned entries"
        );
        assert_eq!(
            masked["rows"][1]["source"],
            Value::Null,
            "a retained path-shaped source label masks out"
        );
        assert_eq!(masked["rows"][1]["agent"], Value::Null);
        assert_eq!(masked["rows"][1]["controller"], Value::Null);
        assert!(
            masked["rows"][2].get("agent").is_none()
                && masked["rows"][2].get("controller").is_none(),
            "absent label keys stay absent: {}",
            masked["rows"][2]
        );
        let finding = &masked["findings"][0];
        assert_eq!(finding["detector"], json!("collector"));
        assert_eq!(finding["rule"], json!("rule"));
        assert_eq!(finding["source"], json!("edge agent"));
        assert_eq!(finding["agent"], json!("coder"));
        assert_eq!(finding["controller"], json!("zcode"));
        assert_eq!(
            finding["evidence"],
            json!({"hits": 5, "delta": -2}),
            "finding evidence keeps only allowlisted signed entries"
        );
        assert!(
            finding.get("workerRef").is_none(),
            "worker refs are removed"
        );
        assert_eq!(masked["findings"][1]["source"], Value::Null);
        assert_eq!(masked["findings"][1]["agent"], Value::Null);
        assert_eq!(masked["findings"][1]["controller"], Value::Null);
        assert_eq!(masked["findings"][1]["detector"], Value::Null);
        assert_eq!(masked["findings"][1]["rule"], Value::Null);
        assert_eq!(
            masked["workspace"]["label"],
            json!("ws-00000000"),
            "the workspace stand-in keeps its shape"
        );
    }

    #[test]
    fn export_batch_has_enumerated_attributes_only() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Spawn,
            Some(&key),
            Some("peer"),
            None,
            None,
            Traffic {
                bytes: 100,
                frames: 1,
            },
        );
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(10),
            permissions: Duration::ZERO,
            outcome: Outcome::EndTurn,
            answer_bytes: 0,
        });
        collector.fact(Fact::Closed {
            worker: 1,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        collector.rejection(Rejection::Connections);
        let batch = collector.export_batch(SystemTime::now());
        for metric in &batch.metrics {
            for point in &metric.points {
                for (name, _) in &point.attributes {
                    assert!(
                        [
                            "link",
                            "direction",
                            "operation",
                            "outcome",
                            "reason",
                            "source"
                        ]
                        .contains(name),
                        "attribute {name} is not allowlisted on {}",
                        metric.name
                    );
                }
            }
        }
        let turns = batch
            .metrics
            .iter()
            .find(|metric| metric.name == "acporter_turns_total")
            .expect("the turns counter is exported");
        assert_eq!(turns.points.len(), 1);
        assert_eq!(
            turns.points[0].attributes,
            vec![
                ("outcome", "end_turn".to_owned()),
                ("source", "peer".to_owned())
            ]
        );
        let workers = batch
            .metrics
            .iter()
            .find(|metric| metric.name == "acporter_workers")
            .expect("the workers gauge is exported");
        assert!(workers.points[0].attributes.is_empty());
        let turn_hist = batch
            .metrics
            .iter()
            .find(|metric| metric.name == "acporter_turn_duration_ms")
            .expect("the turn histogram is exported");
        match &turn_hist.points[0].value {
            export::PointValue::Histogram {
                count,
                bucket_counts,
                bounds,
                ..
            } => {
                assert_eq!(*count, 1);
                assert_eq!(bucket_counts.len(), 16);
                assert_eq!(*bounds, HISTOGRAM_BOUNDS.to_vec());
            }
            _ => panic!("the turn histogram point is a histogram"),
        }
    }

    #[test]
    fn worker_measurements_follow_one_lifetime_and_reset_on_close() {
        let collector = noop_collector();
        let (dir, _key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let rows = |collector: &Collector| {
            collector.snapshot(&scope)["workers"]
                .as_array()
                .cloned()
                .expect("the workers are listed")
        };
        let row = |collector: &Collector, id: u64| {
            rows(collector)
                .into_iter()
                .find(|row| row["id"] == json!(id))
                .expect("the worker is listed")
        };
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        let first = row(&collector, 1);
        assert_eq!(
            first["readOnly"],
            Value::Null,
            "a starting worker is not read-only yet: {first}"
        );
        assert_eq!(first["turns"], json!(0));
        assert_eq!(first["lastTurnMs"], Value::Null);
        assert_eq!(first["tools"], json!({}));
        assert_eq!(
            first["traffic"],
            json!({"acp": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}}}),
            "a fresh worker carries no traffic: {first}"
        );
        assert!(
            first["uptimeMs"].is_u64(),
            "uptime starts monotonic: {first}"
        );
        thread::sleep(Duration::from_millis(5));
        assert!(
            row(&collector, 1)["uptimeMs"].as_u64() >= first["uptimeMs"].as_u64(),
            "uptime never goes backwards"
        );
        assert!(
            row(&collector, 1)["uptimeMs"].as_u64() >= Some(5),
            "monotonic uptime crosses the slept floor"
        );
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity::default(),
            read_only: true,
        });
        assert_eq!(row(&collector, 1)["readOnly"], json!(true));
        collector.fact(Fact::Transfer {
            worker: 1,
            direction: Direction::In,
            bytes: 120,
            frames: 2,
        });
        collector.fact(Fact::Transfer {
            worker: 1,
            direction: Direction::Out,
            bytes: 30,
            frames: 1,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        for (call, status, expected) in [
            (5u32, ToolStatus::Completed, 1u64),
            (5, ToolStatus::Completed, 1),
            (6, ToolStatus::Pending, 1),
            (0, ToolStatus::Failed, 1),
        ] {
            collector.fact(Fact::ToolCall {
                worker: 1,
                turn: 1,
                key: call,
                kind: ToolKind::Read,
                status,
            });
            assert_eq!(
                row(&collector, 1)["tools"]["read.completed"],
                json!(expected),
                "progress, zero keys and duplicates never count: key {call}"
            );
        }
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(900),
            permissions: Duration::ZERO,
            outcome: Outcome::EndTurn,
            answer_bytes: 0,
        });
        let ended = row(&collector, 1);
        assert_eq!(ended["turns"], json!(1));
        assert_eq!(ended["lastTurnMs"], json!(900));
        assert_eq!(ended["tools"], json!({"read.completed": 1}));
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 9,
            kind: ToolKind::Edit,
            status: ToolStatus::Completed,
        });
        assert_eq!(
            row(&collector, 1)["tools"]
                .as_object()
                .map(|tools| tools.len()),
            Some(1),
            "a late call lands after the turn closed and never counts"
        );
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 2,
            elapsed: Duration::from_millis(70),
            permissions: Duration::ZERO,
            outcome: Outcome::Failed,
            answer_bytes: 0,
        });
        let faulted = row(&collector, 1);
        assert_eq!(
            faulted["turns"],
            json!(2),
            "success and fault both count as terminals: {faulted}"
        );
        assert_eq!(
            faulted["lastTurnMs"],
            json!(70),
            "the latest terminal duration wins"
        );
        collector.fact(Fact::Starting {
            worker: 2,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        collector.fact(Fact::Transfer {
            worker: 2,
            direction: Direction::In,
            bytes: 7,
            frames: 1,
        });
        collector.fact(Fact::TurnEnded {
            worker: 2,
            turn: 1,
            elapsed: Duration::from_millis(40),
            permissions: Duration::ZERO,
            outcome: Outcome::Cancelled,
            answer_bytes: 0,
        });
        assert_eq!(rows(&collector).len(), 2, "both workers stay listed");
        let one = row(&collector, 1);
        let two = row(&collector, 2);
        assert_eq!(one["turns"], json!(2));
        assert_eq!(one["lastTurnMs"], json!(70));
        assert_eq!(
            one["traffic"],
            json!({"acp": {"in": {"bytes": 120, "frames": 2}, "out": {"bytes": 30, "frames": 1}}}),
        );
        assert_eq!(two["turns"], json!(1));
        assert_eq!(
            two["lastTurnMs"],
            json!(40),
            "workers keep their own counters"
        );
        assert_eq!(
            two["traffic"],
            json!({"acp": {"in": {"bytes": 7, "frames": 1}, "out": {"bytes": 0, "frames": 0}}}),
            "frame counts stay per worker"
        );
        assert_eq!(two["readOnly"], Value::Null, "worker two never readied");
        collector.fact(Fact::Closed {
            worker: 1,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        let replacement = row(&collector, 1);
        assert_eq!(replacement["turns"], json!(0), "a replacement starts fresh");
        assert_eq!(replacement["lastTurnMs"], Value::Null);
        assert_eq!(replacement["tools"], json!({}));
        assert_eq!(
            replacement["traffic"],
            json!({"acp": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}}})
        );
        assert_eq!(
            row(&collector, 2)["turns"],
            json!(1),
            "worker two is untouched"
        );
    }

    #[test]
    fn turn_tools_dedupe_across_a_minute_rollover_and_reopen_per_turn() {
        let collector = noop_collector();
        let (dir, _key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 7,
            kind: ToolKind::Execute,
            status: ToolStatus::Completed,
        });
        {
            let mut state = lock(&collector.state);
            let records = close_minute(&mut state, 60);
            assert!(
                records.iter().any(|record| matches!(
                    record,
                    history::Record::Minute {
                        partition: history::Partition::Daemon,
                        ..
                    }
                )),
                "the rollover writes the daemon heartbeat minute ({} records)",
                records.len()
            );
        }
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 7,
            kind: ToolKind::Execute,
            status: ToolStatus::Completed,
        });
        assert_eq!(
            collector.snapshot(&scope)["workers"][0]["tools"],
            json!({"execute.completed": 1}),
            "the same turn keeps deduplicating across the rollover"
        );
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::ZERO,
            permissions: Duration::ZERO,
            outcome: Outcome::EndTurn,
            answer_bytes: 0,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 2,
            warm: true,
            prompt_bytes: 0,
        });
        for key in 1..=TURN_TOOL_KEYS as u32 {
            collector.fact(Fact::ToolCall {
                worker: 1,
                turn: 2,
                key,
                kind: ToolKind::Other,
                status: ToolStatus::Failed,
            });
        }
        let tools = collector.snapshot(&scope)["workers"][0]["tools"].clone();
        assert_eq!(tools["other.failed"], json!(TURN_TOOL_KEYS as u64));
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 2,
            key: TURN_TOOL_KEYS as u32 + 1,
            kind: ToolKind::Other,
            status: ToolStatus::Failed,
        });
        assert_eq!(
            collector.snapshot(&scope)["workers"][0]["tools"]["other.failed"],
            json!(TURN_TOOL_KEYS as u64),
            "a turn tracks at most the capped distinct keys"
        );
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 2,
            key: 1,
            kind: ToolKind::Other,
            status: ToolStatus::Failed,
        });
        let records = {
            let mut state = lock(&collector.state);
            close_minute(&mut state, 61)
        };
        let ws = records
            .iter()
            .find_map(|record| match record {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .expect("the workspace record");
        assert_eq!(
            ws.tools.get("other.failed"),
            Some(&(TURN_TOOL_KEYS as u64)),
            "only tracked calls reach the minute tools map"
        );
        assert_eq!(
            ws.coverage_tools, 1,
            "one untracked key past the cap is uncovered while a tracked duplicate is not"
        );
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 2,
            elapsed: Duration::from_millis(1),
            permissions: Duration::ZERO,
            outcome: Outcome::Failed,
            answer_bytes: 0,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 3,
            warm: true,
            prompt_bytes: 0,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 3,
            key: 1,
            kind: ToolKind::Other,
            status: ToolStatus::Completed,
        });
        let tools = collector.snapshot(&scope)["workers"][0]["tools"].clone();
        assert_eq!(
            tools["other.completed"],
            json!(1),
            "a new turn counts a reused key again: {tools}"
        );
        assert_eq!(tools["other.failed"], json!(TURN_TOOL_KEYS as u64));
    }

    #[test]
    fn stale_turn_tool_failures_do_not_feed_loop_detection() {
        let (_dir, collector) = history_collector();
        let (ws, key) = workspace_dir();
        let canonical = ws.path().canonicalize().expect("the path is canonical");
        let _scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        for key in 1..=detect::LOOP_THRESHOLD as u32 {
            collector.fact(Fact::ToolCall {
                worker: 1,
                turn: 2,
                key,
                kind: ToolKind::Execute,
                status: ToolStatus::Failed,
            });
        }
        assert!(
            findings_of(&collector, &key).is_empty(),
            "failures from a stale turn must not find a loop"
        );
        // Positive control: the same keys fail inside the active turn.
        for key in 1..=detect::LOOP_THRESHOLD as u32 {
            collector.fact(Fact::ToolCall {
                worker: 1,
                turn: 1,
                key,
                kind: ToolKind::Execute,
                status: ToolStatus::Failed,
            });
        }
        let findings = findings_of(&collector, &key);
        assert_eq!(
            findings.len(),
            1,
            "active turn failures still find the loop: {findings:?}"
        );
        assert_eq!(findings[0]["rule"], json!("possible_loop_execute"));
    }

    #[test]
    fn identity_slots_publish_only_approved_labels() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = tempfile::tempdir().expect("the registry directory is created");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("the registry directory is private");
        let path = dir.path().join("registry.toml");
        std::fs::write(
            &path,
            concat!(
                "[[agent]]\n",
                "name = \"probe\"\n",
                "description = \"Probes every slot.\"\n",
                "\n",
                "[[agent.bind]]\n",
                "source = \"peer\"\n",
                "set = [\n",
                "  { id = \"model\", value = \"flash\" },\n",
                "  { id = \"role\", name = \"plan\" },\n",
                "  { id = \"provider\", name = \"zai\" },\n",
                "  { id = \"effort\", name = \"high\" },\n",
                "  { id = \"mode\", name = \"code\" },\n",
                "]\n",
                "\n",
                "[sources.peer]\n",
                "command = \"peer\"\n",
            ),
        )
        .expect("the registry is written");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("the registry is private");
        let registry = session::registry::Registry::load(
            &path,
            dir.path()
                .metadata()
                .expect("the registry directory is stated")
                .uid(),
        )
        .expect("the registry loads");
        let collector = Collector::start(
            Telemetry::default(),
            Limits::default(),
            history::History::spawn(None, 0),
            BTreeSet::from(["peer".to_owned()]),
            None,
            0,
            IdentityApproval::from_registry(&registry),
        )
        .expect("the collector starts");
        let (ws, _key) = workspace_dir();
        let canonical = ws.path().canonicalize().expect("the path is canonical");
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::ZERO,
            identity: WorkerIdentity {
                model: Some("flash".into()),
                role: Some("plan".into()),
                provider: Some("zai".into()),
                effort: Some("high".into()),
                mode: Some("code".into()),
            },
            read_only: false,
        });
        let row = collector.snapshot(&scope)["workers"][0].clone();
        assert_eq!(row["model"], json!("flash"), "{row}");
        assert_eq!(row["role"], json!("plan"));
        assert_eq!(row["provider"], json!("zai"));
        assert_eq!(row["effort"], json!("high"));
        assert_eq!(row["mode"], json!("code"));
        let handle = "a".repeat(64);
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::ZERO,
            identity: WorkerIdentity {
                model: Some("/opt/models/x".into()),
                role: Some("other".into()),
                provider: Some("../escape".into()),
                effort: Some("secret effort".into()),
                mode: Some(handle),
            },
            read_only: true,
        });
        let row = collector.snapshot(&scope)["workers"][0].clone();
        assert_eq!(
            row["model"],
            Value::Null,
            "a path label never publishes: {row}"
        );
        assert_eq!(
            row["role"],
            Value::Null,
            "an unapproved label never publishes"
        );
        assert_eq!(row["provider"], Value::Null);
        assert_eq!(row["effort"], Value::Null);
        assert_eq!(row["mode"], Value::Null, "a handle never publishes");
        assert_eq!(row["readOnly"], json!(true));
    }

    #[test]
    fn the_analyst_projection_keeps_identity_and_counters_and_drops_worker_refs() {
        let key = "00112233".repeat(4);
        let snapshot = json!({
            "scope": {"workspace": key, "label": "probe-parent/probe-ws"},
            "workers": [{
                "id": 3,
                "workspace": key,
                "label": "probe-parent/probe-ws",
                "model": "Gemini 3.8 Flash",
                "role": "plan",
                "provider": "zai",
                "effort": "high",
                "mode": "code",
                "readOnly": false,
                "uptimeMs": 1200,
                "turns": 4,
                "lastTurnMs": 900,
                "tools": {"read.completed": 2},
                "traffic": {"acp": {"in": {"bytes": 10, "frames": 1},
                                    "out": {"bytes": 2, "frames": 1}}},
            }],
            "workspaces": [],
            "history": {"state": "ok", "retainedBytes": 1, "lastError": Value::Null},
            "exporter": {"mode": "noop", "lastError": Value::Null},
            "engines": [],
        });
        let safe = mask_snapshot_for_analyst(snapshot);
        let row = &safe["workers"][0];
        assert_eq!(row["model"], json!("Gemini 3.8 Flash"));
        assert_eq!(row["role"], json!("plan"));
        assert_eq!(row["provider"], json!("zai"));
        assert_eq!(row["effort"], json!("high"));
        assert_eq!(row["mode"], json!("code"));
        assert_eq!(row["readOnly"], json!(false));
        assert_eq!(row["uptimeMs"], json!(1200));
        assert_eq!(row["turns"], json!(4));
        assert_eq!(row["lastTurnMs"], json!(900));
        assert_eq!(row["tools"], json!({"read.completed": 2}));
        assert_eq!(row["traffic"]["acp"]["in"]["bytes"], json!(10));
        assert_eq!(row["traffic"]["acp"]["out"]["frames"], json!(1));
        assert_eq!(
            row["label"],
            json!("ws-00112233"),
            "the workspace label still masks"
        );
        let page = json!({
            "workspace": {"key": key, "label": "probe-parent/probe-ws"},
            "rows": [],
            "findings": [{
                "detector": "runtime",
                "rule": "unexpected_exit",
                "severity": "warning",
                "workspace": key,
                "label": "probe-parent/probe-ws",
                "workerRef": {"instance": "a".repeat(32), "id": 3},
            }],
        });
        let safe = mask_history_for_analyst(page);
        assert!(
            safe["findings"][0].get("workerRef").is_none(),
            "the analyst never sees worker refs: {safe}"
        );
    }

    #[test]
    fn a_finding_page_counts_its_worker_ref_bytes() {
        let base = history::PageFinding {
            finding: history::Finding {
                detector: "watch".to_owned(),
                rule: "saw_start".to_owned(),
                severity: "info",
                source: Some("peer".to_owned()),
                agent: None,
                controller: None,
                evidence: BTreeMap::from([("seq".to_owned(), 1)]),
                worker_ref: None,
            },
            at: 1,
            workspace: Some("k".to_owned()),
        };
        let cited = history::PageFinding {
            finding: history::Finding {
                worker_ref: Some(history::WorkerRef {
                    instance: "a".repeat(32),
                    id: 5,
                }),
                ..base.finding.clone()
            },
            ..base.clone()
        };
        let without = crate::ipc::page_bytes(&finding_json(&base, None).to_string());
        let with = crate::ipc::page_bytes(&finding_json(&cited, None).to_string());
        assert_eq!(
            finding_json(&cited, None)["workerRef"],
            json!({"instance": "a".repeat(32), "id": 5}),
        );
        assert!(
            finding_json(&base, None).get("workerRef").is_none(),
            "an unattributed finding omits the member entirely"
        );
        assert!(
            with > without,
            "the page budget counts the worker reference: {with} <= {without}"
        );

        let (_dir, collector) = history_collector();
        let instance = collector.history.instance().to_owned();
        let base_minute = system_time_seconds(SystemTime::now()) / 60 - 30;
        let first_query = || history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base_minute),
            to: Some(base_minute + 1),
            limit: None,
        };
        let probe = collector
            .history(first_query())
            .expect("the probe page answers");
        let probe_rows = probe["rows"].as_array().expect("the probe lists rows");
        assert_eq!(
            probe_rows.len(),
            1,
            "the probe keeps only its minute: {probe}"
        );
        let row_cost = crate::ipc::page_bytes(&probe_rows[0].to_string());
        let budget = crate::ipc::page_budget();
        let fixed = history_fixed_bytes(None, None, base_minute, base_minute + 1, &instance);
        let ceiling = budget - fixed - row_cost;
        let entry_cost = |entry: &history::PageFinding| {
            crate::ipc::page_bytes(&finding_json(entry, None).to_string())
        };
        let cited_entry = history::PageFinding {
            finding: history::Finding {
                detector: "collector".to_owned(),
                rule: "exit_probe".to_owned(),
                severity: "warning",
                source: None,
                agent: None,
                controller: None,
                evidence: BTreeMap::from([("hits".to_owned(), 5)]),
                worker_ref: Some(history::WorkerRef {
                    instance: instance.clone(),
                    id: 5,
                }),
            },
            at: base_minute * 60 + 30,
            workspace: None,
        };
        let mut plain_entry = cited_entry.clone();
        plain_entry.finding.worker_ref = None;
        plain_entry.finding.rule = "x".to_owned();
        let cite_cost = entry_cost(&cited_entry);
        assert!(
            cite_cost <= ceiling,
            "the citation fits a continuation page beside the row"
        );
        // Every repeated rule character adds exactly one accounted byte.
        // The pad fills the page beside its row, so the minute stays dense
        // and the citation is the first finding a page cannot take.
        let target = ceiling;
        plain_entry.finding.rule = format!("x{}", "x".repeat(target - entry_cost(&plain_entry)));
        let plain_cost = entry_cost(&plain_entry);
        assert!(
            plain_cost <= ceiling && plain_cost + cite_cost > ceiling,
            "the pad plants the citation on the page boundary: plain {plain_cost}, cite {cite_cost}, ceiling {ceiling}"
        );
        assert!(
            plain_cost + cite_cost + row_cost > budget,
            "the dense minute splits instead of deferring whole: plain {plain_cost}"
        );
        assert!(
            collector.history.submit(history::Record::Finding {
                at: UNIX_EPOCH + Duration::from_secs(plain_entry.at),
                partition: history::Partition::Daemon,
                finding: plain_entry.finding.clone(),
            }),
            "the plain record is accepted"
        );
        assert!(
            collector.history.submit(history::Record::Finding {
                at: UNIX_EPOCH + Duration::from_secs(cited_entry.at),
                partition: history::Partition::Daemon,
                finding: cited_entry.finding.clone(),
            }),
            "the cited record is accepted"
        );

        let first = collector.history(first_query()).expect("the page answers");
        assert_eq!(
            first["rows"].as_array().expect("the page lists rows").len(),
            1,
            "the boundary page carries its minute row"
        );
        let findings = first["findings"]
            .as_array()
            .expect("the page lists findings");
        assert_eq!(
            findings.len(),
            1,
            "the boundary page stops before the citation: {first}"
        );
        assert_eq!(findings[0]["rule"], json!(plain_entry.finding.rule));
        assert!(
            findings[0].get("workerRef").is_none(),
            "the cited finding waits for the continuation: {first}"
        );
        let page_cost = fixed
            + crate::ipc::page_bytes(&first["rows"][0].to_string())
            + crate::ipc::page_bytes(&findings[0].to_string());
        assert!(
            page_cost <= budget,
            "the emitted boundary page fits: {page_cost} <= {budget}"
        );
        assert!(
            first["cursor"].is_string(),
            "the citation continues: {first}"
        );

        let mut refs = 0;
        let mut total = findings.len();
        let mut pages = 1;
        let mut token = first["cursor"].as_str().map(str::to_owned);
        while let Some(cursor) = token {
            let page = collector
                .history(history::Query::Next {
                    cursor,
                    cwd_key: None,
                    source: None,
                    agent: None,
                    controller: None,
                })
                .expect("the continuation answers");
            let rows = page["rows"]
                .as_array()
                .expect("the continuation lists rows");
            let carried = page["findings"]
                .as_array()
                .expect("the continuation lists findings");
            let mut used = fixed;
            for row in rows {
                used += crate::ipc::page_bytes(&row.to_string());
            }
            for finding in carried {
                used += crate::ipc::page_bytes(&finding.to_string());
                if let Some(reference) = finding.get("workerRef") {
                    refs += 1;
                    assert_eq!(
                        reference,
                        &json!({"instance": instance, "id": 5}),
                        "the reference survives the split: {finding}"
                    );
                    assert_eq!(carried.len(), 1, "the citation travels alone");
                    assert_eq!(rows.len(), 1, "the split minute repeats its row");
                }
            }
            assert!(
                used <= budget,
                "every continuation page fits: {used} <= {budget}"
            );
            total += carried.len();
            pages += 1;
            assert!(pages < 64, "the chain terminates");
            token = page["cursor"].as_str().map(str::to_owned);
        }
        assert_eq!(
            refs, 1,
            "the reference appears exactly once across the chain"
        );
        assert_eq!(total, 2, "the split loses and duplicates nothing");
    }

    #[test]
    fn collector_findings_attribute_the_cited_worker_not_detector_evidence() {
        let script = concat!(
            "printf '%s\\n' '{\"type\":\"ready\",\"version\":1}'; ",
            "while read line; do case \"$line\" in ",
            "*'\"worker\":5'*) seq=$(printf '%s' \"$line\" | ",
            "sed -n 's/.*\"seq\":\\([0-9][0-9]*\\).*/\\1/p'); ",
            "printf '%s\\n' \"{\\\"type\\\":\\\"finding\\\",\\\"seq\\\":$seq,",
            "\\\"rule\\\":\\\"evidence_probe\\\",\\\"severity\\\":\\\"info\\\",",
            "\\\"evidence\\\":{\\\"worker\\\":99}}\";; esac; done",
        );
        let telemetry = Telemetry {
            detectors: vec![Detector {
                name: "watch".to_owned(),
                argv: ["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()].to_vec(),
            }],
            ..Telemetry::default()
        };
        let (_dir, collector) = history_collector_with(telemetry);
        let (ws, key) = workspace_dir();
        let canonical = ws.path().canonicalize().expect("the path is canonical");
        let _scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 5,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut probes = 0;
        let finding = loop {
            if probes < 40 {
                probes += 1;
                collector.fact(Fact::Busy { worker: 5 });
            }
            collector.collect_engine_findings();
            let found = findings_of(&collector, &key)
                .into_iter()
                .find(|finding| finding["rule"] == json!("evidence_probe"));
            if let Some(finding) = found {
                break finding;
            }
            assert!(
                Instant::now() < deadline,
                "the engine finding never landed: {key}"
            );
            thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(finding["detector"], json!("watch"));
        assert_eq!(
            finding["workerRef"],
            json!({"instance": collector.instance, "id": 5}),
            "attribution follows the cited observation: {finding}"
        );
        assert_eq!(
            finding["evidence"]["worker"],
            json!(99),
            "detector evidence stays evidence only"
        );
        collector.engines.halt();
    }

    #[test]
    fn close_minute_keeps_the_heartbeat_and_labeled_unattributed_rows() {
        let mut state = State::default();
        let attributed = Aggregate {
            turns: 2,
            ..Aggregate::default()
        };
        let unattributed = Aggregate {
            turns: 1,
            ..Aggregate::default()
        };
        state.minute_groups.insert(
            (
                Some("k".to_owned()),
                Some("peer".to_owned()),
                None,
                None,
                false,
            ),
            attributed,
        );
        state.minute_groups.insert(
            (None, Some("peer".to_owned()), None, None, false),
            unattributed,
        );
        record_minute_traffic(
            &mut state,
            &None,
            &None,
            None,
            None,
            Link::Ipc,
            Way::In,
            Traffic {
                bytes: 5,
                frames: 1,
            },
        );
        let records = close_minute(&mut state, 60);
        let mut heartbeats = 0;
        let mut labeled = 0;
        let mut workspace_records = 0;
        let mut heartbeat_turns = None;
        for record in &records {
            if let history::Record::Minute {
                partition, body, ..
            } = record
            {
                match partition {
                    history::Partition::Daemon => {
                        if body.source.is_none() {
                            heartbeats += 1;
                            heartbeat_turns = Some(body.turns);
                        } else {
                            labeled += 1;
                        }
                    }
                    history::Partition::Workspace(_) => workspace_records += 1,
                }
            }
        }
        assert_eq!(heartbeats, 1, "the minute keeps exactly one heartbeat");
        assert_eq!(
            labeled, 1,
            "the labeled unattributed bucket keeps its own daemon record"
        );
        assert_eq!(
            workspace_records, 1,
            "the attributed group keeps its record"
        );
        assert_eq!(
            heartbeat_turns,
            Some(3),
            "the heartbeat sums attributed and unattributed turns"
        );
    }

    /// A collector over a real history directory; the uid follows
    /// `history.rs`'s `temp_history`, so the writer accepts the records.
    fn history_collector_with(telemetry: Telemetry) -> (tempfile::TempDir, Arc<Collector>) {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().expect("the history directory is created");
        let history = history::History::spawn(
            Some(dir.path().join("telemetry")),
            std::fs::metadata(dir.path())
                .expect("the directory is stated")
                .uid(),
        );
        let collector = Collector::start(
            telemetry,
            Limits::default(),
            history,
            BTreeSet::from(["peer".to_owned()]),
            None,
            0,
            IdentityApproval::default(),
        )
        .expect("the collector starts");
        (dir, collector)
    }

    fn history_collector() -> (tempfile::TempDir, Arc<Collector>) {
        history_collector_with(Telemetry::default())
    }

    #[test]
    fn stop_interrupts_a_long_export_interval_and_reaps_the_worker() {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .expect("the loopback endpoint binds");
        let port = listener.local_addr().expect("the listener address").port();
        drop(listener);
        let telemetry = Telemetry {
            export: Export::Otlp,
            endpoint: Some(format!("http://127.0.0.1:{port}/v1/metrics")),
            interval_secs: 3600,
            ..Telemetry::default()
        };
        let (_dir, collector) = history_collector_with(telemetry);
        assert!(
            lock(&collector.exporter).is_some(),
            "the OTLP collector starts its exporter worker"
        );
        let start = Instant::now();
        collector.stop();
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "stop interrupts the export interval instead of waiting it out"
        );
        assert!(lock(&collector.exporter).is_none());
        let deadline = Instant::now() + Duration::from_secs(1);
        while exporter_threads() > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            exporter_threads(),
            0,
            "stop joins and reaps the exporter worker"
        );
    }

    fn exporter_threads() -> usize {
        std::fs::read_dir("/proc/self/task")
            .expect("the task list is readable")
            .filter_map(Result::ok)
            .filter(|entry| {
                std::fs::read_to_string(entry.path().join("comm"))
                    .is_ok_and(|comm| comm.starts_with("telemetry-expo"))
            })
            .count()
    }

    #[test]
    fn resolve_never_registers_an_unknown_workspace() {
        let (dir, collector) = history_collector();
        let ws = dir.path().join("fresh");
        std::fs::create_dir_all(&ws).expect("the workspace directory is created");
        let named = ws.to_str().expect("the path is utf-8");
        let scope = collector.resolve(Some(named)).expect("the read resolves");
        let Scope::Workspace { key, .. } = &scope else {
            panic!("an existing directory resolves to a workspace");
        };
        assert!(
            !collector
                .history
                .workspaces()
                .lock()
                .unwrap()
                .contains_key(key),
            "a pure read must not register the workspace"
        );
        assert!(
            !dir.path().join("telemetry/workspaces.json").exists(),
            "the index file stays unwritten"
        );
        collector
            .scope(Some(named))
            .expect("the native scope answers");
        // The registration lands on the writer thread; one query is the
        // barrier proving it landed.
        let _ = collector.history.query(history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(1),
            to: Some(1),
            limit: None,
        });
        assert!(
            collector
                .history
                .workspaces()
                .lock()
                .unwrap()
                .contains_key(key),
            "the native scope still registers the unknown workspace"
        );
        assert!(
            dir.path().join("telemetry/workspaces.json").exists(),
            "the native scope wrote the index"
        );
    }

    fn findings_of(collector: &Collector, key: &str) -> Vec<Value> {
        // The page excludes the current minute, so the ceiling reaches one
        // minute ahead and the freshly retained findings fall inside.
        let to = system_time_seconds(SystemTime::now()) / 60 + 1;
        let reply = collector
            .history(history::Query::First {
                partition: history::Partition::Workspace(key.to_owned()),
                source: None,
                agent: None,
                controller: None,
                from: None,
                to: Some(to),
                limit: None,
            })
            .expect("the history answers");
        reply["findings"].as_array().cloned().unwrap_or_default()
    }

    #[test]
    fn closed_and_deadline_facts_become_retained_findings() {
        let (_dir, collector) = history_collector();
        let (ws, key) = workspace_dir();
        let canonical = ws.path().canonicalize().expect("the path is canonical");
        let _scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        collector.fact(Fact::Deadline {
            worker: 1,
            turn: 1,
            phase: session::observe::DeadlinePhase::Turn,
            elapsed: Duration::from_secs(5),
        });
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_secs(5),
            permissions: Duration::ZERO,
            outcome: Outcome::Timeout,
            answer_bytes: 0,
        });
        collector.fact(Fact::Closed {
            worker: 1,
            expected: false,
            exit: session::observe::Exit {
                code: Some(1),
                status: Some(7),
                oom: false,
            },
        });
        let findings = findings_of(&collector, &key);
        assert_eq!(findings.len(), 2);
        let deadline = findings
            .iter()
            .find(|finding| finding["rule"] == "turn_deadline")
            .expect("the deadline finding is retained");
        assert_eq!(deadline["detector"], json!("runtime"));
        assert_eq!(deadline["severity"], json!("warning"));
        assert_eq!(deadline["source"], json!("peer"));
        assert_eq!(deadline["workspace"], json!(key));
        let closed = findings
            .iter()
            .find(|finding| finding["rule"] == "unexpected_exit")
            .expect("the exit finding is retained");
        assert_eq!(closed["severity"], json!("warning"));
        assert_eq!(closed["source"], json!("peer"));
        collector.fact(Fact::Starting {
            worker: 2,
            source: "peer".into(),
            workspace: canonical,
            controller: None,
            agent: None,
        });
        collector.fact(Fact::Closed {
            worker: 2,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        assert_eq!(findings_of(&collector, &key).len(), 2, "a close adds none");
        let daemon = collector.scope(None).expect("the daemon scope resolves");
        let snapshot = collector.snapshot(&daemon);
        assert_eq!(snapshot["engines"], json!([]));
    }

    #[test]
    fn deadline_facts_publish_one_observation() {
        let collector = noop_collector();
        let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
        collector.fact(Fact::Deadline {
            worker: 3,
            turn: 0,
            phase: session::observe::DeadlinePhase::Permission,
            elapsed: Duration::from_millis(3210),
        });
        let observation = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the deadline observation arrives");
        assert_eq!(observation["kind"], json!("deadline_expired"));
        assert_eq!(observation["outcome"], json!("permission"));
        assert_eq!(observation["measure"]["elapsedMs"], json!(3210));
        assert_eq!(observation["measure"]["limitMs"], json!(300000));
    }

    #[test]
    fn a_failing_engine_reports_restarts() {
        let telemetry = Telemetry {
            detectors: vec![Detector {
                name: "watch".to_owned(),
                argv: vec!["/bin/false".to_owned()],
            }],
            ..Telemetry::default()
        };
        let (_dir, collector) = history_collector_with(telemetry);
        let scope = collector.scope(None).expect("the daemon scope resolves");
        let deadline = Instant::now() + Duration::from_secs(5);
        let watch = loop {
            let snapshot = collector.snapshot(&scope);
            let engines = snapshot["engines"].as_array().cloned().unwrap_or_default();
            let watch = engines.first().cloned().unwrap_or(Value::Null);
            if watch["restarts"]
                .as_u64()
                .is_some_and(|restarts| restarts >= 1)
                && watch["lastError"]
                    .as_str()
                    .is_some_and(|error| error.starts_with("exited"))
            {
                break watch;
            }
            assert!(
                Instant::now() < deadline,
                "the engine never restarted: {watch}"
            );
            thread::sleep(Duration::from_millis(50));
        };
        assert_eq!(watch["name"], json!("watch"));
        assert_eq!(watch["state"], json!("backoff"));
        collector.engines.halt();
    }

    #[test]
    fn minute_tuples_cap_at_63_and_redirect_the_rest() {
        let mut state = State::default();
        let key = Some("k".to_owned());
        for index in 0..65usize {
            let source = Some(format!("s{index}"));
            minute_update(
                &mut state,
                &key,
                &source,
                Some("agent"),
                Some("main"),
                |g| {
                    g.turns += 1;
                },
            );
        }
        minute_update(
            &mut state,
            &key,
            &Some("s0".to_owned()),
            Some("agent"),
            Some("main"),
            |g| g.turns += 1,
        );
        let labeled = state
            .minute_groups
            .iter()
            .filter(|(bucket, _)| bucket.0.as_deref() == Some("k") && !bucket.4)
            .count();
        assert_eq!(labeled, 63, "the cap holds labeled tuples");
        let overflow = state
            .minute_groups
            .get(&(key.clone(), None, None, None, true))
            .expect("the overflow bucket exists");
        assert_eq!(overflow.turns, 2, "tuples 64 and 65 land in overflow");
        assert_eq!(state.coverage.labels, 2);
        assert_eq!(
            state
                .minute_groups
                .get(&(
                    key,
                    Some("s0".into()),
                    Some("agent".into()),
                    Some("main".into()),
                    false
                ))
                .map(|group| group.turns),
            Some(2),
            "a repeat stays in its own bucket"
        );
        let mut unattributed = State::default();
        for index in 0..70usize {
            minute_update(
                &mut unattributed,
                &None,
                &Some(format!("u{index}")),
                Some("a"),
                Some("c"),
                |g| g.turns += 1,
            );
        }
        assert_eq!(
            unattributed.coverage.labels, 0,
            "no accounting without a key"
        );
        let mut sourced = State::default();
        let other = Some("w".to_owned());
        for index in 0..65usize {
            minute_update(
                &mut sourced,
                &other,
                &Some(format!("src{index}")),
                None,
                None,
                |g| {
                    g.turns += 1;
                },
            );
        }
        assert_eq!(sourced.minute_groups.len(), 64, "63 sources plus overflow");
        assert_eq!(sourced.coverage.labels, 2);
        let plain = sourced
            .minute_groups
            .get(&(other.clone(), Some("src0".into()), None, None, false))
            .expect("the ordinary null-label bucket stays labeled");
        assert_eq!(plain.turns, 1);
        let records = close_minute(&mut sourced, 60);
        let minute_records = records.len() - 1;
        assert_eq!(minute_records, 64);
        let overflow_record = records
            .iter()
            .find_map(|record| match record {
                history::Record::Minute { body, .. } if body.overflow => Some(body.as_ref()),
                _ => None,
            })
            .expect("the overflow record is written");
        assert_eq!(overflow_record.turns, 2);
        assert_eq!(overflow_record.coverage_labels, 2);
        assert_eq!(overflow_record.source, None);
        assert_eq!(overflow_record.agent, None);
        assert_eq!(overflow_record.controller, None);
    }

    #[test]
    fn facts_count_bytes_decisions_tools_and_lifecycle_into_minutes() {
        let collector = noop_collector();
        let (dir, _key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: Some("main".into()),
            agent: Some("z-review-general".into()),
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 120,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 5,
            kind: ToolKind::Read,
            status: ToolStatus::Pending,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 5,
            kind: ToolKind::Read,
            status: ToolStatus::Completed,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 5,
            kind: ToolKind::Read,
            status: ToolStatus::Completed,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 0,
            kind: ToolKind::Read,
            status: ToolStatus::Completed,
        });
        collector.fact(Fact::PermissionEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(40),
            outcome: PermissionOutcome::Reject,
        });
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(900),
            permissions: Duration::ZERO,
            outcome: Outcome::EndTurn,
            answer_bytes: 300,
        });
        collector.fact(Fact::Closed {
            worker: 1,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        let records = {
            let mut state = lock(&collector.state);
            close_minute(&mut state, 60)
        };
        let body = records
            .iter()
            .find_map(|record| match record {
                history::Record::Minute {
                    minute: _,
                    partition,
                    body,
                } if matches!(partition, history::Partition::Workspace(_))
                    && body.source.as_deref() == Some("peer")
                    && body.agent.as_deref() == Some("z-review-general")
                    && body.controller.as_deref() == Some("main")
                    && !body.overflow =>
                {
                    Some(body.as_ref())
                }
                _ => None,
            })
            .expect("the labeled minute record");
        assert_eq!(body.prompt_bytes, 120);
        assert_eq!(body.answer_bytes, 300);
        assert_eq!(body.tools.get("read.completed"), Some(&1));
        assert_eq!(body.decisions, [0, 1, 0, 0, 0]);
        assert_eq!(body.workers_started, 1);
        assert_eq!(body.workers_closed, 1);
        assert_eq!(body.coverage_tools, 1);
        assert_eq!(body.turns, 1);
        let heartbeat = records
            .iter()
            .find_map(|record| match record {
                history::Record::Minute {
                    minute: _,
                    partition: history::Partition::Daemon,
                    body,
                } => Some(body.as_ref()),
                _ => None,
            })
            .expect("the heartbeat record");
        assert_eq!(heartbeat.prompt_bytes, 120);
        assert_eq!(heartbeat.answer_bytes, 300);
        assert_eq!(heartbeat.workers_started, 1);
        assert_eq!(heartbeat.workers_closed, 1);
        assert_eq!(heartbeat.traffic.acp, history::LinkTraffic::default());
    }

    #[test]
    fn sparse_traffic_crosses_the_tuple_cap_into_overflow() {
        let mut state = State::default();
        let key = Some("k".to_owned());
        for index in 0..63usize {
            minute_update(
                &mut state,
                &key,
                &Some(format!("s{index}")),
                None,
                None,
                |_| {},
            );
        }
        for source in ["sparse-a", "sparse-b"] {
            record_minute_traffic(
                &mut state,
                &key,
                &Some(source.into()),
                None,
                None,
                Link::Ipc,
                Way::In,
                Traffic {
                    bytes: 100,
                    frames: 2,
                },
            );
        }
        record_minute_traffic(
            &mut state,
            &key,
            &Some("s0".into()),
            None,
            None,
            Link::Ipc,
            Way::In,
            Traffic {
                bytes: 7,
                frames: 1,
            },
        );
        let records = close_minute(&mut state, 60);
        let mut overflow_bytes = None;
        let mut heartbeat_bytes = 0u64;
        let mut workspace_records = 0;
        let mut sparse_records = 0;
        for record in &records {
            let history::Record::Minute {
                partition, body, ..
            } = record
            else {
                continue;
            };
            heartbeat_bytes += match partition {
                history::Partition::Daemon => body.traffic.ipc.inbound.bytes,
                history::Partition::Workspace(_) => {
                    workspace_records += 1;
                    if body.overflow {
                        overflow_bytes = Some(body.traffic.ipc.inbound.bytes);
                    }
                    if body
                        .source
                        .as_deref()
                        .is_some_and(|source| source.starts_with("sparse"))
                    {
                        sparse_records += 1;
                    }
                    0
                }
            };
        }
        assert_eq!(
            overflow_bytes,
            Some(200),
            "redirected traffic merges into one overflow bucket"
        );
        assert_eq!(
            sparse_records, 0,
            "sparse sources never keep their own record past the cap"
        );
        assert_eq!(
            workspace_records, 2,
            "one overflow record and the covered s0 record persist"
        );
        assert_eq!(heartbeat_bytes, 207, "totals stay exact");
        assert_eq!(
            state.coverage.labels, 2,
            "the traffic redirect is counted like a sample redirect"
        );
    }

    #[test]
    fn snapshots_publish_only_approved_models() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity {
                model: Some("Gemini 3.8 Flash".into()),
                ..WorkerIdentity::default()
            },
            read_only: false,
        });
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let model = |snapshot: &Value| {
            snapshot["workers"]
                .as_array()
                .and_then(|rows| rows.first())
                .expect("the worker is listed")["model"]
                .clone()
        };
        assert_eq!(
            model(&collector.snapshot(&scope)),
            json!("Gemini 3.8 Flash")
        );
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity {
                model: Some("/opt/models/local.gguf".into()),
                ..WorkerIdentity::default()
            },
            read_only: false,
        });
        assert_eq!(
            model(&collector.snapshot(&scope)),
            Value::Null,
            "a path label is never published"
        );
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity {
                model: Some("glm-5.3-flash".into()),
                ..WorkerIdentity::default()
            },
            read_only: false,
        });
        assert_eq!(
            model(&collector.snapshot(&scope)),
            Value::Null,
            "an unapproved label is never published"
        );
        let daemon = collector.scope(None).expect("the daemon scope resolves");
        let snapshot = collector.snapshot(&daemon);
        let row = snapshot["workers"]
            .as_array()
            .and_then(|rows| rows.first())
            .expect("the worker is listed");
        assert_eq!(row["workspace"], json!(key));
    }

    #[test]
    fn the_analyst_projection_masks_labels_and_runtime_errors() {
        let key = "00112233".repeat(4);
        let label = "probe-parent/probe-ws";
        let snapshot = json!({
            "scope": {"workspace": key, "label": label},
            "workers": [{"workspace": key, "label": label}],
            "workspaces": [{"key": key, "label": label}],
            "history": {"state": "ok", "retainedBytes": 1, "lastError": "denied: /probe/path"},
            "exporter": {"mode": "noop", "lastError": "export failed: MARK_EXPORT_5b3c"},
            "engines": [{"name": "slow", "state": "ready", "lastError": "spawn failed: /probe/x"}],
        });
        let safe = mask_snapshot_for_analyst(snapshot);
        assert_eq!(safe["scope"]["label"], json!("ws-00112233"));
        assert_eq!(safe["workers"][0]["label"], json!("ws-00112233"));
        assert_eq!(safe["workspaces"][0]["label"], json!("ws-00112233"));
        assert_eq!(safe["history"]["lastError"], Value::Null);
        assert_eq!(safe["exporter"]["lastError"], Value::Null);
        assert_eq!(safe["engines"][0]["lastError"], Value::Null);
        assert_eq!(safe["engines"][0]["state"], json!("ready"));
        let page = json!({
            "workspace": {"key": key, "label": label},
            "rows": [{"at": 60, "state": "data", "source": "peer"}],
            "findings": [{"workspace": key, "label": label}],
        });
        let safe = mask_history_for_analyst(page);
        assert_eq!(safe["workspace"]["label"], json!("ws-00112233"));
        assert_eq!(safe["findings"][0]["label"], json!("ws-00112233"));
        assert_eq!(safe["rows"][0]["source"], json!("peer"));
    }

    #[test]
    fn an_analyst_snapshot_hides_the_workspace_marker() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("the path is canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: None,
            agent: None,
        });
        let scope = collector
            .scope(Some(canonical.to_str().expect("the path is utf-8")))
            .expect("the workspace resolves");
        let safe = collector.analyst_snapshot(&scope);
        let text = safe.to_string();
        assert!(
            !text.contains(&workspace_label(&canonical)),
            "the path label never reaches the analyst: {text}"
        );
        assert_eq!(safe["scope"]["workspace"], json!(key));
        assert!(safe["scope"]["label"].as_str().unwrap().starts_with("ws-"));
        let operator = collector.snapshot(&scope);
        assert_eq!(
            operator["scope"]["label"],
            json!(workspace_label(&canonical)),
            "the operator shape keeps its label"
        );
    }

    #[test]
    fn malformed_workspace_keys_never_reach_the_analyst() {
        let multibyte = "ключёвый-путь";
        let snapshot = json!({
            "scope": {"workspace": multibyte, "label": "probe-parent/probe-ws"},
            "workers": [{"workspace": multibyte, "label": "probe-parent/probe-ws"}],
            "workspaces": [{"key": multibyte, "label": "probe-parent/probe-ws"}],
            "history": {"state": "degraded", "retainedBytes": 1,
                        "lastError": "denied: /probe/path",
                        "journal": {"state": "degraded", "lastError": "write_failed"}},
            "exporter": {"mode": "noop", "lastError": "export failed: MARK_EXPORT_5b3c"},
            "engines": [{"name": "slow", "state": "ready",
                         "lastError": "spawn failed: /probe/x"}],
        });
        let safe = mask_snapshot_for_analyst(snapshot);
        let text = safe.to_string();
        assert!(
            !text.contains("ключ"),
            "the multibyte key never reaches the analyst: {text}"
        );
        assert!(!text.contains("probe-parent"), "{text}");
        assert!(!text.contains("MARK_EXPORT_5b3c"), "{text}");
        assert_eq!(safe["scope"]["workspace"], Value::Null);
        assert_eq!(safe["workers"][0]["workspace"], Value::Null);
        assert_eq!(safe["workspaces"][0]["key"], Value::Null);
        for row in [&safe["scope"], &safe["workers"][0], &safe["workspaces"][0]] {
            assert_eq!(row["label"], Value::Null, "{row}");
        }
        assert_eq!(safe["history"]["lastError"], Value::Null);
        assert_eq!(
            safe["history"]["journal"]["lastError"],
            json!("write_failed"),
            "the journal's static code stays"
        );
        assert_eq!(safe["exporter"]["lastError"], Value::Null);
        assert_eq!(safe["engines"][0]["lastError"], Value::Null);
        let page = json!({
            "workspace": {"key": multibyte, "label": "probe-parent/probe-ws"},
            "findings": [{"workspace": multibyte, "label": "probe-parent/probe-ws"}],
        });
        let safe = mask_history_for_analyst(page);
        let text = safe.to_string();
        assert!(!text.contains("ключ"), "{text}");
        assert_eq!(safe["workspace"]["key"], Value::Null);
        assert_eq!(safe["workspace"]["label"], Value::Null);
        assert_eq!(safe["findings"][0]["workspace"], Value::Null);
        assert_eq!(safe["findings"][0]["label"], Value::Null);
    }

    #[test]
    fn the_analyst_projection_keeps_the_daemon_scope_sentinel() {
        let snapshot = json!({
            "scope": {"workspace": Value::Null, "label": "*"},
            "workers": [],
            "workspaces": [],
        });
        let safe = mask_snapshot_for_analyst(snapshot);
        assert_eq!(safe["scope"]["workspace"], Value::Null);
        assert_eq!(safe["scope"]["label"], json!("*"));
        let collector = noop_collector();
        let scope = collector.scope(None).expect("the daemon scope resolves");
        let safe = collector.analyst_snapshot(&scope);
        assert_eq!(safe["scope"]["workspace"], Value::Null);
        assert_eq!(
            safe["scope"]["label"],
            json!("*"),
            "the real generation keeps its sentinel: {safe}"
        );
    }

    #[test]
    fn collector_reload_updates_sources_limits_and_preserves_existing_worker_approval() {
        let history = history::History::spawn(None, 0);
        let collector = Collector::start(
            Telemetry::default(),
            Limits::default(),
            history,
            BTreeSet::from(["peer".to_owned()]),
            None,
            0,
            IdentityApproval::default(),
        )
        .expect("collector starts");
        let (dir, _key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical.clone(),
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        let reg_dir = tempfile::tempdir().expect("tempdir");
        let reg_path = reg_dir.path().join("registry.toml");
        std::fs::write(
            &reg_path,
            concat!(
                "[sources.fx]\n",
                "command = \"fx\"\n",
                "[[agent]]\n",
                "name = \"coder\"\n",
                "description = \"Coder.\"\n",
                "[[agent.bind]]\n",
                "source = \"fx\"\n",
                "set = [{ id = \"model\", value = \"glm-5\" }]\n",
            ),
        )
        .expect("registry writes");
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(reg_dir.path(), std::fs::Permissions::from_mode(0o700))
                .expect("chmod");
            std::fs::set_permissions(&reg_path, std::fs::Permissions::from_mode(0o600))
                .expect("chmod");
        }
        let uid = {
            use std::os::unix::fs::MetadataExt;
            reg_dir.path().metadata().expect("stat").uid()
        };
        let reg = session::registry::Registry::load(&reg_path, uid).expect("registry loads");
        let next_limits = Limits {
            max_sessions: 42,
            ..Limits::default()
        };
        collector.reload(
            BTreeSet::from(["peer".to_owned(), "fx".to_owned()]),
            IdentityApproval::from_registry(&reg),
            next_limits,
        );
        // Existing worker keeps its starting approval (empty), so fx/glm-5 is not approved for worker 1.
        collector.fact(Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity {
                model: Some("glm-5".into()),
                ..WorkerIdentity::default()
            },
            read_only: false,
        });
        // New worker started after reload sees the new source and approval.
        collector.fact(Fact::Starting {
            worker: 2,
            source: "fx".into(),
            workspace: canonical,
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        collector.fact(Fact::Ready {
            worker: 2,
            elapsed: Duration::from_millis(10),
            identity: WorkerIdentity {
                model: Some("glm-5".into()),
                ..WorkerIdentity::default()
            },
            read_only: false,
        });
        let snap = collector.snapshot(&Scope::Daemon);
        assert_eq!(snap["sources"], json!(["fx", "peer"]));
        assert_eq!(snap["limits"]["maxSessions"], json!(42));
        let workers = snap["workers"].as_array().expect("workers");
        let w1 = workers.iter().find(|w| w["id"] == 1).unwrap();
        let w2 = workers.iter().find(|w| w["id"] == 2).unwrap();
        assert_eq!(w1["model"], Value::Null);
        assert_eq!(w2["source"], json!("fx"));
        assert_eq!(w2["model"], json!("glm-5"));
        assert_eq!(snap["limits"].as_object().unwrap().len(), 9);
    }

    #[test]
    fn minute_tools_count_terminal_outcomes_only_and_dedupe_across_rollover() {
        let collector = noop_collector();
        let (dir, _key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 1,
            warm: false,
            prompt_bytes: 0,
        });
        // Repeated in_progress updates must not consume the minute slot.
        for _ in 0..3 {
            collector.fact(Fact::ToolCall {
                worker: 1,
                turn: 1,
                key: 1,
                kind: ToolKind::Execute,
                status: ToolStatus::Other,
            });
        }
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 1,
            kind: ToolKind::Execute,
            status: ToolStatus::Completed,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 0,
            kind: ToolKind::Read,
            status: ToolStatus::Failed,
        });
        // Stale turn is ignored.
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 99,
            key: 2,
            kind: ToolKind::Edit,
            status: ToolStatus::Failed,
        });
        let records = close_minute(&mut lock(&collector.state), 100);
        let ws = records
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .expect("workspace record");
        assert_eq!(ws.tools.get("execute.completed"), Some(&1));
        assert_eq!(ws.tools.get("execute.other"), None);
        assert_eq!(ws.tools.get("edit.failed"), None);
        assert_eq!(ws.coverage_tools, 1);

        // Duplicate terminal after rollover adds nothing.
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 1,
            kind: ToolKind::Execute,
            status: ToolStatus::Completed,
        });
        let after = close_minute(&mut lock(&collector.state), 101);
        let hb = after
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Daemon,
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .unwrap();
        assert!(hb.tools.is_empty());

        // Next turn may reuse key 1.
        collector.fact(Fact::TurnEnded {
            worker: 1,
            turn: 1,
            elapsed: Duration::from_millis(5),
            permissions: Duration::ZERO,
            outcome: Outcome::EndTurn,
            answer_bytes: 0,
        });
        collector.fact(Fact::TurnBegan {
            worker: 1,
            turn: 2,
            warm: true,
            prompt_bytes: 0,
        });
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 2,
            key: 1,
            kind: ToolKind::Read,
            status: ToolStatus::Failed,
        });
        let reused = close_minute(&mut lock(&collector.state), 102);
        let ws2 = reused
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .unwrap();
        assert_eq!(ws2.tools.get("read.failed"), Some(&1));
    }

    #[test]
    fn labeled_traffic_combines_acp_and_ipc_without_double_counting_and_respects_overflow() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        collector.fact(Fact::Transfer {
            worker: 1,
            direction: Direction::In,
            bytes: 120,
            frames: 2,
        });
        collector.traffic(
            Link::Ipc,
            Way::Out,
            Operation::Send,
            Some(&key),
            Some("peer"),
            Some("coder"),
            Some("zcode"),
            Traffic {
                bytes: 80,
                frames: 1,
            },
        );
        // Partial write with frames == 0 retains bytes.
        collector.traffic(
            Link::Ipc,
            Way::Out,
            Operation::Send,
            Some(&key),
            Some("peer"),
            Some("coder"),
            Some("zcode"),
            Traffic {
                bytes: 15,
                frames: 0,
            },
        );
        let minute = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after epoch")
            .as_secs()
            / 60
            - 2;
        let mut state = lock(&collector.state);
        collector.drain_worker_atomics_locked(&mut state, None, false);
        let records = close_minute(&mut state, minute);
        drop(state);
        let ws_records: Vec<_> = records
            .iter()
            .filter_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .collect();
        assert_eq!(ws_records.len(), 1, "one combined minute record");
        let ws = ws_records[0];
        assert_eq!(ws.agent.as_deref(), Some("coder"));
        assert_eq!(ws.controller.as_deref(), Some("zcode"));
        assert_eq!(ws.traffic.acp.inbound.bytes, 120);
        assert_eq!(ws.traffic.acp.inbound.frames, 2);
        assert_eq!(ws.traffic.ipc.outbound.bytes, 95);
        assert_eq!(ws.traffic.ipc.outbound.frames, 1);

        let hb = records
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Daemon,
                    body,
                    ..
                } => Some(body.as_ref()),
                _ => None,
            })
            .unwrap();
        assert_eq!(hb.traffic.acp.inbound.bytes, 120);
        assert_eq!(hb.traffic.ipc.outbound.bytes, 95);
        assert_eq!(hb.traffic.ipc.outbound.frames, 1);

        // Persist records into History and verify agent/controller filters
        // and unfiltered totals match without double-counting, while overflow
        // records stay excluded from exact-label queries.
        use std::os::unix::fs::MetadataExt;
        let hist_dir = tempfile::tempdir().expect("temp history dir");
        let uid = std::fs::metadata(hist_dir.path()).expect("stat").uid();
        let hist = history::History::spawn(Some(hist_dir.path().join("telemetry")), uid);
        for record in records {
            assert!(hist.submit(record));
        }

        // 64th tuple routes straight into overflow once.
        let mut state = State::default();
        let wkey = Some(key.clone());
        for i in 0..MINUTE_TUPLES {
            record_minute_traffic(
                &mut state,
                &wkey,
                &Some(format!("s{i}")),
                Some("coder"),
                Some("zcode"),
                Link::Ipc,
                Way::In,
                Traffic {
                    bytes: 1,
                    frames: 1,
                },
            );
        }
        record_minute_traffic(
            &mut state,
            &wkey,
            &Some("overflow-src".into()),
            Some("coder"),
            Some("zcode"),
            Link::Ipc,
            Way::In,
            Traffic {
                bytes: 50,
                frames: 1,
            },
        );
        assert_eq!(state.coverage.labels, 1);
        let overflow_records = close_minute(&mut state, minute + 1);
        let ov = overflow_records
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } if body.overflow => Some(body.as_ref()),
                _ => None,
            })
            .expect("overflow bucket");
        assert_eq!(ov.traffic.ipc.inbound.bytes, 50);
        assert_eq!(ov.coverage_labels, 1);
        for record in overflow_records {
            assert!(hist.submit(record));
        }

        let by_agent = hist
            .query(history::Query::First {
                partition: history::Partition::Daemon,
                source: None,
                agent: Some("coder".into()),
                controller: None,
                from: Some(minute),
                to: Some(minute + 2),
                limit: Some(10),
            })
            .expect("agent query");
        let agent_row = by_agent
            .rows
            .iter()
            .find_map(|row| match row {
                history::Row::Data {
                    minute: m, body, ..
                } if *m == minute => Some(body),
                _ => None,
            })
            .expect("agent row");
        assert_eq!(agent_row.traffic.acp.inbound.bytes, 120);
        assert_eq!(agent_row.traffic.acp.inbound.frames, 2);
        assert_eq!(agent_row.traffic.ipc.outbound.bytes, 95);
        assert_eq!(agent_row.traffic.ipc.outbound.frames, 1);
        let ov_agent_row = by_agent
            .rows
            .iter()
            .find_map(|row| match row {
                history::Row::Data {
                    minute: m, body, ..
                } if *m == minute + 1 => Some(body),
                _ => None,
            })
            .expect("overflow minute agent row");
        assert_eq!(
            ov_agent_row.traffic.ipc.inbound.bytes, MINUTE_TUPLES as u64,
            "exact agent filter must exclude overflow bucket bytes"
        );

        let by_ctrl = hist
            .query(history::Query::First {
                partition: history::Partition::Daemon,
                source: None,
                agent: None,
                controller: Some("zcode".into()),
                from: Some(minute),
                to: Some(minute + 2),
                limit: Some(10),
            })
            .expect("controller query");
        let ctrl_row = by_ctrl
            .rows
            .iter()
            .find_map(|row| match row {
                history::Row::Data {
                    minute: m, body, ..
                } if *m == minute => Some(body),
                _ => None,
            })
            .expect("controller row");
        assert_eq!(ctrl_row.traffic.acp.inbound.bytes, 120);
        assert_eq!(ctrl_row.traffic.ipc.outbound.bytes, 95);

        let all = hist
            .query(history::Query::First {
                partition: history::Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 2),
                limit: Some(10),
            })
            .expect("unfiltered query");
        let all_m0 = all
            .rows
            .iter()
            .find_map(|row| match row {
                history::Row::Data {
                    minute: m, body, ..
                } if *m == minute => Some(body),
                _ => None,
            })
            .expect("unfiltered minute 0");
        assert_eq!(all_m0.traffic.acp.inbound.bytes, 120);
        assert_eq!(all_m0.traffic.ipc.outbound.bytes, 95);
        let all_m1 = all
            .rows
            .iter()
            .find_map(|row| match row {
                history::Row::Data {
                    minute: m, body, ..
                } if *m == minute + 1 => Some(body),
                _ => None,
            })
            .expect("unfiltered minute 1");
        assert_eq!(
            all_m1.traffic.ipc.inbound.bytes,
            MINUTE_TUPLES as u64 + 50,
            "unfiltered heartbeat counts labeled + overflow exactly once"
        );
    }

    #[test]
    fn atomic_acp_transfers_drain_exactly_across_close_partial_and_overflow() {
        let collector = noop_collector();
        let (dir, key) = workspace_dir();
        let canonical = dir.path().canonicalize().expect("canonical");
        for i in 0..MINUTE_TUPLES {
            collector.traffic(
                Link::Ipc,
                Way::In,
                Operation::Spawn,
                Some(&key),
                Some(&format!("s{i}")),
                Some("coder"),
                Some("zcode"),
                Traffic {
                    bytes: 1,
                    frames: 1,
                },
            );
        }
        // Use `"peer"` with a distinct agent so the 64th tuple routes into overflow.
        let overflow_worker = 999;
        collector.fact(Fact::Starting {
            worker: overflow_worker,
            source: "peer".into(),
            workspace: canonical,
            controller: Some("zcode".into()),
            agent: Some("overflow-agent".into()),
        });
        let writer_a = {
            let c = Arc::clone(&collector);
            thread::spawn(move || {
                for _ in 0..50 {
                    c.fact(Fact::Activity {
                        worker: overflow_worker,
                    });
                    c.fact(Fact::Transfer {
                        worker: overflow_worker,
                        direction: Direction::In,
                        bytes: 10,
                        frames: 1,
                    });
                }
            })
        };
        let writer_b = {
            let c = Arc::clone(&collector);
            thread::spawn(move || {
                for _ in 0..20 {
                    // Partial write adds bytes without a complete frame.
                    c.fact(Fact::Transfer {
                        worker: overflow_worker,
                        direction: Direction::Out,
                        bytes: 7,
                        frames: 0,
                    });
                }
            })
        };
        for _ in 0..10 {
            let _ = collector.snapshot(&Scope::Daemon);
        }
        writer_a.join().unwrap();
        writer_b.join().unwrap();
        collector.fact(Fact::Closed {
            worker: overflow_worker,
            expected: true,
            exit: session::observe::Exit::default(),
        });
        let records = close_minute(&mut lock(&collector.state), 300);
        let ov = records
            .iter()
            .find_map(|r| match r {
                history::Record::Minute {
                    partition: history::Partition::Workspace(_),
                    body,
                    ..
                } if body.overflow => Some(body.as_ref()),
                _ => None,
            })
            .expect("overflow bucket");
        assert_eq!(ov.traffic.acp.inbound.bytes, 500);
        assert_eq!(ov.traffic.acp.inbound.frames, 50);
        assert_eq!(ov.traffic.acp.outbound.bytes, 140);
        assert_eq!(ov.traffic.acp.outbound.frames, 0);
        assert_eq!(
            ov.coverage_labels, 72,
            "overflow counts Starting + 50 in + 20 out + Closed regardless of snapshot cadence"
        );
    }

    #[test]
    fn sample_updates_resources_and_closes_minute_on_rollover() {
        let (_dir, collector) = history_collector();
        let (ws, _key) = workspace_dir();
        let canonical = ws.path().canonicalize().expect("canonical");
        collector.fact(Fact::Starting {
            worker: 1,
            source: "peer".into(),
            workspace: canonical,
            controller: Some("zcode".into()),
            agent: Some("coder".into()),
        });
        let t0 = UNIX_EPOCH + Duration::from_secs(120 * 60);
        let m0 = unix_minute_of(t0);
        collector.collect_engine_findings();
        collector.sample(vec![(1, Some(1024), Some(500))], t0);
        let snap0 = collector.snapshot(&Scope::Daemon);
        assert_eq!(snap0["workers"][0]["resources"]["memoryBytes"], json!(1024));
        assert_eq!(snap0["workers"][0]["resources"]["cpuUsec"], json!(500));
        assert_eq!(snap0["workers"][0]["resources"]["state"], json!("ok"));

        let t1 = t0 + Duration::from_secs(60);
        collector.collect_engine_findings();
        collector.sample(vec![(1, Some(2048), Some(900))], t1);
        let snap1 = collector.snapshot(&Scope::Daemon);
        assert_eq!(snap1["workers"][0]["resources"]["memoryBytes"], json!(2048));
        assert_eq!(snap1["workers"][0]["resources"]["cpuUsec"], json!(900));
        assert_eq!(snap1["workers"][0]["resources"]["state"], json!("ok"));

        let page = collector
            .history(history::Query::First {
                partition: history::Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(m0),
                to: Some(m0 + 1),
                limit: None,
            })
            .expect("history query succeeds");
        let rows = page["rows"].as_array().expect("rows array");
        assert!(
            rows.iter()
                .any(|row| row["at"] == json!(m0 * 60) && row["state"] == json!("data")),
            "expected closed minute {m0} in history: {page}"
        );
    }
}

#[cfg(test)]
mod properties {
    use super::*;
    use ephyra::{Config, Source, check};

    /// Days from 1970-01-01 for a civil date (Howard Hinnant's algorithm).
    fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
        let year = if month <= 2 { year - 1 } else { year };
        let era = if year >= 0 { year } else { year - 399 } / 400;
        let yoe = (year - era * 400) as u64;
        let mp = (month + 9) % 12;
        let doy = (153 * u64::from(mp) + 2) / 5 + u64::from(day) - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146_097 + i64::try_from(doe).expect("day of era fits") - 719_468
    }

    /// Half the inputs lie in 1970 to 2065, half anywhere in `u64` seconds.
    fn seconds(g: &mut Source) -> u64 {
        if g.bool() {
            g.int(0u64..=3_000_000_000)
        } else {
            g.int(0u64..=u64::MAX)
        }
    }

    /// The civil date and time of a second invert to that same second.
    #[test]
    fn civil_time_inverts_to_the_same_second() {
        let report = check(&Config::default().tests(300), seconds, |secs| {
            let (year, month, day, hour, minute, second) = civil_from_unix(secs);
            assert!((1..=12).contains(&month), "month {month}");
            assert!((1..=31).contains(&day), "day {day}");
            assert!(
                hour < 24 && minute < 60 && second < 60,
                "{hour}:{minute}:{second}"
            );
            let back = i128::from(days_from_civil(year, month, day)) * 86_400
                + i128::from(hour) * 3600
                + i128::from(minute) * 60
                + i128::from(second);
            assert_eq!(back, i128::from(secs));
        });
        report.assert_passed();
    }
}
