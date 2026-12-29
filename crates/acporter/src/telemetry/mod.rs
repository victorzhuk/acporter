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
mod fs_safe;
pub(crate) mod history;
pub(crate) mod journal;
mod json_de;
mod loss;
mod privacy;

pub(crate) use fs_safe::{check_private_dir, ensure_private_dir};
pub(crate) use history::BOUNDS as HISTOGRAM_BOUNDS;
use loss::LossRange;
pub(crate) use privacy::safe_source;
use privacy::{safe_agent, safe_controller};

/// Queued observations per subscriber; further ones are dropped and later
/// reported as a gap.
pub(crate) const QUEUE_CAP: usize = 256;
/// Observation subscribers the daemon serves.
pub(crate) const OBSERVER_CAP: usize = 64;
/// Distinct workspace keys; further workloads stay unattributed.
pub(crate) const GROUP_CAP: usize = 1024;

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
        let agent = agent.filter(|agent| safe_agent(agent));
        let controller = controller.filter(|controller| safe_controller(controller));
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
    mask_label(object, "agent", safe_agent);
    mask_label(object, "controller", safe_controller);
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
                    let agent = agent.filter(|name| safe_agent(name));
                    let controller = controller.filter(|text| safe_controller(text));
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
                    let controller = controller.filter(|controller| safe_controller(controller));
                    let reason = journal::fallback_reason_allowed(&reason).then_some(reason);
                    let agent = safe_agent(&agent).then_some(agent.as_str());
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
#[path = "mod_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "mod_properties_tests.rs"]
mod properties;
