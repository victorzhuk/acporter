//! The supervised session daemon serving the private socket: one reader
//! thread per connection correlates spawn, send, close and decision frames
//! with per-operation threads, so a blocked reader never blocks a turn and
//! progress frames always reach their caller.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ffi::OsString;
use std::io::{self, ErrorKind, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use session::acp::{Decision, Permission, SessionStarted, TurnSink, Update};
use session::manager::Manager;
use session::peer;
use session::registry::{Binding, ControllerConfig, Fleet, Pick, Registry};
use session::supervisor::{
    Config, Fault, Limits, Spawn, Status, Supervisor, TurnTelemetry, TurnToken,
    canonical_workspace,
};

use crate::endpoint::{Endpoint, current_uid};
use crate::ipc::{self, FrameReader, Input, Request};
use crate::telemetry::{
    self, Collector, Link, Operation, Rejection, Scope, Traffic, Way, history, journal,
};

/// Operations one connection may keep in flight.
const MAX_IN_FLIGHT: usize = 64;
/// How long a spawn result stays open for a claim before the daemon closes it.
const CLAIM_TTL: Duration = Duration::from_secs(5);
/// Wait slice for a pending permission decision so polled cancellation and
/// connection death remain prompt without busy-spinning.
const PERMISSION_SLICE: Duration = Duration::from_millis(50);
/// Trailing coalesce window for rapid `Update::Thought` bursts.
const THOUGHT_COALESCE: Duration = Duration::from_millis(150);
const SHUTDOWN: Duration = Duration::from_secs(60);

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let base_limits = limits(args)?;
    let uid =
        current_uid().map_err(|error| (1, format!("cannot read the user identity: {error}")))?;
    let registry = Registry::load_user(|name| std::env::var_os(name), uid)
        .map_err(|error| (1, error.to_string()))?;
    let mut limits = base_limits.clone();
    limits.apply_registry(registry.limits(), registry.budgets());
    let unscoped = validated_catalog(&registry).map_err(|error| (1, error))?;
    let fleets = build_fleets(&registry);
    let controllers = registry.controllers().cloned();
    let telemetry_settings = registry.telemetry().clone();
    let known_sources: BTreeSet<String> = registry.names().map(str::to_owned).collect();
    let history_dir = std::env::var_os("XDG_STATE_HOME")
        .filter(|value| Path::new(value).is_absolute())
        .map(|value| PathBuf::from(value).join("acporter/telemetry"))
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| Path::new(value).is_absolute())
                .map(|value| PathBuf::from(value).join(".local/state/acporter/telemetry"))
        });
    let journal_dir = history_dir.as_ref().map(|dir| dir.join("journal"));
    let endpoint =
        Endpoint::bind(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let history = history::History::spawn(history_dir, uid);
    let approval = session::supervisor::IdentityApproval::from_registry(&registry);
    let collector = Collector::start(
        telemetry_settings,
        limits.clone(),
        Arc::clone(&history),
        known_sources.clone(),
        journal_dir,
        uid,
        approval,
    )
    .map_err(|error| (1, format!("cannot start telemetry: {error}")))?;
    collector.reload(
        known_sources.clone(),
        session::supervisor::IdentityApproval::from_registry(&registry),
        limits.clone(),
        controllers.clone(),
    );
    let search_path = std::env::var_os("PATH").ok_or_else(|| (1, "PATH is not set".to_string()))?;
    let manager =
        Manager::connect(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let supervisor = Supervisor::start(
        manager,
        Config {
            registry,
            limits,
            state_root: endpoint.state_root.clone(),
            search_path,
            inherited: Arc::new(|name| std::env::var_os(name)),
            log: Arc::new(|line| eprintln!("acporter: {line}")),
            observer: collector.clone(),
        },
    )
    .map_err(|error| (1, error.to_string()))?;
    if supervisor.daemon_unit().is_none() {
        eprintln!(
            "acporter: the daemon does not run as a systemd user service; worker lifetime is not bound to it"
        );
    }
    let supervisor = Arc::new(supervisor);
    let limits = supervisor.limits();
    let shared = Arc::new(Shared {
        uid,
        base_limits,
        supervisor,
        reload_lock: Mutex::new(()),
        publish_gate: RwLock::new(()),
        live: RwLock::new(Arc::new(LiveConfig {
            limits,
            catalog: unscoped,
            fleets,
            known_sources,
            controllers,
        })),
        collector,
        unclaimed: Mutex::new(Unclaimed {
            entries: HashMap::new(),
            pending_reap: VecDeque::new(),
        }),
        thought_flusher: ThoughtFlusher::start(),
        connections: Arc::new(AtomicUsize::new(0)),
        next_connection: AtomicU64::new(1),
    });
    let sweeper = Arc::clone(&shared);
    let sweeper_stop = Arc::new((Mutex::new(false), Condvar::new()));
    let sweeper_stop_thread = Arc::clone(&sweeper_stop);
    let sweeper_handle = thread::spawn(move || {
        let (mutex, cv) = &*sweeper_stop_thread;
        let mut stopped = lock(mutex);
        while !*stopped {
            let (next, _) = cv
                .wait_timeout(stopped, Duration::from_secs(1))
                .unwrap_or_else(PoisonError::into_inner);
            stopped = next;
            if *stopped || sweeper.supervisor.is_stopping() {
                break;
            }
            drop(stopped);
            sweeper.expire_unclaimed();
            sweeper.supervisor.reap();
            sweeper
                .collector
                .sample(&sweeper.supervisor, SystemTime::now());
            stopped = lock(mutex);
        }
    });

    eprintln!("acporter: listening on {}", endpoint.socket.display());
    let (signal_read, signal_write) = match install_signal_pipe() {
        Ok(ends) => ends,
        Err(error) => return Err((1, format!("cannot install the signal handlers: {error}"))),
    };
    let mut polls = [
        libc::pollfd {
            fd: endpoint.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: signal_read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let ready = unsafe { libc::poll(polls.as_mut_ptr(), polls.len() as libc::nfds_t, -1) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if polls[1].revents & libc::POLLIN != 0 {
            let mut drained = [0u8; 64];
            let mut shutdown = false;
            let mut reload = false;
            loop {
                let read =
                    unsafe { libc::read(polls[1].fd, drained.as_mut_ptr().cast(), drained.len()) };
                if read <= 0 {
                    break;
                }
                for &byte in &drained[..read as usize] {
                    if byte == SIGNAL_HUP {
                        reload = true;
                    } else {
                        shutdown = true;
                    }
                }
            }
            if shutdown {
                break;
            }
            if reload {
                match shared.reload() {
                    Ok(summary) => eprintln!("acporter: reloaded registry ({summary})"),
                    Err(error) => eprintln!("acporter: reload rejected (kept live config): {error}"),
                }
            }
            continue;
        }
        if polls[0].revents & (libc::POLLERR | libc::POLLNVAL | libc::POLLHUP) != 0 {
            break;
        }
        if polls[0].revents & libc::POLLIN == 0 {
            continue;
        }
        let Ok((stream, _)) = endpoint.listener.accept() else {
            continue;
        };
        if !endpoint.admits(&stream) {
            continue;
        }
        // Unreadable ancestry is treated as not nested: the guard targets
        // accidental recursion among cooperating same-user programs, and a
        // connection whose cgroup cannot be read is not provably a worker.
        let credentials = peer::credentials(&stream).ok();
        let nested = credentials
            .as_ref()
            .and_then(|credentials| peer::control_group(credentials.pid))
            .is_some_and(|group| shared.supervisor.owns_worker(&group));
        let live = shared.live();
        // Best-effort host attribution for the board's grouping; it never
        // gates control.
        let controller = credentials
            .as_ref()
            .and_then(|credentials| peer::controller_name_with(credentials.pid, live.controllers.as_ref()));
        if shared.connections.fetch_add(1, Ordering::SeqCst) >= live.limits.max_connections {
            shared.connections.fetch_sub(1, Ordering::SeqCst);
            shared.collector.rejection(Rejection::Connections);
            let refusal = ipc::error(None, "busy", "connection limit reached");
            let _ = ipc::write_frame(&stream, &refusal);
            continue;
        }
        let _ = stream.set_read_timeout(Some(live.limits.connection_idle_ttl));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let Ok(writer) = stream.try_clone() else {
            shared.connections.fetch_sub(1, Ordering::SeqCst);
            continue;
        };
        let connection = Arc::new(Connection {
            id: shared.next_connection.fetch_add(1, Ordering::SeqCst),
            shared: Arc::clone(&shared),
            stream,
            writer: Mutex::new(writer),
            dead: AtomicBool::new(false),
            nested,
            controller,
            ops: Mutex::new(HashMap::new()),
            _guard: Guard(Arc::clone(&shared.connections)),
        });
        thread::spawn(move || connection.serve());
    }
    drop(endpoint.listener);
    {
        let (mutex, cv) = &*sweeper_stop;
        *lock(mutex) = true;
        cv.notify_all();
    }
    let _ = sweeper_handle.join();
    shared.thought_flusher.stop();
    let stopped = shared.supervisor.stop(Instant::now() + SHUTDOWN);
    shared.collector.stop();
    restore_signal_pipe();
    drop(signal_write);
    stopped.map_err(|error| (1, format!("worker cleanup during shutdown failed: {error}")))
}

/// The one operator knobs: `--memory-max-mib <MiB>` clamps every worker's
/// memory limit so resource exhaustion stays observable, and
/// `--permission-timeout-secs <S>` bounds how long a permission request may
/// wait for a decision. Each flag is decimal, range checked, and given at
/// most once.
fn limits(args: &[OsString]) -> Result<Limits, (i32, String)> {
    let mut limits = Limits::default();
    let mut seen = [false; 2];
    let mut rest = args;
    while let Some(flag) = rest.first() {
        let slot = match flag.to_str() {
            Some("--memory-max-mib") => 0,
            Some("--permission-timeout-secs") => 1,
            _ => return Err((2, super::help::usage_error("daemon"))),
        };
        if seen[slot] {
            return Err((2, super::help::usage_error("daemon")));
        }
        seen[slot] = true;
        let Some(value) = rest.get(1).and_then(|value| value.to_str()) else {
            return Err((2, super::help::usage_error("daemon")));
        };
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err((2, super::help::usage_error("daemon")));
        }
        let Ok(parsed) = value.parse::<u64>() else {
            return Err((2, super::help::usage_error("daemon")));
        };
        match slot {
            0 => {
                if !(16..=1_048_576).contains(&parsed) {
                    return Err((2, super::help::usage_error("daemon")));
                }
                limits.memory_max = parsed << 20;
            }
            _ => {
                if !(1..=1800).contains(&parsed) {
                    return Err((2, super::help::usage_error("daemon")));
                }
                limits.permission_timeout = Duration::from_secs(parsed);
            }
        }
        rest = &rest[2..];
    }
    Ok(limits)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct LiveConfig {
    limits: Limits,
    catalog: Value,
    fleets: BTreeMap<String, Value>,
    known_sources: BTreeSet<String>,
    controllers: Option<ControllerConfig>,
}

fn build_fleets(registry: &Registry) -> BTreeMap<String, Value> {
    let mut fleets = BTreeMap::new();
    fleets.insert(
        "default".to_owned(),
        catalog(registry, Some(&Fleet::DEFAULT)),
    );
    for (name, fleet) in registry.fleets() {
        fleets.insert(name.to_owned(), catalog(registry, Some(fleet)));
    }
    fleets
}

/// Daemon-wide state shared by every connection thread and the reaper.
struct Shared {
    uid: u32,
    base_limits: Limits,
    supervisor: Arc<Supervisor>,
    reload_lock: Mutex<()>,
    publish_gate: RwLock<()>,
    live: RwLock<Arc<LiveConfig>>,
    collector: Arc<Collector>,
    /// Spawn results written but not claimed yet, keyed by handle. The
    /// reaper and the connection sweeps close every entry and leave a
    /// tombstone only while their close runs.
    unclaimed: Mutex<Unclaimed>,
    thought_flusher: ThoughtFlusher,
    connections: Arc<AtomicUsize>,
    next_connection: AtomicU64,
}

impl Shared {
    fn live(&self) -> Arc<LiveConfig> {
        let _gate = self.publish_gate.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&self.live.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Reloads the user registry and drop-ins off-lock, validates the catalog,
    /// and atomically swaps live config, supervisor, and collector together
    /// for future spawns and queries. On error the live configuration stays
    /// untouched.
    fn reload(&self) -> Result<Value, String> {
        let _reloading = lock(&self.reload_lock);
        let registry = Registry::load_user(|name| std::env::var_os(name), self.uid)
            .map_err(|error| error.to_string())?;
        let unscoped = validated_catalog(&registry)?;
        let fleets = build_fleets(&registry);
        let known_sources: BTreeSet<String> = registry.names().map(str::to_owned).collect();
        let controllers = registry.controllers().cloned();
        let approval = session::supervisor::IdentityApproval::from_registry(&registry);
        let mut limits = self.base_limits.clone();
        limits.apply_registry(registry.limits(), registry.budgets());
        let agent_count = registry.agents().count();
        let source_count = known_sources.len();
        let fleet_count = fleets.len();
        let next = Arc::new(LiveConfig {
            limits: limits.clone(),
            catalog: unscoped,
            fleets,
            known_sources: known_sources.clone(),
            controllers: controllers.clone(),
        });
        {
            let _gate = self.publish_gate.write().unwrap_or_else(PoisonError::into_inner);
            self.collector
                .reload(known_sources, approval, limits.clone(), controllers);
            self.supervisor.reload(registry, limits);
            *self.live.write().unwrap_or_else(PoisonError::into_inner) = next;
        }
        Ok(json!({
            "reloaded": true,
            "agents": agent_count,
            "sources": source_count,
            "fleets": fleet_count,
        }))
    }
}

/// The unclaimed spawn results.
struct Unclaimed {
    entries: HashMap<String, Claim>,
    /// Expired handles waiting for reaper pool capacity while their
    /// `Claim::Reaped` tombstones prevent adoption.
    pending_reap: VecDeque<String>,
}

/// A live claim window, or the tombstone the reaper or a connection sweep
/// leaves while its close still runs: a claim in that window must fail
/// instead of adopting a session that is about to disappear.
enum Claim {
    Live(Entry),
    Reaped,
}

struct Entry {
    workspace: PathBuf,
    connection: u64,
    deadline: Instant,
}

impl Unclaimed {
    fn take_for_reclaim(&mut self, matches: impl Fn(&Entry) -> bool) -> Vec<String> {
        let mut due = Vec::new();
        for (handle, claim) in &mut self.entries {
            if let Claim::Live(entry) = claim
                && matches(entry)
            {
                due.push(handle.clone());
                *claim = Claim::Reaped;
            }
        }
        due
    }
}

impl Shared {
    /// Publishes a spawn result for its owner to claim. The dead check and
    /// the insert share the registry lock with `end`'s sweep, so a
    /// connection that ended either refuses the registration or the sweep
    /// still closes the entry.
    fn register(&self, connection: &Connection, handle: &str, workspace: PathBuf) -> bool {
        let mut registry = lock(&self.unclaimed);
        if connection.dead.load(Ordering::Acquire) {
            return false;
        }
        registry.entries.insert(
            handle.to_owned(),
            Claim::Live(Entry {
                workspace,
                connection: connection.id,
                deadline: Instant::now() + CLAIM_TTL,
            }),
        );
        // The announcement's busy window ends under the registry lock, the
        // lock the claim and adoption decisions read: once the entry is
        // live, a second claim of the handle takes the status probe and a
        // send or close takes the adoption path.
        for op in lock(&connection.ops).values() {
            if op
                .announced
                .get()
                .is_some_and(|announced| announced == handle)
            {
                op.registered.store(true, Ordering::Release);
            }
        }
        true
    }

    /// A send or close that names a handle adopts it, so the reaper cannot
    /// reclaim a session now in use. The entry only moves for the workspace
    /// that owns the session; a tombstone never moves.
    fn adopt(&self, handle: &str, workspace: &Path) -> bool {
        let mut registry = lock(&self.unclaimed);
        let adopted = match registry.entries.get(handle) {
            Some(Claim::Live(entry)) => same_workspace(&entry.workspace, workspace),
            Some(Claim::Reaped) => return false,
            None => false,
        };
        if adopted {
            registry.entries.remove(handle);
        }
        true
    }

    fn drop_connection(&self, connection: u64) {
        self.reclaim_matching(|entry| entry.connection == connection, false);
    }

    fn expire_unclaimed(self: &Arc<Self>) {
        let now = Instant::now();
        let mut batch = {
            let mut registry = lock(&self.unclaimed);
            let due = registry.take_for_reclaim(|entry| entry.deadline <= now);
            registry.pending_reap.extend(due);
            std::mem::take(&mut registry.pending_reap)
        };
        while let Some(handle) = batch.pop_front() {
            let weak = Arc::downgrade(self);
            let handle_done = handle.clone();
            let enqueued = self
                .supervisor
                .enqueue_unclaimed_reap(handle.clone(), move |outcome| {
                    if outcome.is_ok() {
                        eprintln!("acporter: reclaimed an unclaimed session");
                    }
                    if let Some(shared) = weak.upgrade() {
                        let mut registry = lock(&shared.unclaimed);
                        if matches!(registry.entries.get(&handle_done), Some(Claim::Reaped)) {
                            registry.entries.remove(&handle_done);
                        }
                    }
                });
            if !enqueued {
                batch.push_front(handle);
                break;
            }
        }
        if !batch.is_empty() {
            let mut registry = lock(&self.unclaimed);
            for handle in batch.into_iter().rev() {
                registry.pending_reap.push_front(handle);
            }
        }
    }

    fn reclaim_matching(&self, matches: impl Fn(&Entry) -> bool, announce: bool) {
        let due = lock(&self.unclaimed).take_for_reclaim(matches);
        self.reclaim(due, announce);
    }

    /// Closes the sessions of reaped entries outside the registry lock, then
    /// retires their tombstones. While a tombstone stands, a claim fails
    /// instead of adopting a session in teardown.
    fn reclaim(&self, due: Vec<String>, announce: bool) {
        for handle in &due {
            if self.supervisor.close_unclaimed(handle).is_ok() && announce {
                eprintln!("acporter: reclaimed an unclaimed session");
            }
        }
        if due.is_empty() {
            return;
        }
        let mut registry = lock(&self.unclaimed);
        for handle in &due {
            if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
                registry.entries.remove(handle);
            }
        }
    }
}

/// The telemetry class of one frame: which scope and operation its
/// lengths count.
enum Class {
    Handshake,
    Observation,
    Unclassified,
    Workload {
        op: Operation,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    },
}

/// One accepted connection: the reader thread owns it, operation threads
/// share it. Dropping the last arc releases the connection budget.
struct Connection {
    id: u64,
    shared: Arc<Shared>,
    stream: UnixStream,
    writer: Mutex<UnixStream>,
    dead: AtomicBool,
    nested: bool,
    /// The parent host the connecting process belongs to, resolved once at
    /// accept time for the board's grouping; `None` is unattributed.
    controller: Option<String>,
    ops: Mutex<HashMap<u64, Arc<Op>>>,
    _guard: Guard,
}

struct Guard(Arc<AtomicUsize>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ThoughtBuf {
    live: bool,
    buf: String,
    buf_chars: usize,
    deadline: Option<Instant>,
    last_emit: Option<Instant>,
}

struct ThoughtSlot {
    buf: Mutex<ThoughtBuf>,
}

impl ThoughtSlot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(ThoughtBuf {
                live: true,
                buf: String::new(),
                buf_chars: 0,
                deadline: None,
                last_emit: None,
            }),
        })
    }
}

type FlusherJob = Box<dyn FnOnce() + Send>;

struct FlusherState {
    stopping: bool,
    next_seq: u64,
    queue: BTreeMap<(Instant, u64), FlusherJob>,
}

/// Single daemon-wide timer thread that flushes trailing buffered `Thought`
/// chunks once their coalesce window elapses. Lock order is always
/// `ThoughtSlot::buf` -> `Op::labels` -> `Connection::writer`;
/// `ThoughtFlusher::state` is a leaf lock.
struct ThoughtFlusher {
    state: Arc<(Mutex<FlusherState>, Condvar)>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl ThoughtFlusher {
    fn start() -> Self {
        let state = Arc::new((
            Mutex::new(FlusherState {
                stopping: false,
                next_seq: 0,
                queue: BTreeMap::new(),
            }),
            Condvar::new(),
        ));
        let shared = Arc::clone(&state);
        let handle = thread::Builder::new()
            .name("thought-flusher".to_owned())
            .spawn(move || Self::run(&shared))
            .expect("spawn thought flusher");
        Self {
            state,
            worker: Mutex::new(Some(handle)),
        }
    }

    fn schedule(&self, deadline: Instant, job: FlusherJob) {
        let (mutex, cv) = &*self.state;
        let mut state = lock(mutex);
        if state.stopping {
            return;
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        state.queue.insert((deadline, seq), job);
        cv.notify_one();
    }

    fn run(shared: &(Mutex<FlusherState>, Condvar)) {
        let (mutex, cv) = shared;
        loop {
            let job = {
                let mut state = lock(mutex);
                loop {
                    if state.stopping {
                        state.queue.clear();
                        return;
                    }
                    let Some((&(deadline, _), _)) = state.queue.iter().next() else {
                        state = cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                        continue;
                    };
                    let now = Instant::now();
                    if deadline <= now {
                        let (_, job) = state.queue.pop_first().expect("non-empty queue");
                        break job;
                    }
                    let (next, _) = cv
                        .wait_timeout(state, deadline - now)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = next;
                }
            };
            job();
        }
    }

    fn stop(&self) {
        {
            let (mutex, cv) = &*self.state;
            let mut state = lock(mutex);
            state.stopping = true;
            state.queue.clear();
            cv.notify_all();
        }
        if let Some(handle) = lock(&self.worker).take() {
            let _ = handle.join();
        }
    }
}

fn route_update(
    progress: bool,
    update: Update,
    on_thought: impl FnOnce(String),
    on_other: impl FnOnce(Update),
) {
    if !progress {
        return;
    }
    match update {
        Update::Message { .. } => {}
        Update::Thought { text } => on_thought(text),
        other => on_other(other),
    }
}

fn emit_thought_chunk(connection: &Connection, op: &Op, id: u64, text: &str) {
    if let Some(frame) = ipc::update(
        id,
        &Update::Thought {
            text: text.to_owned(),
        },
    ) {
        let _ = connection.write(&frame, op.class());
    }
}

fn push_thought(connection: &Arc<Connection>, op: &Arc<Op>, id: u64, raw: &str, now: Instant) {
    let conn_weak = Arc::downgrade(connection);
    let op_weak = Arc::downgrade(op);
    push_thought_with(
        &connection.shared.thought_flusher,
        &op.thought,
        raw,
        now,
        |text| emit_thought_chunk(connection, op, id, text),
        move || {
            let (Some(connection), Some(op)) = (conn_weak.upgrade(), op_weak.upgrade()) else {
                return;
            };
            flush_thought_if_due_with(&op.thought, Instant::now(), |text| {
                emit_thought_chunk(&connection, &op, id, text);
            });
        },
    );
}

fn push_thought_with(
    flusher: &ThoughtFlusher,
    thought: &ThoughtSlot,
    raw: &str,
    now: Instant,
    mut emit: impl FnMut(&str),
    on_due: impl FnOnce() + Send + 'static,
) {
    let chunk: &str = match raw.char_indices().nth(ipc::UPDATE_TEXT_CUT) {
        Some((byte, _)) => &raw[..byte],
        None => raw,
    };
    if chunk.is_empty() {
        return;
    }
    let chunk_chars = chunk.chars().count();
    let mut schedule_at = None;
    {
        let mut slot = lock(&thought.buf);
        if !slot.live {
            return;
        }
        let idle = slot
            .last_emit
            .is_none_or(|last| now.saturating_duration_since(last) >= THOUGHT_COALESCE);
        if slot.buf.is_empty() && idle {
            emit(chunk);
            slot.last_emit = Some(now);
            slot.deadline = None;
            return;
        }
        if slot.buf_chars + chunk_chars > ipc::UPDATE_TEXT_CUT {
            let pending = std::mem::take(&mut slot.buf);
            slot.buf_chars = 0;
            slot.deadline = None;
            emit(&pending);
            slot.last_emit = Some(now);
        }
        slot.buf.push_str(chunk);
        slot.buf_chars += chunk_chars;
        if slot.buf_chars == ipc::UPDATE_TEXT_CUT {
            let pending = std::mem::take(&mut slot.buf);
            slot.buf_chars = 0;
            slot.deadline = None;
            emit(&pending);
            slot.last_emit = Some(now);
        } else if slot.deadline.is_none() {
            let deadline = now + THOUGHT_COALESCE;
            slot.deadline = Some(deadline);
            schedule_at = Some(deadline);
        }
    }
    if let Some(deadline) = schedule_at {
        flusher.schedule(deadline, Box::new(on_due));
    }
}

fn flush_thought_if_due_with(thought: &ThoughtSlot, now: Instant, mut emit: impl FnMut(&str)) {
    let mut slot = lock(&thought.buf);
    if !slot.live || slot.buf.is_empty() || slot.deadline.is_none_or(|deadline| now < deadline) {
        return;
    }
    let pending = std::mem::take(&mut slot.buf);
    slot.buf_chars = 0;
    slot.deadline = None;
    emit(&pending);
    slot.last_emit = Some(now);
}

fn flush_thought_now(connection: &Connection, op: &Op, id: u64, now: Instant) {
    flush_thought_now_with(&op.thought, now, |text| {
        emit_thought_chunk(connection, op, id, text);
    });
}

fn flush_thought_now_with(thought: &ThoughtSlot, now: Instant, mut emit: impl FnMut(&str)) {
    let mut slot = lock(&thought.buf);
    if !slot.live || slot.buf.is_empty() {
        slot.deadline = None;
        return;
    }
    let pending = std::mem::take(&mut slot.buf);
    slot.buf_chars = 0;
    slot.deadline = None;
    emit(&pending);
    slot.last_emit = Some(now);
}

fn finish_thought(connection: &Connection, op: &Op, id: u64, flush: bool, now: Instant) {
    finish_thought_with(&op.thought, flush, now, |text| {
        emit_thought_chunk(connection, op, id, text);
    });
}

fn finish_thought_with(
    thought: &ThoughtSlot,
    flush: bool,
    now: Instant,
    mut emit: impl FnMut(&str),
) {
    let mut slot = lock(&thought.buf);
    if !flush {
        slot.live = false;
        slot.buf.clear();
        slot.buf_chars = 0;
        slot.deadline = None;
        return;
    }
    let should_emit = slot.live && !slot.buf.is_empty();
    let pending = if should_emit {
        std::mem::take(&mut slot.buf)
    } else {
        slot.buf.clear();
        String::new()
    };
    slot.live = false;
    slot.buf_chars = 0;
    slot.deadline = None;
    if should_emit {
        emit(&pending);
        slot.last_emit = Some(now);
    }
}

/// The correlated work of one operation id.
struct Op {
    kind: Kind,
    workspace: PathBuf,
    key: Option<String>,
    labels: Mutex<(Option<String>, Option<String>, Option<String>)>,
    /// The operation's cancellation token: the supervisor refuses its
    /// admission or ends exactly its own turn, so a cancel of one
    /// operation never lands on another.
    token: Arc<TurnToken>,
    abort: AtomicBool,
    action: Mutex<Option<Pending>>,
    action_cv: Condvar,
    thought: Arc<ThoughtSlot>,
    /// The handle a spawn announced before its first turn, set once; a
    /// claim of that handle on this connection stays busy while the spawn
    /// still runs.
    announced: OnceLock<String>,
    /// Set under the registry lock when the spawn result registers. Ends
    /// the announcement's busy window: a later claim, send or close of the
    /// live handle probes the registered session instead of answering
    /// busy.
    registered: AtomicBool,
}

enum Kind {
    Spawn {
        spawn: Spawn,
        prompt: String,
        controller: Option<String>,
    },
    Send {
        handle: String,
        prompt: String,
    },
    Close {
        handle: String,
    },
    Observe,
}

/// The pending permission of one operation: the action id the client answers,
/// and the decision that closes it. Every exit path of the sink stores its
/// outcome here, so a late decision is refused instead of lost.
struct Pending {
    id: String,
    decision: Option<Decision>,
}

impl Op {
    fn new(
        kind: Kind,
        workspace: PathBuf,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    ) -> Op {
        Op {
            kind,
            workspace,
            key,
            labels: Mutex::new((source, agent, controller)),
            token: Arc::new(TurnToken::new()),
            abort: AtomicBool::new(false),
            action: Mutex::new(None),
            action_cv: Condvar::new(),
            thought: ThoughtSlot::new(),
            announced: OnceLock::new(),
            registered: AtomicBool::new(false),
        }
    }

    fn cancel_thought(&self) {
        let mut slot = lock(&self.thought.buf);
        slot.live = false;
        slot.buf.clear();
        slot.buf_chars = 0;
        slot.deadline = None;
    }

    fn wake_action(&self) {
        let _pending = lock(&self.action);
        self.action_cv.notify_all();
    }

    /// True while this op announced `handle` and the spawn has not
    /// registered its result yet: the registry holds no entry in that
    /// window, so claims and handle-taking calls of the handle stay busy.
    fn pending_announcement(&self, handle: &str) -> bool {
        self.announced
            .get()
            .is_some_and(|announced| announced == handle)
            && !self.registered.load(Ordering::Acquire)
    }

    /// The class the operation's frames count under.
    fn class(&self) -> Class {
        let op = match &self.kind {
            Kind::Spawn { .. } => Operation::Spawn,
            Kind::Send { .. } => Operation::Send,
            Kind::Close { .. } => Operation::Close,
            Kind::Observe => return Class::Observation,
        };
        let (source, agent, controller) = lock(&self.labels).clone();
        Class::Workload {
            op,
            key: self.key.clone(),
            source,
            agent,
            controller,
        }
    }
}

/// The terminal outcome of one operation thread.
enum Terminal {
    Turn {
        handle: Option<String>,
        stop_reason: String,
        answer: String,
        telemetry: Option<TurnTelemetry>,
    },
    Closed,
    Fault(Fault),
}

impl Connection {
    /// Serializes one frame behind the write timeout and counts its
    /// lengths under the frame class. Any failure kills the connection, so
    /// a stalled reader of the client never wedges a turn.
    fn write(&self, frame: &str, class: Class) -> io::Result<()> {
        if self.dead.load(Ordering::Acquire) {
            return Err(io::Error::from(ErrorKind::BrokenPipe));
        }
        let (written, result) = {
            let mut writer = lock(&self.writer);
            if self.shared.supervisor.is_stopping() {
                self.kill();
                return Err(io::Error::from(ErrorKind::BrokenPipe));
            }
            counted_write(frame.as_bytes(), &mut writer, &|| {
                if counts_backpressure(&class) {
                    self.shared.collector.backpressure(Link::Ipc);
                }
            })
        };
        report_out(&self.shared.collector, &class, written, result.is_ok());
        if result.is_err() {
            self.kill();
        }
        result
    }

    fn kill(&self) {
        self.dead.store(true, Ordering::Release);
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    fn refuse(&self, message: &str, class: Class) {
        let _ = self.write(&ipc::error(None, "invalid_request", message), class);
        self.kill();
    }

    /// Reads frames, routes them, and ends the connection with a sweep of its
    /// in-flight operations and unclaimed spawn results.
    fn serve(self: Arc<Self>) {
        let mut reader = match FrameReader::new(&self.stream) {
            Ok(reader) => reader,
            Err(_) => return self.end(),
        };
        match reader.read_frame() {
            Ok(Some(line)) => match parse_line(&line) {
                Ok((Input::Hello { versions }, _)) if versions.contains(&ipc::REVISION) => {
                    if self
                        .write(
                            &ipc::hello_reply_with(
                                ipc::REVISION,
                                true,
                                true,
                                true,
                                true,
                                true,
                                true,
                            ),
                            Class::Handshake,
                        )
                        .is_err()
                    {
                        return self.end();
                    }
                }
                Ok((Input::Hello { .. }, _)) => {
                    let _ = self.write(
                        &ipc::error(
                            None,
                            "unsupported_version",
                            "no shared IPC version; the daemon supports 1",
                        ),
                        Class::Handshake,
                    );
                    self.kill();
                    return self.end();
                }
                Ok(_) => {
                    self.refuse("the first frame must be a hello", Class::Handshake);
                    return self.end();
                }
                Err(message) => {
                    self.refuse(message, Class::Handshake);
                    return self.end();
                }
            },
            Ok(None) => {
                self.count_uncounted(&mut reader);
                return self.end();
            }
            Err(error) => {
                self.count_uncounted(&mut reader);
                self.refuse(&error.to_string(), Class::Handshake);
                return self.end();
            }
        }
        loop {
            let line = match reader.read_frame() {
                Ok(Some(line)) => line,
                Ok(None) => {
                    self.count_uncounted(&mut reader);
                    return self.end();
                }
                // A live turn keeps the connection open past the idle timeout.
                Err(error) if error.kind() == ErrorKind::TimedOut => {
                    if lock(&self.ops).is_empty() {
                        self.count_uncounted(&mut reader);
                        return self.end();
                    }
                    continue;
                }
                Err(error) => {
                    self.count_uncounted(&mut reader);
                    self.refuse(&error.to_string(), Class::Unclassified);
                    return self.end();
                }
            };
            if self.dead.load(Ordering::Acquire) || self.shared.supervisor.is_stopping() {
                return self.end();
            }
            let bytes = (line.len() + 1) as u64;
            match parse_line(&line) {
                Ok((Input::Request(id, request), progress)) => {
                    let canonical = request_canonical_cwd(&request);
                    self.count_request(&request, canonical.as_deref(), bytes);
                    self.request(id, request, canonical, progress);
                }
                Ok((
                    Input::Decision {
                        id,
                        action,
                        decision,
                    },
                    _,
                )) => {
                    let class = self.op_class_of(id).unwrap_or(Class::Unclassified);
                    self.count_class(&class, bytes);
                    self.decision(id, &action, decision);
                }
                Ok((Input::Cancel { id }, _)) => {
                    let class = self.op_class_of(id).unwrap_or(Class::Unclassified);
                    self.count_class(&class, bytes);
                    self.cancel(id);
                }
                Ok((Input::Claim { id, cwd, handle }, _)) => {
                    let canonical = canonical_workspace(Path::new(&cwd)).ok();
                    let class = Class::Workload {
                        op: Operation::Claim,
                        key: self.workspace_key_canonical(canonical.as_deref()),
                        source: None,
                        agent: None,
                        controller: None,
                    };
                    self.count_class(&class, bytes);
                    self.claim(id, cwd.as_str(), canonical.as_deref(), handle.as_str(), class);
                }
                Ok((Input::Hello { .. }, _)) => {
                    self.count_unclassified(bytes);
                    self.refuse("the hello must be the first frame", Class::Unclassified);
                    return self.end();
                }
                Err(message) => {
                    self.count_unclassified(bytes);
                    self.refuse(message, Class::Unclassified);
                    return self.end();
                }
            }
        }
    }

    fn count_uncounted(&self, reader: &mut FrameReader) {
        let bytes = reader.uncounted() as u64;
        if bytes > 0 {
            self.shared.collector.traffic(
                Link::Ipc,
                Way::In,
                Operation::Unclassified,
                None,
                None,
                None,
                None,
                Traffic { bytes, frames: 0 },
            );
        }
    }

    fn count_unclassified(&self, bytes: u64) {
        self.shared.collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Unclassified,
            None,
            None,
            None,
            None,
            Traffic { bytes, frames: 1 },
        );
    }

    fn count_class(&self, class: &Class, bytes: u64) {
        match class {
            Class::Handshake | Class::Observation => {}
            Class::Unclassified => self.count_unclassified(bytes),
            Class::Workload {
                op,
                key,
                source,
                agent,
                controller,
            } => self.shared.collector.traffic(
                Link::Ipc,
                Way::In,
                *op,
                key.as_deref(),
                source.as_deref(),
                agent.as_deref(),
                controller.as_deref(),
                Traffic { bytes, frames: 1 },
            ),
        }
    }

    fn resolved_session_labels(
        &self,
        handle: &str,
        workspace: &Path,
        canonical: Option<&Path>,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let labels = match canonical {
            Some(path) => self.shared.supervisor.session_labels_canonical(handle, path),
            None => self.shared.supervisor.session_labels(handle, workspace),
        };
        match labels {
            Some((source, agent, controller)) => (Some(source), agent, controller),
            None => (None, None, None),
        }
    }

    fn workspace_key_canonical(&self, canonical: Option<&Path>) -> Option<String> {
        canonical.map(|path| match self.shared.collector.scope_canonical(path) {
            Scope::Workspace { key, .. } => key,
            Scope::Daemon => unreachable!(),
        })
    }

    fn resolve_worker_class(
        &self,
        op: Operation,
        worker: u64,
        cwd: Option<&str>,
    ) -> (
        Result<(String, PathBuf), Fault>,
        Class,
    ) {
        let resolved = self
            .shared
            .supervisor
            .worker_session(worker, cwd.map(Path::new));
        let class = match &resolved {
            Ok((handle, workspace)) => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, workspace, Some(workspace));
                Class::Workload {
                    op,
                    key: self.workspace_key_canonical(Some(workspace)),
                    source,
                    agent,
                    controller,
                }
            }
            Err(_) => Class::Workload {
                op,
                key: self.workspace_key_of(cwd),
                source: None,
                agent: None,
                controller: None,
            },
        };
        (resolved, class)
    }

    /// Inbound lengths of one request; the read operations count nothing.
    /// Worker labels are resolved before accounting so `Close`/`Kill` retain
    /// their session identity even after the worker exits.
    fn count_request(&self, request: &Request, canonical: Option<&Path>, bytes: u64) {
        match request {
            Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Events { .. }
            | Request::Observe { .. }
            | Request::Agents { .. }
            | Request::Reload => {}
            Request::Status { .. } => {
                let class = Class::Workload {
                    op: Operation::Status,
                    key: self.workspace_key_canonical(canonical),
                    source: None,
                    agent: None,
                    controller: None,
                };
                self.count_class(&class, bytes);
            }
            Request::Spawn { source, agent, .. } => {
                let class = Class::Workload {
                    op: Operation::Spawn,
                    key: self.workspace_key_canonical(canonical),
                    source: source
                        .as_deref()
                        .and_then(|source| self.known_source(source)),
                    agent: agent.clone(),
                    controller: self.controller.clone(),
                };
                self.count_class(&class, bytes);
            }
            Request::Send { cwd, handle, .. } => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, Path::new(cwd), canonical);
                let class = Class::Workload {
                    op: Operation::Send,
                    key: self.workspace_key_canonical(canonical),
                    source,
                    agent,
                    controller,
                };
                self.count_class(&class, bytes);
            }
            Request::Close { cwd, handle } => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, Path::new(cwd), canonical);
                let class = Class::Workload {
                    op: Operation::Close,
                    key: self.workspace_key_canonical(canonical),
                    source,
                    agent,
                    controller,
                };
                self.count_class(&class, bytes);
            }
            Request::Interrupt { cwd, worker } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Interrupt, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
            Request::Kill { cwd, worker } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Close, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
            Request::Message { cwd, worker, .. } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Send, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
        }
    }

    fn workspace_key_of(&self, cwd: Option<&str>) -> Option<String> {
        match self.shared.collector.scope(cwd) {
            Ok(Scope::Workspace { key, .. }) => Some(key),
            _ => None,
        }
    }

    fn known_source(&self, source: &str) -> Option<String> {
        self.shared
            .live()
            .known_sources
            .contains(source)
            .then(|| source.to_owned())
    }

    fn op_class_of(&self, id: u64) -> Option<Class> {
        lock(&self.ops).get(&id).map(|op| op.class())
    }

    /// One snapshot reply shared by both audiences: the operator shape,
    /// or the analyst's fail-closed projection of it.
    fn reply_snapshot(self: &Arc<Self>, id: u64, cwd: Option<&str>, analyst: bool) {
        let resolved = if analyst {
            self.shared.collector.resolve(cwd)
        } else {
            self.shared.collector.scope(cwd)
        };
        let scope = match resolved {
            Ok(scope) => scope,
            Err(()) => {
                let _ = self.write(&invalid_workspace(id), Class::Observation);
                return;
            }
        };
        let snapshot = if analyst {
            self.shared.collector.analyst_snapshot(&scope)
        } else {
            self.shared.collector.snapshot(&scope)
        };
        let _ = self.write(&ipc::ok(id, snapshot), Class::Observation);
    }

    /// One history reply shared by both audiences; the analyst gets the
    /// masked page and a static unavailable code.
    fn reply_history(self: &Arc<Self>, id: u64, read: HistoryRead) {
        let HistoryRead {
            cwd,
            workspace,
            source,
            agent,
            controller,
            from,
            to,
            cursor,
            limit,
            analyst,
        } = read;
        let key = match workspace.as_deref() {
            Some(key) => {
                if !self.shared.collector.known_workspace(key) {
                    let _ = self.write(&unknown_workspace(id), Class::Observation);
                    return;
                }
                Some(key.to_owned())
            }
            None => {
                let resolved = if analyst {
                    self.shared.collector.resolve(cwd.as_deref())
                } else {
                    self.shared.collector.scope(cwd.as_deref())
                };
                match resolved {
                    Ok(Scope::Workspace { key, .. }) => Some(key),
                    Ok(Scope::Daemon) => None,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                }
            }
        };
        let query = match cursor {
            Some(cursor) => history::Query::Next {
                cursor,
                cwd_key: key.clone(),
                source,
                agent,
                controller,
            },
            None => history::Query::First {
                partition: match key {
                    Some(key) => history::Partition::Workspace(key),
                    None => history::Partition::Daemon,
                },
                source,
                agent,
                controller,
                from,
                to,
                limit,
            },
        };
        let result = if analyst {
            self.shared
                .collector
                .history(query)
                .map(|value| ipc::ok(id, self.shared.collector.analyst_history_page(value)))
        } else {
            self.shared.collector.history_frame(id, query)
        };
        let reply = match result {
            Ok(frame) => frame,
            Err(history::HistoryError::ForeignCursor) => ipc::error(
                Some(id),
                "foreign_cursor",
                "the cursor belongs to another scope, filter or daemon instance",
            ),
            Err(history::HistoryError::ExpiredCursor) => ipc::error(
                Some(id),
                "expired_cursor",
                "retention removed the page this cursor points to; start a fresh query",
            ),
            Err(history::HistoryError::Unavailable) => {
                let message = if analyst {
                    "history storage is unavailable".to_owned()
                } else {
                    self.shared
                        .collector
                        .history_last_error()
                        .unwrap_or_else(|| "history storage is unavailable".to_owned())
                };
                ipc::error(Some(id), "history_unavailable", &message)
            }
        };
        let _ = self.write(&reply, Class::Observation);
    }

    /// One events page: the scan is bounded by the frozen committed
    /// prefix, the cursor binds to the scope and every filter, and the
    /// reply carries only content-free rows plus gap coverage.
    fn reply_events(self: &Arc<Self>, id: u64, read: EventsRead) {
        let EventsRead {
            cwd,
            workspace,
            from,
            to,
            source,
            agent,
            controller,
            instance,
            worker,
            kind,
            limit,
            cursor,
        } = read;
        let cwd_text = match cwd.as_deref().map(Path::new) {
            None => None,
            Some(path) => path.to_str(),
        };
        let key = match workspace.as_deref() {
            Some(key) => {
                if !self.shared.collector.known_workspace(key) {
                    let _ = self.write(&unknown_workspace(id), Class::Observation);
                    return;
                }
                Some(key.to_owned())
            }
            None => {
                if cwd.is_some() && cwd_text.is_none() {
                    let _ = self.write(&invalid_workspace(id), Class::Observation);
                    return;
                }
                // Events are an analyst surface: resolution never
                // registers the workspace.
                match self.shared.collector.resolve(cwd_text) {
                    Ok(Scope::Workspace { key, .. }) => Some(key),
                    Ok(Scope::Daemon) => None,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                }
            }
        };
        let cursors = self.shared.collector.cursors();
        let mut request = journal::ReplayRequest {
            from,
            to: to.unwrap_or_else(now_millis),
            key,
            source,
            agent,
            controller,
            instance,
            worker,
            kind,
            limit: limit.clamp(1, 2000) as usize,
            prefix: None,
            resume: None,
            floor: 0,
        };
        // A first page with the default `to` still owes the window rule,
        // and the check runs before any scan.
        if cursor.is_none()
            && let Some(message) = ipc::window_error(request.from, request.to)
        {
            let _ = self.write(
                &ipc::error(Some(id), "invalid_request", message),
                Class::Observation,
            );
            return;
        }
        if let Some(token) = cursor.as_deref() {
            let binding = history::Binding {
                operation: history::Operation::Events,
                key: request.key.as_deref(),
                source: request.source.as_deref(),
                agent: request.agent.as_deref(),
                controller: request.controller.as_deref(),
                instance: request.instance.as_deref(),
                worker: request.worker,
                kind: request.kind.as_deref(),
            };
            let stored = match cursors
                .lock()
                .expect("telemetry cursors")
                .take(token, &binding)
            {
                Ok(stored) => stored,
                Err(history::HistoryError::ForeignCursor) => {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "foreign_cursor",
                            "the cursor belongs to another scope, filter or daemon instance",
                        ),
                        Class::Observation,
                    );
                    return;
                }
                Err(_) => {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "expired_cursor",
                            "retention removed the page this cursor points to; start a fresh query",
                        ),
                        Class::Observation,
                    );
                    return;
                }
            };
            request.from = stored.from;
            request.to = stored.to;
            request.prefix = Some(stored.prefix);
            request.resume = stored.position;
            request.floor = stored.floor;
            request.limit = stored.limit as usize;
        }
        let page = match self.shared.collector.replay(&request) {
            Ok(page) => page,
            Err(journal::ReplayError::Unavailable) => {
                let _ = self.write(
                    &ipc::error(
                        Some(id),
                        "journal_unavailable",
                        "the event journal is unavailable",
                    ),
                    Class::Observation,
                );
                return;
            }
            Err(journal::ReplayError::ExpiredCursor) => {
                // Without a cursor an expired view can only mean storage
                // failed behind the scan; a continuation keeps its code.
                let (code, message) = if cursor.is_none() {
                    ("journal_unavailable", "the event journal is unavailable")
                } else {
                    (
                        "expired_cursor",
                        "retention removed the page this cursor points to; start a fresh query",
                    )
                };
                let _ = self.write(&ipc::error(Some(id), code, message), Class::Observation);
                return;
            }
        };
        let workspace_value = match &request.key {
            None => Value::Null,
            Some(key) => telemetry::analyst_workspace(key),
        };
        let continuation = match page.position.as_ref() {
            Some(position) if page.floor > 0 => {
                let cursor = history::Cursor {
                    operation: history::Operation::Events,
                    key: request.key.clone(),
                    source: request.source.clone(),
                    agent: request.agent.clone(),
                    controller: request.controller.clone(),
                    instance: request.instance.clone(),
                    worker: request.worker,
                    kind: request.kind.clone(),
                    from: request.from,
                    to: request.to,
                    prefix: page.prefix,
                    floor: page.floor,
                    limit: request.limit as u64,
                    position: Some(position.clone()),
                    history: None,
                };
                cursors.lock().expect("telemetry cursors").insert(cursor)
            }
            _ => None,
        };
        let reply = ipc::ok(
            id,
            json!({
                "v": 1,
                "workspace": workspace_value,
                "from": request.from,
                "to": request.to,
                "retainedFrom": page.retained_from,
                "events": page.rows,
                "cursor": continuation,
                "coverage": { "gaps": page.gaps, "lost": page.lost },
            }),
        );
        let _ = self.write(&reply, Class::Observation);
    }

    /// Authorization gate for broker-owned workers. `Some` carries the exact
    /// error code and message to reply with; `None` lets the request pass.
    /// Handle-addressed operations stay allowed: the handle is the capability.
    fn nested_denial(nested: bool, request: &Request) -> Option<(&'static str, &'static str)> {
        if !nested {
            return None;
        }
        match request {
            Request::Spawn { .. } => Some((
                "nested_spawn",
                "a process inside a broker-owned worker cannot start a session",
            )),
            Request::Interrupt { .. }
            | Request::Kill { .. }
            | Request::Message { .. }
            | Request::Reload => Some((
                "nested_control",
                "a process inside a broker-owned worker cannot control a session",
            )),
            Request::Status { .. }
            | Request::Send { .. }
            | Request::Close { .. }
            | Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Events { .. }
            | Request::Observe { .. }
            | Request::Agents { .. } => None,
        }
    }

    fn request(self: &Arc<Self>, id: u64, request: Request, canonical: Option<PathBuf>, progress: bool) {
        let refusal_class = match &request {
            Request::Agents { .. }
            | Request::Observe { .. }
            | Request::Events { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. } => Class::Observation,
            _ => Class::Unclassified,
        };
        if self.duplicate(id, refusal_class) {
            return;
        }
        if let Some((code, text)) = Connection::nested_denial(self.nested, &request) {
            let _ = self.write(&ipc::error(Some(id), code, text), Class::Unclassified);
            return;
        }
        // A kill reaches `open` as a `Kind::Close` but tears the session
        // down and runs no turn, so the window is decided by the request
        // kind: only a send, a close by handle, or a message by worker id
        // meets it.
        let check_busy_window = matches!(
            &request,
            Request::Send { .. } | Request::Close { .. } | Request::Message { .. }
        );
        let (kind, workspace, handle, key, source, agent, controller) = match request {
            Request::Agents { fleet } => {
                let live = self.shared.live();
                let reply = match fleet.as_deref() {
                    None => live.catalog.clone(),
                    Some(name) => match live.fleets.get(name) {
                        Some(catalog) => catalog.clone(),
                        None => {
                            let _ = self.write(
                                &ipc::error(
                                    Some(id),
                                    "unknown_fleet",
                                    "no configured fleet matches this name",
                                ),
                                Class::Observation,
                            );
                            return;
                        }
                    },
                };
                let _ = self.write(&ipc::ok(id, reply), Class::Observation);
                return;
            }
            Request::Reload => {
                match self.shared.reload() {
                    Ok(summary) => {
                        let _ = self.write(&ipc::ok(id, summary), Class::Observation);
                    }
                    Err(error) => {
                        let _ = self.write(
                            &ipc::error(Some(id), "reload_failed", &error),
                            Class::Observation,
                        );
                    }
                }
                return;
            }
            Request::Snapshot { cwd } => {
                self.reply_snapshot(id, cwd.as_deref(), false);
                return;
            }
            Request::AnalystSnapshot { cwd } => {
                self.reply_snapshot(id, cwd.as_deref(), true);
                return;
            }
            Request::History {
                cwd,
                workspace,
                source,
                agent,
                controller,
                from,
                to,
                cursor,
                limit,
            } => {
                self.reply_history(
                    id,
                    HistoryRead::new(
                        cwd, workspace, source, agent, controller, from, to, cursor, limit, false,
                    ),
                );
                return;
            }
            Request::AnalystHistory {
                cwd,
                workspace,
                source,
                agent,
                controller,
                from,
                to,
                cursor,
                limit,
            } => {
                self.reply_history(
                    id,
                    HistoryRead::new(
                        cwd, workspace, source, agent, controller, from, to, cursor, limit, true,
                    ),
                );
                return;
            }
            Request::Events {
                cwd,
                workspace,
                from,
                to,
                source,
                agent,
                controller,
                instance,
                worker,
                kind,
                limit,
                cursor,
            } => {
                self.reply_events(
                    id,
                    EventsRead {
                        cwd,
                        workspace,
                        from,
                        to,
                        source,
                        agent,
                        controller,
                        instance,
                        worker,
                        kind,
                        limit,
                        cursor,
                    },
                );
                return;
            }
            Request::Observe { cwd } => {
                let scope = match self.shared.collector.scope(cwd.as_deref()) {
                    Ok(scope) => scope,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                };
                let key = match &scope {
                    Scope::Workspace { key, .. } => Some(key.clone()),
                    Scope::Daemon => None,
                };
                let (subscriber, receiver) = match self.shared.collector.subscribe(key) {
                    Ok(paired) => paired,
                    Err(()) => {
                        let _ = self.write(
                            &ipc::error(Some(id), "busy", "too many observers"),
                            Class::Observation,
                        );
                        return;
                    }
                };
                let workspace = cwd.map(PathBuf::from).unwrap_or_default();
                let Some(op) = self.open(
                    id,
                    Kind::Observe,
                    workspace,
                    None,
                    None,
                    None,
                    None,
                    None,
                    false,
                ) else {
                    self.shared.collector.unsubscribe(subscriber);
                    return;
                };
                let connection = Arc::clone(self);
                thread::spawn(move || connection.observe(id, op, subscriber, receiver));
                return;
            }
            Request::Status { cwd, handle } => {
                let class = Class::Workload {
                    op: Operation::Status,
                    key: self.workspace_key_canonical(canonical.as_deref()),
                    source: None,
                    agent: None,
                    controller: None,
                };
                let target = canonical.as_deref().unwrap_or_else(|| Path::new(&cwd));
                let reply = match self.shared.supervisor.status(target, handle.as_deref()) {
                    Ok(entries) => ipc::ok(
                        id,
                        ipc::status_reply(entries.into_iter().map(entry_frame).collect()),
                    ),
                    Err(fault) => fault_frame(id, &fault),
                };
                let _ = self.write(&reply, class);
                return;
            }
            Request::Interrupt { cwd, worker } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Interrupt, worker, cwd.as_deref());
                let reply = match resolved {
                    Ok((handle, workspace)) => {
                        match self.shared.supervisor.cancel(&handle, &workspace) {
                            Ok(()) => ipc::ok(id, json!({})),
                            Err(fault) => fault_frame(id, &fault),
                        }
                    }
                    Err(fault) => fault_frame(id, &fault),
                };
                let _ = self.write(&reply, class);
                return;
            }
            Request::Kill { cwd, worker } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Close, worker, cwd.as_deref());
                let (handle, workspace) = match resolved {
                    Ok(resolved) => resolved,
                    Err(fault) => {
                        let _ = self.write(&fault_frame(id, &fault), class);
                        return;
                    }
                };
                let Class::Workload {
                    key,
                    source,
                    agent,
                    controller,
                    ..
                } = class
                else {
                    unreachable!()
                };
                (
                    Kind::Close {
                        handle: handle.clone(),
                    },
                    workspace,
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Message {
                cwd,
                worker,
                prompt,
            } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Send, worker, cwd.as_deref());
                let (handle, workspace) = match resolved {
                    Ok(resolved) => resolved,
                    Err(fault) => {
                        let _ = self.write(&fault_frame(id, &fault), class);
                        return;
                    }
                };
                let Class::Workload {
                    key,
                    source,
                    agent,
                    controller,
                    ..
                } = class
                else {
                    unreachable!()
                };
                (
                    Kind::Send {
                        handle: handle.clone(),
                        prompt,
                    },
                    workspace,
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Spawn {
                cwd,
                source,
                role,
                agent,
                fleet,
                prompt,
            } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let spawn = match agent.clone() {
                    Some(name) => Spawn::Agent {
                        name,
                        source,
                        fleet,
                    },
                    None => Spawn::Source {
                        source: source.expect("the frame parse requires a source without an agent"),
                        role,
                        fleet,
                    },
                };
                let known = spawn.source().and_then(|source| self.known_source(source));
                (
                    Kind::Spawn {
                        spawn,
                        prompt,
                        controller: self.controller.clone(),
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    None,
                    key,
                    known,
                    agent,
                    self.controller.clone(),
                )
            }
            Request::Send {
                cwd,
                handle,
                prompt,
            } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let (source, agent, controller) =
                    self.resolved_session_labels(&handle, Path::new(&cwd), canonical.as_deref());
                (
                    Kind::Send {
                        handle: handle.clone(),
                        prompt,
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Close { cwd, handle } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let (source, agent, controller) =
                    self.resolved_session_labels(&handle, Path::new(&cwd), canonical.as_deref());
                (
                    Kind::Close {
                        handle: handle.clone(),
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
        };
        let Some(op) = self.open(
            id,
            kind,
            workspace,
            key,
            source,
            agent,
            controller,
            handle.as_deref(),
            check_busy_window,
        ) else {
            return;
        };
        let connection = Arc::clone(self);
        thread::spawn(move || connection.operate(id, op, progress));
    }

    /// Admit an operation within the per-connection budget.
    #[allow(clippy::too_many_arguments)]
    fn open(
        &self,
        id: u64,
        kind: Kind,
        workspace: PathBuf,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        handle: Option<&str>,
        check_busy_window: bool,
    ) -> Option<Arc<Op>> {
        // A refused observe counts like every other observation reply.
        let refusal_class = if matches!(kind, Kind::Observe) {
            Class::Observation
        } else {
            Class::Unclassified
        };
        {
            let ops = lock(&self.ops);
            if ops.len() >= MAX_IN_FLIGHT {
                drop(ops);
                if !matches!(kind, Kind::Observe) {
                    self.shared.collector.rejection(Rejection::InFlight);
                }
                let _ = self.write(
                    &ipc::error(Some(id), "busy", "too many operations on this connection"),
                    refusal_class,
                );
                return None;
            }
        }
        // Before dispatch: the operation may finish while this thread is
        // still inserting, and a finished spawn result must never be
        // reclaimed from its new owner. Adoption stays inside the workspace
        // that owns the session.
        let op = Arc::new(Op::new(kind, workspace, key, source, agent, controller));
        // A send or a close of a handle this connection's unfinished spawn
        // announced would adopt nothing: the registry gets its entry only
        // when the spawn registers, so the reaper could reclaim the session
        // mid-call. Same fault and window as `claim`. A kill is exempt: it
        // tears the session down and runs no turn.
        let busy_window = check_busy_window
            && matches!(&op.kind, Kind::Send { .. } | Kind::Close { .. })
            && handle.is_some_and(|handle| {
                let announced = lock(&self.ops)
                    .values()
                    .any(|other| other.pending_announcement(handle));
                announced && !lock(&self.shared.unclaimed).entries.contains_key(handle)
            });
        if busy_window {
            let _ = self.write(&fault_frame(id, &Fault::Busy), op.class());
            return None;
        }
        if let Some(handle) = handle
            && !self.shared.adopt(handle, &op.workspace)
        {
            let _ = self.write(&fault_frame(id, &Fault::UnknownHandle), op.class());
            return None;
        }
        lock(&self.ops).insert(id, Arc::clone(&op));
        Some(op)
    }

    fn duplicate(&self, id: u64, class: Class) -> bool {
        if lock(&self.ops).contains_key(&id) {
            self.refuse(&format!("id {id} is already in use"), class);
            return true;
        }
        false
    }

    fn claim(&self, id: u64, cwd: &str, canonical: Option<&Path>, handle: &str, class: Class) {
        if self.duplicate(id, Class::Unclassified) {
            return;
        }
        // Read alone: no path holds the operation lock while it takes the
        // registry lock.
        let announced = lock(&self.ops)
            .values()
            .any(|op| op.pending_announcement(handle));
        // Held across the status probe so the reaper cannot reclaim the
        // session between the probe and the removal. A tombstone means the
        // reaper won: the session is in teardown and stays unclaimed.
        let mut registry = lock(&self.shared.unclaimed);
        if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
            drop(registry);
            let _ = self.write(&fault_frame(id, &Fault::UnknownHandle), class);
            return;
        }
        let target = canonical.unwrap_or_else(|| Path::new(cwd));
        let reply = if announced && !registry.entries.contains_key(handle) {
            fault_frame(id, &Fault::Busy)
        } else {
            match self.shared.supervisor.status(target, Some(handle)) {
                Ok(_) => {
                    registry.entries.remove(handle);
                    ipc::ok(id, json!({}))
                }
                Err(fault) => fault_frame(id, &fault),
            }
        };
        drop(registry);
        let _ = self.write(&reply, class);
    }

    /// A cancel either reaches the turn that admitted this operation's
    /// token or marks the token of an operation still waiting for
    /// admission: the supervisor binds it under the session phase lock, so
    /// it never lands on another caller's turn and never vanishes between
    /// admission and the prompt.
    fn cancel(&self, id: u64) {
        let Some(op) = lock(&self.ops).get(&id).cloned() else {
            return;
        };
        op.cancel_thought();
        match &op.kind {
            Kind::Spawn { .. } => {
                op.abort.store(true, Ordering::Release);
                op.wake_action();
            }
            Kind::Send { handle, .. } => {
                let _ = self
                    .shared
                    .supervisor
                    .cancel_with_token(handle, &op.workspace, &op.token);
                op.wake_action();
            }
            Kind::Observe => {
                op.abort.store(true, Ordering::Release);
                op.wake_action();
            }
            Kind::Close { .. } => {}
        }
    }

    fn decision(&self, id: u64, action: &str, decision: Decision) {
        let (reply, class) = {
            let ops = lock(&self.ops);
            match ops.get(&id) {
                Some(op) => {
                    let mut pending = lock(&op.action);
                    match pending.as_mut() {
                        Some(pending) if pending.id == action && pending.decision.is_none() => {
                            pending.decision = Some(decision.clone());
                            op.action_cv.notify_all();
                            (ipc::accepted(id, action), op.class())
                        }
                        _ => (rejected_action(id, action), op.class()),
                    }
                }
                None => (rejected_action(id, action), Class::Unclassified),
            }
        };
        let _ = self.write(&reply, class);
    }

    /// Ends the connection: marks it dead so no stranded operation can
    /// publish an unclaimed result, aborts its queued spawns and sends, and
    /// closes every spawn result the client never claimed.
    fn end(self: &Arc<Self>) {
        self.kill();
        let ops: Vec<Arc<Op>> = lock(&self.ops).drain().map(|(_, op)| op).collect();
        for op in ops {
            op.cancel_thought();
            match &op.kind {
                Kind::Spawn { .. } | Kind::Send { .. } | Kind::Observe => {
                    op.abort.store(true, Ordering::Release);
                    op.wake_action();
                }
                Kind::Close { .. } => {}
            }
        }
        self.shared.drop_connection(self.id);
    }

    fn operate(self: Arc<Self>, id: u64, op: Arc<Op>, progress: bool) {
        let mut sink = IpcSink {
            connection: Arc::clone(&self),
            op: Arc::clone(&op),
            id,
            progress,
            deadline_passed: false,
        };
        let outcome = if op.abort.load(Ordering::Acquire) {
            Terminal::Fault(Fault::Cancelled)
        } else {
            match &op.kind {
                Kind::Spawn {
                    spawn,
                    prompt,
                    controller,
                } => {
                    let abort = || op.abort.load(Ordering::Acquire);
                    match self.shared.supervisor.spawn(
                        &mut sink,
                        spawn,
                        &op.workspace,
                        prompt,
                        &abort,
                        controller.as_deref(),
                    ) {
                        Ok(turn) => Terminal::Turn {
                            handle: turn.handle,
                            stop_reason: turn.stop_reason,
                            answer: turn.answer,
                            telemetry: turn.telemetry,
                        },
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                Kind::Send { handle, prompt } => {
                    // The session phase lock owns admission: a busy session
                    // refuses the turn, and a cancel bound to this
                    // operation's token reaches exactly the turn this op
                    // started or refuses the admission instead.
                    let abort = || op.abort.load(Ordering::Acquire);
                    let result = self.shared.supervisor.send_with_token(
                        &mut sink,
                        handle,
                        &op.workspace,
                        prompt,
                        &op.token,
                        &abort,
                    );
                    match result {
                        Ok(turn) => Terminal::Turn {
                            handle: None,
                            stop_reason: turn.stop_reason,
                            answer: turn.answer,
                            telemetry: turn.telemetry,
                        },
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                Kind::Close { handle } => match self.shared.supervisor.close(handle, &op.workspace)
                {
                    Ok(()) => Terminal::Closed,
                    Err(fault) => Terminal::Fault(fault),
                },
                // The observe thread ends itself; operate never runs for it.
                Kind::Observe => return,
            }
        };
        match outcome {
            Terminal::Turn {
                handle: Some(handle),
                stop_reason,
                answer,
                telemetry,
            } => {
                // The result is published before the client learns about it:
                // a claim or an EOF that arrives first can no longer find a
                // registry without its entry, and a registration that a
                // closed connection refuses closes the session here.
                let published = self
                    .shared
                    .register(self.as_ref(), &handle, op.workspace.clone());
                if !published {
                    finish_thought(self.as_ref(), &op, id, false, Instant::now());
                    let _ = self.shared.supervisor.close_unclaimed(&handle);
                } else {
                    finish_thought(
                        self.as_ref(),
                        &op,
                        id,
                        stop_reason != "cancelled",
                        Instant::now(),
                    );
                    // A failed write closes the connection. Its disconnect sweep
                    // and explicit claims share the same ownership decision.
                    let _ = self.write(
                        &ipc::turn_reply(
                            id,
                            Some(&handle),
                            &stop_reason,
                            &answer,
                            telemetry.as_ref(),
                        ),
                        op.class(),
                    );
                }
            }
            Terminal::Turn {
                handle: None,
                stop_reason,
                answer,
                telemetry,
            } => {
                finish_thought(
                    self.as_ref(),
                    &op,
                    id,
                    stop_reason != "cancelled",
                    Instant::now(),
                );
                let _ = self.write(
                    &ipc::turn_reply(id, None, &stop_reason, &answer, telemetry.as_ref()),
                    op.class(),
                );
            }
            Terminal::Closed => {
                finish_thought(self.as_ref(), &op, id, true, Instant::now());
                let _ = self.write(&ipc::ok(id, json!({})), op.class());
            }
            Terminal::Fault(fault) => {
                finish_thought(
                    self.as_ref(),
                    &op,
                    id,
                    !matches!(fault, Fault::Cancelled),
                    Instant::now(),
                );
                let _ = self.write(&fault_frame(id, &fault), op.class());
            }
        }
        lock(&self.ops).remove(&id);
    }

    /// Streams observations to one subscriber until the connection dies,
    /// the operation is aborted, or the collector drops the stream.
    fn observe(self: Arc<Self>, id: u64, op: Arc<Op>, subscriber: u64, receiver: Receiver<Value>) {
        loop {
            if self.dead.load(Ordering::Acquire) || op.abort.load(Ordering::Acquire) {
                break;
            }
            match receiver.recv_timeout(Duration::from_secs(1)) {
                Ok(value) => {
                    if self.dead.load(Ordering::Acquire) || op.abort.load(Ordering::Acquire) {
                        break;
                    }
                    if self
                        .write(&ipc::observation(id, &value), Class::Observation)
                        .is_err()
                    {
                        break;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        self.shared.collector.unsubscribe(subscriber);
        lock(&self.ops).remove(&id);
    }
}

/// One history read shared by the operator and analyst requests; the
/// flag only selects the projection.
struct HistoryRead {
    cwd: Option<String>,
    workspace: Option<String>,
    source: Option<String>,
    agent: Option<String>,
    controller: Option<String>,
    from: Option<u64>,
    to: Option<u64>,
    cursor: Option<String>,
    limit: Option<u64>,
    analyst: bool,
}

impl HistoryRead {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cwd: Option<String>,
        workspace: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        from: Option<u64>,
        to: Option<u64>,
        cursor: Option<String>,
        limit: Option<u64>,
        analyst: bool,
    ) -> Self {
        Self {
            cwd,
            workspace,
            source,
            agent,
            controller,
            from,
            to,
            cursor,
            limit,
            analyst,
        }
    }
}

/// One events request resolved to its scope, filters and window; the
/// projection is content-free, so no analyst flag exists.
struct EventsRead {
    cwd: Option<PathBuf>,
    workspace: Option<String>,
    from: u64,
    to: Option<u64>,
    source: Option<String>,
    agent: Option<String>,
    controller: Option<String>,
    instance: Option<String>,
    worker: Option<u64>,
    kind: Option<String>,
    limit: u64,
    cursor: Option<String>,
}

/// Unix milliseconds of the request time; the default end of a first
/// events window.
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|span| span.as_secs() as u64 * 1000 + u64::from(span.subsec_millis()))
        .unwrap_or(0)
}

fn request_canonical_cwd(request: &Request) -> Option<PathBuf> {
    let cwd = match request {
        Request::Status { cwd, .. }
        | Request::Spawn { cwd, .. }
        | Request::Send { cwd, .. }
        | Request::Close { cwd, .. } => cwd,
        _ => return None,
    };
    canonical_workspace(Path::new(cwd)).ok()
}

fn parse_line(line: &str) -> Result<(Input, bool), &'static str> {
    let value: Value = serde_json::from_str(line).map_err(|_| "request must be a JSON object")?;
    if value.get("op").and_then(Value::as_str) == Some("spawn") && ipc::repeated_key(line) {
        return Err("a spawn field repeats");
    }
    ipc::parse_with_progress(&value)
}

/// Writes the frame bytes in bounded steps and counts the bytes that
/// reached the stream. A blocked write counts one backpressure event and
/// returns the bytes written so far.
fn counted_write(
    bytes: &[u8],
    writer: &mut UnixStream,
    backpressure: &dyn Fn(),
) -> (usize, io::Result<()>) {
    let mut written = 0usize;
    loop {
        match writer.write(&bytes[written..]) {
            Ok(0) => return (written, Err(io::Error::from(ErrorKind::WriteZero))),
            Ok(count) => {
                written += count;
                if written == bytes.len() {
                    return (written, Ok(()));
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => {
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    backpressure();
                }
                return (written, Err(error));
            }
        }
    }
}

/// Reports the outbound lengths of one frame: workload traffic under its
/// operation, unclassified traffic in the daemon scope, handshake and
/// observation frames counting nothing.
fn report_out(collector: &Collector, class: &Class, written: usize, complete: bool) {
    let (op, key, source, agent, controller) = match class {
        Class::Handshake | Class::Observation => return,
        Class::Unclassified => (Operation::Unclassified, None, None, None, None),
        Class::Workload {
            op,
            key,
            source,
            agent,
            controller,
        } => (
            *op,
            key.as_deref(),
            source.as_deref(),
            agent.as_deref(),
            controller.as_deref(),
        ),
    };
    collector.traffic(
        Link::Ipc,
        Way::Out,
        op,
        key,
        source,
        agent,
        controller,
        Traffic {
            bytes: written as u64,
            frames: u64::from(complete),
        },
    );
}

/// A blocked write counts one IPC backpressure event for workload and
/// unclassified traffic; handshake and observation frames never do.
fn counts_backpressure(class: &Class) -> bool {
    matches!(class, Class::Workload { .. } | Class::Unclassified)
}

fn invalid_workspace(id: u64) -> String {
    ipc::error(
        Some(id),
        "invalid_workspace",
        "the workspace must be an existing directory named by an absolute path",
    )
}

/// A history request named a workspace key the daemon does not know.
fn unknown_workspace(id: u64) -> String {
    ipc::error(
        Some(id),
        "invalid_workspace",
        "the workspace must name a known workspace key",
    )
}

/// Whether a stored spawn workspace and a request workspace name the same
/// directory, symlinks included.
fn same_workspace(stored: &Path, requested: &Path) -> bool {
    // A path that no longer resolves must not adopt: the entry stays for
    // disconnect or expiry to reclaim.
    match (stored.canonicalize(), requested.canonicalize()) {
        (Ok(stored), Ok(requested)) => stored == requested,
        _ => false,
    }
}

fn rejected_action(id: u64, action: &str) -> String {
    ipc::rejected(
        id,
        action,
        "unknown_action",
        &format!("no pending action {action} on operation {id}"),
    )
}

fn fault_frame(id: u64, fault: &Fault) -> String {
    ipc::error(Some(id), fault.code(), &fault.to_string())
}

pub(crate) fn validated_catalog(registry: &Registry) -> Result<Value, String> {
    let value = catalog(registry, None);
    if let Some(error) = catalog_overflow(&value) {
        return Err(error);
    }
    telemetry::export_endpoint(registry.telemetry())?;
    Ok(value)
}

/// The trusted registry's agent catalog with its source names, all in name
/// order. `eligible` repeats the supervisor's own runnable rule so the MCP
/// bridge never repeats the qualification logic. With a fleet scope, only
/// enabled agents the fleet admits survive, and only bindings to sources
/// the fleet admits that pass the same qualified rule; a row without a
/// surviving binding is dropped, and its `eligible` is exactly `true`.
pub(crate) fn catalog(registry: &Registry, fleet: Option<&Fleet>) -> Value {
    let agents = registry
        .agents()
        .filter(|agent| match fleet {
            None => true,
            Some(fleet) => !agent.disabled && fleet.allows_agent(&agent.name),
        })
        .filter_map(|agent| {
            let binds = agent
                .binds
                .iter()
                .filter(|binding| match fleet {
                    None => true,
                    Some(fleet) => {
                        fleet.allows_source(&binding.source)
                            && registry.binding_is_qualified(agent, binding)
                    }
                })
                .map(binding_row)
                .collect::<Vec<_>>();
            if fleet.is_some() && binds.is_empty() {
                return None;
            }
            let eligible = match fleet {
                Some(_) => true,
                None => registry.agent_eligible(agent),
            };
            Some(json!({
                "name": agent.name,
                "description": agent.description,
                "disabled": agent.disabled,
                "readOnly": agent.read_only,
                "eligible": eligible,
                "binds": binds,
            }))
        })
        .collect::<Vec<_>>();
    let sources = registry
        .names()
        .filter(|name| fleet.is_none_or(|fleet| fleet.allows_source(name)))
        .collect::<Vec<_>>();
    json!({ "agents": agents, "sources": sources })
}

/// One `binds` entry of a catalog row: `body` and the sorted `env` names
/// when the binding declares them; values never reach the catalog.
fn binding_row(binding: &Binding) -> Value {
    let set = binding
        .set
        .iter()
        .map(|selection| match &selection.pick {
            Pick::Name(name) => json!({ "id": selection.id, "name": name }),
            Pick::Value(value) => json!({ "id": selection.id, "value": value }),
        })
        .collect::<Vec<_>>();
    let mut row = json!({ "source": binding.source, "set": set });
    if let Some(body) = &binding.body {
        row["body"] = Value::String(body.clone());
    }
    if let Some(env) = &binding.env {
        row["env"] = Value::Array(env.keys().map(|name| Value::String(name.clone())).collect());
    }
    row
}

/// The startup frame-budget guard: the whole catalog reply must fit the
/// largest IPC frame, because the daemon writes it as one frame. The
/// measurement takes the largest possible reply id and drops the framing
/// newline, the way `read_frame` counts a line.
fn catalog_overflow(catalog: &Value) -> Option<String> {
    let bytes = ipc::ok(u64::MAX, catalog.clone()).len() - 1;
    (bytes > ipc::MAX_FRAME).then(|| {
        format!(
            "the agent catalog reply is {bytes} bytes, above the {}-byte IPC frame",
            ipc::MAX_FRAME
        )
    })
}

fn entry_frame(entry: Status) -> Value {
    let mut frame = json!({
        "source": entry.source,
        "state": entry.state,
        "model": entry.model,
        "agent": entry.agent,
        "memoryBytes": entry.memory_bytes,
        "cpuUsec": entry.cpu_usec,
    });
    if let Some(telemetry) = &entry.telemetry {
        frame["turnTelemetry"] = ipc::telemetry_value(telemetry);
    }
    frame
}

/// Forwards turn progress and permission requests to the operation's client.
struct IpcSink {
    connection: Arc<Connection>,
    op: Arc<Op>,
    id: u64,
    progress: bool,
    deadline_passed: bool,
}

impl TurnSink for IpcSink {
    fn started(&mut self, session: &SessionStarted) {
        // Record winning labels before emitting `Started`, so `Started`,
        // `Update`, `Permission`, and terminal frames follow fallback.
        if let Kind::Spawn { controller, .. } = &self.op.kind {
            *lock(&self.op.labels) = (
                self.connection.known_source(session.source),
                session.agent.map(str::to_owned),
                controller.clone(),
            );
        }
        // The record precedes the write so a claim racing the frame finds
        // the announcement.
        let _ = self.op.announced.set(session.handle.to_owned());
        let frame = ipc::session_frame(self.id, session);
        let _ = self.connection.write(&frame, self.op.class());
    }

    fn update(&mut self, update: Update) {
        route_update(
            self.progress,
            update,
            |text| push_thought(&self.connection, &self.op, self.id, &text, Instant::now()),
            |other| {
                flush_thought_now(&self.connection, &self.op, self.id, Instant::now());
                if let Some(frame) = ipc::update(self.id, &other) {
                    let _ = self.connection.write(&frame, self.op.class());
                }
            },
        );
    }

    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        flush_thought_now(&self.connection, &self.op, self.id, Instant::now());
        self.decide(request, cancelled)
    }

    fn permission_expired(&self) -> bool {
        self.deadline_passed
    }
}

impl IpcSink {
    /// Announces the pending action, then waits on the action condvar for the
    /// client's decision, a cancelled turn, a dead connection, or the deadline.
    /// Whichever fires first is recorded as the action's outcome.
    fn decide(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        self.deadline_passed = false;
        let Some(action) = session::random_hex(16) else {
            return request.decline();
        };
        *lock(&self.op.action) = Some(Pending {
            id: action.clone(),
            decision: None,
        });
        let budget = self.connection.shared.live().limits.permission_timeout;
        let frame = ipc::permission(self.id, &action, &request, budget);
        if self.connection.write(&frame, self.op.class()).is_err() {
            let decision = request.decline();
            self.store(&action, &decision);
            return decision;
        }
        let deadline = Instant::now() + budget;
        let mut stored = lock(&self.op.action);
        loop {
            // The client's decision and the deadline fallback land in one
            // section, so exactly one of them wins the action.
            match stored.as_mut() {
                Some(pending) if pending.id == action => {
                    if let Some(decision) = pending.decision.clone() {
                        break decision;
                    }
                    if cancelled()
                        || self.op.abort.load(Ordering::Acquire)
                        || self.connection.dead.load(Ordering::Acquire)
                    {
                        pending.decision = Some(Decision::Cancel);
                        break Decision::Cancel;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        self.deadline_passed = true;
                        let decision = request.decline();
                        pending.decision = Some(decision.clone());
                        break decision;
                    }
                    let wait = (deadline - now).min(PERMISSION_SLICE);
                    let (next, _) = self
                        .op
                        .action_cv
                        .wait_timeout(stored, wait)
                        .unwrap_or_else(PoisonError::into_inner);
                    stored = next;
                }
                _ => break Decision::Cancel,
            }
        }
    }

    /// Records the outcome of an action that never reached the poll loop.
    fn store(&self, action: &str, decision: &Decision) {
        if let Some(pending) = lock(&self.op.action).as_mut()
            && pending.id == action
            && pending.decision.is_none()
        {
            pending.decision = Some(decision.clone());
            self.op.action_cv.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;
    use std::time::Instant;

    #[test]
    fn write_counts_partial_bytes_without_a_frame() {
        let collector = Collector::start(
            session::registry::Telemetry::default(),
            Limits::default(),
            history::History::spawn(None, 0),
            BTreeSet::new(),
            None,
            0,
            session::supervisor::IdentityApproval::default(),
        )
        .expect("the collector starts");
        let (mut mine, theirs) = UnixStream::pair().expect("a socket pair opens");
        mine.set_write_timeout(Some(Duration::from_secs(5)))
            .expect("the write timeout is set");
        let reader = thread::spawn(move || {
            let mut stream = theirs;
            let mut chunk = [0u8; 5];
            let _ = stream.read_exact(&mut chunk);
            thread::sleep(Duration::from_millis(100));
            drop(stream);
        });
        // Larger than the socket buffer, so the write blocks partway.
        let frame = "x".repeat(1 << 19);
        let class = Class::Workload {
            op: Operation::Spawn,
            key: None,
            source: None,
            agent: None,
            controller: None,
        };
        let (written, result) = counted_write(frame.as_bytes(), &mut mine, &|| {});
        assert!(result.is_err(), "the reader closing breaks the write");
        assert!(written > 0);
        assert!(written < frame.len(), "only partial bytes are counted");
        let _ = reader.join();
        // The connection reports exactly these lengths, once, without a frame.
        report_out(&collector, &class, written, false);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(written));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(0));
        report_out(&collector, &class, written, false);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(
            snapshot["traffic"]["ipc"]["out"]["bytes"],
            json!(written * 2),
            "every report adds its bytes"
        );
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(0));
    }

    #[test]
    fn refusals_count_unclassified_only() {
        let collector = Collector::start(
            session::registry::Telemetry::default(),
            Limits::default(),
            history::History::spawn(None, 0),
            BTreeSet::new(),
            None,
            0,
            session::supervisor::IdentityApproval::default(),
        )
        .expect("the collector starts");
        // Initial hello failures stay handshake, and every observation
        // reply, a refusal included, counts nothing.
        for silent in [Class::Handshake, Class::Observation] {
            report_out(&collector, &silent, 40, true);
            let snapshot = collector.snapshot(&Scope::Daemon);
            assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(0));
        }
        // A mid-connection refusal counts in the daemon scope, bytes and
        // one frame, and a later observation refusal adds nothing.
        report_out(&collector, &Class::Unclassified, 40, true);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(40));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(1));
        report_out(&collector, &Class::Observation, 40, true);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(40));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(1));
        assert!(counts_backpressure(&Class::Workload {
            op: Operation::Spawn,
            key: None,
            source: None,
            agent: None,
            controller: None,
        }));
        assert!(counts_backpressure(&Class::Unclassified));
        assert!(!counts_backpressure(&Class::Handshake));
        assert!(!counts_backpressure(&Class::Observation));
    }

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn limits_accept_the_decimal_flags() {
        assert_eq!(limits(&[]).unwrap(), Limits::default());
        let parsed = limits(&args(&[
            "--memory-max-mib",
            "64",
            "--permission-timeout-secs",
            "7",
        ]))
        .unwrap();
        assert_eq!(parsed.memory_max, 64 << 20);
        assert_eq!(parsed.permission_timeout, Duration::from_secs(7));
        let flipped = limits(&args(&[
            "--permission-timeout-secs",
            "1800",
            "--memory-max-mib",
            "16",
        ]))
        .unwrap();
        assert_eq!(flipped.permission_timeout, Duration::from_secs(1800));
        assert_eq!(flipped.memory_max, 16 << 20);
        assert!(
            limits(&args(&["--permission-timeout-secs", "1800"]))
                .unwrap()
                .permission_timeout
                > Instant::now().elapsed()
        );
        for shape in [
            vec!["--memory-max-mib"],
            vec!["--memory-max-mib", "15"],
            vec!["--memory-max-mib", "1048577"],
            vec!["--memory-max-mib", "+16"],
            vec!["--memory-max-mib", "16x"],
            vec!["--memory-max-mib", "16", "--memory-max-mib", "32"],
            vec!["--memory-max-mib", "16", "extra"],
            vec!["--permission-timeout-secs"],
            vec!["--permission-timeout-secs", "0"],
            vec!["--permission-timeout-secs", "1801"],
            vec!["--permission-timeout-secs", "x"],
            vec![
                "--permission-timeout-secs",
                "30",
                "--permission-timeout-secs",
                "60",
            ],
            vec!["--permission-timeout-secs", "30", "--memory-max-mib"],
        ] {
            assert_eq!(
                limits(&args(&shape)),
                Err((2, crate::help::usage_error("daemon"))),
                "shape {shape:?}"
            );
        }
    }

    #[test]
    fn decision_closes_one_pending_action() {
        let mut pending = Some(Pending {
            id: "abc".into(),
            decision: None,
        });
        let accepted = decision(&mut pending, "abc", Decision::Select("allow".into()));
        assert_eq!(accepted, ipc::accepted(3, "abc"));
        let late = decision(&mut pending, "abc", Decision::Cancel);
        assert_eq!(late, rejected_action(3, "abc"));
        let foreign = decision(&mut pending, "xyz", Decision::Cancel);
        assert_eq!(foreign, rejected_action(3, "xyz"));
        let empty = decision(&mut None, "abc", Decision::Cancel);
        assert_eq!(empty, rejected_action(3, "abc"));
    }

    /// The decision gate shared by the reader: a decision is accepted only
    /// while the matching action is still open.
    fn decision(pending: &mut Option<Pending>, action: &str, decision: Decision) -> String {
        match pending.as_mut() {
            Some(slot) if slot.id == action && slot.decision.is_none() => {
                slot.decision = Some(decision);
                ipc::accepted(3, action)
            }
            _ => rejected_action(3, action),
        }
    }

    #[test]
    fn nested_spawn_keeps_its_denial_code() {
        let request = Request::Spawn {
            cwd: ".".into(),
            source: Some("codex".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "reply ok".into(),
        };
        assert_eq!(
            Connection::nested_denial(true, &request),
            Some((
                "nested_spawn",
                "a process inside a broker-owned worker cannot start a session",
            ))
        );
    }

    #[test]
    fn nested_controls_are_denied_with_nested_control() {
        let controls = [
            Request::Interrupt {
                cwd: None,
                worker: 3,
            },
            Request::Kill {
                cwd: None,
                worker: 4,
            },
            Request::Message {
                cwd: None,
                worker: 5,
                prompt: "reply ok".into(),
            },
        ];
        for request in &controls {
            assert_eq!(
                Connection::nested_denial(true, request),
                Some((
                    "nested_control",
                    "a process inside a broker-owned worker cannot control a session",
                )),
                "variant {request:?}"
            );
        }
    }

    #[test]
    fn parent_connections_allow_every_operation() {
        let requests = [
            Request::Spawn {
                cwd: ".".into(),
                source: Some("codex".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "reply ok".into(),
            },
            Request::Agents { fleet: None },
            Request::Interrupt {
                cwd: None,
                worker: 3,
            },
            Request::Kill {
                cwd: None,
                worker: 4,
            },
            Request::Message {
                cwd: None,
                worker: 5,
                prompt: "reply ok".into(),
            },
            Request::Status {
                cwd: ".".into(),
                handle: None,
            },
            Request::Send {
                cwd: ".".into(),
                handle: "h".into(),
                prompt: "reply ok".into(),
            },
            Request::Close {
                cwd: ".".into(),
                handle: "h".into(),
            },
        ];
        for request in &requests {
            assert_eq!(Connection::nested_denial(false, request), None);
        }
    }

    #[test]
    fn handle_addressed_operations_stay_allowed_when_nested() {
        let requests = [
            Request::Status {
                cwd: ".".into(),
                handle: None,
            },
            Request::Agents { fleet: None },
            Request::Send {
                cwd: ".".into(),
                handle: "h".into(),
                prompt: "reply ok".into(),
            },
            Request::Close {
                cwd: ".".into(),
                handle: "h".into(),
            },
        ];
        for request in &requests {
            assert_eq!(Connection::nested_denial(true, request), None);
        }
    }

    /// Loads a registry from `text` in a private directory.
    fn registry_from(text: &str) -> Registry {
        let dir = tempfile::TempDir::new().expect("the temp directory is created");
        let path = dir.path().join("config.toml");
        std::fs::write(&path, text).expect("the registry is written");
        Registry::load(&path, current_uid().expect("the user identity is known"))
            .expect("the registry loads")
    }

    #[test]
    fn catalog_lists_agents_and_sources_in_name_order() {
        let registry = registry_from(
            "[sources.peer]\ncommand = \"peer\"\n\
             [sources.zed]\ncommand = \"zed\"\n\
             [[agent]]\nname = \"aaa\"\ndescription = \"First\"\n\
             [[agent.bind]]\nsource = \"peer\"\n\
             [[agent.bind.set]]\nid = \"role\"\nname = \"Plan\"\n\
             [[agent]]\nname = \"mmm\"\ndescription = \"Off\"\ndisabled = true\n\
             [[agent.bind]]\nsource = \"zed\"\n\
             [[agent.bind.set]]\nid = \"mode\"\nvalue = \"read-only\"\n\
             [[agent]]\nname = \"zzz\"\ndescription = \"Sealed\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"zed\"\n\
             [[agent.bind.set]]\nid = \"mode\"\nvalue = \"read-only\"\n",
        );
        let catalog = catalog(&registry, None);
        let agents = catalog["agents"].as_array().expect("agent rows");
        assert_eq!(
            agents
                .iter()
                .map(|agent| agent["name"].as_str().expect("the name"))
                .collect::<Vec<_>>(),
            ["aaa", "mmm", "zzz"]
        );
        assert_eq!(
            catalog["sources"],
            json!(["agy", "droid", "dsh", "omp", "peer", "zed"])
        );
        let keys: Vec<&str> = agents[0]
            .as_object()
            .expect("the agent row")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "name",
                "description",
                "disabled",
                "readOnly",
                "eligible",
                "binds"
            ]
        );
        assert_eq!(agents[0]["readOnly"], json!(false));
        assert_eq!(agents[0]["eligible"], json!(true));
        assert_eq!(agents[0]["binds"][0]["source"], json!("peer"));
        let set_keys: Vec<&str> = agents[0]["binds"][0]["set"][0]
            .as_object()
            .expect("the selection row")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(set_keys, ["id", "name"]);
        assert_eq!(
            agents[0]["binds"][0]["set"][0],
            json!({"id": "role", "name": "Plan"})
        );
        assert_eq!(agents[1]["disabled"], json!(true));
        assert_eq!(agents[1]["eligible"], json!(false));
        assert_eq!(agents[2]["disabled"], json!(false));
        assert_eq!(
            agents[2]["eligible"],
            json!(false),
            "a read-only binding without a qualified table row is not eligible"
        );
        let set_keys: Vec<&str> = agents[2]["binds"][0]["set"][0]
            .as_object()
            .expect("the selection row")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(set_keys, ["id", "value"]);
    }

    #[test]
    fn catalog_marks_the_qualified_read_only_binding_eligible() {
        let allows_body = session::registry::QUALIFIED_READ_ONLY
            .iter()
            .find(|row| row.source == "codex")
            .expect("codex qualified row")
            .allows_body;
        let registry = registry_from(
            "[sources.codex]\ncommand = \"codex-acp\"\n\
             [fleets.review]\nagents = [\"reviewer\", \"expanded\", \"bad-collab\", \"bad-value\", \"bad-env\"]\nsources = [\"codex\"]\n\
             [[agent]]\nname = \"reviewer\"\ndescription = \"Sealed\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"codex\"\n\
             [[agent.bind.set]]\nid = \"mode\"\nname = \"Read-only\"\n\
             [[agent]]\nname = \"expanded\"\ndescription = \"Expanded\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"codex\"\nbody = \"/roles/reviewer.md\"\n\
             set = [\n  { id = \"mode\", name = \"Read-only\" },\n  { id = \"model\", value = \"gpt-5\" },\n  { id = \"reasoning_effort\", name = \"High\" },\n  { id = \"fast-mode\", value = \"on\" },\n]\n\
             [[agent]]\nname = \"bad-collab\"\ndescription = \"Collab\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"codex\"\n\
             set = [{ id = \"mode\", name = \"Read-only\" }, { id = \"collaboration_mode\", name = \"Plan\" }]\n\
             [[agent]]\nname = \"bad-value\"\ndescription = \"Value\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"codex\"\n\
             set = [{ id = \"mode\", value = \"Read-only\" }]\n\
             [[agent]]\nname = \"bad-env\"\ndescription = \"Env\"\nread_only = true\n\
             [[agent.bind]]\nsource = \"codex\"\n\
             set = [{ id = \"mode\", name = \"Read-only\" }]\n\
             [agent.bind.env]\nEXTRA = \"1\"\n",
        );
        let unscoped = catalog(&registry, None);
        let rows = unscoped["agents"].as_array().expect("agent rows");
        let row = |name: &str| {
            rows.iter()
                .find(|entry| entry["name"] == name)
                .expect("unscoped agent row")
        };
        assert_eq!(row("reviewer")["readOnly"], json!(true));
        assert_eq!(row("reviewer")["eligible"], json!(true));
        assert_eq!(row("expanded")["readOnly"], json!(true));
        assert_eq!(row("expanded")["eligible"], json!(allows_body));
        for bad in ["bad-collab", "bad-value", "bad-env"] {
            assert_eq!(row(bad)["readOnly"], json!(true));
            assert_eq!(row(bad)["eligible"], json!(false), "{bad}");
        }

        let fleet = registry.fleet("review").expect("review fleet");
        let scoped = catalog(&registry, Some(fleet));
        let names: Vec<&str> = scoped["agents"]
            .as_array()
            .expect("scoped rows")
            .iter()
            .map(|entry| entry["name"].as_str().expect("agent name"))
            .collect();
        let expected: Vec<&str> = if allows_body {
            vec!["expanded", "reviewer"]
        } else {
            vec!["reviewer"]
        };
        assert_eq!(names, expected);
    }

    /// The reply payload in the units of the guard and of `read_frame`:
    /// the largest possible reply id, without the framing newline.
    fn measured_of(catalog: &Value) -> usize {
        ipc::ok(u64::MAX, catalog.clone()).len() - 1
    }

    #[test]
    fn catalog_overflow_names_the_frame_budget() {
        let slack = ipc::MAX_FRAME - measured_of(&json!({ "agents": [], "sources": [""] }));
        let exact = json!({ "agents": [], "sources": ["a".repeat(slack)] });
        assert_eq!(measured_of(&exact), ipc::MAX_FRAME);
        assert_eq!(catalog_overflow(&exact), None);
        let mut over = exact.clone();
        over["sources"][0] = json!("a".repeat(slack + 1));
        assert_eq!(measured_of(&over), ipc::MAX_FRAME + 1);
        let message = catalog_overflow(&over).expect("the catalog is over the frame");
        assert!(message.contains("the agent catalog reply is "), "{message}");
        assert!(
            message.contains("above the 1048576-byte IPC frame"),
            "{message}"
        );
        assert!(message.contains("is 1048577 bytes"), "{message}");
    }

    #[test]
    fn catalog_overflow_counts_escaped_bytes() {
        let slack = ipc::MAX_FRAME - measured_of(&json!({ "agents": [], "sources": [""] }));
        // Every backslash serializes as two payload bytes, so the padding
        // that stays inside the budget as `a` crosses it once it needs
        // escaping.
        let pad = slack / 2 + 1;
        let plain = json!({ "agents": [], "sources": ["a".repeat(pad)] });
        assert!(measured_of(&plain) <= ipc::MAX_FRAME);
        assert_eq!(catalog_overflow(&plain), None);
        let escaped = json!({ "agents": [], "sources": ["\\".repeat(pad)] });
        assert!(measured_of(&escaped) > ipc::MAX_FRAME);
        assert!(catalog_overflow(&escaped).is_some());
    }

    #[test]
    fn catalog_overflow_counts_multibyte_characters_as_bytes() {
        let slack = ipc::MAX_FRAME - measured_of(&json!({ "agents": [], "sources": [""] }));
        // One `é` occupies two UTF-8 bytes, so a source whose character
        // count stays under the budget exceeds it in bytes.
        let pad = slack / 2 + 1;
        let multibyte = json!({ "agents": [], "sources": ["é".repeat(pad)] });
        let source = multibyte["sources"][0].as_str().expect("the source");
        assert!(source.chars().count() < slack);
        assert!(measured_of(&multibyte) > ipc::MAX_FRAME);
        assert!(catalog_overflow(&multibyte).is_some());
    }

    #[test]
    fn progress_opt_out_suppresses_all_update_kinds() {
        let mut thoughts = 0;
        let mut others = 0;
        let updates = [
            Update::Thought {
                text: "thinking".into(),
            },
            Update::ToolCall {
                id: "c1".into(),
                title: Some("read".into()),
                kind: None,
                status: Some("in_progress".into()),
            },
            Update::Other {
                kind: "plan".into(),
            },
            Update::Message {
                text: "answer".into(),
            },
        ];
        for update in updates {
            route_update(false, update, |_| thoughts += 1, |_| others += 1);
        }
        assert_eq!((thoughts, others), (0, 0));

        route_update(
            true,
            Update::Thought { text: "a".into() },
            |_| thoughts += 1,
            |_| others += 1,
        );
        route_update(
            true,
            Update::Other {
                kind: "plan".into(),
            },
            |_| thoughts += 1,
            |_| others += 1,
        );
        route_update(
            true,
            Update::Message {
                text: "answer".into(),
            },
            |_| thoughts += 1,
            |_| others += 1,
        );
        assert_eq!((thoughts, others), (1, 1));
    }

    #[test]
    fn thought_leading_edge_coalesces_two_chunks_and_flushes_after_pause() {
        let flusher = ThoughtFlusher::start();
        let slot = ThoughtSlot::new();
        let emitted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let start = Instant::now();

        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            "first",
            start,
            |text| lock(&emitted).push(text.to_owned()),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push(text.to_owned());
                    });
                }
            },
        );
        assert_eq!(*lock(&emitted), vec!["first".to_owned()]);

        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            "second",
            start + Duration::from_millis(5),
            |text| lock(&emitted).push(text.to_owned()),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push(text.to_owned());
                    });
                }
            },
        );
        assert_eq!(*lock(&emitted), vec!["first".to_owned()]);

        let wait_until = Instant::now() + Duration::from_millis(500);
        while lock(&emitted).len() < 2 && Instant::now() < wait_until {
            thread::sleep(Duration::from_millis(10));
        }
        flusher.stop();
        assert_eq!(*lock(&emitted), vec!["first".to_owned(), "second".to_owned()]);
    }

    #[test]
    fn thought_multibyte_split_sync_flush_cancel_and_id_reuse() {
        let flusher = ThoughtFlusher::start();
        let emitted: Arc<Mutex<Vec<(u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let t0 = Instant::now();

        let slot = ThoughtSlot::new();
        let chunk_a = "é".repeat(200);
        let chunk_b = "é".repeat(100);
        push_thought_with(
            &flusher,
            &slot,
            "lead",
            t0,
            |text| lock(&emitted).push((1, text.to_owned())),
            || {},
        );
        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            &chunk_a,
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((1, text.to_owned())),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push((1, text.to_owned()));
                    });
                }
            },
        );
        push_thought_with(
            &flusher,
            &slot,
            &chunk_b,
            t0 + Duration::from_millis(10),
            |text| lock(&emitted).push((1, text.to_owned())),
            || {},
        );
        flush_thought_now_with(&slot, t0 + Duration::from_millis(15), |text| {
            lock(&emitted).push((1, text.to_owned()));
        });
        assert_eq!(
            *lock(&emitted),
            vec![
                (1, "lead".to_owned()),
                (1, chunk_a.clone()),
                (1, chunk_b.clone()),
            ]
        );
        assert!(
            lock(&emitted)
                .iter()
                .all(|(_, s)| s.chars().count() <= ipc::UPDATE_TEXT_CUT)
        );

        let cancelled = ThoughtSlot::new();
        let emitted_cancel = Arc::clone(&emitted);
        let weak_cancel = Arc::downgrade(&cancelled);
        push_thought_with(
            &flusher,
            &cancelled,
            "ok",
            t0,
            |text| lock(&emitted).push((2, text.to_owned())),
            || {},
        );
        push_thought_with(
            &flusher,
            &cancelled,
            "drop-me",
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((2, text.to_owned())),
            move || {
                if let Some(slot) = weak_cancel.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_cancel).push((2, text.to_owned()));
                    });
                }
            },
        );
        finish_thought_with(&cancelled, false, t0 + Duration::from_millis(10), |text| {
            lock(&emitted).push((2, text.to_owned()));
        });

        let old_id7 = ThoughtSlot::new();
        let emitted_old = Arc::clone(&emitted);
        let weak_old = Arc::downgrade(&old_id7);
        push_thought_with(
            &flusher,
            &old_id7,
            "old-lead",
            t0,
            |text| lock(&emitted).push((7, text.to_owned())),
            || {},
        );
        push_thought_with(
            &flusher,
            &old_id7,
            "old-tail",
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((7, text.to_owned())),
            move || {
                if let Some(slot) = weak_old.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_old).push((7, text.to_owned()));
                    });
                }
            },
        );
        finish_thought_with(&old_id7, true, t0 + Duration::from_millis(10), |text| {
            lock(&emitted).push((7, text.to_owned()));
        });
        let new_id7 = ThoughtSlot::new();
        push_thought_with(
            &flusher,
            &new_id7,
            "new-lead",
            t0 + Duration::from_millis(11),
            |text| lock(&emitted).push((7, text.to_owned())),
            || {},
        );

        thread::sleep(Duration::from_millis(220));
        flusher.stop();
        assert_eq!(
            *lock(&emitted),
            vec![
                (1, "lead".to_owned()),
                (1, chunk_a),
                (1, chunk_b),
                (2, "ok".to_owned()),
                (7, "old-lead".to_owned()),
                (7, "old-tail".to_owned()),
                (7, "new-lead".to_owned()),
            ]
        );
    }

    #[test]
    fn parse_line_rejects_escaped_spawn_and_nested_duplicates() {
        let escaped_dup = r#"{"id":1,"\u006fp":"\u0073pawn","cwd":"/tmp","source":"peer","prompt":"hi","prompt":"dup"}"#;
        assert_eq!(parse_line(escaped_dup), Err("a spawn field repeats"));

        let nested_dup = r#"{"id":2,"op":"\u0073pawn","cwd":"/tmp","source":"peer","prompt":"hi","extra":{"a":1,"a":2}}"#;
        assert_eq!(parse_line(nested_dup), Err("a spawn field repeats"));

        let non_spawn_progress = r#"{"id":3,"op":"send","cwd":"/tmp","handle":"h1","prompt":"hi","progress":false}"#;
        let (input, progress) = parse_line(non_spawn_progress).expect("send with progress=false");
        assert!(!progress);
        assert!(matches!(input, Input::Request(3, Request::Send { .. })));

        let status_with_progress = r#"{"id":4,"op":"status","cwd":"/tmp","progress":false}"#;
        assert!(parse_line(status_with_progress).is_err());
    }

    #[test]
    fn unclaimed_reap_tombstone_blocks_adoption_and_retries_after_saturation() {
        let now = Instant::now();
        let mut unclaimed = Unclaimed {
            entries: HashMap::new(),
            pending_reap: VecDeque::new(),
        };
        unclaimed.entries.insert(
            "h1".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 1,
                deadline: now - Duration::from_secs(1),
            }),
        );
        unclaimed.entries.insert(
            "h2".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 2,
                deadline: now + Duration::from_secs(60),
            }),
        );

        let due = unclaimed.take_for_reclaim(|entry| entry.deadline <= now);
        assert_eq!(due, vec!["h1".to_owned()]);
        unclaimed.pending_reap.extend(due);
        assert!(matches!(unclaimed.entries.get("h1"), Some(Claim::Reaped)));

        let raced = unclaimed.take_for_reclaim(|entry| entry.connection == 1);
        assert!(raced.is_empty(), "tombstone must not be re-claimed");

        let mut batch = std::mem::take(&mut unclaimed.pending_reap);
        let handle = batch.pop_front().expect("queued handle");
        batch.push_front(handle);
        for item in batch.into_iter().rev() {
            unclaimed.pending_reap.push_front(item);
        }
        assert_eq!(unclaimed.pending_reap, VecDeque::from(["h1".to_owned()]));
        assert!(matches!(unclaimed.entries.get("h1"), Some(Claim::Reaped)));

        let retry = unclaimed.pending_reap.pop_front().expect("retry handle");
        assert_eq!(retry, "h1");
        if matches!(unclaimed.entries.get(&retry), Some(Claim::Reaped)) {
            unclaimed.entries.remove(&retry);
        }
        assert!(!unclaimed.entries.contains_key("h1"));
        assert!(matches!(unclaimed.entries.get("h2"), Some(Claim::Live(_))));
    }
}

/// The self-pipe that records SIGTERM, SIGINT, and SIGHUP for the listener loop.
static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(-1);
const SIGNAL_TERM: u8 = b'T';
const SIGNAL_HUP: u8 = b'H';

extern "C" fn record_signal(signum: libc::c_int) {
    let fd = SIGNAL_PIPE.load(Ordering::SeqCst);
    if fd >= 0 {
        let byte = if signum == libc::SIGHUP {
            SIGNAL_HUP
        } else {
            SIGNAL_TERM
        };
        unsafe {
            libc::write(fd, std::ptr::addr_of!(byte).cast(), 1);
        }
    }
}

/// Installs the SIGTERM, SIGINT, and SIGHUP self-pipe before the listener loop. The
/// handler is async-signal-safe (one byte into a nonblocking pipe), and both
/// ends are closed on exec, so no child inherits them. Returns the read and
/// write ends.
fn install_signal_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1 as libc::c_int; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let (read_fd, write_fd) = (fds[0], fds[1]);
    SIGNAL_PIPE.store(write_fd, Ordering::SeqCst);
    let handler_fn: extern "C" fn(libc::c_int) = record_signal;
    let handler = libc::sigaction {
        sa_sigaction: handler_fn as usize,
        sa_mask: unsafe { std::mem::zeroed() },
        sa_flags: libc::SA_RESTART,
        sa_restorer: None,
    };
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        if unsafe { libc::sigaction(signal, &handler, std::ptr::null_mut()) } != 0 {
            let error = io::Error::last_os_error();
            SIGNAL_PIPE.store(-1, Ordering::SeqCst);
            unsafe {
                libc::close(write_fd);
                libc::close(read_fd);
            }
            return Err(error);
        }
    }
    Ok(unsafe {
        (
            OwnedFd::from_raw_fd(read_fd),
            OwnedFd::from_raw_fd(write_fd),
        )
    })
}

/// Restores the default disposition, so a fork of a later run is never bound
/// to a handler whose pipe is gone.
fn restore_signal_pipe() {
    let default = libc::sigaction {
        sa_sigaction: libc::SIG_DFL as usize,
        sa_mask: unsafe { std::mem::zeroed() },
        sa_flags: 0,
        sa_restorer: None,
    };
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        unsafe { libc::sigaction(signal, &default, std::ptr::null_mut()) };
    }
    SIGNAL_PIPE.store(-1, Ordering::SeqCst);
}

#[cfg(test)]
mod signal_tests {
    use std::os::fd::AsRawFd;

    /// The process signal path stays a daemon concern: SIGTERM and SIGINT
    /// land on the self-pipe the poll loop watches.
    #[test]
    fn the_self_pipe_records_a_terminating_signal() {
        let (read, write) = super::install_signal_pipe().expect("the self-pipe");
        let _ = unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
        let mut polls = [libc::pollfd {
            fd: read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        }];
        let ready = unsafe { libc::poll(polls.as_mut_ptr(), 1, 5_000) };
        assert_eq!(ready, 1, "the signal reaches the self-pipe");
        let mut byte = [0u8; 1];
        let count = unsafe { libc::read(read.as_raw_fd(), byte.as_mut_ptr().cast(), 1) };
        assert_eq!(count, 1);
        drop(write);
        super::restore_signal_pipe();
    }
}
