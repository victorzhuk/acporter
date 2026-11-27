//! The supervised session daemon serving the private socket: one reader
//! thread per connection correlates spawn, send, close and decision frames
//! with per-operation threads, so a blocked reader never blocks a turn and
//! progress frames always reach their caller.

use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use session::acp::{Decision, Permission, TurnSink, Update};
use session::manager::Manager;
use session::peer;
use session::registry::Registry;
use session::supervisor::{Config, Fault, Limits, Status, Supervisor, TurnToken};

use crate::endpoint::{Endpoint, current_uid};
use crate::ipc::{self, FrameReader, Input, Request};

/// Operations one connection may keep in flight.
const MAX_IN_FLIGHT: usize = 64;
/// How long a spawn result stays open for a claim before the daemon closes it.
const CLAIM_TTL: Duration = Duration::from_secs(5);
/// The poll interval of a pending permission decision.
const PERMISSION_TICK: Duration = Duration::from_millis(20);

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let limits = limits(args)?;
    let uid =
        current_uid().map_err(|error| (1, format!("cannot read the user identity: {error}")))?;
    let registry = Registry::load_user(|name| std::env::var_os(name), uid)
        .map_err(|error| (1, error.to_string()))?;
    let endpoint =
        Endpoint::bind(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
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
            observer: session::observe::discard(),
        },
    )
    .map_err(|error| (1, error.to_string()))?;
    if supervisor.daemon_unit().is_none() {
        eprintln!(
            "acporter: the daemon does not run as a systemd user service; worker lifetime is not bound to it"
        );
    }
    let supervisor = Arc::new(supervisor);
    let limits = supervisor.limits().clone();
    let shared = Arc::new(Shared {
        supervisor,
        limits,
        unclaimed: Mutex::new(Unclaimed {
            entries: HashMap::new(),
        }),
        connections: Arc::new(AtomicUsize::new(0)),
        next_connection: AtomicU64::new(1),
    });
    let sweeper = Arc::clone(&shared);
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(1));
            sweeper.expire_unclaimed();
            sweeper.supervisor.reap();
        }
    });

    eprintln!("acporter: listening on {}", endpoint.socket.display());
    for stream in endpoint.listener.incoming() {
        let Ok(stream) = stream else { continue };
        if !endpoint.admits(&stream) {
            continue;
        }
        // Unreadable ancestry is treated as not nested: the guard targets
        // accidental recursion among cooperating same-user programs, and a
        // connection whose cgroup cannot be read is not provably a worker.
        let nested = peer::credentials(&stream)
            .ok()
            .and_then(|credentials| peer::control_group(credentials.pid))
            .is_some_and(|group| shared.supervisor.owns_worker(&group));
        if shared.connections.fetch_add(1, Ordering::SeqCst) >= shared.limits.max_connections {
            shared.connections.fetch_sub(1, Ordering::SeqCst);
            let refusal = ipc::error(None, "busy", "connection limit reached");
            let _ = ipc::write_frame(&stream, &refusal);
            continue;
        }
        let _ = stream.set_read_timeout(Some(shared.limits.connection_idle_ttl));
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
            ops: Mutex::new(HashMap::new()),
            _guard: Guard(Arc::clone(&shared.connections)),
        });
        thread::spawn(move || connection.serve());
    }
    Ok(())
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
            _ => return Err((2, super::USAGE.to_string())),
        };
        if seen[slot] {
            return Err((2, super::USAGE.to_string()));
        }
        seen[slot] = true;
        let Some(value) = rest.get(1).and_then(|value| value.to_str()) else {
            return Err((2, super::USAGE.to_string()));
        };
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err((2, super::USAGE.to_string()));
        }
        let Ok(parsed) = value.parse::<u64>() else {
            return Err((2, super::USAGE.to_string()));
        };
        match slot {
            0 => {
                if !(16..=1_048_576).contains(&parsed) {
                    return Err((2, super::USAGE.to_string()));
                }
                limits.memory_max = parsed << 20;
            }
            _ => {
                if !(1..=1800).contains(&parsed) {
                    return Err((2, super::USAGE.to_string()));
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

/// Daemon-wide state shared by every connection thread and the reaper.
struct Shared {
    supervisor: Arc<Supervisor>,
    limits: Limits,
    /// Spawn results written but not claimed yet, keyed by handle. The
    /// reaper and the connection sweeps close every entry and leave a
    /// tombstone only while their close runs.
    unclaimed: Mutex<Unclaimed>,
    connections: Arc<AtomicUsize>,
    next_connection: AtomicU64,
}

/// The unclaimed spawn results.
struct Unclaimed {
    entries: HashMap<String, Claim>,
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
        let workspace = workspace.canonicalize().unwrap_or(workspace);
        registry.entries.insert(
            handle.to_owned(),
            Claim::Live(Entry {
                workspace,
                connection: connection.id,
                deadline: Instant::now() + CLAIM_TTL,
            }),
        );
        true
    }

    /// A send or close that names a handle adopts it, so the reaper cannot
    /// reclaim a session now in use. The entry only moves for the workspace
    /// that owns the session; a tombstone never moves.
    fn adopt(&self, handle: &str, workspace: &Path) {
        let mut registry = lock(&self.unclaimed);
        let adopted = match registry.entries.get(handle) {
            Some(Claim::Live(entry)) => same_workspace(&entry.workspace, workspace),
            _ => false,
        };
        if adopted {
            registry.entries.remove(handle);
        }
    }

    /// Takes a just-published result back: its terminal frame never reached
    /// the client, so nobody can claim it.
    fn retract(&self, handle: &str) {
        lock(&self.unclaimed).entries.remove(handle);
    }

    /// Closes every unclaimed spawn result of one connection; the claim that
    /// removed an entry first can no longer lose its session to this sweep.
    fn drop_connection(&self, connection: u64) {
        let due: Vec<(String, PathBuf)> = {
            let mut registry = lock(&self.unclaimed);
            let handles: Vec<String> = registry
                .entries
                .iter()
                .filter_map(|(handle, claim)| match claim {
                    Claim::Live(entry) if entry.connection == connection => Some(handle.clone()),
                    _ => None,
                })
                .collect();
            handles
                .into_iter()
                .filter_map(|handle| match registry.entries.remove(&handle) {
                    Some(Claim::Live(entry)) => Some((handle, entry.workspace)),
                    _ => None,
                })
                .collect()
        };
        self.reclaim(due, false);
    }

    /// Closes unclaimed spawn results past their claim deadline.
    fn expire_unclaimed(&self) {
        let now = Instant::now();
        let due: Vec<(String, PathBuf)> = {
            let mut registry = lock(&self.unclaimed);
            let handles: Vec<String> = registry
                .entries
                .iter()
                .filter_map(|(handle, claim)| match claim {
                    Claim::Live(entry) if entry.deadline <= now => Some(handle.clone()),
                    _ => None,
                })
                .collect();
            handles
                .into_iter()
                .filter_map(|handle| match registry.entries.remove(&handle) {
                    Some(Claim::Live(entry)) => {
                        registry.entries.insert(handle.clone(), Claim::Reaped);
                        Some((handle, entry.workspace))
                    }
                    _ => None,
                })
                .collect()
        };
        self.reclaim(due, true);
    }

    /// Closes the sessions of reaped entries outside the registry lock, then
    /// retires their tombstones. While a tombstone stands, a claim fails
    /// instead of adopting a session in teardown.
    fn reclaim(&self, due: Vec<(String, PathBuf)>, announce: bool) {
        for (handle, workspace) in &due {
            let _ = self.supervisor.close(handle, workspace);
            if announce {
                eprintln!("acporter: reclaimed an unclaimed session");
            }
        }
        if due.is_empty() {
            return;
        }
        let mut registry = lock(&self.unclaimed);
        for (handle, _) in &due {
            if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
                registry.entries.remove(handle);
            }
        }
    }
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
    ops: Mutex<HashMap<u64, Arc<Op>>>,
    _guard: Guard,
}

struct Guard(Arc<AtomicUsize>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The correlated work of one operation id.
struct Op {
    kind: Kind,
    workspace: PathBuf,
    /// The operation's cancellation token: the supervisor refuses its
    /// admission or ends exactly its own turn, so a cancel of one
    /// operation never lands on another.
    token: Arc<TurnToken>,
    abort: AtomicBool,
    action: Mutex<Option<Pending>>,
}

enum Kind {
    Spawn { source: String, prompt: String },
    Send { handle: String, prompt: String },
    Close { handle: String },
}

/// The pending permission of one operation: the action id the client answers,
/// and the decision that closes it. Every exit path of the sink stores its
/// outcome here, so a late decision is refused instead of lost.
struct Pending {
    id: String,
    decision: Option<Decision>,
}

impl Op {
    fn new(kind: Kind, workspace: PathBuf) -> Op {
        Op {
            kind,
            workspace,
            token: Arc::new(TurnToken::new()),
            abort: AtomicBool::new(false),
            action: Mutex::new(None),
        }
    }
}

/// The terminal outcome of one operation thread.
enum Terminal {
    Turn {
        handle: Option<String>,
        stop_reason: String,
        answer: String,
    },
    Closed,
    Fault(Fault),
}

impl Connection {
    /// Serializes one frame behind the write timeout. Any failure kills the
    /// connection, so a stalled reader of the client never wedges a turn.
    fn write(&self, frame: &str) -> io::Result<()> {
        if self.dead.load(Ordering::Acquire) {
            return Err(io::Error::from(ErrorKind::BrokenPipe));
        }
        let result = ipc::write_frame(&lock(&self.writer), frame);
        if result.is_err() {
            self.kill();
        }
        result
    }

    fn kill(&self) {
        self.dead.store(true, Ordering::Release);
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    fn refuse(&self, message: &str) {
        let _ = self.write(&ipc::error(None, "invalid_request", message));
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
                Ok(Input::Hello { versions }) if versions.contains(&ipc::REVISION) => {
                    if self.write(&ipc::hello_reply(ipc::REVISION)).is_err() {
                        return self.end();
                    }
                }
                Ok(Input::Hello { .. }) => {
                    let _ = self.write(&ipc::error(
                        None,
                        "unsupported_version",
                        "no shared IPC version; the daemon supports 1",
                    ));
                    self.kill();
                    return self.end();
                }
                Ok(_) => {
                    self.refuse("the first frame must be a hello");
                    return self.end();
                }
                Err(message) => {
                    self.refuse(message);
                    return self.end();
                }
            },
            Ok(None) => return self.end(),
            Err(error) => {
                self.refuse(&error.to_string());
                return self.end();
            }
        }
        loop {
            let line = match reader.read_frame() {
                Ok(Some(line)) => line,
                Ok(None) => return self.end(),
                // A live turn keeps the connection open past the idle timeout.
                Err(error) if error.kind() == ErrorKind::TimedOut => {
                    if lock(&self.ops).is_empty() {
                        return self.end();
                    }
                    continue;
                }
                Err(error) => {
                    self.refuse(&error.to_string());
                    return self.end();
                }
            };
            match parse_line(&line) {
                Ok(Input::Request(id, request)) => self.request(id, request),
                Ok(Input::Decision {
                    id,
                    action,
                    decision,
                }) => self.decision(id, &action, decision),
                Ok(Input::Cancel { id }) => self.cancel(id),
                Ok(Input::Claim { id, cwd, handle }) => {
                    self.claim(id, cwd.as_str(), handle.as_str())
                }
                Ok(Input::Hello { .. }) => {
                    self.refuse("the hello must be the first frame");
                    return self.end();
                }
                Err(message) => {
                    self.refuse(message);
                    return self.end();
                }
            }
        }
    }

    fn request(self: &Arc<Self>, id: u64, request: Request) {
        let (kind, workspace, handle) = match request {
            Request::Spawn { .. } if self.nested => {
                let _ = self.write(&ipc::error(
                    Some(id),
                    "nested_spawn",
                    "a process inside a broker-owned worker cannot start a session",
                ));
                return;
            }
            Request::Status { cwd, handle } => {
                if self.duplicate(id) {
                    return;
                }
                let reply = match self
                    .shared
                    .supervisor
                    .status(Path::new(&cwd), handle.as_deref())
                {
                    Ok(entries) => ipc::ok(
                        id,
                        ipc::status_reply(entries.into_iter().map(entry_frame).collect()),
                    ),
                    Err(fault) => fault_frame(id, &fault),
                };
                let _ = self.write(&reply);
                return;
            }
            Request::Spawn {
                cwd,
                source,
                prompt,
            } => (Kind::Spawn { source, prompt }, PathBuf::from(cwd), None),
            Request::Send {
                cwd,
                handle,
                prompt,
            } => (
                Kind::Send {
                    handle: handle.clone(),
                    prompt,
                },
                PathBuf::from(cwd),
                Some(handle),
            ),
            Request::Close { cwd, handle } => (
                Kind::Close {
                    handle: handle.clone(),
                },
                PathBuf::from(cwd),
                Some(handle),
            ),
        };
        let Some(op) = self.open(id, kind, workspace, handle.as_deref()) else {
            return;
        };
        let connection = Arc::clone(self);
        thread::spawn(move || connection.operate(id, op));
    }

    /// Rejects a duplicate in-flight id before any correlated frame of the
    /// new request can reach the client, and refuses past the in-flight
    /// budget with a terminal error instead of a closed connection.
    fn open(
        &self,
        id: u64,
        kind: Kind,
        workspace: PathBuf,
        handle: Option<&str>,
    ) -> Option<Arc<Op>> {
        {
            let ops = lock(&self.ops);
            if ops.contains_key(&id) {
                drop(ops);
                self.refuse(&format!("id {id} is already in use"));
                return None;
            }
            if ops.len() >= MAX_IN_FLIGHT {
                drop(ops);
                let _ = self.write(&ipc::error(
                    Some(id),
                    "busy",
                    "too many operations on this connection",
                ));
                return None;
            }
        }
        // Before dispatch: the operation may finish while this thread is
        // still inserting, and a finished spawn result must never be
        // reclaimed from its new owner. Adoption stays inside the workspace
        // that owns the session.
        if let Some(handle) = handle {
            self.shared.adopt(handle, &workspace);
        }
        let op = Arc::new(Op::new(kind, workspace));
        lock(&self.ops).insert(id, Arc::clone(&op));
        Some(op)
    }

    fn duplicate(&self, id: u64) -> bool {
        if lock(&self.ops).contains_key(&id) {
            self.refuse(&format!("id {id} is already in use"));
            return true;
        }
        false
    }

    fn claim(&self, id: u64, cwd: &str, handle: &str) {
        if self.duplicate(id) {
            return;
        }
        // Held across the status probe so the reaper cannot reclaim the
        // session between the probe and the removal. A tombstone means the
        // reaper won: the session is in teardown and stays unclaimed.
        let mut registry = lock(&self.shared.unclaimed);
        if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
            drop(registry);
            let _ = self.write(&fault_frame(id, &Fault::UnknownHandle));
            return;
        }
        let reply = match self.shared.supervisor.status(Path::new(cwd), Some(handle)) {
            Ok(_) => {
                registry.entries.remove(handle);
                ipc::ok(id, json!({}))
            }
            Err(fault) => fault_frame(id, &fault),
        };
        drop(registry);
        let _ = self.write(&reply);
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
        match &op.kind {
            Kind::Spawn { .. } => op.abort.store(true, Ordering::Release),
            Kind::Send { handle, .. } => {
                let _ = self
                    .shared
                    .supervisor
                    .cancel_with_token(handle, &op.workspace, &op.token);
            }
            Kind::Close { .. } => {}
        }
    }

    fn decision(&self, id: u64, action: &str, decision: Decision) {
        let reply = {
            let ops = lock(&self.ops);
            match ops.get(&id) {
                Some(op) => {
                    let mut pending = lock(&op.action);
                    match pending.as_mut() {
                        Some(pending) if pending.id == action && pending.decision.is_none() => {
                            pending.decision = Some(decision.clone());
                            ipc::accepted(id, action)
                        }
                        _ => rejected_action(id, action),
                    }
                }
                None => rejected_action(id, action),
            }
        };
        let _ = self.write(&reply);
    }

    /// Ends the connection: marks it dead so no stranded operation can
    /// publish an unclaimed result, aborts its queued spawns and sends, and
    /// closes every spawn result the client never claimed.
    fn end(self: &Arc<Self>) {
        self.kill();
        let ops: Vec<Arc<Op>> = lock(&self.ops).drain().map(|(_, op)| op).collect();
        for op in ops {
            match &op.kind {
                Kind::Spawn { .. } | Kind::Send { .. } => op.abort.store(true, Ordering::Release),
                Kind::Close { .. } => {}
            }
        }
        self.shared.drop_connection(self.id);
    }

    fn operate(self: Arc<Self>, id: u64, op: Arc<Op>) {
        let mut sink = IpcSink {
            connection: Arc::clone(&self),
            op: Arc::clone(&op),
            id,
        };
        let outcome = if op.abort.load(Ordering::Acquire) {
            Terminal::Fault(Fault::Cancelled)
        } else {
            match &op.kind {
                Kind::Spawn { source, prompt } => {
                    let abort = || op.abort.load(Ordering::Acquire);
                    match self.shared.supervisor.spawn(
                        &mut sink,
                        source,
                        &op.workspace,
                        prompt,
                        &abort,
                    ) {
                        Ok(turn) => Terminal::Turn {
                            handle: turn.handle,
                            stop_reason: turn.stop_reason,
                            answer: turn.answer,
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
                        },
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                Kind::Close { handle } => match self.shared.supervisor.close(handle, &op.workspace)
                {
                    Ok(()) => Terminal::Closed,
                    Err(fault) => Terminal::Fault(fault),
                },
            }
        };
        match outcome {
            Terminal::Turn {
                handle: Some(handle),
                stop_reason,
                answer,
            } => {
                // The result is published before the client learns about it:
                // a claim or an EOF that arrives first can no longer find a
                // registry without its entry, and a registration that a
                // closed connection refuses closes the session here.
                let published = self
                    .shared
                    .register(self.as_ref(), &handle, op.workspace.clone());
                if !published {
                    let _ = self.shared.supervisor.close(&handle, &op.workspace);
                } else if self
                    .write(&ipc::turn_reply(id, Some(&handle), &stop_reason, &answer))
                    .is_err()
                {
                    // The client never learned the handle, so nobody can
                    // claim it: the entry goes away with the failed write.
                    self.shared.retract(&handle);
                    let _ = self.shared.supervisor.close(&handle, &op.workspace);
                }
            }
            Terminal::Turn {
                handle: None,
                stop_reason,
                answer,
            } => {
                let _ = self.write(&ipc::turn_reply(id, None, &stop_reason, &answer));
            }
            Terminal::Closed => {
                let _ = self.write(&ipc::ok(id, json!({})));
            }
            Terminal::Fault(fault) => {
                let _ = self.write(&fault_frame(id, &fault));
            }
        }
        lock(&self.ops).remove(&id);
    }
}

fn parse_line(line: &str) -> Result<Input, &'static str> {
    let value: Value = serde_json::from_str(line).map_err(|_| "request must be a JSON object")?;
    ipc::parse(&value)
}

/// Whether a stored spawn workspace and a request workspace name the same
/// directory, symlinks included.
fn same_workspace(stored: &Path, requested: &Path) -> bool {
    if stored == requested {
        return true;
    }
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

fn entry_frame(entry: Status) -> Value {
    json!({
        "source": entry.source,
        "state": entry.state,
        "memoryBytes": entry.memory_bytes,
        "cpuUsec": entry.cpu_usec,
    })
}

/// Forwards turn progress and permission requests to the operation's client.
struct IpcSink {
    connection: Arc<Connection>,
    op: Arc<Op>,
    id: u64,
}

impl TurnSink for IpcSink {
    fn update(&mut self, update: Update) {
        if let Some(frame) = ipc::update(self.id, &update) {
            let _ = self.connection.write(&frame);
        }
    }

    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        self.decide(request, cancelled)
    }
}

impl IpcSink {
    /// Announces the pending action, then polls for the client's decision, a
    /// cancelled turn, a dead connection, or the deadline. Whichever fires
    /// first is recorded as the action's outcome.
    fn decide(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        let Some(action) = session::random_hex(16) else {
            return request.decline();
        };
        *lock(&self.op.action) = Some(Pending {
            id: action.clone(),
            decision: None,
        });
        let budget = self.connection.shared.limits.permission_timeout;
        let frame = ipc::permission(self.id, &action, &request, budget);
        if self.connection.write(&frame).is_err() {
            let decision = request.decline();
            self.store(&action, &decision);
            return decision;
        }
        let deadline = Instant::now() + budget;
        loop {
            // The client's decision and the deadline fallback land in one
            // section, so exactly one of them wins the action.
            let mut stored = lock(&self.op.action);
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
                    if Instant::now() >= deadline {
                        let decision = request.decline();
                        pending.decision = Some(decision.clone());
                        break decision;
                    }
                }
                _ => break Decision::Cancel,
            }
            drop(stored);
            thread::sleep(PERMISSION_TICK);
        }
    }

    /// Records the outcome of an action that never reached the poll loop.
    fn store(&self, action: &str, decision: &Decision) {
        if let Some(pending) = lock(&self.op.action).as_mut()
            && pending.id == action
            && pending.decision.is_none()
        {
            pending.decision = Some(decision.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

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
                Err((2, crate::USAGE.to_string())),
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
}
