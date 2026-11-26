//! Workspace-bound sessions over supervised workers.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::acp::{AcpError, Agent, TurnSink};
use crate::launch::{self, LaunchError};
use crate::manager::{
    Manager, ManagerError, RECLAIM_LIMIT, UNIT_PREFIX, UNIT_SUFFIX, UnitEvent, UnitPlan,
    read_limit_value, unit_outcome,
};
use crate::registry::{Registry, RegistryError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    pub memory_max: u64,
    pub memory_swap_max: u64,
    pub tasks_max: u64,
    pub max_sessions: usize,
    pub max_pending_starts: usize,
    pub max_connections: usize,
    pub session_idle_ttl: Duration,
    pub connection_idle_ttl: Duration,
    pub start_timeout: Duration,
    pub turn_timeout: Duration,
    pub close_grace: Duration,
    pub stop_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            memory_max: 2 * 1024 * 1024 * 1024,
            memory_swap_max: 0,
            tasks_max: 512,
            max_sessions: 16,
            max_pending_starts: 4,
            max_connections: 64,
            session_idle_ttl: Duration::from_secs(15 * 60),
            connection_idle_ttl: Duration::from_secs(5 * 60),
            start_timeout: Duration::from_secs(60),
            turn_timeout: Duration::from_secs(30 * 60),
            close_grace: Duration::from_secs(2),
            stop_timeout: Duration::from_secs(2),
        }
    }
}

pub type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// Resolves one inherited environment name for a source launch.
pub type Inherited = Arc<dyn Fn(&str) -> Option<OsString> + Send + Sync>;

pub struct Config {
    pub registry: Registry,
    pub limits: Limits,
    pub state_root: PathBuf,
    pub search_path: OsString,
    pub inherited: Inherited,
    pub log: Log,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub source: String,
    pub state: &'static str,
    pub memory_bytes: Option<u64>,
    pub cpu_usec: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Turn {
    pub handle: Option<String>,
    pub stop_reason: String,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Fault {
    #[error("the workspace must be an existing directory named by an absolute path")]
    InvalidWorkspace,
    #[error(transparent)]
    Launch(#[from] LaunchError),
    #[error("the session limit is reached")]
    Capacity,
    #[error("the session is running a turn")]
    Busy,
    #[error("no session matches this handle in the workspace")]
    UnknownHandle,
    #[error("the user manager cannot enforce the session limit: {prerequisite}")]
    Isolation { prerequisite: String },
    #[error("the worker failed before it was ready: {reason}")]
    StartFailed { reason: String },
    #[error("the worker ended: {reason}")]
    WorkerFailed { reason: String },
    #[error("the worker rejected the request: {code} {message}")]
    WorkerRpc { code: i64, message: String },
    #[error("the worker sent an invalid response: {reason}")]
    Protocol { reason: &'static str },
    #[error("the deadline passed")]
    Timeout,
    #[error("the session closed during the turn")]
    Cancelled,
    #[error(transparent)]
    Manager(#[from] ManagerError),
}

impl Fault {
    /// `invalid_workspace`, `launch_failed`, `unknown_source`, `capacity`, `busy`, `unknown_handle`,
    /// `isolation_unavailable`, `start_failed`, `worker_failed`, `worker_error`, `worker_protocol`,
    /// `timeout`, `cancelled`, `manager_unavailable`.
    pub fn code(&self) -> &'static str {
        match self {
            Fault::InvalidWorkspace => "invalid_workspace",
            Fault::Launch(LaunchError::Registry(RegistryError::UnknownSource(_))) => {
                "unknown_source"
            }
            Fault::Launch(_) => "launch_failed",
            Fault::Capacity => "capacity",
            Fault::Busy => "busy",
            Fault::UnknownHandle => "unknown_handle",
            Fault::Isolation { .. } => "isolation_unavailable",
            Fault::StartFailed { .. } => "start_failed",
            Fault::WorkerFailed { .. } => "worker_failed",
            Fault::WorkerRpc { .. } => "worker_error",
            Fault::Protocol { .. } => "worker_protocol",
            Fault::Timeout => "timeout",
            Fault::Cancelled => "cancelled",
            Fault::Manager(_) => "manager_unavailable",
        }
    }
}

enum Phase {
    Starting,
    Idle { since: Instant },
    Busy,
    Closing,
}

/// A failed turn whose fault is known, or one where the worker ended without
/// a response and the cleanup owner supplies the terminal detail.
enum TurnError {
    Fault(Fault),
    Ended,
}

struct Session {
    handle: String,
    unit: String,
    source: String,
    workspace: PathBuf,
    state_dir: PathBuf,
    cgroup: OnceLock<PathBuf>,
    phase: Mutex<Phase>,
    control: Mutex<Option<Arc<Control>>>,
}

impl Session {
    fn is_starting(&self) -> bool {
        matches!(&*lock(&self.phase), Phase::Starting)
    }
}

struct Control {
    agent: Agent,
    acp_session: Mutex<Option<String>>,
    waiter: Mutex<Option<Child>>,
    closing: AtomicBool,
}

pub struct Supervisor {
    manager: Manager,
    registry: Registry,
    limits: Limits,
    state_root: PathBuf,
    search_path: OsString,
    inherited: Inherited,
    log: Log,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn canonical_dir(path: &Path) -> Result<PathBuf, Fault> {
    if !path.is_absolute() {
        return Err(Fault::InvalidWorkspace);
    }
    let real = fs::canonicalize(path).map_err(|_| Fault::InvalidWorkspace)?;
    if !real.is_dir() {
        return Err(Fault::InvalidWorkspace);
    }
    Ok(real)
}

fn random_hex(bytes: usize) -> Result<String, ()> {
    let mut buffer = vec![0u8; bytes];
    getrandom::fill(&mut buffer).map_err(|_| ())?;
    Ok(buffer.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn write_release(child: &mut Child) -> io::Result<()> {
    let stdin = child
        .stdin
        .as_mut()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "the worker stdin is closed"))?;
    stdin.write_all(b"go\n")?;
    stdin.flush()
}

/// Waits up to 2 seconds for the `systemd-run` wrapper, then kills it, so no
/// child of this process stays unreaped.
fn reap_child(child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Ok(None) | Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
        }
    }
}

fn join_waiter(control: &Control) {
    let mut child = lock(&control.waiter).take();
    if let Some(child) = child.as_mut() {
        reap_child(child);
    }
}

/// Reads the first 8 KiB of a terminated manager child's stderr.
///
/// The worker gate holds the source until release, so this text comes from
/// `systemd-run` alone. Source stderr and environment values never reach it.
fn manager_diagnostic(child: &mut Child) -> String {
    let Some(mut stderr) = child.stderr.take() else {
        return String::new();
    };
    let (sender, receiver) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let mut buffer = Vec::new();
        let _ = (&mut stderr).take(8192).read_to_end(&mut buffer);
        let _ = sender.send(String::from_utf8_lossy(&buffer).into_owned());
    });
    receiver
        .recv_timeout(Duration::from_secs(1))
        .unwrap_or_default()
}

/// Keeps a few printable diagnostic lines within a fixed length.
fn sanitize_diagnostic(text: &str) -> String {
    const MAX_LINES: usize = 6;
    const MAX_LINE: usize = 200;
    let mut lines = Vec::new();
    for line in text.lines() {
        let clean: String = line
            .chars()
            .filter(|character| !character.is_control())
            .collect();
        let clean = clean.trim();
        if clean.is_empty() {
            continue;
        }
        lines.push(clean.chars().take(MAX_LINE).collect::<String>());
        if lines.len() == MAX_LINES {
            break;
        }
    }
    lines.join(" | ")
}

fn start_fault(error: AcpError) -> Fault {
    match error {
        AcpError::Timeout => Fault::Timeout,
        error => Fault::StartFailed {
            reason: error.to_string(),
        },
    }
}

fn read_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn cpu_usage(cgroup_dir: &Path) -> Option<u64> {
    let stat = fs::read_to_string(cgroup_dir.join("cpu.stat")).ok()?;
    stat.lines()
        .find_map(|line| line.strip_prefix("usage_usec "))
        .and_then(|value| value.trim().parse().ok())
}

/// The unit cgroup must already enforce the requested limits; anything else
/// means the user manager cannot isolate sessions.
fn verify_limits(cgroup_dir: &Path, limits: &Limits) -> Result<(), String> {
    match read_limit_value(cgroup_dir, "memory.max") {
        Ok(Some(value)) if value == limits.memory_max => {}
        Ok(Some(value)) => {
            return Err(format!(
                "memory.max is {value}, expected {}",
                limits.memory_max
            ));
        }
        _ => return Err("the memory controller is not enabled for the user manager".into()),
    }
    match read_limit_value(cgroup_dir, "pids.max") {
        Ok(Some(value)) if value == limits.tasks_max => {}
        Ok(Some(value)) => {
            return Err(format!(
                "pids.max is {value}, expected {}",
                limits.tasks_max
            ));
        }
        _ => return Err("the task controller is not enabled for the user manager".into()),
    }
    Ok(())
}

impl Supervisor {
    pub fn start(manager: Manager, config: Config) -> Result<Supervisor, Fault> {
        let Config {
            registry,
            limits,
            state_root,
            search_path,
            inherited,
            log,
        } = config;
        let uid = manager.uid();
        match fs::symlink_metadata(&state_root) {
            Ok(meta) => {
                let safe = meta.is_dir() && meta.uid() == uid && meta.mode() & 0o7777 == 0o700;
                if !safe {
                    return Err(Fault::StartFailed {
                        reason: "the state directory must be a 0700 directory owned by this user"
                            .into(),
                    });
                }
            }
            Err(_) => {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&state_root)
                    .map_err(|error| Fault::StartFailed {
                        reason: format!("cannot create the state directory: {error}"),
                    })?;
                fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).map_err(
                    |error| Fault::StartFailed {
                        reason: format!("cannot create the state directory: {error}"),
                    },
                )?;
            }
        }
        let units = manager.owned_units()?;
        for unit in &units {
            manager.stop(unit)?;
            manager.reset_failed(unit);
        }
        let mut directories = 0usize;
        let entries = fs::read_dir(&state_root).map_err(|error| Fault::StartFailed {
            reason: format!("cannot list the state directory: {error}"),
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| Fault::StartFailed {
                reason: format!("cannot inspect {}: {error}", state_root.display()),
            })?;
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            if !Manager::is_unit_id(name) {
                continue;
            }
            let meta = fs::symlink_metadata(entry.path()).map_err(|error| Fault::StartFailed {
                reason: format!("cannot inspect {}: {error}", entry.path().display()),
            })?;
            if !meta.is_dir() || meta.uid() != uid {
                continue;
            }
            if directories == RECLAIM_LIMIT {
                return Err(Fault::StartFailed {
                    reason: format!("more than {RECLAIM_LIMIT} state directories remain"),
                });
            }
            fs::remove_dir_all(entry.path()).map_err(|error| Fault::StartFailed {
                reason: format!("cannot remove {}: {error}", entry.path().display()),
            })?;
            directories += 1;
        }
        (log)(&format!(
            "reclaimed {} worker unit(s) and {directories} state directory(s)",
            units.len()
        ));
        Ok(Supervisor {
            manager,
            registry,
            limits,
            state_root,
            search_path,
            inherited,
            log,
            sessions: Mutex::new(HashMap::new()),
        })
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// The `.service` unit of this daemon when it runs under the user manager.
    pub fn daemon_unit(&self) -> Option<&str> {
        self.manager.daemon_unit()
    }

    pub fn spawn(
        &self,
        sink: &mut dyn TurnSink,
        source: &str,
        workspace: &Path,
        prompt: &str,
    ) -> Result<Turn, Fault> {
        let workspace = canonical_dir(workspace)?;
        {
            let sessions = lock(&self.sessions);
            let starting = sessions.values().filter(|s| s.is_starting()).count();
            if starting >= self.limits.max_pending_starts
                || sessions.len() >= self.limits.max_sessions
            {
                return Err(Fault::Capacity);
            }
        }
        let exe = std::env::current_exe().map_err(|_| Fault::StartFailed {
            reason: "cannot locate the daemon executable".into(),
        })?;
        let missing_random = || Fault::StartFailed {
            reason: "cannot read the system random source".into(),
        };
        let id = random_hex(16).map_err(|_| missing_random())?;
        let handle = random_hex(32).map_err(|_| missing_random())?;
        let unit = format!("{UNIT_PREFIX}{id}{UNIT_SUFFIX}");
        let state_dir = self.state_root.join(&id);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&state_dir)
            .map_err(|error| Fault::StartFailed {
                reason: format!("cannot create the state directory: {error}"),
            })?;
        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).map_err(|error| {
            Fault::StartFailed {
                reason: format!("cannot create the state directory: {error}"),
            }
        })?;
        let command = match launch::command(
            &self.registry,
            source,
            &self.search_path,
            &state_dir,
            |name| (self.inherited)(name),
        ) {
            Ok(command) => command,
            Err(error) => {
                let _ = fs::remove_dir_all(&state_dir);
                return Err(error.into());
            }
        };
        let mut gate_argv = vec![exe.into_os_string(), OsString::from("gate")];
        let mut env = Vec::new();
        for (name, value) in command.get_envs() {
            let Some(value) = value else { continue };
            env.push((name.to_os_string(), value.to_os_string()));
            gate_argv.push(OsString::from("--env"));
            gate_argv.push(name.to_os_string());
        }
        gate_argv.push(OsString::from("--"));
        gate_argv.push(command.get_program().to_os_string());
        gate_argv.extend(command.get_args().map(|arg| arg.to_os_string()));
        let plan = UnitPlan {
            memory_max: self.limits.memory_max,
            memory_swap_max: self.limits.memory_swap_max,
            tasks_max: self.limits.tasks_max,
            stop_timeout: self.limits.stop_timeout,
            bind_to: self.manager.daemon_unit().map(str::to_string),
            workspace: workspace.clone(),
        };
        let session = Arc::new(Session {
            handle: handle.clone(),
            unit: unit.clone(),
            source: source.to_string(),
            workspace: workspace.clone(),
            state_dir: state_dir.clone(),
            cgroup: OnceLock::new(),
            phase: Mutex::new(Phase::Starting),
            control: Mutex::new(None),
        });
        // The publication check repeats the budget check so concurrent
        // spawns cannot exceed either limit.
        let mut capacity = false;
        {
            let mut sessions = lock(&self.sessions);
            let starting = sessions.values().filter(|s| s.is_starting()).count();
            if starting >= self.limits.max_pending_starts
                || sessions.len() >= self.limits.max_sessions
            {
                capacity = true;
            } else {
                sessions.insert(handle.clone(), session.clone());
            }
        }
        if capacity {
            let _ = fs::remove_dir_all(&state_dir);
            return Err(Fault::Capacity);
        }
        let mut child = match self.manager.start(&unit, &gate_argv, &env, &plan) {
            Ok(child) => child,
            Err(error) => {
                self.release(&session);
                return Err(Fault::StartFailed {
                    reason: format!("cannot start {unit}: {error}"),
                });
            }
        };
        let start_deadline = Instant::now() + self.limits.start_timeout;
        let cgroup = match self.manager.wait_active(&unit, start_deadline) {
            Ok(cgroup) => cgroup,
            Err(UnitEvent::Failed) => {
                let info = self.manager.show(&unit).unwrap_or_default();
                reap_child(&mut child);
                let diagnostic = sanitize_diagnostic(&manager_diagnostic(&mut child));
                self.release(&session);
                let mut detail = format!(
                    "worker {unit} start failed (unit {}/{} result {})",
                    info.load, info.active, info.result
                );
                if !diagnostic.is_empty() {
                    detail.push_str(": ");
                    detail.push_str(&diagnostic);
                }
                (self.log)(&detail);
                return Err(Fault::StartFailed {
                    reason: format!("unit {}", info.result),
                });
            }
            Err(UnitEvent::Timeout) => {
                reap_child(&mut child);
                let diagnostic = sanitize_diagnostic(&manager_diagnostic(&mut child));
                self.release(&session);
                if !diagnostic.is_empty() {
                    (self.log)(&format!("worker {unit} start timed out: {diagnostic}"));
                }
                return Err(Fault::Timeout);
            }
        };
        let cgroup_dir = self.manager.cgroup_path(cgroup.to_string_lossy().as_ref());
        if let Err(reason) = verify_limits(&cgroup_dir, &self.limits) {
            self.release(&session);
            reap_child(&mut child);
            return Err(Fault::Isolation {
                prerequisite: reason,
            });
        }
        let _ = session.cgroup.set(cgroup_dir);
        if write_release(&mut child).is_err() {
            self.release(&session);
            reap_child(&mut child);
            return Err(Fault::StartFailed {
                reason: "cannot release the worker gate".into(),
            });
        }
        let agent = match Agent::from_child(&mut child) {
            Ok(agent) => agent,
            Err(error) => {
                self.release(&session);
                reap_child(&mut child);
                return Err(Fault::StartFailed {
                    reason: format!("cannot connect to the worker: {error}"),
                });
            }
        };
        let control = Arc::new(Control {
            agent,
            acp_session: Mutex::new(None),
            waiter: Mutex::new(Some(child)),
            closing: AtomicBool::new(false),
        });
        *lock(&session.control) = Some(control.clone());
        let remaining = || start_deadline.saturating_duration_since(Instant::now());
        if let Err(error) = control.agent.initialize(remaining()) {
            self.release(&session);
            return Err(start_fault(error));
        }
        match control.agent.new_session(&workspace, remaining()) {
            Ok(session_id) => *lock(&control.acp_session) = Some(session_id),
            Err(error) => {
                self.release(&session);
                return Err(start_fault(error));
            }
        }
        (self.log)(&format!(
            "worker {unit} started as {}",
            sanitize_diagnostic(source)
        ));
        *lock(&session.phase) = Phase::Busy;
        match self.run_turn(&control, prompt, sink) {
            Ok(stop_reason) => {
                self.set_idle(&session);
                Ok(Turn {
                    handle: Some(handle),
                    stop_reason,
                })
            }
            // The close that set `closing` owns the cleanup.
            Err(TurnError::Fault(Fault::Cancelled)) => Err(Fault::Cancelled),
            Err(TurnError::Ended) => Err(Fault::WorkerFailed {
                reason: self.release(&session),
            }),
            Err(TurnError::Fault(error)) => {
                self.release(&session);
                Err(error)
            }
        }
    }

    pub fn send(
        &self,
        sink: &mut dyn TurnSink,
        handle: &str,
        workspace: &Path,
        prompt: &str,
    ) -> Result<Turn, Fault> {
        let workspace = canonical_dir(workspace)?;
        let (session, control) = {
            let sessions = lock(&self.sessions);
            let session = sessions
                .get(handle)
                .filter(|session| session.workspace == workspace)
                .cloned()
                .ok_or(Fault::UnknownHandle)?;
            {
                let mut phase = lock(&session.phase);
                match &*phase {
                    Phase::Idle { .. } => *phase = Phase::Busy,
                    Phase::Busy => return Err(Fault::Busy),
                    Phase::Starting | Phase::Closing => return Err(Fault::UnknownHandle),
                }
            }
            let control = lock(&session.control).clone().ok_or(Fault::UnknownHandle)?;
            (session, control)
        };
        match self.run_turn(&control, prompt, sink) {
            Ok(stop_reason) => {
                self.set_idle(&session);
                Ok(Turn {
                    handle: None,
                    stop_reason,
                })
            }
            // The close that set `closing` owns the cleanup.
            Err(TurnError::Fault(Fault::Cancelled)) => Err(Fault::Cancelled),
            Err(TurnError::Fault(error @ Fault::WorkerRpc { .. })) => {
                self.set_idle(&session);
                Err(error)
            }
            Err(TurnError::Ended) => Err(Fault::WorkerFailed {
                reason: self.release(&session),
            }),
            Err(TurnError::Fault(error)) => {
                self.release(&session);
                Err(error)
            }
        }
    }

    pub fn close(&self, handle: &str, workspace: &Path) -> Result<(), Fault> {
        let workspace = canonical_dir(workspace)?;
        let (session, control) = {
            let mut sessions = lock(&self.sessions);
            let session = sessions
                .get(handle)
                .filter(|session| session.workspace == workspace)
                .cloned()
                .ok_or(Fault::UnknownHandle)?;
            // The claim and the `closing` flag land in one section so a turn
            // error can never run its own cleanup.
            *lock(&session.phase) = Phase::Closing;
            let control = lock(&session.control).take();
            if let Some(control) = &control {
                control.closing.store(true, Ordering::Release);
            }
            sessions.remove(&session.handle);
            (session, control)
        };
        self.shutdown(&session, control.as_deref())
            .map(|_| ())
            .map_err(Fault::Manager)
    }

    pub fn status(&self, workspace: &Path, handle: Option<&str>) -> Result<Vec<Status>, Fault> {
        let workspace = canonical_dir(workspace)?;
        let mut rows = Vec::new();
        {
            let sessions = lock(&self.sessions);
            for session in sessions.values() {
                if session.workspace != workspace {
                    continue;
                }
                if let Some(handle) = handle
                    && session.handle != handle
                {
                    continue;
                }
                let state = match &*lock(&session.phase) {
                    Phase::Starting => "starting",
                    Phase::Idle { .. } => "idle",
                    Phase::Busy | Phase::Closing => "busy",
                };
                rows.push((session.source.clone(), state, session.cgroup.get().cloned()));
            }
        }
        if handle.is_some() && rows.is_empty() {
            return Err(Fault::UnknownHandle);
        }
        Ok(rows
            .into_iter()
            .map(|(source, state, cgroup)| {
                let (memory_bytes, cpu_usec) = match cgroup {
                    Some(dir) => (read_u64(&dir.join("memory.current")), cpu_usage(&dir)),
                    None => (None, None),
                };
                Status {
                    source,
                    state,
                    memory_bytes,
                    cpu_usec,
                }
            })
            .collect())
    }

    /// Closes sessions idle for `limits.session_idle_ttl`. Call about once per second.
    pub fn reap(&self) {
        let due: Vec<(Arc<Session>, Option<Arc<Control>>)> = {
            let mut sessions = lock(&self.sessions);
            let now = Instant::now();
            let candidates: Vec<Arc<Session>> = sessions.values().cloned().collect();
            let mut due = Vec::new();
            for session in candidates {
                {
                    let mut phase = lock(&session.phase);
                    let overdue = matches!(
                        &*phase,
                        Phase::Idle { since } if *since + self.limits.session_idle_ttl <= now
                    );
                    if !overdue {
                        continue;
                    }
                    // Claiming under the phase lock keeps reap from closing a
                    // session a concurrent send just turned busy.
                    *phase = Phase::Closing;
                }
                let control = lock(&session.control).take();
                sessions.remove(&session.handle);
                due.push((session.clone(), control));
            }
            due
        };
        for (session, control) in due {
            let _ = self.shutdown(&session, control.as_deref());
        }
    }

    fn run_turn(
        &self,
        control: &Control,
        prompt: &str,
        sink: &mut dyn TurnSink,
    ) -> Result<String, TurnError> {
        let session_id =
            lock(&control.acp_session)
                .clone()
                .ok_or(TurnError::Fault(Fault::Protocol {
                    reason: "session id",
                }))?;
        match control
            .agent
            .prompt(&session_id, prompt, sink, self.limits.turn_timeout, &|| {
                control.closing.load(Ordering::Acquire)
            }) {
            Ok(stop_reason) => Ok(stop_reason),
            Err(AcpError::Timeout) => Err(TurnError::Fault(Fault::Timeout)),
            Err(AcpError::Closed) if control.closing.load(Ordering::Acquire) => {
                Err(TurnError::Fault(Fault::Cancelled))
            }
            // No stop here: the cleanup owner captures the unit outcome, so
            // the OOM result survives without a second stop.
            Err(AcpError::Closed) => Err(TurnError::Ended),
            Err(AcpError::Rpc { code, message }) => {
                Err(TurnError::Fault(Fault::WorkerRpc { code, message }))
            }
            Err(AcpError::Protocol { reason }) => Err(TurnError::Fault(Fault::Protocol { reason })),
            Err(AcpError::Io { .. }) if control.closing.load(Ordering::Acquire) => {
                Err(TurnError::Fault(Fault::Cancelled))
            }
            Err(AcpError::Io { source }) => Err(TurnError::Fault(Fault::WorkerFailed {
                reason: source.to_string(),
            })),
        }
    }

    fn set_idle(&self, session: &Arc<Session>) {
        let mut phase = lock(&session.phase);
        if matches!(&*phase, Phase::Busy) {
            *phase = Phase::Idle {
                since: Instant::now(),
            };
        }
    }

    /// Claims cleanup under the session map lock and returns the outcome the
    /// one authoritative stop captured. A caller that lost the claim to a
    /// concurrent close reports the unit state without stopping it.
    fn release(&self, session: &Arc<Session>) -> String {
        let (claimed, control) = {
            let mut sessions = lock(&self.sessions);
            if sessions.remove(&session.handle).is_none() {
                (false, None)
            } else {
                *lock(&session.phase) = Phase::Closing;
                let control = lock(&session.control).take();
                if let Some(control) = &control {
                    control.closing.store(true, Ordering::Release);
                }
                (true, control)
            }
        };
        if !claimed {
            let info = self.manager.show(&session.unit).unwrap_or_default();
            return unit_outcome(&info);
        }
        match self.shutdown(session, control.as_deref()) {
            Ok(outcome) => outcome,
            Err(error) => error.to_string(),
        }
    }

    fn shutdown(
        &self,
        session: &Session,
        control: Option<&Control>,
    ) -> Result<String, ManagerError> {
        if let Some(control) = control {
            control.closing.store(true, Ordering::Release);
            let session_id = lock(&control.acp_session).clone();
            if let Some(session_id) = session_id {
                control.agent.cancel(&session_id);
            }
            control.agent.close_input();
            if !control.agent.wait_end(self.limits.close_grace) {
                self.log_stop_failure(&session.unit, self.manager.stop(&session.unit));
            }
        } else if let Ok(info) = self.manager.show(&session.unit)
            && matches!(
                info.active.as_str(),
                "active" | "activating" | "deactivating"
            )
        {
            self.log_stop_failure(&session.unit, self.manager.stop(&session.unit));
        }
        let stopped = self.manager.stop(&session.unit);
        let info = self.manager.show(&session.unit).unwrap_or_default();
        if info.active == "failed" {
            self.manager.reset_failed(&session.unit);
        }
        let outcome = unit_outcome(&info);
        (self.log)(&format!("worker {} ended ({outcome})", session.unit));
        if let Some(control) = control {
            join_waiter(control);
        }
        let _ = fs::remove_dir_all(&session.state_dir);
        stopped?;
        Ok(outcome)
    }

    fn log_stop_failure(&self, unit: &str, result: Result<(), ManagerError>) {
        if let Err(error) = result {
            (self.log)(&format!("worker {unit} stop failed ({error})"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, text: &str) {
        fs::write(dir.join(name), text).unwrap();
    }

    #[test]
    fn verify_limits_reports_the_missing_prerequisite() {
        let limits = Limits::default();
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(
            verify_limits(empty.path(), &limits),
            Err("the memory controller is not enabled for the user manager".into())
        );
        let memory_only = tempfile::tempdir().unwrap();
        write(memory_only.path(), "memory.max", "2147483648");
        assert_eq!(
            verify_limits(memory_only.path(), &limits),
            Err("the task controller is not enabled for the user manager".into())
        );
        let unbounded_pids = tempfile::tempdir().unwrap();
        write(unbounded_pids.path(), "memory.max", "2147483648");
        write(unbounded_pids.path(), "pids.max", "max");
        assert_eq!(
            verify_limits(unbounded_pids.path(), &limits),
            Err("the task controller is not enabled for the user manager".into())
        );
        let unbounded_memory = tempfile::tempdir().unwrap();
        write(unbounded_memory.path(), "memory.max", "max");
        assert_eq!(
            verify_limits(unbounded_memory.path(), &limits),
            Err("the memory controller is not enabled for the user manager".into())
        );
        let half_memory = tempfile::tempdir().unwrap();
        write(half_memory.path(), "memory.max", "1073741824");
        assert_eq!(
            verify_limits(half_memory.path(), &limits),
            Err("memory.max is 1073741824, expected 2147483648".into())
        );
        let half_pids = tempfile::tempdir().unwrap();
        write(half_pids.path(), "memory.max", "2147483648");
        write(half_pids.path(), "pids.max", "256");
        assert_eq!(
            verify_limits(half_pids.path(), &limits),
            Err("pids.max is 256, expected 512".into())
        );
        let enforced = tempfile::tempdir().unwrap();
        write(enforced.path(), "memory.max", "2147483648");
        write(enforced.path(), "pids.max", "512");
        assert_eq!(verify_limits(enforced.path(), &limits), Ok(()));
    }

    #[test]
    fn fault_codes_follow_the_wire_names() {
        let unknown = Fault::Launch(LaunchError::Registry(RegistryError::UnknownSource(
            "peer".into(),
        )));
        assert_eq!(unknown.code(), "unknown_source");
        let missing = Fault::Launch(LaunchError::ExecutableNotFound {
            command: "peer".into(),
        });
        assert_eq!(missing.code(), "launch_failed");
    }

    #[test]
    fn relative_workspaces_are_invalid() {
        assert!(matches!(
            canonical_dir(Path::new(".")),
            Err(Fault::InvalidWorkspace)
        ));
        assert!(matches!(
            canonical_dir(Path::new("relative/dir")),
            Err(Fault::InvalidWorkspace)
        ));
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            canonical_dir(dir.path()).unwrap(),
            dir.path().canonicalize().unwrap()
        );
    }

    #[test]
    fn sanitize_diagnostic_keeps_printable_lines() {
        assert_eq!(sanitize_diagnostic("a\nb\x1b[31m"), "a | b[31m");
    }
}
