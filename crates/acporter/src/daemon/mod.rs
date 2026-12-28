//! The supervised session daemon serving the private socket: one reader
//! thread per connection correlates spawn, send, close and decision frames
//! with per-operation threads, so a blocked reader never blocks a turn and
//! progress frames always reach their caller.

mod acp;
mod backends;
mod connection;
pub(crate) mod omp_mesh;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};
use session::peer;
use session::registry::{Binding, ControllerConfig, Export, Fleet, MeshScope, Pick, Registry};
use session::supervisor::{Fault, Limits};

use crate::endpoint::{Endpoint, current_uid};
use crate::ipc;
use crate::telemetry::{self, Collector, Rejection, history};

use self::backends::Backends;
use self::connection::{Connection, ThoughtFlusher};
use self::omp_mesh::CloseReason;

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
    let fleet_mesh = build_fleet_mesh(&registry);
    let controllers = registry.controllers().cloned();
    let telemetry_settings = registry.telemetry().clone();
    let startup_export = telemetry_settings.export;
    let startup_endpoint = telemetry_settings.endpoint.clone();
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
    endpoint
        .listener
        .set_nonblocking(true)
        .map_err(|error| (1, format!("cannot set the listener non-blocking: {error}")))?;
    let signal_mask = SignalMask::block()
        .map_err(|error| (1, format!("cannot block the managed signals: {error}")))?;
    let signal_pipe = SignalPipe::install()
        .map_err(|error| (1, format!("cannot install the signal handlers: {error}")))?;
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
    );
    let peer_messaging = registry.backends().omp_mesh.enabled;
    let search_path = std::env::var_os("PATH").ok_or_else(|| (1, "PATH is not set".to_string()))?;
    let backends = Backends::start(
        registry,
        limits,
        endpoint.state_root.clone(),
        search_path,
        collector.clone(),
        uid,
    )?;
    let limits = backends.acp.limits();
    let thought_flusher = match ThoughtFlusher::start() {
        Ok(flusher) => flusher,
        Err(error) => {
            drop(endpoint.listener);
            let stopped = backends.stop(Instant::now() + SHUTDOWN);
            collector.stop();
            let _ = std::fs::remove_file(&endpoint.socket);
            drop(signal_pipe);
            return Err(startup_failure(
                format!("cannot start the thought flusher: {error}"),
                stopped,
            ));
        }
    };
    let shared = Arc::new(Shared {
        uid,
        base_limits,
        startup_export,
        startup_endpoint,
        backends,
        reload_lock: Mutex::new(()),
        publish_gate: RwLock::new(()),
        stopping: AtomicBool::new(false),
        live: RwLock::new(Arc::new(LiveConfig {
            limits,
            catalog: unscoped,
            fleets,
            fleet_mesh,
            known_sources,
            controllers,
            peer_messaging,
        })),
        collector,
        thought_flusher,
        connections: Arc::new(AtomicUsize::new(0)),
        mesh_slots: AtomicUsize::new(0),
        next_connection: AtomicU64::new(1),
    });
    let mut readers: Vec<Reader> = Vec::new();
    let mut reload_worker = match ReloadWorker::start({
        let shared = Arc::clone(&shared);
        move || shared.reload()
    }) {
        Ok(worker) => worker,
        Err(error) => {
            drop(endpoint.listener);
            let cleanup = shutdown(&endpoint.socket, &shared, &mut readers, None, None);
            drop(signal_pipe);
            return Err(startup_failure(
                format!("cannot start the reload worker: {error}"),
                cleanup,
            ));
        }
    };
    let sweeper = Arc::clone(&shared);
    let sweeper_stop = Arc::new((Mutex::new(false), Condvar::new()));
    let sweeper_stop_thread = Arc::clone(&sweeper_stop);
    let sweeper_handle = match thread::Builder::new()
        .name("acporter-sweeper".to_owned())
        .spawn(move || {
            let (mutex, cv) = &*sweeper_stop_thread;
            let mut stopped = lock(mutex);
            while !*stopped {
                let (next, _) = cv
                    .wait_timeout(stopped, Duration::from_secs(1))
                    .unwrap_or_else(PoisonError::into_inner);
                stopped = next;
                if *stopped || sweeper.backends.is_stopping() {
                    break;
                }
                drop(stopped);
                sweeper.backends.acp.expire_unclaimed();
                sweeper.backends.acp.reap();
                sweeper.backends.tick_mesh();
                let now = SystemTime::now();
                sweeper.collector.collect_engine_findings();
                let samples = sweeper.backends.sample();
                sweeper.collector.sample(samples, now);
                stopped = lock(mutex);
            }
        }) {
        Ok(handle) => handle,
        Err(error) => {
            drop(endpoint.listener);
            let cleanup = shutdown(
                &endpoint.socket,
                &shared,
                &mut readers,
                Some(&mut reload_worker),
                None,
            );
            drop(signal_pipe);
            return Err(startup_failure(
                format!("cannot start the sweeper: {error}"),
                cleanup,
            ));
        }
    };

    eprintln!("acporter: listening on {}", endpoint.socket.display());
    let mut polls = [
        libc::pollfd {
            fd: endpoint.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: signal_pipe.read_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let ppoll_mask = signal_mask.ppoll_mask();
    loop {
        let ready = unsafe {
            libc::ppoll(
                polls.as_mut_ptr(),
                polls.len() as libc::nfds_t,
                std::ptr::null(),
                ppoll_mask,
            )
        };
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
                reload_worker.request();
            }
            continue;
        }
        if polls[0].revents & (libc::POLLERR | libc::POLLNVAL | libc::POLLHUP) != 0 {
            break;
        }
        if polls[0].revents & libc::POLLIN == 0 {
            continue;
        }
        let (stream, _) = match endpoint.listener.accept() {
            Ok(accepted) => accepted,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(error) => {
                eprintln!("acporter: accepting on the socket failed: {error}");
                break;
            }
        };
        reap_readers(&mut readers);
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
            .is_some_and(|group| shared.backends.owns_worker(&group));
        let live = shared.live();
        // Best-effort host attribution for the board's grouping; it never
        // gates control.
        let controller = credentials.as_ref().and_then(|credentials| {
            peer::controller_name_with(credentials.pid, live.controllers.as_ref())
        });
        if let Err(error) = stream.set_write_timeout(Some(Duration::from_secs(10))) {
            eprintln!("acporter: cannot bound the connection write: {error}");
            continue;
        }
        if shared.connections.fetch_add(1, Ordering::SeqCst) >= live.limits.max_connections {
            shared.connections.fetch_sub(1, Ordering::SeqCst);
            shared.collector.rejection(Rejection::Connections);
            let refusal = ipc::error(None, "busy", "connection limit reached");
            let _ = ipc::write_frame(&stream, &refusal);
            continue;
        }
        let _ = stream.set_read_timeout(Some(live.limits.connection_idle_ttl));
        let Ok(writer) = stream.try_clone() else {
            shared.connections.fetch_sub(1, Ordering::SeqCst);
            continue;
        };
        let caller_pid = credentials.as_ref().map(|credentials| credentials.pid);
        let connection = Connection::new(
            shared.next_connection.fetch_add(1, Ordering::SeqCst),
            Arc::clone(&shared),
            stream,
            writer,
            nested,
            controller,
            caller_pid,
        );
        let weak = Arc::downgrade(&connection);
        let reader = Arc::clone(&connection);
        match thread::Builder::new()
            .name("acporter-conn".to_owned())
            .spawn(move || reader.serve())
        {
            Ok(handle) => readers.push((weak, handle)),
            Err(error) => {
                eprintln!("acporter: cannot start a connection reader: {error}");
                let _ = connection.write(
                    &ipc::error(None, "busy", "the daemon cannot start a connection reader"),
                    connection::Class::Unclassified,
                );
                connection.kill();
            }
        }
    }
    drop(endpoint.listener);
    let stopped = shutdown(
        &endpoint.socket,
        &shared,
        &mut readers,
        Some(&mut reload_worker),
        Some((sweeper_stop.as_ref(), sweeper_handle)),
    );
    drop(signal_pipe);
    stopped.map_err(|error| (1, format!("worker cleanup during shutdown failed: {error}")))
}

type Reader = (Weak<Connection>, thread::JoinHandle<()>);
type Sweeper<'a> = (&'a (Mutex<bool>, Condvar), thread::JoinHandle<()>);

fn reap_readers(readers: &mut Vec<Reader>) {
    let mut index = 0;
    while index < readers.len() {
        if readers[index].1.is_finished() {
            let (_, handle) = readers.swap_remove(index);
            let _ = handle.join();
        } else {
            index += 1;
        }
    }
}

fn shutdown(
    socket: &Path,
    shared: &Shared,
    readers: &mut Vec<Reader>,
    reload_worker: Option<&mut ReloadWorker>,
    sweeper: Option<Sweeper<'_>>,
) -> Result<(), Fault> {
    {
        let _gate = shared
            .publish_gate
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        shared.stopping.store(true, Ordering::Release);
    }
    if let Some(worker) = reload_worker.as_deref() {
        worker.request_stop();
    }
    for (connection, _) in readers.iter() {
        if let Some(connection) = connection.upgrade() {
            connection.kill();
        }
    }
    for (_, handle) in readers.drain(..) {
        let _ = handle.join();
    }
    if let Some((stop, handle)) = sweeper {
        let (mutex, cv) = stop;
        *lock(mutex) = true;
        cv.notify_all();
        let _ = handle.join();
    }
    let stopped = shared.backends.stop(Instant::now() + SHUTDOWN);
    if let Some(worker) = reload_worker {
        worker.join();
    }
    shared.thought_flusher.stop();
    shared.collector.stop();
    let _ = std::fs::remove_file(socket);
    stopped
}

fn startup_failure(message: String, cleanup: Result<(), Fault>) -> (i32, String) {
    match cleanup {
        Ok(()) => (1, message),
        Err(error) => (
            1,
            format!("{message}; worker cleanup during shutdown failed: {error}"),
        ),
    }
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
    fleet_mesh: BTreeMap<String, Option<MeshScope>>,
    known_sources: BTreeSet<String>,
    controllers: Option<ControllerConfig>,
    peer_messaging: bool,
}

fn default_mesh_fleet() -> Fleet {
    Fleet {
        mesh: true,
        mesh_scope: MeshScope::Workspace,
        ..Fleet::DEFAULT
    }
}

fn build_fleets(registry: &Registry) -> BTreeMap<String, Value> {
    let mut fleets = BTreeMap::new();
    fleets.insert(
        "default".to_owned(),
        catalog(registry, Some(&default_mesh_fleet())),
    );
    for (name, fleet) in registry.fleets() {
        fleets.insert(name.to_owned(), catalog(registry, Some(fleet)));
    }
    fleets
}

fn build_fleet_mesh(registry: &Registry) -> BTreeMap<String, Option<MeshScope>> {
    let mut mesh = BTreeMap::new();
    mesh.insert("default".to_owned(), Some(MeshScope::Workspace));
    for (name, fleet) in registry.fleets() {
        mesh.insert(
            name.to_owned(),
            fleet.allows_mesh().then_some(fleet.mesh_scope()),
        );
    }
    mesh
}

/// Daemon-wide state shared by every connection thread and the reaper.
struct Shared {
    uid: u32,
    base_limits: Limits,
    startup_export: Export,
    startup_endpoint: Option<String>,
    backends: Backends,
    reload_lock: Mutex<()>,
    publish_gate: RwLock<()>,
    stopping: AtomicBool,
    live: RwLock<Arc<LiveConfig>>,
    collector: Arc<Collector>,
    thought_flusher: ThoughtFlusher,
    connections: Arc<AtomicUsize>,
    mesh_slots: AtomicUsize,
    next_connection: AtomicU64,
}

impl Shared {
    fn live(&self) -> Arc<LiveConfig> {
        let _gate = self
            .publish_gate
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&self.live.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Captures the published live config and mesh backend under one publish
    /// read guard, so request admission sees a single generation.
    fn snapshot(&self) -> (Arc<LiveConfig>, Option<Arc<omp_mesh::OmpMesh>>) {
        let _gate = self
            .publish_gate
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        (
            Arc::clone(&self.live.read().unwrap_or_else(PoisonError::into_inner)),
            self.backends.mesh(),
        )
    }

    /// Reloads the user registry and drop-ins off-lock, validates the catalog,
    /// and atomically swaps live config, supervisor, and collector together
    /// for future spawns and queries. On error the live configuration stays
    /// untouched.
    fn reload(&self) -> Result<Value, String> {
        let reloading = lock(&self.reload_lock);
        if self.stopping.load(Ordering::Acquire) {
            return Err("the daemon is stopping".to_owned());
        }
        let registry = Registry::load_user(|name| std::env::var_os(name), self.uid)
            .map_err(|error| error.to_string())?;
        let unscoped = validated_catalog(&registry)?;
        let fleets = build_fleets(&registry);
        let fleet_mesh = build_fleet_mesh(&registry);
        let known_sources: BTreeSet<String> = registry.names().map(str::to_owned).collect();
        let controllers = registry.controllers().cloned();
        let approval = session::supervisor::IdentityApproval::from_registry(&registry);
        let mut limits = self.base_limits.clone();
        limits.apply_registry(registry.limits(), registry.budgets());
        let agent_count = registry.agents().count();
        let source_count = known_sources.len();
        let fleet_count = fleets.len();
        let peer_messaging = registry.backends().omp_mesh.enabled;
        let reloaded_export = registry.telemetry().export;
        let reloaded_endpoint = registry.telemetry().endpoint.clone();
        let next = Arc::new(LiveConfig {
            limits: limits.clone(),
            catalog: unscoped,
            fleets,
            fleet_mesh,
            known_sources: known_sources.clone(),
            controllers: controllers.clone(),
            peer_messaging,
        });
        let retired = {
            let _gate = self
                .publish_gate
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if self.stopping.load(Ordering::Acquire) || self.backends.is_stopping() {
                return Err("the daemon is stopping".to_owned());
            }
            self.collector
                .reload(known_sources, approval, limits.clone());
            let retired = self.backends.reload(registry, limits);
            *self.live.write().unwrap_or_else(PoisonError::into_inner) = next;
            retired
        };
        drop(reloading);
        if reloaded_export != self.startup_export || reloaded_endpoint != self.startup_endpoint {
            eprintln!(
                "acporter: telemetry export settings changed; restart required to apply them"
            );
        }
        if let Some(old) = retired {
            old.close(CloseReason::Disabled);
        }
        Ok(json!({
            "reloaded": true,
            "agents": agent_count,
            "sources": source_count,
            "fleets": fleet_count,
        }))
    }
}

pub(crate) fn validated_catalog(registry: &Registry) -> Result<Value, String> {
    let value = catalog(registry, None);
    if let Some(error) = catalog_overflow(&value) {
        return Err(error);
    }
    if let Some(error) = catalog_overflow(&catalog(registry, Some(&default_mesh_fleet()))) {
        return Err(format!("fleet `default`: {error}"));
    }
    for (name, fleet) in registry.fleets() {
        if let Some(error) = catalog_overflow(&catalog(registry, Some(fleet))) {
            return Err(format!("fleet `{name}`: {error}"));
        }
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
    let mut value = json!({ "agents": agents, "sources": sources });
    if registry.backends().omp_mesh.enabled {
        value["peerMessaging"] = Value::Bool(true);
    }
    if let Some(fleet) = fleet.filter(|fleet| fleet.allows_mesh()) {
        value["mesh"] = Value::Bool(true);
        value["meshScope"] = Value::String(
            match fleet.mesh_scope() {
                MeshScope::Workspace => "workspace",
                MeshScope::Subtree => "subtree",
            }
            .to_owned(),
        );
    }
    value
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

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Loads a registry from `text` in a private directory.
    fn registry_from(text: &str) -> Registry {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::TempDir::new().expect("the temp directory is created");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("the temp directory is private");
        let path = dir.path().join("config.toml");
        std::fs::write(&path, text).expect("the registry is written");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("the registry is private");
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

    #[test]
    fn catalog_exposes_live_mesh_and_default_fleet_matches_omitted() {
        let registry = registry_from(
            "[backends.omp-mesh]\nenabled = true\n\
             [fleets.sub]\nmesh = true\nmesh_scope = \"subtree\"\n\
             [fleets.plain]\nmesh = false\n",
        );
        let unscoped = catalog(&registry, None);
        assert_eq!(unscoped["peerMessaging"], json!(true));
        assert!(unscoped.get("mesh").is_none());
        let sub = registry.fleet("sub").expect("sub");
        let scoped = catalog(&registry, Some(sub));
        assert_eq!(scoped["mesh"], json!(true));
        assert_eq!(scoped["meshScope"], json!("subtree"));
        assert_eq!(scoped["peerMessaging"], json!(true));
        let plain = registry.fleet("plain").expect("plain");
        let scoped = catalog(&registry, Some(plain));
        assert!(scoped.get("mesh").is_none());
        assert!(scoped.get("meshScope").is_none());
        assert_eq!(scoped["peerMessaging"], json!(true));
        let fleets = build_fleets(&registry);
        assert_eq!(fleets["default"]["mesh"], json!(true));
        assert_eq!(fleets["default"]["meshScope"], json!("workspace"));
        let mesh = build_fleet_mesh(&registry);
        assert_eq!(mesh["default"], Some(MeshScope::Workspace));
        assert_eq!(mesh["plain"], None);
        assert_eq!(mesh["sub"], Some(MeshScope::Subtree));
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
    fn catalog_overflow_counts_body_padding_at_the_config_caps() {
        const AGENTS: usize = 64;
        // 64 agents with a dsh and a zed binding each: every body backslash
        // serializes as two JSON bytes, so one backslash per binding adds
        // 128 * 2 = 256 payload bytes.
        let build = |padding: usize, suffix: &str| {
            let mut text = String::from("[sources.zed]\ncommand = \"zed\"\n");
            let pad = "\\".repeat(padding);
            for index in 0..AGENTS {
                let description = if index == 0 {
                    format!("agent {index:02}{suffix}")
                } else {
                    format!("agent {index:02}")
                };
                text.push_str(&format!(
                    "[[agent]]\nname = \"agent-{index:02}\"\ndescription = \"{description}\"\n\
                     [[agent.bind]]\nsource = \"dsh\"\nbody = '/dsh-{index:02}{pad}'\n\
                     set = [{{ id = \"role\", value = \"worker\" }}]\n\
                     [[agent.bind]]\nsource = \"zed\"\nbody = '/zed-{index:02}{pad}'\n\
                     set = [{{ id = \"role\", value = \"worker\" }}]\n"
                ));
            }
            text
        };
        let base = measured_of(&catalog(&registry_from(&build(0, "")), None));
        let slack = ipc::MAX_FRAME - base;
        let padding = slack / 256;
        let remainder = slack % 256;
        assert!(padding + "/dsh-00".len() <= 4096);
        assert!(remainder + "agent 00".len() <= 1024);
        let text = build(padding, &"a".repeat(remainder));
        assert!(text.len() <= 1 << 20);
        let registry = registry_from(&text);
        let unscoped = catalog(&registry, None);
        assert_eq!(measured_of(&unscoped), ipc::MAX_FRAME);
        assert_eq!(catalog_overflow(&unscoped), None);
        let scoped = catalog(&registry, Some(&default_mesh_fleet()));
        let rows = scoped["agents"].as_array().expect("scoped agent rows");
        assert_eq!(rows.len(), AGENTS);
        assert!(
            rows.iter()
                .all(|row| row["disabled"] == json!(false) && row["eligible"] == json!(true))
        );
        assert_eq!(scoped["mesh"], json!(true));
        assert_eq!(scoped["meshScope"], json!("workspace"));
        assert!(measured_of(&scoped) > ipc::MAX_FRAME);
        let error = validated_catalog(&registry).expect_err("the default fleet is over budget");
        assert!(error.starts_with("fleet `default`: "), "{error}");
        assert!(
            error.contains("above the 1048576-byte IPC frame"),
            "{error}"
        );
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
}

enum ReloadState {
    Idle,
    Pending,
    Stopping,
}

/// Runs registry reloads off the poll thread, collapsing kicks received while
/// one reload runs into a single queued reload.
struct ReloadWorker {
    state: Arc<(Mutex<ReloadState>, Condvar)>,
    handle: Option<thread::JoinHandle<()>>,
}

impl ReloadWorker {
    fn start<F>(reload: F) -> io::Result<Self>
    where
        F: Fn() -> Result<Value, String> + Send + 'static,
    {
        let state = Arc::new((Mutex::new(ReloadState::Idle), Condvar::new()));
        let worker_state = Arc::clone(&state);
        let handle = thread::Builder::new()
            .name("acporter-reload".to_owned())
            .spawn(move || {
                let (mutex, cv) = &*worker_state;
                let mut state = lock(mutex);
                loop {
                    match *state {
                        ReloadState::Idle => {
                            state = cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                        }
                        ReloadState::Pending => {
                            *state = ReloadState::Idle;
                            drop(state);
                            match reload() {
                                Ok(summary) => {
                                    eprintln!("acporter: reloaded registry ({summary})")
                                }
                                Err(error) => eprintln!(
                                    "acporter: reload rejected (kept live config): {error}"
                                ),
                            }
                            state = lock(mutex);
                        }
                        ReloadState::Stopping => break,
                    }
                }
            })?;
        Ok(Self {
            state,
            handle: Some(handle),
        })
    }

    fn request(&self) {
        let (mutex, cv) = &*self.state;
        let mut state = lock(mutex);
        if let ReloadState::Idle = *state {
            *state = ReloadState::Pending;
            cv.notify_one();
        }
    }

    fn request_stop(&self) {
        let (mutex, cv) = &*self.state;
        *lock(mutex) = ReloadState::Stopping;
        cv.notify_all();
    }

    fn join(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }

    fn stop(&mut self) {
        self.request_stop();
        self.join();
    }
}

impl Drop for ReloadWorker {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The self-pipe that records SIGTERM, SIGINT, and SIGHUP for the listener loop.
static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(-1);
const SIGNAL_TERM: u8 = b'T';
const SIGNAL_HUP: u8 = b'H';
const SIGNALS: [libc::c_int; 3] = [libc::SIGTERM, libc::SIGINT, libc::SIGHUP];

/// Blocks the managed signals on the calling thread and restores the previous
/// mask when dropped. Threads spawned while the guard lives inherit the blocked
/// mask, so only the listener's temporary `ppoll` mask can receive them.
struct SignalMask {
    previous: libc::sigset_t,
    ppoll: libc::sigset_t,
}

impl SignalMask {
    fn block() -> io::Result<Self> {
        let mut set = unsafe { std::mem::zeroed() };
        unsafe {
            libc::sigemptyset(&mut set);
            for signal in SIGNALS {
                libc::sigaddset(&mut set, signal);
            }
        }
        let mut previous = unsafe { std::mem::zeroed() };
        let error = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut previous) };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
        let mut ppoll = previous;
        unsafe {
            for signal in SIGNALS {
                libc::sigdelset(&mut ppoll, signal);
            }
        }
        Ok(Self { previous, ppoll })
    }

    fn ppoll_mask(&self) -> &libc::sigset_t {
        &self.ppoll
    }
}

impl Drop for SignalMask {
    fn drop(&mut self) {
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.previous, std::ptr::null_mut()) };
    }
}

unsafe extern "C" {
    fn __errno_location() -> *mut libc::c_int;
}

extern "C" fn record_signal(signum: libc::c_int) {
    let saved_errno = unsafe { *__errno_location() };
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
    unsafe { *__errno_location() = saved_errno };
}

/// Owns the SIGTERM, SIGINT, and SIGHUP self-pipe and the dispositions it
/// replaced. The handler is async-signal-safe (one byte into a nonblocking
/// pipe), and both ends are closed on exec, so no child inherits them.
struct SignalPipe {
    read: Option<OwnedFd>,
    write: Option<OwnedFd>,
    previous: [Option<(libc::c_int, libc::sigaction)>; 3],
}

impl SignalPipe {
    fn install() -> io::Result<Self> {
        let mut fds = [-1 as libc::c_int; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let (read_fd, write_fd) = (fds[0], fds[1]);
        let read = unsafe { OwnedFd::from_raw_fd(read_fd) };
        let write = unsafe { OwnedFd::from_raw_fd(write_fd) };
        SIGNAL_PIPE.store(write_fd, Ordering::SeqCst);
        let handler_fn: extern "C" fn(libc::c_int) = record_signal;
        let handler = libc::sigaction {
            sa_sigaction: handler_fn as usize,
            sa_mask: unsafe { std::mem::zeroed() },
            sa_flags: libc::SA_RESTART,
            sa_restorer: None,
        };
        let mut pipe = Self {
            read: Some(read),
            write: Some(write),
            previous: [None, None, None],
        };
        for (index, signal) in SIGNALS.into_iter().enumerate() {
            let mut previous = unsafe { std::mem::zeroed() };
            if unsafe { libc::sigaction(signal, &handler, &mut previous) } != 0 {
                let error = io::Error::last_os_error();
                return Err(error);
            }
            pipe.previous[index] = Some((signal, previous));
        }
        Ok(pipe)
    }

    fn read_fd(&self) -> libc::c_int {
        self.read.as_ref().map_or(-1, |fd| fd.as_raw_fd())
    }
}

impl Drop for SignalPipe {
    fn drop(&mut self) {
        for (signal, previous) in self.previous.iter().flatten() {
            unsafe { libc::sigaction(*signal, previous, std::ptr::null_mut()) };
        }
        SIGNAL_PIPE.store(-1, Ordering::SeqCst);
        drop(self.write.take());
        drop(self.read.take());
    }
}

#[cfg(test)]
mod signal_tests {
    use std::io;
    use std::os::fd::AsRawFd;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;

    use super::SIGNALS;

    // Signal dispositions are process-wide, so tests that install handlers run
    // one at a time.
    static SERIAL: Mutex<()> = Mutex::new(());

    fn disposition(signal: libc::c_int) -> libc::sigaction {
        let mut action = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::sigaction(signal, std::ptr::null(), &mut action) },
            0,
            "read the current disposition"
        );
        action
    }

    fn current_mask() -> libc::sigset_t {
        let mut mask = unsafe { std::mem::zeroed() };
        let error =
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, std::ptr::null(), &mut mask) };
        assert_eq!(error, 0, "read the thread signal mask");
        mask
    }

    fn restore_mask(mask: &libc::sigset_t) {
        let error = unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, mask, std::ptr::null_mut()) };
        assert_eq!(error, 0, "restore the thread signal mask");
    }

    fn is_blocked(mask: &libc::sigset_t, signal: libc::c_int) -> bool {
        unsafe { libc::sigismember(mask, signal) == 1 }
    }

    /// The mask guard blocks the managed signals in the calling thread and in
    /// threads it spawns, preserves unrelated bits, and restores the previous
    /// mask when dropped.
    #[test]
    fn the_signal_mask_blocks_spawned_threads_and_restores() {
        use std::sync::mpsc;
        use std::time::Duration;

        let _serial = super::lock(&SERIAL);
        let original = current_mask();
        let mut unrelated = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::sigemptyset(&mut unrelated) }, 0);
        assert_eq!(unsafe { libc::sigaddset(&mut unrelated, libc::SIGUSR1) }, 0);
        let error =
            unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &unrelated, std::ptr::null_mut()) };
        assert_eq!(error, 0, "block an unrelated signal");

        let guard = super::SignalMask::block().expect("the signal mask");
        let active = current_mask();
        for signal in SIGNALS {
            assert!(is_blocked(&active, signal), "signal {signal} is blocked");
        }
        assert!(
            is_blocked(&active, libc::SIGUSR1),
            "unrelated bit stays blocked"
        );
        let ppoll = guard.ppoll_mask();
        for signal in SIGNALS {
            assert!(!is_blocked(ppoll, signal), "ppoll unblocks signal {signal}");
        }
        assert!(
            is_blocked(ppoll, libc::SIGUSR1),
            "ppoll keeps unrelated bits"
        );

        let (sender, receiver) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mask = current_mask();
            let blocked = SIGNALS.map(|signal| is_blocked(&mask, signal));
            let _ = sender.send((blocked, is_blocked(&mask, libc::SIGUSR1)));
        });
        let (blocked, unrelated_blocked) = receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("the worker reports its signal mask");
        assert_eq!(blocked, [true; 3], "workers inherit the blocked signals");
        assert!(unrelated_blocked, "workers inherit unrelated bits");
        worker.join().expect("the worker exits");

        drop(guard);
        let restored = current_mask();
        for signal in SIGNALS {
            assert!(
                !is_blocked(&restored, signal),
                "signal {signal} is restored"
            );
        }
        assert!(
            is_blocked(&restored, libc::SIGUSR1),
            "unrelated bit survives"
        );
        restore_mask(&original);
    }

    /// A managed signal blocked by the guard stays pending until `ppoll` asks
    /// for the temporary mask, then interrupts the wait with EINTR and reaches
    /// the self-pipe handler.
    #[test]
    fn ppoll_delivers_blocked_signals_to_the_waiter() {
        let _serial = super::lock(&SERIAL);
        let guard = super::SignalMask::block().expect("the signal mask");
        let pipe = super::SignalPipe::install().expect("the self-pipe");
        let read_fd = pipe.read_fd();
        let error = unsafe { libc::pthread_kill(libc::pthread_self(), libc::SIGTERM) };
        assert_eq!(error, 0, "queue a managed signal on the waiting thread");
        let mut polls = [libc::pollfd {
            fd: read_fd,
            events: libc::POLLIN,
            revents: 0,
        }];
        let timeout = libc::timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        let ready = unsafe { libc::ppoll(polls.as_mut_ptr(), 1, &timeout, guard.ppoll_mask()) };
        assert_eq!(ready, -1, "the signal interrupts ppoll");
        assert_eq!(
            io::Error::last_os_error().raw_os_error(),
            Some(libc::EINTR),
            "ppoll reports EINTR"
        );
        let mut byte = [0u8; 1];
        let count = unsafe { libc::read(read_fd, byte.as_mut_ptr().cast(), 1) };
        assert_eq!(count, 1, "the handler writes the self-pipe");
        assert_eq!(byte[0], super::SIGNAL_TERM);
        drop(pipe);
        drop(guard);
    }

    /// The process signal path stays a daemon concern: SIGTERM and SIGINT
    /// land on the self-pipe the poll loop watches. Dropping the pipe restores
    /// the replaced dispositions, clears the recorded fd, and closes both ends.
    #[test]
    fn the_self_pipe_records_a_terminating_signal() {
        let _serial = super::lock(&SERIAL);
        let before: Vec<_> = SIGNALS
            .iter()
            .map(|&signal| (signal, disposition(signal)))
            .collect();
        let pipe = super::SignalPipe::install().expect("the self-pipe");
        let read_fd = pipe.read_fd();
        let write_fd = pipe.write.as_ref().expect("the write end").as_raw_fd();
        assert_eq!(super::SIGNAL_PIPE.load(Ordering::SeqCst), write_fd);
        let _ = unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
        let mut polls = [libc::pollfd {
            fd: read_fd,
            events: libc::POLLIN,
            revents: 0,
        }];
        let ready = unsafe { libc::poll(polls.as_mut_ptr(), 1, 5_000) };
        assert_eq!(ready, 1, "the signal reaches the self-pipe");
        let mut byte = [0u8; 1];
        let count = unsafe { libc::read(read_fd, byte.as_mut_ptr().cast(), 1) };
        assert_eq!(count, 1);
        drop(pipe);
        assert_eq!(super::SIGNAL_PIPE.load(Ordering::SeqCst), -1);
        for (signal, action) in before {
            let after = disposition(signal);
            assert_eq!(after.sa_sigaction, action.sa_sigaction);
        }
        for fd in [read_fd, write_fd] {
            assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, -1);
            assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EBADF));
        }
    }

    /// A signal handler must leave the interrupted thread's errno intact, even
    /// when its nonblocking write fails.
    #[test]
    fn the_signal_handler_preserves_errno() {
        let _serial = super::lock(&SERIAL);
        let pipe = super::SignalPipe::install().expect("the self-pipe");
        let write_fd = pipe.write.as_ref().expect("the write end").as_raw_fd();
        let chunk = [0u8; 4096];
        loop {
            let written = unsafe { libc::write(write_fd, chunk.as_ptr().cast(), chunk.len()) };
            if written < 0 {
                assert_eq!(
                    io::Error::last_os_error().raw_os_error(),
                    Some(libc::EAGAIN)
                );
                break;
            }
        }
        let sentinel = libc::E2BIG;
        unsafe { *super::__errno_location() = sentinel };
        super::record_signal(libc::SIGTERM);
        assert_eq!(unsafe { *super::__errno_location() }, sentinel);
        drop(pipe);
    }

    /// Reload kicks received while a reload runs collapse into one queued
    /// reload, and stopping joins the worker.
    #[test]
    fn the_reload_worker_coalesces_kicks_and_stops() {
        use std::sync::{Arc, Condvar};
        use std::time::{Duration, Instant};

        // (entered, finished, permits)
        let probe = Arc::new((Mutex::new((0usize, 0usize, 0usize)), Condvar::new()));
        let worker_probe = Arc::clone(&probe);
        let mut worker = super::ReloadWorker::start(move || {
            let (mutex, cv) = &*worker_probe;
            let mut state = super::lock(mutex);
            state.0 += 1;
            cv.notify_all();
            let deadline = Instant::now() + Duration::from_secs(5);
            while state.2 == 0 {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err("timed out waiting for a reload permit".to_owned());
                }
                state = cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|poison| poison.into_inner())
                    .0;
            }
            state.2 -= 1;
            state.1 += 1;
            cv.notify_all();
            Ok(serde_json::Value::Null)
        })
        .expect("the reload worker");

        let wait_entered = |target: usize| {
            let (mutex, cv) = &*probe;
            let mut state = super::lock(mutex);
            let deadline = Instant::now() + Duration::from_secs(5);
            while state.0 < target {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for reload {target}"
                );
                state = cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|poison| poison.into_inner())
                    .0;
            }
        };
        let wait_finished = |target: usize| {
            let (mutex, cv) = &*probe;
            let mut state = super::lock(mutex);
            let deadline = Instant::now() + Duration::from_secs(5);
            while state.1 < target {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for reload {target}"
                );
                state = cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|poison| poison.into_inner())
                    .0;
            }
        };
        let release = |permits: usize| {
            let (mutex, cv) = &*probe;
            super::lock(mutex).2 += permits;
            cv.notify_all();
        };

        worker.request();
        wait_entered(1);
        for _ in 0..8 {
            worker.request();
        }
        release(1);
        wait_entered(2);
        assert_eq!(super::lock(&probe.0).1, 1, "one queued reload runs");
        release(1);
        wait_finished(2);
        {
            let (mutex, cv) = &*probe;
            let state = super::lock(mutex);
            let (state, _) = cv
                .wait_timeout(state, Duration::from_millis(250))
                .unwrap_or_else(|poison| poison.into_inner());
            assert_eq!(state.0, 2, "kicks coalesced into one queued reload");
        }
        worker.request();
        wait_entered(3);
        assert_eq!(super::lock(&probe.0).1, 2, "the later kick runs next");
        release(1);
        wait_finished(3);
        worker.stop();
    }
}
