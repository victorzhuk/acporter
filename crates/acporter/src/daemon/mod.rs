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
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};
use session::peer;
use session::registry::{Binding, ControllerConfig, Fleet, MeshScope, Pick, Registry};
use session::supervisor::Limits;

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
    let shared = Arc::new(Shared {
        uid,
        base_limits,
        backends,
        reload_lock: Mutex::new(()),
        publish_gate: RwLock::new(()),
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
        thought_flusher: ThoughtFlusher::start(),
        connections: Arc::new(AtomicUsize::new(0)),
        mesh_slots: AtomicUsize::new(0),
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
                    Err(error) => {
                        eprintln!("acporter: reload rejected (kept live config): {error}")
                    }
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
            .is_some_and(|group| shared.backends.owns_worker(&group));
        let live = shared.live();
        // Best-effort host attribution for the board's grouping; it never
        // gates control.
        let controller = credentials.as_ref().and_then(|credentials| {
            peer::controller_name_with(credentials.pid, live.controllers.as_ref())
        });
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
    let stopped = shared.backends.stop(Instant::now() + SHUTDOWN);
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
    backends: Backends,
    reload_lock: Mutex<()>,
    publish_gate: RwLock<()>,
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
            if self.backends.is_stopping() {
                return Err("the daemon is stopping".to_owned());
            }
            self.collector
                .reload(known_sources, approval, limits.clone(), controllers);
            let retired = self.backends.reload(registry, limits);
            *self.live.write().unwrap_or_else(PoisonError::into_inner) = next;
            retired
        };
        drop(reloading);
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
        sa_sigaction: libc::SIG_DFL,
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
