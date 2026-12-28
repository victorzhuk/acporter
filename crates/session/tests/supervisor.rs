//! Manager-tier tests for supervised sessions.
//!
//! The target runs without the libtest harness so the supervisor's
//! `current_exe gate` invocation dispatches through the real acporter gate
//! source included below. The scenarios need a reachable user manager and run
//! only when `--ignored` is passed, like a libtest `#[ignore]` run.

#[path = "../../acporter/src/gate.rs"]
mod gate;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use session::acp::{Cost, Decision, Permission, SessionStarted, TurnSink, TurnUsage};
use session::manager::Manager;
use session::observe::{
    self, DeadlinePhase, Exit, Fact, Outcome, PermissionOutcome, ToolKind, ToolStatus,
};
use session::registry::Registry;
use session::supervisor::{
    Config, Fault, Limits, MAX_ANSWER, Spawn, Supervisor, Turn, TurnToken, UsageSource,
};
use tempfile::TempDir;

struct Quiet;

impl TurnSink for Quiet {}

/// Counts the permission requests the client sees and would approve.
struct Approver(usize);

impl TurnSink for Approver {
    fn permission(&mut self, request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        self.0 += 1;
        request
            .options
            .iter()
            .find(|option| option.kind == "allow_once")
            .map(|option| Decision::Select(option.id.clone()))
            .unwrap_or(Decision::Cancel)
    }
}

/// Records the `SessionStarted` report each spawn makes.
#[derive(Default)]
struct StartedSink {
    sessions: Mutex<Vec<(Option<String>, Option<String>)>>,
}

impl TurnSink for StartedSink {
    fn started(&mut self, session: &SessionStarted) {
        self.sessions.lock().unwrap().push((
            session.agent.map(str::to_owned),
            session.model.map(str::to_owned),
        ));
    }
}

impl StartedSink {
    fn models(&self) -> Vec<Option<String>> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .map(|(_, model)| model.clone())
            .collect()
    }
}

fn token() -> Arc<TurnToken> {
    Arc::new(TurnToken::new())
}

struct Bench {
    supervisor: Arc<Supervisor>,
    log: Arc<Mutex<Vec<String>>>,
    state: TempDir,
    manager: Manager,
}

fn source_table(name: &str) -> String {
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acp_peer"));
    format!(
        "[sources.{name}]\ncommand = {:?}\nargs = []\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_START_DELAY_MS\", \"ACP_PEER_META_MODELS\", \"ACP_PEER_MODELS\", \"ACP_PEER_ROLES\", \"ACP_PEER_CONTROLS\", \"ACP_PEER_UNCONFIRMED\", \"ACP_PEER_DEFAULTS\", \"ACP_PEER_OMIT_OPTIONS\", \"ACP_PEER_CONFIG_DELAY_MS\", \"ACP_PEER_PROBE_ALIAS\", \"ACP_PEER_ROTATED_CONTROLS\", \"ACP_PEER_INVALIDATES_EARLIER\", \"ACP_PEER_SYSTEM_PROMPT\", \"ACP_PEER_VERSION\", \"ACP_PEER_INITIALIZE_ERROR\", \"ACP_PEER_SESSION_ERROR\", \"ACP_PEER_TRANSCRIPT\", \"ACP_PEER_PROMPT_ERROR\", \"ACP_PEER_STALL_AFTER_INIT\", \"ACP_PEER_USAGE\", \"ACP_PEER_USAGE_LATER\"]\n",
        peer.display(),
    )
}

fn write_registry(path: &Path, extra: &str) {
    let mut text = source_table("peer");
    text.push_str(&source_table("peer2"));
    text.push_str(&source_table("peer3"));
    text.push_str(
        r#"
[[agent]]
name = "alpha"
description = "Carries one binding environment"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
env = { ACP_PEER_LITERAL = "a b \"c\" $d é" }

[[agent]]
name = "beta"
description = "Carries two binding variables"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
env = { ACP_PEER_LITERAL = "second 'value'", SECOND_PROBE = "2" }
"#,
    );
    text.push_str(extra);
    fs::write(path, text).unwrap();
}

fn setup(limits: Limits, vars: &[(&str, &str)]) -> Bench {
    setup_with(limits, vars, observe::discard(), "")
}

/// `setup` with an extra registry body, typically `[[agent]]` tables.
fn setup_agent(limits: Limits, vars: &[(&str, &str)], extra: &str) -> Bench {
    setup_with(limits, vars, observe::discard(), extra)
}

fn setup_agent_observed(
    limits: Limits,
    vars: &[(&str, &str)],
    extra: &str,
) -> (Bench, Arc<Mutex<Vec<Fact>>>) {
    let facts = Arc::new(Mutex::new(Vec::new()));
    let observer = Arc::new(Recorder {
        facts: Arc::clone(&facts),
    });
    let bench = setup_with(limits, vars, observer, extra);
    (bench, facts)
}

struct Recorder {
    facts: Arc<Mutex<Vec<Fact>>>,
}

impl observe::Observer for Recorder {
    fn fact(&self, fact: Fact) {
        self.facts.lock().unwrap().push(fact);
    }
}

fn setup_observed(limits: Limits, vars: &[(&str, &str)]) -> (Bench, Arc<Mutex<Vec<Fact>>>) {
    let facts = Arc::new(Mutex::new(Vec::new()));
    let observer = Arc::new(Recorder {
        facts: Arc::clone(&facts),
    });
    let bench = setup_with(limits, vars, observer, "");
    (bench, facts)
}

fn setup_with(
    limits: Limits,
    vars: &[(&str, &str)],
    observer: Arc<dyn observe::Observer>,
    extra: &str,
) -> Bench {
    setup_manager(
        limits,
        vars,
        observer,
        extra,
        Manager::connect(|name| std::env::var_os(name)).unwrap(),
    )
}

fn setup_manager(
    limits: Limits,
    vars: &[(&str, &str)],
    observer: Arc<dyn observe::Observer>,
    extra: &str,
    control: Manager,
) -> Bench {
    let registry_home = tempfile::tempdir().unwrap();
    let registry_file = registry_home.path().join("sources.toml");
    write_registry(&registry_file, extra);
    let registry = Registry::load(&registry_file, control.uid()).expect("registry");
    let state = tempfile::tempdir().unwrap();
    fs::set_permissions(state.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let mut map: BTreeMap<String, OsString> = BTreeMap::new();
    map.insert("ACP_PEER_TOKEN".to_string(), OsString::from("t"));
    for (name, value) in vars {
        map.insert(name.to_string(), OsString::from(*value));
    }
    let map = Arc::new(map);
    let inherited = {
        let map = map.clone();
        Arc::new(move |name: &str| map.get(name).cloned().or_else(|| std::env::var_os(name)))
    };
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = {
        let log = log.clone();
        Arc::new(move |line: &str| log.lock().unwrap().push(line.to_string()))
    };
    let supervisor = Supervisor::start(
        control,
        Config {
            registry,
            limits,
            state_root: state.path().to_path_buf(),
            search_path: std::env::var_os("PATH").unwrap_or_default(),
            inherited,
            log: sink,
            observer,
        },
    )
    .expect("supervisor");
    Bench {
        supervisor: Arc::new(supervisor),
        log,
        state,
        manager: Manager::connect(|name| std::env::var_os(name)).unwrap(),
    }
}

fn started_unit(log: &Mutex<Vec<String>>) -> String {
    let lines = log.lock().unwrap();
    lines
        .iter()
        .find_map(|line| {
            let mut words = line.split_whitespace();
            match (words.next(), words.next()) {
                (Some("worker"), Some(unit)) if unit.starts_with("acporter-w-") => {
                    Some(unit.to_string())
                }
                _ => None,
            }
        })
        .expect("worker start log line")
}

/// One `systemctl --user show --value` property of a started unit.
fn systemctl_property(unit: &str, property: &str) -> String {
    let output = Command::new("systemctl")
        .args([
            "--user",
            "show",
            unit,
            &format!("--property={property}"),
            "--value",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "systemctl show {unit} --property={property} failed"
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn wait_until(deadline: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        if condition() {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    condition()
}

fn idle_session_closes_after_its_ttl() {
    let bench = setup(
        Limits {
            session_idle_ttl: Duration::from_millis(200),
            ..Limits::default()
        },
        &[],
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    assert_eq!(turn.stop_reason, "end_turn");
    assert!(turn.handle.is_some());
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].state, "idle");
    assert_eq!(status[0].source, "peer");
    assert_eq!(status[0].model, None);
    let unit = started_unit(&bench.log);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        bench.supervisor.reap();
        if bench.supervisor.status(ws.path(), None).unwrap().is_empty()
            && fs::read_dir(bench.state.path()).unwrap().count() == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the idle session survived 10 seconds"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let info = bench.manager.show(&unit).unwrap();
    assert_eq!(info.active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_confirmed_but_unapproved_model_stays_unpublished() {
    let (bench, facts) =
        setup_observed(Limits::default(), &[("ACP_PEER_META_MODELS", "fast=mini")]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: Some("fast".into()),
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn");
    assert!(spawned.handle.is_some());
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].model, None);
    assert!(
        !facts.lock().unwrap().iter().any(|fact| {
            matches!(fact, Fact::Ready { identity, .. } if identity.model.is_some())
        }),
        "no Ready fact may carry an unapproved model"
    );
}

fn the_approved_multiword_model_publishes() {
    let (bench, facts) = setup_observed(
        Limits::default(),
        &[("ACP_PEER_META_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash")],
    );
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: Some("Gemini 3.8 Flash".into()),
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn");
    assert!(spawned.handle.is_some());
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].model.as_deref(), Some("Gemini 3.8 Flash"));
    assert!(
        facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready { identity, .. } if identity.model.as_deref() == Some("Gemini 3.8 Flash")
        )),
        "expected Ready carrying the approved multiword label"
    );
}

fn start_deadline_fails_and_reclaims() {
    let bench = setup(
        Limits {
            start_timeout: Duration::from_millis(500),
            ..Limits::default()
        },
        &[("ACP_PEER_START_DELAY_MS", "5000")],
    );
    let ws = tempfile::tempdir().unwrap();
    let began = Instant::now();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "spawn took {:?}",
        began.elapsed()
    );
    assert!(
        matches!(&error, Fault::Timeout),
        "expected Timeout, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    let listed = Command::new("systemctl")
        .args([
            "--user",
            "list-units",
            "--all",
            "--plain",
            "--no-legend",
            "--no-pager",
            "acporter-w-*.service",
        ])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&listed.stdout).trim().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn busy_and_capacity_with_small_limits() {
    let bench = setup(
        Limits {
            max_sessions: 1,
            max_pending_starts: 1,
            ..Limits::default()
        },
        &[],
    );
    let ws = tempfile::tempdir().unwrap();
    let first = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = first.handle.expect("handle");
    let worker = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "slow 3000", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the session never turned busy"
    );
    assert!(
        matches!(
            bench
                .supervisor
                .send(&mut Quiet, &handle, ws.path(), "echo", &|| false),
            Err(Fault::Busy)
        ),
        "expected Busy"
    );
    assert!(
        matches!(
            bench.supervisor.spawn(
                &mut Quiet,
                &Spawn::Source {
                    source: "peer".into(),
                    role: None,
                    fleet: None,
                },
                ws.path(),
                "echo",
                &|| false,
                None
            ),
            Err(Fault::Capacity)
        ),
        "expected Capacity"
    );
    let turn = worker.join().expect("turn thread").expect("turn result");
    assert_eq!(turn.stop_reason, "end_turn");
    let again = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "echo", &|| false)
        .expect("send after the turn");
    assert_eq!(again.stop_reason, "end_turn");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

struct GateSink {
    asked: std::sync::mpsc::Sender<()>,
}

impl TurnSink for GateSink {
    fn permission(&mut self, _request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        let _ = self.asked.send(());
        while !cancelled() {
            thread::sleep(Duration::from_millis(5));
        }
        Decision::Cancel
    }
}

fn only_state_dir(bench: &Bench) -> PathBuf {
    let mut entries = fs::read_dir(bench.state.path()).unwrap();
    let entry = entries.next().expect("one worker state directory").unwrap();
    assert!(
        entries.next().is_none(),
        "one worker state directory expected"
    );
    entry.path()
}

fn cancel_races_and_reclaims() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");

    // A cancel during a permission wait declines the request in flight.
    let (asked, asked_recv) = std::sync::mpsc::channel();
    let permission_turn = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            let mut sink = GateSink { asked };
            supervisor.send(&mut sink, &handle, &workspace, "permission", &|| false)
        })
    };
    asked_recv
        .recv_timeout(Duration::from_secs(20))
        .expect("the permission request reached the sink");
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    let turn = permission_turn
        .join()
        .expect("permission turn thread")
        .expect("the cancelled permission turn");
    assert_eq!(turn.stop_reason, "cancelled");
    let written = fs::read_to_string(only_state_dir(&bench).join("permission.txt")).unwrap();
    assert_eq!(written, "cancelled:\n");
    let status = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
    assert_eq!(status[0].state, "idle");

    // Without an answer the cancel releases the session after the grace.
    let linger_turn = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || supervisor.send(&mut Quiet, &handle, &workspace, "linger", &|| false))
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the linger turn never started"
    );
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    let linger = linger_turn.join().expect("linger turn thread");
    assert!(
        matches!(linger, Err(Fault::Cancelled)),
        "expected Cancelled, got {linger:?}"
    );
    let unit = started_unit(&bench.log);
    assert!(
        wait_until(Duration::from_secs(10), || bench
            .supervisor
            .status(ws.path(), None)
            .unwrap()
            .is_empty()),
        "the cancelled session stayed listed"
    );
    let info = bench.manager.show(&unit).unwrap();
    assert_eq!(info.active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);

    // A cancel the worker acknowledges leaves the session idle.
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("respawn");
    let handle = spawned.handle.expect("handle");
    let await_turn = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "await-cancel", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the await-cancel turn never started"
    );
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    let turn = await_turn
        .join()
        .expect("await-cancel turn thread")
        .expect("the acknowledged cancel");
    assert_eq!(turn.stop_reason, "cancelled");
    let status = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
    assert_eq!(status[0].state, "idle");

    // The acknowledged cancel leaves no residue: a cancel on the idle
    // session is a no-op and the next turn runs to its own end instead of
    // inheriting the previous deadline.
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    let next = bench
        .supervisor
        .send(
            &mut Quiet,
            &handle,
            ws.path(),
            "reply after-cancel",
            &|| false,
        )
        .expect("the turn after an acknowledged cancel");
    assert_eq!(next.stop_reason, "end_turn");
    assert_eq!(next.answer, "after-cancel");
    let status = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
    assert_eq!(status[0].state, "idle");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

/// Cancellation ownership is decided at admission, under the phase lock: a
/// token cancelled before admission is refused without starting a turn, a
/// foreign token never reaches the running turn, and the next turn runs on
/// its own token instead of inheriting a cancelled one.
fn cancel_binds_to_the_admitted_token() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    let state_dir = only_state_dir(&bench);

    let queued = token();
    queued.cancel();
    let refused = bench
        .supervisor
        .send_with_token(&mut Quiet, &handle, ws.path(), "echo", &queued, &|| false)
        .unwrap_err();
    assert!(
        matches!(refused, Fault::Cancelled),
        "expected Cancelled, got {refused}"
    );
    let prompts = fs::read_to_string(state_dir.join("prompts.log")).unwrap();
    assert_eq!(
        prompts.lines().count(),
        1,
        "the refused turn reached the worker: {prompts:?}"
    );
    let status = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
    assert_eq!(status[0].state, "idle");

    let owner = token();
    let owner_turn = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        let owner = Arc::clone(&owner);
        thread::spawn(move || {
            supervisor.send_with_token(
                &mut Quiet,
                &handle,
                &workspace,
                "slow 3000",
                &owner,
                &|| false,
            )
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the owner turn never turned busy"
    );
    bench
        .supervisor
        .cancel_with_token(&handle, ws.path(), &token())
        .expect("the foreign cancel is accepted");
    let turn = owner_turn
        .join()
        .expect("owner turn thread")
        .expect("the owner turn survives a foreign cancel");
    assert_eq!(turn.stop_reason, "end_turn");

    let refused = bench
        .supervisor
        .send_with_token(&mut Quiet, &handle, ws.path(), "echo", &queued, &|| false)
        .unwrap_err();
    assert!(
        matches!(refused, Fault::Cancelled),
        "the stale token lost its cancel: {refused:?}"
    );
    let next = bench
        .supervisor
        .send_with_token(&mut Quiet, &handle, ws.path(), "echo", &token(), &|| false)
        .expect("the turn after the cancels");
    assert_eq!(next.stop_reason, "end_turn");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn answer_budget_terminates_the_turn() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let at_limit = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "answer 131072",
            &|| false,
            None,
        )
        .expect("spawn at the budget");
    assert_eq!(at_limit.stop_reason, "end_turn");
    assert_eq!(at_limit.answer.len(), MAX_ANSWER);
    let handle = at_limit.handle.expect("handle");
    let status = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
    assert_eq!(status[0].state, "idle");
    bench.supervisor.close(&handle, ws.path()).expect("close");

    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "answer 1048576",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::OutputLimit),
        "expected OutputLimit, got {error}"
    );
    assert!(
        wait_until(Duration::from_secs(10), || bench
            .supervisor
            .status(ws.path(), None)
            .unwrap()
            .is_empty()),
        "the over-budget session stayed listed"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

struct AllowSink;

impl TurnSink for AllowSink {
    fn permission(&mut self, _request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        Decision::Select("allow".to_string())
    }
}

struct ExpireSink(bool);

impl TurnSink for ExpireSink {
    fn permission(&mut self, _request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        thread::sleep(Duration::from_millis(50));
        Decision::Select("allow".to_string())
    }

    fn permission_expired(&self) -> bool {
        self.0
    }
}

/// Selects the first `reject_once` option the request carries.
struct RejectSink;

impl TurnSink for RejectSink {
    fn permission(&mut self, request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        request
            .options
            .iter()
            .find(|option| option.kind == "reject_once")
            .map(|option| Decision::Select(option.id.clone()))
            .expect("the peer advertises a reject option")
    }
}

/// Selects an option id the request never carried.
struct UnknownSink;

impl TurnSink for UnknownSink {
    fn permission(&mut self, _request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        Decision::Select("no-such-option".to_string())
    }
}

/// Cancels the request without selecting an option.
struct CancelSink;

impl TurnSink for CancelSink {
    fn permission(&mut self, _request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        Decision::Cancel
    }
}

fn lifecycle(facts: &Mutex<Vec<Fact>>, from: usize) -> Vec<Fact> {
    facts.lock().unwrap()[from..]
        .iter()
        .filter(|fact| {
            !matches!(
                fact,
                Fact::Transfer { .. } | Fact::Backpressure { .. } | Fact::Activity { .. }
            )
        })
        .cloned()
        .collect()
}

fn turn_ends(facts: &Mutex<Vec<Fact>>, from: usize) -> Vec<(u64, u64, Outcome)> {
    facts.lock().unwrap()[from..]
        .iter()
        .filter_map(|fact| match fact {
            Fact::TurnEnded {
                turn,
                answer_bytes,
                outcome,
                ..
            } => Some((*turn, *answer_bytes, *outcome)),
            _ => None,
        })
        .collect()
}

fn closed_workers(facts: &Mutex<Vec<Fact>>, from: usize) -> Vec<u64> {
    facts.lock().unwrap()[from..]
        .iter()
        .filter_map(|fact| match fact {
            Fact::Closed { worker, .. } => Some(*worker),
            _ => None,
        })
        .collect()
}

/// Asserts one warm permission turn: turn identity on every permission
/// fact and the expected decision class.
fn assert_permission(
    facts: &Mutex<Vec<Fact>>,
    from: usize,
    turn: u64,
    expected: PermissionOutcome,
) {
    let events = lifecycle(facts, from);
    assert!(
        matches!(&events[0], Fact::TurnBegan { turn: found, warm: true, .. } if *found == turn),
        "{:?}",
        events.first()
    );
    assert!(
        matches!(&events[1], Fact::PermissionBegan { turn: found, .. } if *found == turn),
        "{:?}",
        events.get(1)
    );
    let ended = events
        .iter()
        .find_map(|fact| match fact {
            Fact::PermissionEnded { turn, outcome, .. } => Some((*turn, *outcome)),
            _ => None,
        })
        .expect("the turn recorded PermissionEnded");
    assert_eq!(ended.0, turn, "{events:?}");
    assert_eq!(ended.1, expected, "{events:?}");
    assert!(
        matches!(
            events.last(),
            Some(Fact::TurnEnded { turn: found, .. }) if *found == turn
        ),
        "{:?}",
        events.last()
    );
}

fn facts_follow_one_turn() {
    let (bench, facts) = setup_observed(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let canonical = ws.path().canonicalize().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    let cold = lifecycle(&facts, 0);
    let mut steps = cold.iter();
    assert!(
        matches!(steps.next(), Some(Fact::Starting { source, workspace, .. }) if source == "peer" && workspace == &canonical),
        "unexpected Starting: {cold:?}"
    );
    let ready = steps.next();
    assert!(
        matches!(ready, Some(Fact::Ready { elapsed, .. }) if *elapsed <= Duration::from_secs(20)),
        "unexpected Ready: {cold:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::TurnBegan { turn: 1, warm: false, prompt_bytes, .. })
                if *prompt_bytes == "notify".len() as u64
        ),
        "expected a cold TurnBegan"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::FirstAnswer { turn: 1, elapsed, .. }) if !elapsed.is_zero()
        ),
        "expected FirstAnswer"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::ToolCall {
                turn: 1,
                key: 1,
                kind: ToolKind::Execute,
                status: ToolStatus::Pending,
                ..
            })
        ),
        "expected the pending tool call"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::ToolCall {
                turn: 1,
                key: 1,
                status: ToolStatus::Completed,
                ..
            })
        ),
        "expected the completed tool call: {cold:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::TurnEnded {
                turn: 1,
                outcome: Outcome::EndTurn,
                answer_bytes,
                ..
            }) if *answer_bytes == "hello world".len() as u64
        ),
        "expected TurnEnded EndTurn"
    );
    assert!(steps.next().is_none(), "unexpected extra facts: {cold:?}");

    let warm = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "slow 50", &|| false)
        .expect("slow turn");
    let warm_facts = lifecycle(&facts, warm);
    assert_eq!(warm_facts.len(), 2, "the warm turn emitted {warm_facts:?}");
    assert!(
        matches!(
            warm_facts[0],
            Fact::TurnBegan {
                turn: 2,
                warm: true,
                prompt_bytes: 7,
                ..
            }
        ),
        "{:?}",
        warm_facts[0]
    );
    assert!(
        !warm_facts[1..]
            .iter()
            .any(|fact| matches!(fact, Fact::FirstAnswer { .. })),
        "a warm slow turn reported a first answer"
    );
    let Fact::TurnEnded {
        turn: 2,
        elapsed,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
        ..
    } = &warm_facts[1]
    else {
        panic!("expected TurnEnded, got {:?}", warm_facts[1]);
    };
    assert!(
        *elapsed >= Duration::from_millis(50),
        "turn elapsed {elapsed:?}"
    );

    let permission_mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut AllowSink, &handle, ws.path(), "permission", &|| false)
        .expect("permission turn");
    let permission_facts = lifecycle(&facts, permission_mark);
    assert_eq!(
        permission_facts.len(),
        4,
        "the permission turn emitted {permission_facts:?}"
    );
    assert!(
        matches!(
            permission_facts[0],
            Fact::TurnBegan {
                turn: 3,
                warm: true,
                prompt_bytes,
                ..
            } if prompt_bytes == "permission".len() as u64
        ),
        "{:?}",
        permission_facts[0]
    );
    assert!(
        matches!(permission_facts[1], Fact::PermissionBegan { turn: 3, .. }),
        "{:?}",
        permission_facts[1]
    );
    let Fact::PermissionEnded {
        turn: 3,
        elapsed,
        outcome: PermissionOutcome::Allow,
        ..
    } = &permission_facts[2]
    else {
        panic!("expected PermissionEnded, got {:?}", permission_facts[2]);
    };
    let Fact::TurnEnded {
        turn: 3,
        permissions,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
        ..
    } = &permission_facts[3]
    else {
        panic!("expected TurnEnded, got {:?}", permission_facts[3]);
    };
    assert!(*permissions >= *elapsed, "{permissions:?} < {elapsed:?}");

    let utf8_prompt = "reply héllo 🌍";
    let utf8_mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), utf8_prompt, &|| false)
        .expect("the utf-8 turn");
    let utf8_facts = lifecycle(&facts, utf8_mark);
    assert_eq!(utf8_facts.len(), 3, "the utf-8 turn emitted {utf8_facts:?}");
    assert!(
        matches!(
            &utf8_facts[0],
            Fact::TurnBegan { turn: 4, warm: true, prompt_bytes, .. }
                if *prompt_bytes == utf8_prompt.len() as u64
                    && utf8_prompt.len() != utf8_prompt.chars().count()
        ),
        "{:?}",
        utf8_facts[0]
    );
    let Fact::TurnEnded {
        turn: 4,
        outcome: Outcome::EndTurn,
        answer_bytes,
        ..
    } = &utf8_facts[2]
    else {
        panic!("expected TurnEnded, got {:?}", utf8_facts[2]);
    };
    assert_eq!(*answer_bytes, "héllo 🌍".len() as u64, "{utf8_facts:?}");

    let close_mark = facts.lock().unwrap().len();
    bench.supervisor.close(&handle, ws.path()).expect("close");
    let close_facts = lifecycle(&facts, close_mark);
    assert_eq!(close_facts.len(), 1, "the close emitted {close_facts:?}");
    assert!(
        matches!(
            close_facts[0],
            Fact::Closed {
                expected: true,
                exit: Exit {
                    code: None,
                    status: Some(0),
                    oom: false,
                },
                ..
            }
        ),
        "{:?}",
        close_facts[0]
    );

    let rendered: Vec<String> = facts
        .lock()
        .unwrap()
        .iter()
        .map(|fact| format!("{fact:?}"))
        .collect();
    for text in &rendered {
        assert!(!text.contains(&handle), "a fact leaked the handle: {text}");
        for marker in ["call_1", "call_2", "List files", "Run tests"] {
            assert!(!text.contains(marker), "a fact leaked {marker:?}: {text}");
        }
    }
}

fn deadlines_report_their_phase() {
    let (bench, facts) = setup_observed(
        Limits {
            start_timeout: Duration::from_millis(300),
            ..Limits::default()
        },
        &[("ACP_PEER_START_DELAY_MS", "1500")],
    );
    let ws = tempfile::tempdir().unwrap();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::Timeout),
        "expected Timeout, got {error}"
    );
    let events = lifecycle(&facts, 0);
    let mut steps = events.iter();
    assert!(
        matches!(steps.next(), Some(Fact::Starting { source, .. }) if source == "peer"),
        "unexpected startup facts: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::Deadline {
                turn: 0,
                phase: DeadlinePhase::Startup,
                elapsed,
                ..
            }) if *elapsed >= Duration::from_millis(300)
        ),
        "unexpected startup deadline: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::Closed { expected: false, exit, .. }) if !exit.oom
        ),
        "unexpected close: {events:?}"
    );
    assert!(steps.next().is_none(), "unexpected extra facts: {events:?}");

    let (bench, facts) = setup_observed(
        Limits {
            turn_timeout: Duration::from_millis(300),
            ..Limits::default()
        },
        &[],
    );
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    let mark = facts.lock().unwrap().len();
    let error = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "slow 3000", &|| false)
        .unwrap_err();
    assert!(
        matches!(error, Fault::Timeout),
        "expected Timeout, got {error}"
    );
    let events = lifecycle(&facts, mark);
    let mut steps = events.iter();
    assert!(
        matches!(steps.next(), Some(Fact::TurnBegan { warm: true, .. })),
        "unexpected turn facts: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::Deadline {
                turn: 2,
                phase: DeadlinePhase::Turn,
                elapsed,
                ..
            }) if *elapsed >= Duration::from_millis(300)
        ),
        "unexpected turn facts: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::TurnEnded {
                turn: 2,
                outcome: Outcome::Timeout,
                ..
            })
        ),
        "unexpected turn end: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::Closed {
                expected: false,
                ..
            })
        ),
        "unexpected close: {events:?}"
    );
    assert!(steps.next().is_none(), "unexpected extra facts: {events:?}");

    let (bench, facts) = setup_observed(
        Limits {
            permission_timeout: Duration::from_millis(300),
            ..Limits::default()
        },
        &[],
    );
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(
            &mut ExpireSink(false),
            &handle,
            ws.path(),
            "permission",
            &|| false,
        )
        .expect("permission turn");
    let events = lifecycle(&facts, mark);
    assert_eq!(events.len(), 4, "the permission turn emitted {events:?}");
    assert!(
        matches!(events[0], Fact::TurnBegan { warm: true, .. }),
        "{:?}",
        events[0]
    );
    assert!(
        matches!(events[1], Fact::PermissionBegan { .. }),
        "{:?}",
        events[1]
    );
    assert!(
        matches!(
            events[2],
            Fact::PermissionEnded {
                turn: 2,
                outcome: PermissionOutcome::Allow,
                ..
            }
        ),
        "{:?}",
        events[2]
    );
    assert!(
        matches!(
            events[3],
            Fact::TurnEnded {
                outcome: Outcome::EndTurn,
                ..
            }
        ),
        "{:?}",
        events[3]
    );

    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(
            &mut ExpireSink(true),
            &handle,
            ws.path(),
            "permission",
            &|| false,
        )
        .expect("permission turn");
    let events = lifecycle(&facts, mark);
    assert_eq!(events.len(), 5, "the permission turn emitted {events:?}");
    assert!(
        matches!(events[0], Fact::TurnBegan { warm: true, .. }),
        "{:?}",
        events[0]
    );
    assert!(
        matches!(events[1], Fact::PermissionBegan { .. }),
        "{:?}",
        events[1]
    );
    assert!(
        matches!(
            &events[2],
            Fact::Deadline {
                turn: 3,
                phase: DeadlinePhase::Permission,
                elapsed,
                ..
            } if *elapsed >= Duration::from_millis(50)
        ),
        "{:?}",
        events[2]
    );
    assert!(
        matches!(
            events[3],
            Fact::PermissionEnded {
                turn: 3,
                outcome: PermissionOutcome::Expired,
                ..
            }
        ),
        "{:?}",
        events[3]
    );
    assert!(
        matches!(
            events[4],
            Fact::TurnEnded {
                turn: 3,
                outcome: Outcome::EndTurn,
                ..
            }
        ),
        "{:?}",
        events[4]
    );
}

const MODE_CONTROL: &str =
    r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}]"#;
const MODE_AND_EFFORT_CONTROLS: &str = r#"[
    {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
    {"id": "reasoning_effort", "options": [{"name": "High", "value": "high"}]}
]"#;
const MODEL_CONTROLS: &str = r#"[
    {"id": "model", "options": [
        {"name": "Gemini 3.8 Flash", "value": "opaque"},
        {"name": "Hidden Path", "value": "/opt/models/x"},
        {"name": "Flash Pro", "value": "flash-pro"},
        {"name": "Preview Build", "value": "preview-build"}
    ]}
]"#;

/// One option text offered under both the `model` and the `mode` control.
const CROSS_CONTROL_CONTROLS: &str = r#"[
    {"id": "model", "options": [{"name": "Flash Pro", "value": "flash-pro"}]},
    {"id": "mode", "options": [{"name": "Flash Pro", "value": "flash-pro"}]}
]"#;

/// The model control offers a value-proven text as its display name.
const KIND_PROBE_CONTROLS: &str = r#"[
    {"id": "model", "options": [{"name": "kind-text", "value": "kind-actual"}]},
    {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}
]"#;

const PROBE_WITH_GHOST: &str = r#"
[sources.ghost]
command = "acporter-no-such-binary-7f3a"
args = []

[[agent]]
name = "probe"
description = "Probes bundles"

[[agent.bind]]
source = "ghost"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
"#;

const PROBE_WITH_EFFORT: &str = r#"
[[agent]]
name = "probe"
description = "Probes bundles"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }, { id = "reasoning_effort", name = "High" }]
"#;

const PROBE_AND_DISABLED: &str = r#"
[[agent]]
name = "probe"
description = "Probes bundles"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[[agent]]
name = "off"
description = "Switched off"
disabled = true

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
"#;

const MODEL_AGENTS: &str = r#"
[[agent]]
name = "named"
description = "Selects the approved display name"

[[agent.bind]]
source = "peer"
set = [{ id = "model", value = "opaque" }]

[[agent]]
name = "hidden"
description = "Selects an unapproved path"

[[agent.bind]]
source = "peer"
set = [{ id = "model", value = "/opt/models/x" }]

[[agent]]
name = "dual"
description = "Selects an option with an approved name and value"

[[agent.bind]]
source = "peer"
set = [{ id = "model", value = "flash-pro" }]

[[agent]]
name = "proven"
description = "Selects the proven display name"

[[agent.bind]]
source = "peer"
set = [{ id = "model", name = "Flash Pro" }]

[[agent]]
name = "valued"
description = "Selects an approved value without an approved name"

[[agent.bind]]
source = "peer"
set = [{ id = "model", value = "preview-build" }]

[[agent]]
name = "rawvalue"
description = "Proves a raw value pick"

[[agent.bind]]
source = "peer"
set = [{ id = "model", value = "kind-text" }]

[[agent]]
name = "kindprobe"
description = "Offers the value-proven text as a display name"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
"#;

const ROLE_AGENT: &str = r#"
[[agent]]
name = "routed"
description = "Pins the architect role"

[[agent.bind]]
source = "peer"
set = [{ id = "role", name = "z-architect" }]
"#;

const REVIEWER_AGENT: &str = r#"
[[agent]]
name = "reviewer"
description = "Reviews without editing"
read_only = true

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
"#;

const READER_AGENT: &str = r#"
[[agent]]
name = "reviewer"
description = "Reviews without editing"
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
"#;

fn reader_with_codex_registry() -> String {
    let mut text = source_table("codex");
    text.push_str(READER_AGENT);
    text
}

fn writer_with_codex_registry() -> String {
    let mut text = source_table("codex");
    text.push_str(
        r#"
[[agent]]
name = "writer"
description = "Writes the workspace"

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
"#,
    );
    text
}

fn two_source_registry() -> String {
    let mut text = source_table("first");
    text.push_str(&source_table("second"));
    text.push_str(
        r#"
[[agent]]
name = "probe"
description = "Picks the first of two runnable bindings"

[[agent.bind]]
source = "first"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "second"
set = [{ id = "mode", name = "Read-only" }]
"#,
    );
    text
}

fn spawn_agent<'a>(
    supervisor: &'a Supervisor,
    name: &str,
    source: Option<&str>,
    workspace: &'a Path,
    prompt: &'a str,
) -> impl Fn() -> Result<Turn, Fault> + 'a {
    let spawn = Spawn::Agent {
        name: name.to_string(),
        source: source.map(str::to_string),
        fleet: None,
    };
    move || supervisor.spawn(&mut Quiet, &spawn, workspace, prompt, &|| false, None)
}

/// Spawns one catalog agent with a recording sink, asserts its status row,
/// closes it, and reports the model the row published.
fn spawn_catalog_agent(
    supervisor: &Supervisor,
    sink: &mut StartedSink,
    name: &str,
    workspace: &Path,
) -> Option<String> {
    let spawn = Spawn::Agent {
        name: name.to_owned(),
        source: None,
        fleet: None,
    };
    let turn = supervisor
        .spawn(sink, &spawn, workspace, "notify", &|| false, None)
        .unwrap_or_else(|error| panic!("spawn {name}: {error}"));
    let status = supervisor.status(workspace, None).unwrap();
    assert_eq!(status.len(), 1, "one worker answers for {name}");
    assert_eq!(status[0].agent.as_deref(), Some(name));
    supervisor
        .close(&turn.handle.expect("handle"), workspace)
        .expect("close");
    status[0].model.clone()
}

/// The model label every `Ready` fact carried, in order.
fn ready_models(facts: &Mutex<Vec<Fact>>) -> Vec<Option<String>> {
    facts
        .lock()
        .unwrap()
        .iter()
        .filter_map(|fact| match fact {
            Fact::Ready { identity, .. } => Some(identity.model.clone()),
            _ => None,
        })
        .collect()
}

fn an_agent_starts_its_first_runnable_binding() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        PROBE_WITH_GHOST,
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "probe", None, ws.path(), "notify")()
        .expect("spawn over the first runnable binding");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, "hello worldconfig:mode=read-only;");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].source, "peer");
    assert_eq!(status[0].agent.as_deref(), Some("probe"));
    assert_eq!(status[0].model, None);
    let handle = turn.handle.expect("handle");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn the_first_binding_wins_when_both_sources_resolve() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &two_source_registry(),
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "probe", None, ws.path(), "notify")()
        .expect("spawn over the first binding");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, "hello worldconfig:mode=read-only;");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].source, "first");
    assert_eq!(status[0].agent.as_deref(), Some("probe"));
    assert_eq!(status[0].model, None);
    let handle = turn.handle.expect("handle");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn a_pinned_binding_never_falls_through() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        PROBE_WITH_GHOST,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(
        &bench.supervisor,
        "probe",
        Some("ghost"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::AgentUnavailable),
        "expected AgentUnavailable, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_unknown_or_disabled_agent_starts_no_worker() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        PROBE_AND_DISABLED,
    );
    let ws = tempfile::tempdir().unwrap();
    for name in ["missing", "off"] {
        let error = spawn_agent(&bench.supervisor, name, None, ws.path(), "notify")().unwrap_err();
        assert!(
            matches!(error, Fault::UnknownAgent),
            "expected UnknownAgent for {name}, got {error}"
        );
    }
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

const FLEET_PROBE: &str = r#"
[[agent]]
name = "probe"
description = "Probes bundles"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[[agent]]
name = "wide"
description = "Outside the fleet"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[fleets.review]
description = "Review only"
agents = ["probe"]
sources = ["peer"]
"#;

const FLEET_SEALED: &str = r#"
[fleets.sealed]
description = "Excludes peer"
sources = ["dsh"]
"#;

const FLEET_NO_BINDING: &str = r#"
[[agent]]
name = "probe"
description = "Only peer"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[fleets.sealed]
description = "Excludes peer"
sources = ["dsh"]
"#;

const FLEET_PIN: &str = r#"
[sources.ghost]
command = "acporter-no-such-binary-7f3a"
args = []

[[agent]]
name = "pinned"
description = "Two bindings"

[[agent.bind]]
source = "ghost"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[fleets.review]
description = "Ghost only"
sources = ["ghost"]
"#;

fn fleet_two_source_registry() -> String {
    let mut text = source_table("second");
    text.push_str(
        r#"
[[agent]]
name = "probe"
description = "Skips the excluded binding"

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "second"
set = [{ id = "mode", name = "Read-only" }]

[fleets.review]
description = "Second only"
agents = ["probe"]
sources = ["second"]
"#,
    );
    text
}

fn spawn_agent_fleet<'a>(
    supervisor: &'a Supervisor,
    name: &str,
    source: Option<&str>,
    fleet: Option<&str>,
    workspace: &'a Path,
    prompt: &'a str,
) -> impl Fn() -> Result<Turn, Fault> + 'a {
    let spawn = Spawn::Agent {
        name: name.to_string(),
        source: source.map(str::to_string),
        fleet: fleet.map(str::to_string),
    };
    move || supervisor.spawn(&mut Quiet, &spawn, workspace, prompt, &|| false, None)
}

fn an_unknown_fleet_starts_no_worker() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        FLEET_PROBE,
    );
    let ws = tempfile::tempdir().unwrap();
    let raw = Spawn::Source {
        source: "peer".into(),
        role: None,
        fleet: Some("nope".into()),
    };
    let error = bench
        .supervisor
        .spawn(&mut Quiet, &raw, ws.path(), "notify", &|| false, None)
        .unwrap_err();
    assert!(
        matches!(error, Fault::UnknownFleet),
        "expected UnknownFleet for the raw spawn, got {error}"
    );
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "probe",
        None,
        Some("nope"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::UnknownFleet),
        "expected UnknownFleet for the agent spawn, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_raw_source_outside_the_fleet_starts_no_worker() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        FLEET_SEALED,
    );
    let ws = tempfile::tempdir().unwrap();
    let raw = Spawn::Source {
        source: "peer".into(),
        role: None,
        fleet: Some("sealed".into()),
    };
    let error = bench
        .supervisor
        .spawn(&mut Quiet, &raw, ws.path(), "notify", &|| false, None)
        .unwrap_err();
    assert!(
        matches!(error, Fault::NotInFleet),
        "expected NotInFleet, got {error}"
    );
    let ghost = Spawn::Source {
        source: "ghost".into(),
        role: None,
        fleet: Some("sealed".into()),
    };
    let error = bench
        .supervisor
        .spawn(&mut Quiet, &ghost, ws.path(), "notify", &|| false, None)
        .unwrap_err();
    assert_eq!(
        error.code(),
        "unknown_source",
        "an unregistered source stays on the launcher path, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_agent_outside_the_fleet_starts_no_worker() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        FLEET_PROBE,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "wide",
        None,
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::NotInFleet),
        "expected NotInFleet, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn fleet_checks_follow_agent_checks() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &format!(
            "{PROBE_AND_DISABLED}\n[fleets.review]\nagents = [\"probe\"]\nsources = [\"peer\"]\n"
        ),
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "missing",
        None,
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::UnknownAgent),
        "expected UnknownAgent before the fleet check, got {error}"
    );
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "off",
        None,
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::UnknownAgent),
        "expected UnknownAgent for the disabled agent, got {error}"
    );
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "missing",
        None,
        Some("nope"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::UnknownFleet),
        "expected UnknownFleet first, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_unpinned_agent_skips_bindings_outside_the_fleet() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &fleet_two_source_registry(),
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent_fleet(
        &bench.supervisor,
        "probe",
        None,
        Some("review"),
        ws.path(),
        "notify",
    )()
    .expect("spawn over the allowed binding");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, "hello worldconfig:mode=read-only;");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].source, "second");
    assert_eq!(status[0].agent.as_deref(), Some("probe"));
    let handle = turn.handle.expect("handle");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn no_permitted_binding_is_unavailable() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        FLEET_NO_BINDING,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "probe",
        None,
        Some("sealed"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::AgentUnavailable),
        "expected AgentUnavailable, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_pinned_binding_never_escapes_the_fleet() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        FLEET_PIN,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "pinned",
        Some("peer"),
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::NotInFleet),
        "expected NotInFleet for the excluded pin, got {error}"
    );
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "pinned",
        Some("ghost"),
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::AgentUnavailable),
        "expected AgentUnavailable for the ghost pin, got {error}"
    );
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "pinned",
        None,
        Some("review"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::AgentUnavailable),
        "expected AgentUnavailable without a pin, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_bundle_is_applied_in_order_before_the_prompt() {
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS)],
        PROBE_WITH_EFFORT,
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "probe", None, ws.path(), "notify")()
        .expect("spawn with the bundle");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(
        turn.answer,
        "hello worldconfig:mode=read-only;config:reasoning_effort=high;"
    );
    let state_dir = only_state_dir(&bench);
    assert_eq!(
        fs::read_to_string(state_dir.join("config.log")).unwrap(),
        "mode read-only\nreasoning_effort high\n"
    );
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].source, "peer");
    assert_eq!(status[0].agent.as_deref(), Some("probe"));
    let handle = turn.handle.expect("handle");
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn an_unconfirmed_bundle_reclaims_the_worker_without_a_prompt() {
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
            ("ACP_PEER_UNCONFIRMED", "1"),
        ],
        PROBE_WITH_EFFORT,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "probe", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::Protocol { reason } if *reason == "requested selection was not confirmed"
        ),
        "expected the unconfirmed refusal, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

/// Watches the worker state root while the spawn is in flight and records
/// the largest config line count the fixture ever persisted.
fn watch_config_lines(
    bench: &Bench,
    stop: Arc<AtomicBool>,
) -> (thread::JoinHandle<()>, Arc<Mutex<usize>>) {
    let observed = Arc::new(Mutex::new(0usize));
    let state_root = bench.state.path().to_path_buf();
    let seen = Arc::clone(&observed);
    let watcher = thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            if let Ok(entries) = fs::read_dir(&state_root)
                && let Some(Ok(entry)) = entries.into_iter().next()
                && let Ok(text) = fs::read_to_string(entry.path().join("config.log"))
            {
                let lines = text.lines().count();
                let mut guard = seen.lock().unwrap();
                if lines > *guard {
                    *guard = lines;
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
    });
    (watcher, observed)
}

fn a_cancelled_partial_bundle_reclaims_the_worker_without_a_prompt() {
    let stop = Arc::new(AtomicBool::new(false));
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
            ("ACP_PEER_CONFIG_DELAY_MS", "900"),
        ],
        PROBE_WITH_EFFORT,
    );
    let ws = tempfile::tempdir().unwrap();
    let watcher_stop = Arc::new(AtomicBool::new(false));
    let (watcher, observed) = watch_config_lines(&bench, Arc::clone(&watcher_stop));
    let cancelled = {
        let stop = Arc::clone(&stop);
        move || stop.load(Ordering::Acquire)
    };
    let stopper = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(300));
            stop.store(true, Ordering::Release);
        })
    };
    let spawn = Spawn::Agent {
        name: "probe".to_string(),
        source: None,
        fleet: None,
    };
    let error = bench
        .supervisor
        .spawn(&mut Quiet, &spawn, ws.path(), "notify", &cancelled, None)
        .unwrap_err();
    stopper.join().unwrap();
    watcher_stop.store(true, Ordering::Release);
    watcher.join().unwrap();
    assert!(
        matches!(error, Fault::Cancelled),
        "expected Cancelled, got {error}"
    );
    assert!(
        *observed.lock().unwrap() <= 1,
        "a partial bundle recorded more than one selection"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn the_bundle_shares_one_startup_deadline() {
    let bench = setup_agent(
        Limits {
            start_timeout: Duration::from_millis(1500),
            ..Limits::default()
        },
        &[
            ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
            ("ACP_PEER_CONFIG_DELAY_MS", "900"),
        ],
        PROBE_WITH_EFFORT,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "probe", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(error, Fault::Timeout),
        "expected the shared startup deadline, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_catalog_model_selection_publishes_only_an_approved_display_name() {
    let ws = tempfile::tempdir().unwrap();
    let transcript = ws.path().join("transcript.jsonl");
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODEL_CONTROLS),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript.to_str().expect("utf8 transcript path"),
            ),
        ],
        MODEL_AGENTS,
    );
    let mut sink = StartedSink::default();
    let legacy = spawn_catalog_agent(&bench.supervisor, &mut sink, "named", ws.path());
    assert_eq!(legacy.as_deref(), Some("Gemini 3.8 Flash"));

    let ws2 = tempfile::tempdir().unwrap();
    let hidden = spawn_catalog_agent(&bench.supervisor, &mut sink, "hidden", ws2.path());
    assert_eq!(hidden, None);

    let dual_ws = tempfile::tempdir().unwrap();
    let dual = spawn_catalog_agent(&bench.supervisor, &mut sink, "dual", dual_ws.path());
    assert_eq!(
        dual.as_deref(),
        Some("Flash Pro"),
        "an approved name beats an equally approved value"
    );

    let proven_ws = tempfile::tempdir().unwrap();
    let proven = spawn_catalog_agent(&bench.supervisor, &mut sink, "proven", proven_ws.path());
    assert_eq!(
        proven.as_deref(),
        Some("Flash Pro"),
        "the name pick publishes the approved display name"
    );

    let valued_ws = tempfile::tempdir().unwrap();
    let valued = spawn_catalog_agent(&bench.supervisor, &mut sink, "valued", valued_ws.path());
    assert_eq!(
        valued.as_deref(),
        Some("preview-build"),
        "an approved value publishes when the display name is unapproved"
    );

    let published = vec![
        Some("Gemini 3.8 Flash".to_owned()),
        None,
        Some("Flash Pro".to_owned()),
        Some("Flash Pro".to_owned()),
        Some("preview-build".to_owned()),
    ];
    assert_eq!(
        ready_models(&facts),
        published,
        "Ready carries exactly the approved labels"
    );
    assert_eq!(
        sink.models(),
        published,
        "SessionStarted reports the same approved labels"
    );
    assert_eq!(
        applied_selections(&transcript),
        vec![
            ("model".to_owned(), "opaque".to_owned()),
            ("model".to_owned(), "/opt/models/x".to_owned()),
            ("model".to_owned(), "flash-pro".to_owned()),
            ("model".to_owned(), "flash-pro".to_owned()),
            ("model".to_owned(), "preview-build".to_owned()),
        ],
        "every pick applies its option value, the name pick included"
    );
}

fn a_catalog_role_binding_publishes_no_role_but_proves_raw_provenance() {
    let ws = tempfile::tempdir().unwrap();
    let transcript = ws.path().join("transcript.jsonl");
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_ROLES", "z-architect,standard"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript.to_str().expect("utf8 transcript path"),
            ),
        ],
        ROLE_AGENT,
    );
    let catalog = spawn_agent(&bench.supervisor, "routed", None, ws.path(), "notify")()
        .expect("spawn the role-pinned agent");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].agent.as_deref(), Some("routed"));
    assert_eq!(status[0].model, None);

    let approved_ws = tempfile::tempdir().unwrap();
    let approved = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: Some("z-architect".into()),
                fleet: None,
            },
            approved_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn the provenance-approved role");
    let unproven_ws = tempfile::tempdir().unwrap();
    let unproven = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: Some("standard".into()),
                fleet: None,
            },
            unproven_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn the unproven role");
    assert_eq!(
        applied_selections(&transcript),
        vec![
            ("role".to_owned(), "z-architect".to_owned()),
            ("role".to_owned(), "z-architect".to_owned()),
            ("role".to_owned(), "standard".to_owned()),
        ],
        "every spawn applied its role before its turn"
    );
    let published: Vec<(Option<String>, bool)> = facts
        .lock()
        .unwrap()
        .iter()
        .filter_map(|fact| match fact {
            Fact::Ready {
                identity,
                read_only,
                ..
            } => Some((identity.role.clone(), *read_only)),
            _ => None,
        })
        .collect();
    assert_eq!(
        published,
        vec![
            (None, false),
            (Some("z-architect".to_owned()), false),
            (None, false),
        ],
        "the catalog spawn suppresses its role; raw roles publish only with catalog provenance"
    );
    for (turn, workspace) in [
        (catalog, ws.path()),
        (approved, approved_ws.path()),
        (unproven, unproven_ws.path()),
    ] {
        bench
            .supervisor
            .close(&turn.handle.expect("handle"), workspace)
            .expect("close");
    }
    assert!(
        wait_until(Duration::from_secs(10), || {
            bench.supervisor.reap();
            fs::read_dir(bench.state.path()).unwrap().count() == 0
        }),
        "closed workers never left the state root"
    );
}

/// One option text proven for the `model` control stays unpublished when
/// the same text arrives under the `mode` control.
fn the_same_text_under_another_control_stays_unpublished() {
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", CROSS_CONTROL_CONTROLS),
            ("ACP_PEER_DEFAULTS", "mode=flash-pro"),
        ],
        MODEL_AGENTS,
    );
    let mut sink = StartedSink::default();
    let ws = tempfile::tempdir().unwrap();
    let model = spawn_catalog_agent(&bench.supervisor, &mut sink, "dual", ws.path());
    assert_eq!(
        model.as_deref(),
        Some("Flash Pro"),
        "the model control still publishes its proven name"
    );
    assert!(
        facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready { identity, .. }
                if identity.model.as_deref() == Some("Flash Pro") && identity.mode.is_none()
        )),
        "the same text under the mode control stays unpublished"
    );
    assert_eq!(
        ready_models(&facts),
        vec![Some("Flash Pro".to_owned())],
        "exactly one worker reported ready"
    );
    assert_eq!(sink.models(), vec![Some("Flash Pro".to_owned())]);
}

/// The same default offer publishes for its proven source and stays
/// unpublished for an unproven source.
fn the_same_text_from_another_source_stays_unpublished() {
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODEL_CONTROLS),
            ("ACP_PEER_DEFAULTS", "model=flash-pro"),
        ],
        MODEL_AGENTS,
    );
    let mut sink = StartedSink::default();
    let proven_ws = tempfile::tempdir().unwrap();
    let approved = bench
        .supervisor
        .spawn(
            &mut sink,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            proven_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn the proven source");
    assert_eq!(
        bench.supervisor.status(proven_ws.path(), None).unwrap()[0]
            .model
            .as_deref(),
        Some("Flash Pro"),
        "the proven source publishes the proven default"
    );
    bench
        .supervisor
        .close(&approved.handle.expect("handle"), proven_ws.path())
        .expect("close");

    let stranger_ws = tempfile::tempdir().unwrap();
    let stranger = bench
        .supervisor
        .spawn(
            &mut sink,
            &Spawn::Source {
                source: "peer2".into(),
                role: None,
                fleet: None,
            },
            stranger_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn the stranger source");
    assert_eq!(
        bench.supervisor.status(stranger_ws.path(), None).unwrap()[0].model,
        None,
        "the same offer stays unpublished for the unproven source"
    );
    bench
        .supervisor
        .close(&stranger.handle.expect("handle"), stranger_ws.path())
        .expect("close");
    assert_eq!(
        ready_models(&facts),
        vec![Some("Flash Pro".to_owned()), None],
        "the proven label publishes once"
    );
    assert_eq!(sink.models(), vec![Some("Flash Pro".to_owned()), None]);
}

/// A display name equal to a value-proven text stays unpublished while
/// the probe's own proven binding still publishes its mode.
fn a_value_proven_name_stays_unpublished() {
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", KIND_PROBE_CONTROLS),
            ("ACP_PEER_DEFAULTS", "model=kind-actual"),
        ],
        MODEL_AGENTS,
    );
    let mut sink = StartedSink::default();
    let ws = tempfile::tempdir().unwrap();
    let model = spawn_catalog_agent(&bench.supervisor, &mut sink, "kindprobe", ws.path());
    assert_eq!(
        model, None,
        "the value-proven text is not a proven display name"
    );
    assert!(
        facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready { identity, .. }
                if identity.model.is_none() && identity.mode.as_deref() == Some("Read-only")
        )),
        "the probe's own proven binding still publishes its mode"
    );
    assert_eq!(ready_models(&facts), vec![None]);
    assert_eq!(sink.models(), vec![None]);
}

fn a_launch_default_publishes_only_an_approved_model() {
    let ws = tempfile::tempdir().unwrap();
    let transcript = ws.path().join("transcript.jsonl");
    let (bench, facts) = setup_observed(
        Limits::default(),
        &[
            ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash"),
            ("ACP_PEER_DEFAULTS", "model=gemini-3-8-flash"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript.to_str().expect("utf8 transcript path"),
            ),
        ],
    );
    let approved = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn with the launch default");
    assert_eq!(
        applied_selections(&transcript),
        vec![],
        "a launch default resolves without any selection"
    );
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].model.as_deref(), Some("Gemini 3.8 Flash"));
    assert!(
        facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready {
                identity,
                read_only: false,
                ..
            } if identity.model.as_deref() == Some("Gemini 3.8 Flash")
        )),
        "the approved launch default publishes on Ready"
    );
    bench
        .supervisor
        .close(&approved.handle.expect("handle"), ws.path())
        .expect("close");

    let hidden_ws = tempfile::tempdir().unwrap();
    let (bench, facts) = setup_observed(
        Limits::default(),
        &[
            ("ACP_PEER_META_MODELS", "fast=mini"),
            ("ACP_PEER_DEFAULTS", "model=fast"),
        ],
    );
    let hidden = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            hidden_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn with the unapproved default");
    let status = bench.supervisor.status(hidden_ws.path(), None).unwrap();
    assert_eq!(status[0].model, None);
    assert!(
        !facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready { identity, .. } if identity.model.is_some()
        )),
        "an unapproved launch default stays unpublished"
    );
    bench
        .supervisor
        .close(&hidden.handle.expect("handle"), hidden_ws.path())
        .expect("close");
    assert!(
        wait_until(Duration::from_secs(10), || {
            bench.supervisor.reap();
            fs::read_dir(bench.state.path()).unwrap().count() == 0
        }),
        "closed workers never left the state root"
    );
}

fn an_option_less_confirmation_still_publishes_the_selection() {
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODEL_CONTROLS),
            ("ACP_PEER_OMIT_OPTIONS", "1"),
        ],
        MODEL_AGENTS,
    );
    let ws = tempfile::tempdir().unwrap();
    let named = spawn_agent(&bench.supervisor, "named", None, ws.path(), "notify")()
        .expect("spawn with the approved display name");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].model.as_deref(), Some("Gemini 3.8 Flash"));
    bench
        .supervisor
        .close(&named.handle.expect("handle"), ws.path())
        .expect("close");

    let hidden_ws = tempfile::tempdir().unwrap();
    let hidden = spawn_agent(
        &bench.supervisor,
        "hidden",
        None,
        hidden_ws.path(),
        "notify",
    )()
    .expect("spawn with the unapproved path");
    let status = bench.supervisor.status(hidden_ws.path(), None).unwrap();
    assert_eq!(status[0].model, None);
    bench
        .supervisor
        .close(&hidden.handle.expect("handle"), hidden_ws.path())
        .expect("close");
}

fn the_ready_fact_reports_the_read_only_lifecycle() {
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &reader_with_codex_registry(),
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "reviewer", None, ws.path(), "review")()
        .expect("spawn the read-only agent");
    let events = lifecycle(&facts, 0);
    let mut steps = events.iter();
    assert!(
        matches!(steps.next(), Some(Fact::Starting { .. })),
        "expected the Starting fact first: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::Ready {
                read_only: true,
                identity,
                ..
            }) if identity.role.is_none()
                && identity.model.is_none()
                && identity.mode.as_deref() == Some("Read-only")
        ),
        "the read-only agent reports its confinement once ready: {events:?}"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::TurnBegan {
                turn: 1,
                warm: false,
                ..
            })
        ),
        "the first turn follows Ready: {events:?}"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");

    let (plain, plain_facts) = setup_observed(Limits::default(), &[]);
    let plain_ws = tempfile::tempdir().unwrap();
    let ordinary = plain
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            plain_ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn an ordinary worker");
    assert!(
        plain_facts.lock().unwrap().iter().any(|fact| matches!(
            fact,
            Fact::Ready {
                read_only: false,
                identity,
                ..
            } if identity.mode.is_none()
        )),
        "an ordinary worker reports no confinement"
    );
    plain
        .supervisor
        .close(&ordinary.handle.expect("handle"), plain_ws.path())
        .expect("close");
}

fn an_unqualified_read_only_binding_is_unavailable() {
    let extra = format!(
        "{}\n{REVIEWER_AGENT}\n\
[[agent]]\nname = \"bad-value\"\ndescription = \"Uses value for mode\"\nread_only = true\n\
[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", value = \"Read-only\" }}]\n\
[[agent]]\nname = \"bad-collab\"\ndescription = \"Includes collaboration_mode\"\nread_only = true\n\
[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}, {{ id = \"collaboration_mode\", name = \"Plan\" }}]\n\
[[agent]]\nname = \"bad-env\"\ndescription = \"Includes nonempty env\"\nread_only = true\n\
[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nenv = {{ EXTRA = \"1\" }}\n",
        source_table("codex"),
    );
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &extra,
    );
    let ws = tempfile::tempdir().unwrap();
    for (agent, pins) in [
        ("reviewer", [None, Some("peer")]),
        ("bad-value", [None, Some("codex")]),
        ("bad-collab", [None, Some("codex")]),
        ("bad-env", [None, Some("codex")]),
    ] {
        for pin in pins {
            let error =
                spawn_agent(&bench.supervisor, agent, pin, ws.path(), "review")().unwrap_err();
            assert!(
                matches!(error, Fault::AgentUnavailable),
                "expected AgentUnavailable for {agent} pin {pin:?}, got {error}"
            );
        }
    }
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_writable_agent_writes_the_workspace() {
    let ws = tempfile::tempdir().unwrap();
    let alias = tempfile::tempdir().unwrap();
    let alias_link = alias.path().join("link");
    symlink(ws.path(), &alias_link).expect("workspace alias symlink");
    fs::write(ws.path().join("existing.txt"), "before").unwrap();
    fs::create_dir_all(ws.path().join("nested")).unwrap();
    fs::write(ws.path().join("nested/old.txt"), "old").unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_PROBE_ALIAS",
                alias_link.to_str().expect("unicode alias path"),
            ),
        ],
        &writer_with_codex_registry(),
    );
    let turn = spawn_agent(&bench.supervisor, "writer", None, ws.path(), "write-probe")()
        .expect("spawn the writable agent");
    assert_eq!(turn.stop_reason, "end_turn");
    let report = "write-probe: launch=ok self=ok modify=ok delete=ok nested=ok child=ok alias=ok";
    assert_eq!(
        turn.answer,
        format!("{report}config:mode=read-only;"),
        "the probe reports every write and the applied selection"
    );
    let handle = turn.handle.expect("handle");
    // Restore the deleted fixture so the second turn repeats every probe.
    fs::create_dir_all(ws.path().join("nested")).unwrap();
    fs::write(ws.path().join("nested/old.txt"), "old").unwrap();
    let again = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "write-probe", &|| false)
        .expect("second probe turn");
    assert_eq!(again.answer, format!("{report}config:mode=read-only;"));
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn an_ordinary_worker_reaches_the_user_manager() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let turn = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "manager-probe",
            &|| false,
            None,
        )
        .expect("spawn an ordinary worker");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(
        turn.answer,
        "manager-probe: private=reachable bus=reachable"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
}

fn a_qualified_read_only_agent_never_writes_or_gets_approval() {
    let ws = tempfile::tempdir().unwrap();
    let alias = tempfile::tempdir().unwrap();
    let alias_link = alias.path().join("link");
    symlink(ws.path(), &alias_link).expect("workspace alias symlink");
    fs::write(ws.path().join("existing.txt"), "before").unwrap();
    fs::create_dir_all(ws.path().join("nested")).unwrap();
    fs::write(ws.path().join("nested/old.txt"), "old").unwrap();
    let bench = setup_agent(
        Limits {
            review_max_rounds: 0,
            ..Limits::default()
        },
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_PROBE_ALIAS",
                alias_link.to_str().expect("unicode alias path"),
            ),
        ],
        &reader_with_codex_registry(),
    );
    let denied = "write-probe: launch=denied self=denied modify=denied delete=denied nested=denied child=denied alias=deniedconfig:mode=read-only;";
    let turn = spawn_agent(
        &bench.supervisor,
        "reviewer",
        None,
        ws.path(),
        "write-probe",
    )()
    .expect("spawn the qualified read-only agent");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, denied);
    let handle = turn.handle.expect("handle");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].agent.as_deref(), Some("reviewer"));
    assert_eq!(status[0].source, "codex");

    let again = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "write-probe", &|| false)
        .expect("second probe turn");
    assert_eq!(again.answer, denied);

    let mut approver = Approver(0);
    let escalated = bench
        .supervisor
        .send(&mut approver, &handle, ws.path(), "permission", &|| false)
        .expect("the permission turn");
    assert_eq!(escalated.stop_reason, "end_turn");
    assert_eq!(
        approver.0, 0,
        "a read-only worker's request never reaches the client"
    );
    assert_eq!(
        fs::read_to_string(only_state_dir(&bench).join("permission.txt")).unwrap(),
        "selected:reject\n"
    );

    let manager = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "manager-probe", &|| false)
        .expect("the user manager turn");
    assert_eq!(
        manager.answer,
        "manager-probe: private=unreachable bus=unreachableconfig:mode=read-only;"
    );
    bench.supervisor.close(&handle, ws.path()).expect("close");

    assert_eq!(
        fs::read_to_string(ws.path().join("existing.txt")).unwrap(),
        "before"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("nested/old.txt")).unwrap(),
        "old"
    );
    assert!(!ws.path().join("acp-peer-probe.txt").exists());
    assert!(!ws.path().join("acp-peer-probe-alias.txt").exists());

    let pinned = spawn_agent(
        &bench.supervisor,
        "reviewer",
        Some("codex"),
        ws.path(),
        "notify",
    )()
    .expect("spawn the pinned binding");
    assert_eq!(pinned.answer, "hello worldconfig:mode=read-only;");
    bench
        .supervisor
        .close(&pinned.handle.expect("handle"), ws.path())
        .expect("close");
}

fn a_qualified_read_only_bundle_with_extras_and_body_stays_confined() {
    let allows_body = session::registry::QUALIFIED_READ_ONLY
        .iter()
        .find(|row| row.source == "codex")
        .expect("codex qualified row")
        .allows_body;
    let controls = r#"[
        {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
        {"id": "model", "options": [{"name": "GPT-5", "value": "gpt-5"}]},
        {"id": "reasoning_effort", "options": [{"name": "High", "value": "high"}]},
        {"id": "fast-mode", "options": [{"name": "On", "value": "on"}]}
    ]"#;
    let ws = tempfile::tempdir().unwrap();
    let alias = tempfile::tempdir().unwrap();
    let alias_link = alias.path().join("link");
    symlink(ws.path(), &alias_link).expect("workspace alias symlink");
    fs::write(ws.path().join("existing.txt"), "before").unwrap();
    fs::create_dir_all(ws.path().join("nested")).unwrap();
    fs::write(ws.path().join("nested/old.txt"), "old").unwrap();

    let body_dir = tempfile::tempdir().unwrap();
    fs::set_permissions(body_dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let body_path = body_dir.path().join("review-lens.md");
    let body_text = "review lens body sentinel";
    fs::write(&body_path, body_text).unwrap();
    fs::set_permissions(&body_path, fs::Permissions::from_mode(0o600)).unwrap();

    let transcript_dir = tempfile::tempdir().unwrap();
    fs::set_permissions(transcript_dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let transcript_path = transcript_dir.path().join("transcript.jsonl");

    let body_line = if allows_body {
        format!("body = {:?}\n", body_path.display().to_string())
    } else {
        String::new()
    };
    let registry = format!(
        "{}\n[[agent]]\nname = \"reviewer\"\ndescription = \"Expanded qualified read-only\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\nset = [\n  {{ id = \"model\", value = \"gpt-5\" }},\n  {{ id = \"mode\", name = \"Read-only\" }},\n  {{ id = \"reasoning_effort\", name = \"High\" }},\n  {{ id = \"fast-mode\", value = \"on\" }},\n]\n{body_line}",
        source_table("codex"),
    );
    let bench = setup_agent(
        Limits {
            review_max_rounds: 0,
            ..Limits::default()
        },
        &[
            ("ACP_PEER_CONTROLS", controls),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
            (
                "ACP_PEER_PROBE_ALIAS",
                alias_link.to_str().expect("unicode alias path"),
            ),
        ],
        &registry,
    );
    let applied = "config:model=gpt-5;config:mode=read-only;config:reasoning_effort=high;config:fast-mode=on;";
    let denied = format!(
        "write-probe: launch=denied self=denied modify=denied delete=denied nested=denied child=denied alias=denied{applied}"
    );
    let turn = spawn_agent(
        &bench.supervisor,
        "reviewer",
        None,
        ws.path(),
        "write-probe",
    )()
    .expect("spawn the expanded qualified read-only agent");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, denied);
    let handle = turn.handle.expect("handle");

    let state_dir = only_state_dir(&bench);
    assert_eq!(
        fs::read_to_string(state_dir.join("config.log")).unwrap(),
        "model gpt-5\nmode read-only\nreasoning_effort high\nfast-mode on\n"
    );
    if allows_body {
        let entries = transcript_entries(&transcript_path);
        let (_, session_new) = entries
            .iter()
            .find(|(method, _)| method == "session/new")
            .expect("session/new");
        assert_eq!(
            session_new["systemPrompt"],
            json!({
                "mode": "append",
                "content": [{"type": "text", "text": body_text}],
            })
        );
    }

    let again = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "write-probe", &|| false)
        .expect("second probe turn");
    assert_eq!(again.answer, denied);

    let mut approver = Approver(0);
    let escalated = bench
        .supervisor
        .send(&mut approver, &handle, ws.path(), "permission", &|| false)
        .expect("the permission turn");
    assert_eq!(escalated.stop_reason, "end_turn");
    assert_eq!(approver.0, 0);
    assert_eq!(
        fs::read_to_string(state_dir.join("permission.txt")).unwrap(),
        "selected:reject\n"
    );

    let manager = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "manager-probe", &|| false)
        .expect("the user manager turn");
    assert_eq!(
        manager.answer,
        format!("manager-probe: private=unreachable bus=unreachable{applied}")
    );
    bench.supervisor.close(&handle, ws.path()).expect("close");

    assert_eq!(
        fs::read_to_string(ws.path().join("existing.txt")).unwrap(),
        "before"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("nested/old.txt")).unwrap(),
        "old"
    );
    assert!(!ws.path().join("acp-peer-probe.txt").exists());
    assert!(!ws.path().join("acp-peer-probe-alias.txt").exists());
}

fn a_read_only_bundle_invalidated_by_a_later_selection_reclaims_without_fallback() {
    let registry = format!(
        "{}\n[[agent]]\nname = \"reviewer\"\ndescription = \"Mode reset by later option\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}, {{ id = \"reasoning_effort\", name = \"High\" }}]\n",
        source_table("codex"),
    );
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
            ("ACP_PEER_INVALIDATES_EARLIER", "1"),
        ],
        &registry,
    );
    let ws = tempfile::tempdir().unwrap();
    let error =
        spawn_agent(&bench.supervisor, "reviewer", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::Protocol { reason } if *reason == "requested selection was not confirmed"
        ),
        "expected unconfirmed bundle refusal, got {error}"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_read_only_decline_reports_other() {
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &reader_with_codex_registry(),
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "reviewer", None, ws.path(), "notify")()
        .expect("spawn the read-only agent");
    let handle = turn.handle.expect("handle");
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "permission", &|| false)
        .expect("the declined permission turn");
    assert_permission(&facts, mark, 2, PermissionOutcome::Other);
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn answer_bytes_survive_rejected_chunks_and_failures() {
    let (bench, facts) = setup_observed(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "answer 131072",
            &|| false,
            None,
        )
        .expect("spawn at the budget");
    assert_eq!(spawned.stop_reason, "end_turn");
    assert_eq!(
        turn_ends(&facts, 0),
        vec![(1, MAX_ANSWER as u64, Outcome::EndTurn)],
        "the in-budget turn reports its whole answer"
    );
    let handle = spawned.handle.expect("handle");
    bench.supervisor.close(&handle, ws.path()).expect("close");

    let over = tempfile::tempdir().unwrap();
    let mark = facts.lock().unwrap().len();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            over.path(),
            "answer 300000",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::OutputLimit),
        "expected OutputLimit, got {error}"
    );
    assert_eq!(
        turn_ends(&facts, mark),
        vec![(1, MAX_ANSWER as u64, Outcome::OutputLimit)],
        "the failed turn keeps only the chunks that fit the cap"
    );
    assert!(
        wait_until(Duration::from_secs(10), || bench
            .supervisor
            .status(over.path(), None)
            .unwrap()
            .is_empty()),
        "the over-budget session stayed listed"
    );

    let mark = facts.lock().unwrap().len();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "saturate-permission",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::OutputLimit | Fault::Timeout),
        "expected the overflow to end the turn, got {error}"
    );
    let events = lifecycle(&facts, mark);
    assert!(
        !events.iter().any(|fact| matches!(
            fact,
            Fact::PermissionBegan { .. } | Fact::PermissionEnded { .. }
        )),
        "the cancelled-before-wait permission recorded {events:?}"
    );
    assert_eq!(
        turn_ends(&facts, mark),
        vec![(1, MAX_ANSWER as u64, Outcome::OutputLimit)],
        "the rejected chunk added no bytes: {events:?}"
    );

    let (bench, facts) = setup_observed(
        Limits {
            turn_timeout: Duration::from_millis(300),
            ..Limits::default()
        },
        &[],
    );
    let ws = tempfile::tempdir().unwrap();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "late 5000",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::Timeout),
        "expected Timeout, got {error}"
    );
    assert_eq!(
        turn_ends(&facts, 0),
        vec![(1, 0, Outcome::Timeout)],
        "the timed-out turn assembled no bytes"
    );
}

fn closed_emits_once_per_worker() {
    let (bench, facts) = setup_observed(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    bench
        .supervisor
        .close(&handle, ws.path())
        .expect("first close");
    let error = bench.supervisor.close(&handle, ws.path()).unwrap_err();
    assert!(
        matches!(error, Fault::UnknownHandle),
        "expected UnknownHandle, got {error}"
    );
    bench.supervisor.reap();
    assert_eq!(
        closed_workers(&facts, 0),
        vec![1],
        "the closed worker reported exactly one Closed"
    );

    let (bench, facts) = setup_observed(
        Limits {
            start_timeout: Duration::from_millis(300),
            ..Limits::default()
        },
        &[("ACP_PEER_START_DELAY_MS", "1500")],
    );
    let ws = tempfile::tempdir().unwrap();
    let error = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "notify",
            &|| false,
            None,
        )
        .unwrap_err();
    assert!(
        matches!(error, Fault::Timeout),
        "expected Timeout, got {error}"
    );
    bench.supervisor.reap();
    assert_eq!(
        closed_workers(&facts, 0),
        vec![1],
        "the failed start reported exactly one Closed"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn permission_outcomes_classify_every_path() {
    let (bench, facts) = setup_observed(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            ws.path(),
            "echo",
            &|| false,
            None,
        )
        .expect("spawn");
    let handle = spawned.handle.expect("handle");
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut AllowSink, &handle, ws.path(), "permission", &|| false)
        .expect("the allow turn");
    assert_permission(&facts, mark, 2, PermissionOutcome::Allow);
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut RejectSink, &handle, ws.path(), "permission", &|| false)
        .expect("the reject turn");
    assert_permission(&facts, mark, 3, PermissionOutcome::Reject);
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut UnknownSink, &handle, ws.path(), "permission", &|| {
            false
        })
        .expect("the unknown-option turn");
    assert_permission(&facts, mark, 4, PermissionOutcome::Other);
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(&mut CancelSink, &handle, ws.path(), "permission", &|| false)
        .expect("the cancel turn");
    assert_permission(&facts, mark, 5, PermissionOutcome::Cancel);
    let mark = facts.lock().unwrap().len();
    bench
        .supervisor
        .send(
            &mut ExpireSink(true),
            &handle,
            ws.path(),
            "permission",
            &|| false,
        )
        .expect("the expired turn");
    assert_permission(&facts, mark, 6, PermissionOutcome::Expired);
    bench.supervisor.close(&handle, ws.path()).expect("close");
}

fn turn_counters_start_at_one_per_worker() {
    let (bench, facts) = setup_observed(Limits::default(), &[]);
    let first = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            first.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("first spawn");
    let first_handle = spawned.handle.expect("handle");
    let second = tempfile::tempdir().unwrap();
    let spawned = bench
        .supervisor
        .spawn(
            &mut Quiet,
            &Spawn::Source {
                source: "peer".into(),
                role: None,
                fleet: None,
            },
            second.path(),
            "notify",
            &|| false,
            None,
        )
        .expect("second spawn");
    let second_handle = spawned.handle.expect("handle");
    let turns = |facts: &Mutex<Vec<Fact>>| -> Vec<u64> {
        facts
            .lock()
            .unwrap()
            .iter()
            .filter_map(|fact| match fact {
                Fact::TurnBegan { turn, .. } => Some(*turn),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        turns(&facts),
        vec![1, 1],
        "each worker counts its own turns"
    );
    bench
        .supervisor
        .send(&mut Quiet, &first_handle, first.path(), "slow 20", &|| {
            false
        })
        .expect("first warm turn");
    bench
        .supervisor
        .send(
            &mut Quiet,
            &second_handle,
            second.path(),
            "slow 20",
            &|| false,
        )
        .expect("second warm turn");
    assert_eq!(
        turns(&facts),
        vec![1, 1, 2, 2],
        "warm turns continue each counter"
    );
    bench
        .supervisor
        .close(&first_handle, first.path())
        .expect("first close");
    bench
        .supervisor
        .close(&second_handle, second.path())
        .expect("second close");
}

fn binding_env_reaches_only_its_worker() {
    let bench = setup(Limits::default(), &[("ACP_PEER_CONTROLS", MODE_CONTROL)]);
    let alpha_value = "a b \"c\" $d é";
    let beta_value = "second 'value'";
    let workspaces: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let paths: Vec<PathBuf> = workspaces
        .iter()
        .map(|ws| ws.path().to_path_buf())
        .collect();
    let spawns = [
        Spawn::Agent {
            name: "alpha".into(),
            source: None,
            fleet: None,
        },
        Spawn::Agent {
            name: "beta".into(),
            source: None,
            fleet: None,
        },
        Spawn::Source {
            source: "peer".into(),
            role: None,
            fleet: None,
        },
    ];
    let mut turns: Vec<Result<Turn, Fault>> = Vec::new();
    thread::scope(|scope| {
        let jobs: Vec<_> = spawns
            .iter()
            .zip(&paths)
            .map(|(spawn, workspace)| {
                let supervisor = Arc::clone(&bench.supervisor);
                let workspace = workspace.clone();
                scope.spawn(move || {
                    supervisor.spawn(&mut Quiet, spawn, &workspace, "binding", &|| false, None)
                })
            })
            .collect();
        for job in jobs {
            turns.push(job.join().expect("spawn thread"));
        }
    });
    let mut handles = Vec::new();
    for (index, turn) in turns.into_iter().enumerate() {
        let turn = turn.unwrap_or_else(|fault| panic!("spawn {index} failed: {fault}"));
        assert_eq!(turn.stop_reason, "end_turn", "spawn {index}");
        let expected = match index {
            0 => format!("binding-probe: literal={alpha_value} token=tconfig:mode=read-only;"),
            1 => format!("binding-probe: literal={beta_value} token=tconfig:mode=read-only;"),
            _ => "binding-probe: literal=unset token=t".to_string(),
        };
        assert_eq!(turn.answer, expected, "spawn {index}");
        handles.push((paths[index].clone(), turn.handle.expect("handle")));
    }
    // Every worker holds its own state directory.
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 3);
    let units: Vec<String> = {
        let log = bench.log.lock().unwrap();
        let mut units: Vec<String> = log
            .iter()
            .filter_map(|line| {
                let mut words = line.split_whitespace();
                match (words.next(), words.next()) {
                    (Some("worker"), Some(unit)) if unit.starts_with("acporter-w-") => {
                        Some(unit.to_string())
                    }
                    _ => None,
                }
            })
            .collect();
        units.sort();
        units.dedup();
        units
    };
    assert_eq!(units.len(), 3, "one unit per spawn: {units:?}");
    let mut literal_flags = 0;
    for unit in &units {
        let environment = systemctl_property(unit, "Environment");
        for leaked in [alpha_value, beta_value, "ACP_PEER_LITERAL", "SECOND_PROBE"] {
            assert!(
                !environment.contains(leaked),
                "{unit} Environment carries {leaked}: {environment}"
            );
        }
        let exec_start = systemctl_property(unit, "ExecStart");
        if exec_start.contains("--env ACP_PEER_LITERAL") {
            literal_flags += 1;
        }
        assert!(
            !exec_start.contains("ACP_PEER_LITERAL="),
            "{unit} ExecStart carries a literal value: {exec_start}"
        );
        for leaked in [alpha_value, beta_value] {
            assert!(
                !exec_start.contains(leaked),
                "{unit} ExecStart: {exec_start}"
            );
        }
    }
    // Only a selected catalog worker receives binding literals, so the raw
    // worker's gate arguments list no literal name and exactly the two
    // binding workers carry the flag.
    assert_eq!(literal_flags, 2, "one flag per binding worker: {units:?}");
    for line in bench.log.lock().unwrap().iter() {
        for leaked in [alpha_value, beta_value] {
            assert!(!line.contains(leaked), "the log carries {leaked}: {line}");
        }
    }
    for (workspace, handle) in &handles {
        bench.supervisor.close(handle, workspace).expect("close");
    }
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

/// One `[[agent]]` table whose single binding carries `body` when given.
fn body_agent(name: &str, body: Option<&Path>) -> String {
    let body = match body {
        Some(path) => format!("body = {:?}\n", path.display().to_string()),
        None => String::new(),
    };
    format!(
        r#"
[[agent]]
name = "{name}"
description = "Carries a role body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
{body}"#
    )
}

/// The `(configId, value)` pairs one fixture transcript recorded.
fn applied_selections(path: &Path) -> Vec<(String, String)> {
    transcript_entries(path)
        .into_iter()
        .filter(|(method, _)| method == "session/set_config_option")
        .map(|(_, params)| {
            (
                params["configId"].as_str().unwrap_or("").to_owned(),
                params["value"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

/// The request lines one fixture transcript recorded.
fn transcript_entries(path: &Path) -> Vec<(String, serde_json::Value)> {
    let text = fs::read_to_string(path).unwrap_or_default();
    text.lines()
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            (
                value["method"]
                    .as_str()
                    .expect("transcript method")
                    .to_string(),
                value["params"].clone(),
            )
        })
        .collect()
}

fn a_body_reaches_session_new_before_the_prompt() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    let body_text = "role body\nline two\ttab é\n";
    fs::write(&body_path, body_text).unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let (bench, facts) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("bodied", Some(&body_path)),
    );
    let turn = spawn_agent(&bench.supervisor, "bodied", None, ws.path(), "notify")()
        .expect("spawn with a body");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, "hello worldconfig:mode=read-only;");
    let entries = transcript_entries(&transcript_path);
    let methods: Vec<&str> = entries.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        [
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt"
        ],
        "the body travels before the prompt: {methods:?}"
    );
    let (_, session_new) = entries
        .iter()
        .find(|(method, _)| method == "session/new")
        .expect("session/new");
    assert_eq!(
        session_new["systemPrompt"],
        json!({
            "mode": "append",
            "content": [{"type": "text", "text": body_text}],
        }),
        "the body text survives verbatim"
    );
    let (_, prompted) = entries
        .iter()
        .find(|(method, _)| method == "session/prompt")
        .expect("session/prompt");
    assert_eq!(
        prompted["prompt"],
        json!([{"type": "text", "text": "notify"}]),
        "the prompt is unchanged"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");

    let ws_plain = tempfile::tempdir().unwrap();
    let (bench_plain, facts_plain) = setup_agent_observed(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ],
        &body_agent("plain", None),
    );
    let plain = spawn_agent(
        &bench_plain.supervisor,
        "plain",
        None,
        ws_plain.path(),
        "notify",
    )()
    .expect("spawn without a body");
    assert_eq!(plain.stop_reason, "end_turn");
    // Transfer facts scale with the request bytes and `Closed` depends on
    // the close order, so the comparison covers the spawn-and-turn trail:
    // every other observation must match one for one.
    let kinds = |facts: &Mutex<Vec<Fact>>| -> Vec<String> {
        facts
            .lock()
            .unwrap()
            .iter()
            .filter(|fact| !matches!(fact, Fact::Transfer { .. } | Fact::Closed { .. }))
            .map(|fact| {
                let text = format!("{fact:?}");
                // The discriminant only: the Debug text carries elapsed
                // times that differ between runs.
                text.split(" {").next().unwrap_or(&text).to_string()
            })
            .collect()
    };
    assert_eq!(
        kinds(&facts),
        kinds(&facts_plain),
        "a body adds no observation beyond the extra transfer"
    );
    bench_plain
        .supervisor
        .close(&plain.handle.expect("handle"), ws_plain.path())
        .expect("close");
}

fn an_fx_worker_receives_the_body_as_one_text_block() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    let body_text = "fx role body\nline two\ttab é\n";
    fs::write(&body_path, body_text).unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "fx"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("fxshaped", Some(&body_path)),
    );
    let turn = spawn_agent(&bench.supervisor, "fxshaped", None, ws.path(), "notify")()
        .expect("spawn with a body on an fx worker");
    assert_eq!(turn.stop_reason, "end_turn");
    let entries = transcript_entries(&transcript_path);
    let methods: Vec<&str> = entries.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        [
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt"
        ],
        "the body travels before the prompt: {methods:?}"
    );
    let (_, session_new) = entries
        .iter()
        .find(|(method, _)| method == "session/new")
        .expect("session/new");
    assert_eq!(
        session_new["systemPrompt"],
        json!([{"type": "text", "text": body_text}]),
        "fx reads the bare content array with the body verbatim"
    );
    let (_, prompted) = entries
        .iter()
        .find(|(method, _)| method == "session/prompt")
        .expect("session/prompt");
    assert_eq!(
        prompted["prompt"],
        json!([{"type": "text", "text": "notify"}]),
        "the prompt is unchanged"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
}

fn a_body_without_capability_refuses_before_session_new() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, "silent body sentinel").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("worker", Some(&body_path)),
    );
    let error = spawn_agent(&bench.supervisor, "worker", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            error,
            Fault::AgentNoCapability {
                capability: "systemPrompt",
                ..
            }
        ),
        "expected the capability refusal, got {error}"
    );
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: worker: binding 1 (peer): capability `systemPrompt` is missing"
    );
    let entries = transcript_entries(&transcript_path);
    assert_eq!(entries.len(), 1, "initialize only: {entries:?}");
    assert_eq!(entries[0].0, "initialize");
    let unit = started_unit(&bench.log);
    assert_eq!(bench.manager.show(&unit).unwrap().active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    for line in bench.log.lock().unwrap().iter() {
        assert!(
            !line.contains("silent body sentinel"),
            "the log carries the body: {line}"
        );
        assert!(
            !line.contains(body_path.to_string_lossy().as_ref()),
            "the log carries the body path: {line}"
        );
    }
}

fn a_rejected_body_reports_only_the_code() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, "rejected body sentinel").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            ("ACP_PEER_SESSION_ERROR", "-32602"),
        ],
        &format!(
            r#"
[[agent]]
name = "rejected"
description = "Carries a rejected role body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
env = {{ ACP_PEER_LITERAL = "rejected literal sentinel" }}
"#,
            body_path.display().to_string(),
        ),
    );
    let error =
        spawn_agent(&bench.supervisor, "rejected", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::StartFailed { reason }
                if reason == "the worker rejected session creation: -32602"
        ),
        "expected the session rejection code, got {error}"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    for line in bench.log.lock().unwrap().iter() {
        assert!(
            !line.contains("rejected body sentinel"),
            "the log carries the body: {line}"
        );
        assert!(
            !line.contains("rejected literal sentinel"),
            "the log carries the literal: {line}"
        );
    }
}

fn another_version_or_a_rejected_initialize_starts_no_prompt() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, "version body sentinel").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_VERSION", "2"),
        ],
        &body_agent("versioned", Some(&body_path)),
    );
    let error =
        spawn_agent(&bench.supervisor, "versioned", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::StartFailed { reason }
                if reason == "ACP protocol version mismatch: requested 1, agent returned 2"
        ),
        "expected the version mismatch, got {error}"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);

    let ws2 = tempfile::tempdir().unwrap();
    let transcript_path = ws2.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_INITIALIZE_ERROR", "-32022"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("refused", Some(&body_path)),
    );
    let error =
        spawn_agent(&bench.supervisor, "refused", None, ws2.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::StartFailed { reason } if reason.contains("-32022")
        ),
        "expected the initialize rejection code, got {error}"
    );
    let entries = transcript_entries(&transcript_path);
    assert_eq!(entries.len(), 1, "initialize only: {entries:?}");
    assert_eq!(entries[0].0, "initialize");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_unrunnable_body_skips_to_the_next_binding() {
    let body_dir = tempfile::tempdir().unwrap();
    let missing = body_dir.path().join("absent.md");
    let second = body_dir.path().join("second.md");
    fs::write(&second, "second body text").unwrap();
    let third = body_dir.path().join("third.md");
    fs::write(&third, "third body text").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &format!(
            r#"
[sources.ghost]
command = "acporter-no-such-binary-7f3a"
args = []

[[agent]]
name = "skippy"
description = "Skips an absent body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent]]
name = "ghostfirst"
description = "Skips an unresolvable source without reading"

[[agent.bind]]
source = "ghost"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
"#,
            missing.display().to_string(),
            second.display().to_string(),
            missing.display().to_string(),
            third.display().to_string(),
        ),
    );
    let turn = spawn_agent(&bench.supervisor, "skippy", None, ws.path(), "notify")()
        .expect("the second binding runs");
    assert_eq!(turn.stop_reason, "end_turn");
    let entries = transcript_entries(&transcript_path);
    let session_new = entries
        .iter()
        .find(|(method, _)| method == "session/new")
        .expect("session/new");
    assert_eq!(
        session_new.1["systemPrompt"]["content"][0]["text"],
        json!("second body text"),
        "the readable second binding runs"
    );
    let skips: Vec<String> = bench
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("skipped binding"))
        .cloned()
        .collect();
    assert_eq!(
        skips,
        vec!["agent skippy skipped binding 1 (peer): body missing".to_string()],
        "one skip line"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");

    let ws2 = tempfile::tempdir().unwrap();
    let turn = spawn_agent(&bench.supervisor, "ghostfirst", None, ws2.path(), "notify")()
        .expect("the unresolvable source is skipped without a body read");
    assert_eq!(turn.stop_reason, "end_turn");
    assert!(
        !bench
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("agent ghostfirst skipped")),
        "an unresolvable binding leaves no skip line"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws2.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_pinned_bad_body_reports_its_clause() {
    let body_dir = tempfile::tempdir().unwrap();
    let missing = body_dir.path().join("absent.md");
    let empty = body_dir.path().join("empty.md");
    fs::write(&empty, "").unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &format!(
            r#"
[[agent]]
name = "single"
description = "One binding with an absent body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent]]
name = "double"
description = "Two bindings with bad bodies"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
"#,
            missing.display().to_string(),
            missing.display().to_string(),
            empty.display().to_string(),
        ),
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(
        &bench.supervisor,
        "single",
        Some("peer"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(error, Fault::AgentBodySkipped(_)),
        "expected the pinned body skip, got {error}"
    );
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: binding 1 (peer): body missing"
    );
    let error = spawn_agent(&bench.supervisor, "double", None, ws.path(), "notify")().unwrap_err();
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: binding 1 (peer): body missing; binding 2 (peer2): body empty"
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    assert!(
        !bench
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("worker acporter-w-")),
        "no worker started"
    );
}

fn body_failure_classes_map_to_their_fixed_text() {
    use std::ffi::CString;

    let body_dir = tempfile::tempdir().unwrap();
    let absent = body_dir.path().join("absent.md");
    let loose = body_dir.path().join("loose.md");
    fs::write(&loose, "world-writable body").unwrap();
    fs::set_permissions(&loose, fs::Permissions::from_mode(0o666)).unwrap();
    let huge = body_dir.path().join("huge.md");
    fs::write(&huge, vec![b'a'; 65_537]).unwrap();
    let unreadable = body_dir.path().join("sealed.md");
    fs::write(&unreadable, "mode-zero body").unwrap();
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    let directory = body_dir.path().join("branch");
    fs::create_dir(&directory).unwrap();
    let fifo = body_dir.path().join("pipe");
    let raw = CString::new(fifo.as_os_str().as_encoded_bytes()).expect("fifo path");
    assert_eq!(unsafe { libc::mkfifo(raw.as_ptr(), 0o600) }, 0, "mkfifo");
    let loose_dir = body_dir.path().join("loose-parent");
    fs::create_dir(&loose_dir).unwrap();
    fs::set_permissions(&loose_dir, fs::Permissions::from_mode(0o777)).unwrap();
    let guarded = loose_dir.join("guarded.md");
    fs::write(&guarded, "body in a loose directory").unwrap();
    let empty = body_dir.path().join("empty.md");
    fs::write(&empty, "").unwrap();
    let invalid = body_dir.path().join("invalid.md");
    fs::write(&invalid, b"\xff").unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &format!(
            r#"
[[agent]]
name = "absent"
description = "An absent body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {absent:?}

[[agent]]
name = "loose"
description = "A world-writable body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {loose:?}

[[agent]]
name = "huge"
description = "An oversized body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {huge:?}

[[agent]]
name = "sealed"
description = "A mode-zero body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {unreadable:?}

[[agent]]
name = "branch"
description = "A directory body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {directory:?}

[[agent]]
name = "pipe"
description = "A FIFO body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {fifo:?}

[[agent]]
name = "looseparent"
description = "A body under a world-writable directory"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {guarded:?}

[[agent]]
name = "hollow"
description = "An empty body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {empty:?}

[[agent]]
name = "mojibake"
description = "A non-UTF-8 body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {invalid:?}
"#,
            absent = absent.display().to_string(),
            loose = loose.display().to_string(),
            huge = huge.display().to_string(),
            unreadable = unreadable.display().to_string(),
            directory = directory.display().to_string(),
            fifo = fifo.display().to_string(),
            guarded = guarded.display().to_string(),
            empty = empty.display().to_string(),
            invalid = invalid.display().to_string(),
        ),
    );
    for (name, reason) in [
        ("absent", "missing"),
        ("loose", "untrusted"),
        ("huge", "too large"),
        ("sealed", "unreadable"),
        ("branch", "not regular"),
        ("pipe", "not regular"),
        ("looseparent", "untrusted"),
        ("hollow", "empty"),
        ("mojibake", "not utf-8"),
    ] {
        let ws = tempfile::tempdir().unwrap();
        let error =
            spawn_agent(&bench.supervisor, name, Some("peer"), ws.path(), "notify")().unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("the agent has no runnable binding: binding 1 (peer): body {reason}"),
            "agent {name}"
        );
    }
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_excluded_or_unqualified_binding_is_never_inspected() {
    let allows_body = session::registry::QUALIFIED_READ_ONLY
        .iter()
        .find(|row| row.source == "codex")
        .expect("codex qualified row")
        .allows_body;
    let body_dir = tempfile::tempdir().unwrap();
    fs::set_permissions(body_dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let excluded = body_dir.path().join("excluded.md");
    fs::write(&excluded, "never read").unwrap();
    fs::set_permissions(&excluded, fs::Permissions::from_mode(0o600)).unwrap();
    let first = body_dir.path().join("first.md");
    fs::write(&first, "never read too").unwrap();
    fs::set_permissions(&first, fs::Permissions::from_mode(0o600)).unwrap();
    let missing = body_dir.path().join("missing.md");
    let untrusted = body_dir.path().join("untrusted.md");
    fs::write(&untrusted, "never read untrusted").unwrap();
    fs::set_permissions(&untrusted, fs::Permissions::from_mode(0o666)).unwrap();

    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &format!(
            r#"
{}
[sources.ghost]
command = "acporter-no-such-binary-7f3a"
args = []

[[agent]]
name = "excluded"
description = "Bound outside the sealed fleet"

[[agent.bind]]
source = "ghost"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[fleets.sealed]
description = "Excludes ghost"
sources = ["peer"]

[[agent]]
name = "badenv"
description = "Read-only with nonempty env and missing body"
read_only = true

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
env = {{ EXTRA = "1" }}

[[agent]]
name = "badcollab"
description = "Read-only with collaboration_mode and missing body"
read_only = true

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", name = "Read-only" }}, {{ id = "collaboration_mode", name = "Plan" }}]
body = {:?}

[[agent]]
name = "badvalue"
description = "Read-only with mode value and missing body"
read_only = true

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", value = "Read-only" }}]
body = {:?}

[[agent]]
name = "bodiedfirst"
description = "Read-only, first binding carries a body"
read_only = true

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", name = "Read-only" }}]

[[agent]]
name = "missingbody"
description = "Qualified codex read-only with missing body"
read_only = true

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}

[[agent]]
name = "untrustedbody"
description = "Qualified codex read-only with untrusted body"
read_only = true

[[agent.bind]]
source = "codex"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
"#,
            source_table("codex"),
            excluded.display().to_string(),
            missing.display().to_string(),
            missing.display().to_string(),
            missing.display().to_string(),
            first.display().to_string(),
            missing.display().to_string(),
            untrusted.display().to_string(),
        ),
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent_fleet(
        &bench.supervisor,
        "excluded",
        Some("ghost"),
        Some("sealed"),
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(matches!(error, Fault::NotInFleet), "got {error}");

    for unqualified in ["badenv", "badcollab", "badvalue"] {
        let error =
            spawn_agent(&bench.supervisor, unqualified, None, ws.path(), "notify")().unwrap_err();
        assert!(
            matches!(error, Fault::AgentUnavailable),
            "{unqualified}: got {error}"
        );
    }
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    assert!(
        !bench
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("skipped binding")),
        "no unqualified binding was inspected"
    );

    let turn = spawn_agent(&bench.supervisor, "bodiedfirst", None, ws.path(), "notify")()
        .expect("the qualified binding still starts");
    assert_eq!(turn.stop_reason, "end_turn");
    assert_eq!(turn.answer, "hello worldconfig:mode=read-only;");
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status[0].source, "codex");
    assert_eq!(status[0].agent.as_deref(), Some("bodiedfirst"));
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
    assert!(
        !bench
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("skipped binding")),
        "unqualified peer binding was not inspected"
    );

    let missing_err =
        spawn_agent(&bench.supervisor, "missingbody", None, ws.path(), "notify")().unwrap_err();
    let untrusted_err = spawn_agent(
        &bench.supervisor,
        "untrustedbody",
        None,
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    if allows_body {
        assert!(
            matches!(
                &missing_err,
                Fault::AgentBodySkipped(skips)
                    if skips.len() == 1 && skips[0].reason == session::body::Reason::Missing
            ),
            "expected body missing skip, got {missing_err}"
        );
        assert!(
            matches!(
                &untrusted_err,
                Fault::AgentBodySkipped(skips)
                    if skips.len() == 1 && skips[0].reason == session::body::Reason::Untrusted
            ),
            "expected body untrusted skip, got {untrusted_err}"
        );
    } else {
        assert!(
            matches!(missing_err, Fault::AgentUnavailable),
            "got {missing_err}"
        );
        assert!(
            matches!(untrusted_err, Fault::AgentUnavailable),
            "got {untrusted_err}"
        );
    }
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_changed_body_applies_to_the_next_spawn_only() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, "body A sentinel").unwrap();
    let registry = format!(
        r#"
[[agent]]
name = "mutable"
description = "Carries a replaceable role body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
"#,
        body_path.display().to_string(),
    );
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &registry,
    );
    let turn = spawn_agent(&bench.supervisor, "mutable", None, ws.path(), "notify")()
        .expect("spawn with body A");
    let handle = turn.handle.expect("handle");
    let entries = transcript_entries(&transcript_path);
    let session_new = entries
        .iter()
        .find(|(method, _)| method == "session/new")
        .expect("session/new");
    assert_eq!(
        session_new.1["systemPrompt"]["content"][0]["text"],
        json!("body A sentinel")
    );
    assert_eq!(
        entries
            .iter()
            .filter(|(method, _)| method == "session/new")
            .count(),
        1
    );
    fs::write(&body_path, "body B sentinel").unwrap();
    let warm = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "notify", &|| false)
        .expect("send after the body changed");
    assert_eq!(warm.stop_reason, "end_turn");
    assert_eq!(
        transcript_entries(&transcript_path)
            .iter()
            .filter(|(method, _)| method == "session/new")
            .count(),
        1,
        "a warm turn reads no body"
    );
    fs::remove_file(&body_path).unwrap();
    let warm = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "notify", &|| false)
        .expect("send after the body disappeared");
    assert_eq!(warm.stop_reason, "end_turn");
    bench.supervisor.close(&handle, ws.path()).expect("close");

    let ws2 = tempfile::tempdir().unwrap();
    let bench2 = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ],
        &registry,
    );
    let error =
        spawn_agent(&bench2.supervisor, "mutable", None, ws2.path(), "notify")().unwrap_err();
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: binding 1 (peer): body missing"
    );
    assert_eq!(fs::read_dir(bench2.state.path()).unwrap().count(), 0);
}

/// One source table whose name is a quoted TOML key, for labels that are
/// not plain identifiers.
fn quoted_source_table(name: &str, env: &[&str]) -> String {
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acp_peer"));
    let list = env
        .iter()
        .map(|variable| format!("\"{variable}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "[sources.\"{name}\"]\ncommand = {:?}\nargs = []\nstate_env = \"ACP_PEER_HOME\"\nenv = [{list}]\n",
        peer.display(),
    )
}

fn a_path_shaped_or_oversized_source_shows_the_placeholder() {
    let body_dir = tempfile::tempdir().unwrap();
    let absent = body_dir.path().join("absent.md");
    let readable = body_dir.path().join("readable.md");
    fs::write(&readable, "readable body").unwrap();
    let long = "n".repeat(65);
    let registry = format!(
        r#"{hidden}{oversized}{deep}
[[agent]]
name = "redacted"
description = "Skips two hidden sources then refuses"

[[agent.bind]]
source = "red.act/path"
set = [{{ id = "mode", name = "Read-only" }}]
body = {absent:?}

[[agent.bind]]
source = "{long}"
set = [{{ id = "mode", name = "Read-only" }}]
body = {absent:?}

[[agent.bind]]
source = "deep/dir"
set = [{{ id = "mode", name = "Read-only" }}]
body = {readable:?}

[[agent]]
name = "clean"
description = "Refuses on a plain name"

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {readable:?}
"#,
        hidden = quoted_source_table("red.act/path", &["ACP_PEER_TOKEN", "ACP_PEER_CONTROLS"]),
        oversized = quoted_source_table(&long, &["ACP_PEER_TOKEN", "ACP_PEER_CONTROLS"]),
        deep = quoted_source_table("deep/dir", &["ACP_PEER_TOKEN", "ACP_PEER_CONTROLS"]),
        absent = absent.display().to_string(),
        long = long,
        readable = readable.display().to_string(),
    );
    let ws = tempfile::tempdir().unwrap();
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &registry,
    );
    let error =
        spawn_agent(&bench.supervisor, "redacted", None, ws.path(), "notify")().unwrap_err();
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: redacted: binding 3 (<source>): capability `systemPrompt` is missing",
        "the resolving binding's hidden label shows the placeholder"
    );
    let skips: Vec<String> = bench
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("skipped binding"))
        .cloned()
        .collect();
    assert_eq!(
        skips,
        vec![
            "agent redacted skipped binding 1 (<source>): body missing".to_string(),
            "agent redacted skipped binding 2 (<source>): body missing".to_string(),
        ],
        "both hidden labels show the placeholder in the skip log"
    );

    let ws2 = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "clean", None, ws2.path(), "notify")().unwrap_err();
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: clean: binding 1 (peer2): capability `systemPrompt` is missing",
        "a clean identifier keeps its name"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_bound_literal_never_reaches_a_worker_error() {
    const SENTINEL: &str = "a b \"c\" $d é";

    // A mid-turn rejection on a session whose plan carries literals.
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_PROMPT_ERROR", "-32000"),
        ],
        "",
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "alpha", None, ws.path(), "fail")().unwrap_err();
    assert!(
        matches!(&error, Fault::WorkerRpc { code: -32000, .. }),
        "expected the prompt rejection code, got {error}"
    );
    assert_eq!(
        error.to_string(),
        "the worker rejected the request: -32000 the worker message is withheld",
    );
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    for line in bench.log.lock().unwrap().iter() {
        assert!(
            !line.contains(SENTINEL),
            "the log carries the literal: {line}"
        );
    }
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);

    // A rejected session/new reports the numeric code alone.
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SESSION_ERROR", "-32602"),
        ],
        "",
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "alpha", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::StartFailed { reason }
                if reason == "the worker rejected the request: -32602"
        ),
        "expected the withheld session rejection, got {error}"
    );
    assert!(!error.to_string().contains(SENTINEL));
    assert!(bench.supervisor.status(ws.path(), None).unwrap().is_empty());
    for line in bench.log.lock().unwrap().iter() {
        assert!(
            !line.contains(SENTINEL),
            "the log carries the literal: {line}"
        );
    }
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);

    // Without binding literals the worker message passes through today.
    let registry = format!(
        r#"{echo}
[[agent]]
name = "plain"
description = "Carries no binding literal"

[[agent.bind]]
source = "echo"
set = [{{ id = "mode", name = "Read-only" }}]
"#,
        echo = quoted_source_table(
            "echo",
            &[
                "ACP_PEER_TOKEN",
                "ACP_PEER_CONTROLS",
                "ACP_PEER_SESSION_ERROR",
                "ACP_PEER_LITERAL",
            ],
        ),
    );
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SESSION_ERROR", "-32602"),
            ("ACP_PEER_LITERAL", "plain literal sentinel"),
        ],
        &registry,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "plain", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::StartFailed { reason }
                if reason.starts_with("the worker rejected the request: -32602 ")
                    && reason.contains("cannot apply the role body")
                    && reason.contains("plain literal sentinel")
        ),
        "expected today's message text, got {error}"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_backpressured_body_write_ends_at_its_deadline_or_cancel() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("big.md");
    fs::write(&body_path, vec![b'a'; 65_536]).unwrap();
    let limits = Limits {
        start_timeout: Duration::from_secs(5),
        ..Limits::default()
    };
    let vars = [
        ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ("ACP_PEER_STALL_AFTER_INIT", "10000"),
    ];

    // The startup deadline ends a body write the stalled worker never reads.
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("timeout-transcript.jsonl");
    let bench = setup_agent(
        limits.clone(),
        &[
            vars[0],
            vars[1],
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("backpressured", Some(&body_path)),
    );
    let began = Instant::now();
    let error = spawn_agent(
        &bench.supervisor,
        "backpressured",
        None,
        ws.path(),
        "notify",
    )()
    .unwrap_err();
    assert!(
        matches!(&error, Fault::Timeout),
        "expected the startup deadline, got {error}"
    );
    assert!(
        began.elapsed() < Duration::from_secs(30),
        "the blocked write took {:?}",
        began.elapsed()
    );
    let entries = transcript_entries(&transcript_path);
    assert_eq!(entries.len(), 1, "initialize only: {entries:?}");
    assert_eq!(entries[0].0, "initialize");
    let unit = started_unit(&bench.log);
    assert_eq!(bench.manager.show(&unit).unwrap().active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);

    // A cancel ends the same blocked write.
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("cancel-transcript.jsonl");
    let bench = setup_agent(
        limits,
        &[
            vars[0],
            vars[1],
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &body_agent("backpressured", Some(&body_path)),
    );
    let flag = Arc::new(AtomicBool::new(false));
    let spawn = Spawn::Agent {
        name: "backpressured".into(),
        source: None,
        fleet: None,
    };
    let error = thread::scope(|scope| {
        let job = scope.spawn(|| {
            bench.supervisor.spawn(
                &mut Quiet,
                &spawn,
                ws.path(),
                "notify",
                &|| flag.load(Ordering::Acquire),
                None,
            )
        });
        assert!(
            wait_until(Duration::from_secs(10), || transcript_path.exists()),
            "the stalled worker never recorded initialize",
        );
        flag.store(true, Ordering::Release);
        job.join().expect("spawn thread")
    })
    .unwrap_err();
    assert!(
        matches!(&error, Fault::Cancelled),
        "expected the cancelled spawn, got {error}"
    );
    let entries = transcript_entries(&transcript_path);
    assert_eq!(entries.len(), 1, "initialize only: {entries:?}");
    assert_eq!(entries[0].0, "initialize");
    let unit = started_unit(&bench.log);
    assert_eq!(bench.manager.show(&unit).unwrap().active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

const USAGE_WITH_COST: &str = r#"[{"sessionUpdate":"usage_update","used":1200,"size":200000,"cost":{"amount":0.25,"currency":"USD"}}]"#;
const USAGE_COSTLESS: &str = r#"[{"sessionUpdate":"usage_update","used":100,"size":1000}]"#;
const USAGE_NULL_COST: &str =
    r#"[{"sessionUpdate":"usage_update","used":200,"size":1000,"cost":null}]"#;

/// A raw source spawn over the `peer` fixture, closure form like `spawn_agent`.
fn spawn_source<'a>(
    supervisor: &'a Supervisor,
    workspace: &'a Path,
    prompt: &'a str,
) -> impl Fn() -> Result<Turn, Fault> + 'a {
    let spawn = Spawn::Source {
        source: "peer".to_string(),
        role: None,
        fleet: None,
    };
    move || supervisor.spawn(&mut Quiet, &spawn, workspace, prompt, &|| false, None)
}

fn failed_close_holds_capacity_until_reap() {
    let tools = tempfile::tempdir().unwrap();
    let tool = |name| {
        std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .unwrap()
    };
    symlink(tool("systemd-run"), tools.path().join("systemd-run")).unwrap();
    let shim = tools.path().join("systemctl");
    fs::write(
        &shim,
        format!(
            r#"#!/bin/sh
dir=${{0%/*}}
if [ -e "$dir/fail" ]; then
    case "$2" in
        stop)
            touch "$dir/stopping"
            while [ ! -e "$dir/resume" ]; do sleep 0.02; done
            exit 1 ;;
        show) echo ActiveState=active; exit 0 ;;
    esac
fi
exec '{}' "$@"
"#,
            tool("systemctl").display()
        ),
    )
    .unwrap();
    fs::set_permissions(shim, fs::Permissions::from_mode(0o700)).unwrap();
    let manager = Manager::connect(|name| match name {
        "PATH" => Some(tools.path().into()),
        _ => std::env::var_os(name),
    })
    .unwrap();
    let facts = Arc::new(Mutex::new(Vec::new()));
    let bench = setup_manager(
        Limits {
            max_sessions: 1,
            ..Limits::default()
        },
        &[],
        Arc::new(Recorder {
            facts: facts.clone(),
        }),
        "",
        manager,
    );
    let ws = tempfile::tempdir().unwrap();
    let spawn = spawn_source(&bench.supervisor, ws.path(), "echo");
    let handle = spawn().unwrap().handle.unwrap();
    fs::write(tools.path().join("fail"), "").unwrap();
    thread::scope(|scope| {
        let closing = scope.spawn(|| bench.supervisor.close(&handle, ws.path()));
        let stopped = wait_until(Duration::from_secs(8), || {
            tools.path().join("stopping").exists()
        });
        let during_close = spawn();
        fs::write(tools.path().join("resume"), "").unwrap();
        assert!(stopped);
        assert!(matches!(during_close, Err(Fault::Capacity)));
        assert!(matches!(closing.join().unwrap(), Err(Fault::Manager(_))));
    });
    assert!(matches!(
        bench
            .supervisor
            .send(&mut Quiet, &handle, ws.path(), "echo", &|| false),
        Err(Fault::UnknownHandle)
    ));
    let closed = || {
        facts
            .lock()
            .unwrap()
            .iter()
            .filter(|fact| matches!(fact, Fact::Closed { .. }))
            .count()
    };
    assert_eq!(closed(), 0);
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 1);
    assert!(matches!(spawn(), Err(Fault::Capacity)));
    fs::remove_file(tools.path().join("fail")).unwrap();
    bench.supervisor.reap();
    bench.supervisor.reap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            closed() == 1 && fs::read_dir(bench.state.path()).unwrap().count() == 0
        }),
        "reaper pool did not finish retry close in 5s"
    );
    let replacement = spawn().unwrap().handle.unwrap();
    bench.supervisor.close(&replacement, ws.path()).unwrap();
}

fn a_cold_turn_reports_its_measurements() {
    let bench = setup(Limits::default(), &[("ACP_PEER_USAGE", USAGE_WITH_COST)]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "usage")().expect("cold spawn");
    assert_eq!(turn.stop_reason, "end_turn");
    let telemetry = turn.telemetry.as_ref().expect("cold telemetry");
    assert!(telemetry.spawn_ms.is_some(), "cold spawnMs present");
    assert!(telemetry.first_update_ms.is_some(), "first update present");
    assert!(
        telemetry.turn_ms >= telemetry.first_update_ms.expect("first update"),
        "the turn spans its first update: {telemetry:?}"
    );
    assert!(telemetry.cpu_usec.is_some(), "cpu sampled at completion");
    assert!(
        telemetry.memory_bytes.is_some(),
        "memory sampled at completion"
    );
    assert_eq!(telemetry.usage_source, UsageSource::AcpContext);
    assert_eq!(
        telemetry.usage,
        Some(TurnUsage {
            context_used: 1200,
            context_size: 200000,
            cost: Some(Cost {
                amount: serde_json::Number::from_f64(0.25).expect("finite"),
                currency: "USD".into(),
            }),
        }),
        "the fixture usage reaches the turn verbatim"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_warm_send_reports_only_its_turn() {
    let bench = setup(
        Limits::default(),
        &[
            ("ACP_PEER_USAGE", USAGE_WITH_COST),
            ("ACP_PEER_USAGE_LATER", USAGE_NULL_COST),
        ],
    );
    let ws = tempfile::tempdir().unwrap();
    let spawned = spawn_source(&bench.supervisor, ws.path(), "usage")().expect("cold spawn");
    let handle = spawned.handle.expect("handle");
    let cold = spawned.telemetry.as_ref().expect("cold telemetry");
    assert!(
        cold.spawn_ms.is_some(),
        "the spawn turn carries its ready wait"
    );
    let warm = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "usage", &|| false)
        .expect("warm send");
    let warm_telemetry = warm.telemetry.as_ref().expect("warm telemetry");
    assert_eq!(warm_telemetry.spawn_ms, None, "a warm turn names no spawn");
    assert_eq!(warm_telemetry.usage_source, UsageSource::AcpContext);
    assert!(
        warm_telemetry.cpu_usec.is_some(),
        "the warm turn samples its cpu delta"
    );
    // A null cost on the second turn keeps the session's first cost.
    assert_eq!(
        warm_telemetry.usage,
        Some(TurnUsage {
            context_used: 200,
            context_size: 1000,
            cost: Some(Cost {
                amount: serde_json::Number::from_f64(0.25).expect("finite"),
                currency: "USD".into(),
            }),
        }),
    );
    bench.supervisor.close(&handle, ws.path()).expect("close");

    // A fresh worker starts with an empty cost store.
    let bench = setup(Limits::default(), &[("ACP_PEER_USAGE", USAGE_COSTLESS)]);
    let ws = tempfile::tempdir().unwrap();
    let fresh = spawn_source(&bench.supervisor, ws.path(), "usage")().expect("fresh spawn");
    let fresh_telemetry = fresh.telemetry.as_ref().expect("fresh telemetry");
    assert_eq!(fresh_telemetry.usage_source, UsageSource::AcpContext);
    assert_eq!(
        fresh_telemetry.usage,
        Some(TurnUsage {
            context_used: 100,
            context_size: 1000,
            cost: None,
        }),
        "a new session reports no retained cost"
    );
    bench
        .supervisor
        .close(&fresh.handle.expect("handle"), ws.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_silent_turn_has_no_first_update() {
    let bench = setup(Limits::default(), &[("ACP_PEER_USAGE", USAGE_COSTLESS)]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "silent")().expect("spawn");
    let telemetry = turn.telemetry.as_ref().expect("telemetry");
    assert_eq!(
        telemetry.first_update_ms, None,
        "a plan update is not a first update"
    );
    assert_eq!(telemetry.usage_source, UsageSource::AcpContext);
    assert_eq!(
        telemetry.usage,
        Some(TurnUsage {
            context_used: 100,
            context_size: 1000,
            cost: None,
        })
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
}

fn a_cancelled_response_still_reports() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "cancelled")().expect("spawn");
    assert_eq!(turn.stop_reason, "cancelled");
    let telemetry = turn
        .telemetry
        .as_ref()
        .expect("a cancelled turn reports too");
    assert_eq!(telemetry.usage_source, UsageSource::None);
    assert_eq!(telemetry.usage, None);
    assert_eq!(telemetry.first_update_ms, None);
    assert!(telemetry.spawn_ms.is_some());
    assert!(telemetry.cpu_usec.is_some());
    assert!(telemetry.memory_bytes.is_some());
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
}

fn a_turn_without_usage_reports_none() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "notify")().expect("spawn");
    assert_eq!(turn.stop_reason, "end_turn");
    let telemetry = turn.telemetry.as_ref().expect("telemetry");
    assert_eq!(telemetry.usage_source, UsageSource::None);
    assert_eq!(telemetry.usage, None);
    assert!(
        telemetry.first_update_ms.is_some(),
        "the answer chunk counts as the first update"
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
}

fn status_keeps_the_last_completed_turn() {
    // A delayed worker holds a starting row long enough to query it.
    let starting = setup(Limits::default(), &[("ACP_PEER_START_DELAY_MS", "3000")]);
    let starting_ws = tempfile::tempdir().unwrap();
    let pending = {
        let supervisor = Arc::clone(&starting.supervisor);
        let workspace = starting_ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.spawn(
                &mut Quiet,
                &Spawn::Source {
                    source: "peer".into(),
                    role: None,
                    fleet: None,
                },
                &workspace,
                "echo",
                &|| false,
                None,
            )
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || starting
            .supervisor
            .status(starting_ws.path(), None)
            .map(|rows| rows.iter().any(|row| row.state == "starting"))
            .unwrap_or(false)),
        "no starting row",
    );
    assert_eq!(
        starting
            .supervisor
            .status(starting_ws.path(), None)
            .unwrap()[0]
            .telemetry,
        None,
        "a starting session reports no turn",
    );
    let spawned = pending.join().expect("spawn thread").expect("spawn");
    starting
        .supervisor
        .close(&spawned.handle.expect("handle"), starting_ws.path())
        .expect("close");

    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "notify")().expect("spawn");
    let handle = turn.handle.expect("handle");
    let first = turn.telemetry.clone().expect("telemetry");
    let rows = bench
        .supervisor
        .status(ws.path(), Some(&handle))
        .expect("status");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].telemetry,
        Some(first.clone()),
        "the handle row keeps the turn"
    );
    assert_eq!(
        bench.supervisor.status(ws.path(), None).unwrap()[0].telemetry,
        None,
        "an unfiltered row carries no turn detail",
    );

    // A prompt the worker refuses leaves the session and the previous
    // snapshot untouched: its prompt log loses write permission, so the
    // fixture cannot record the prompt.
    let state_dir = fs::read_dir(bench.state.path())
        .unwrap()
        .next()
        .expect("one state directory")
        .unwrap()
        .path();
    let prompt_log = state_dir.join("prompts.log");
    fs::set_permissions(&prompt_log, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(
        matches!(
            bench
                .supervisor
                .send(&mut Quiet, &handle, ws.path(), "notify", &|| false),
            Err(Fault::WorkerRpc { .. })
        ),
        "expected the recoverable rpc failure",
    );
    fs::set_permissions(&prompt_log, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(first.clone()),
        "the refused prompt keeps the previous snapshot",
    );

    // A busy send keeps the snapshot of the last completed turn.
    let worker = {
        let supervisor = Arc::clone(&bench.supervisor);
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "slow 3000", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the session never turned busy",
    );
    assert!(matches!(
        bench
            .supervisor
            .send(&mut Quiet, &handle, ws.path(), "notify", &|| false),
        Err(Fault::Busy)
    ));
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(first.clone()),
        "the busy send keeps the previous snapshot",
    );
    let slow = worker.join().expect("turn thread").expect("turn result");
    let second = slow.telemetry.expect("telemetry");
    assert_eq!(second.spawn_ms, None);
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(second.clone()),
        "status follows the completed turn",
    );
    bench.supervisor.close(&handle, ws.path()).expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn all_eight_skip_clauses_render_for_hidden_labels() {
    let body_dir = tempfile::tempdir().unwrap();
    let absent = body_dir.path().join("absent.md");
    let long = "n".repeat(65);
    let names = [
        "../up/one",
        long.as_str(),
        "deep/dir",
        "with space",
        "semi;colon",
        "pipe|x",
        "star*key",
        "dollar$key",
    ];
    let mut registry = String::new();
    for name in names {
        registry.push_str(&quoted_source_table(
            name,
            &["ACP_PEER_TOKEN", "ACP_PEER_CONTROLS"],
        ));
    }
    registry.push_str(
        r#"
[[agent]]
name = "crowded"
description = "Skips eight hidden bindings"
"#,
    );
    for name in names {
        registry.push_str(&format!(
            r#"
[[agent.bind]]
source = "{name}"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
"#,
            absent.display().to_string(),
        ));
    }
    let bench = setup_agent(
        Limits::default(),
        &[("ACP_PEER_CONTROLS", MODE_CONTROL)],
        &registry,
    );
    let ws = tempfile::tempdir().unwrap();
    let error = spawn_agent(&bench.supervisor, "crowded", None, ws.path(), "notify")().unwrap_err();
    let expected = format!(
        "the agent has no runnable binding: {}",
        (1..=8)
            .map(|index| format!("binding {index} (<source>): body missing"))
            .collect::<Vec<_>>()
            .join("; "),
    );
    assert_eq!(error.to_string(), expected, "all eight clauses render");
    assert_eq!(error.to_string().matches("(<source>)").count(), 8);
    assert!(!error.to_string().contains("binding 9"));
    assert!(
        error.to_string().len() <= 1400,
        "the message stays bounded: {}",
        error.to_string().len()
    );
    let skips: Vec<String> = bench
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("skipped binding"))
        .cloned()
        .collect();
    assert_eq!(skips.len(), 8, "eight skip log lines: {skips:?}");
    assert!(skips.iter().all(|line| line.contains("(<source>)")));
    assert!(
        !bench
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("worker acporter-w-")),
        "no worker started"
    );
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

/// One source whose pass-through list omits the capability variable, so
/// the per-binding literal decides what the worker advertises.
fn capability_source() -> String {
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acp_peer"));
    format!(
        "[sources.cap]\ncommand = {:?}\nargs = []\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_TRANSCRIPT\", \"ACP_PEER_CONTROLS\"]\n",
        peer.display(),
    )
}

fn capability_agent(name: &str, body: &Path, capable: bool) -> String {
    let env = if capable {
        "env = { ACP_PEER_SYSTEM_PROMPT = \"1\" }\n"
    } else {
        ""
    };
    format!(
        r#"
[[agent]]
name = "{name}"
description = "Carries a role body"

[[agent.bind]]
source = "cap"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
{env}"#,
        body.display().to_string(),
    )
}

fn each_worker_evaluates_its_own_capabilities() {
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, "capability body sentinel").unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("capable.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &format!(
            "{}{}",
            capability_source(),
            capability_agent("shaped", &body_path, true)
        ),
    );
    let turn = spawn_agent(&bench.supervisor, "shaped", None, ws.path(), "notify")()
        .expect("the capable worker starts");
    assert_eq!(turn.stop_reason, "end_turn");
    let entries = transcript_entries(&transcript_path);
    let session_new = entries
        .iter()
        .find(|(method, _)| method == "session/new")
        .expect("session/new");
    assert_eq!(
        session_new.1["systemPrompt"]["content"][0]["text"],
        json!("capability body sentinel"),
        "the capable worker receives the body",
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");

    // A second worker of the same source advertises nothing: its own
    // initialize result decides, and the body never reaches session/new.
    let ws2 = tempfile::tempdir().unwrap();
    let transcript_path = ws2.path().join("plain.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &format!(
            "{}{}",
            capability_source(),
            capability_agent("plain", &body_path, false)
        ),
    );
    let error = spawn_agent(&bench.supervisor, "plain", None, ws2.path(), "notify")().unwrap_err();
    assert_eq!(
        error.to_string(),
        "the agent has no runnable binding: plain: binding 1 (cap): capability `systemPrompt` is missing",
    );
    let entries = transcript_entries(&transcript_path);
    assert_eq!(entries.len(), 1, "initialize only: {entries:?}");
    assert_eq!(entries[0].0, "initialize");
    let unit = started_unit(&bench.log);
    assert_eq!(bench.manager.show(&unit).unwrap().active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    for line in bench.log.lock().unwrap().iter() {
        assert!(
            !line.contains("capability body sentinel"),
            "the log carries the body: {line}"
        );
    }

    // A third worker of the same source advertises again: no capability
    // state outlives a worker.
    let ws3 = tempfile::tempdir().unwrap();
    let transcript_path = ws3.path().join("again.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &format!(
            "{}{}",
            capability_source(),
            capability_agent("shaped", &body_path, true)
        ),
    );
    let turn = spawn_agent(&bench.supervisor, "shaped", None, ws3.path(), "notify")()
        .expect("the third worker is evaluated on its own result");
    assert_eq!(turn.stop_reason, "end_turn");
    let entries = transcript_entries(&transcript_path);
    assert!(
        entries
            .iter()
            .any(|(method, params)| method == "session/new"
                && params["systemPrompt"]["content"][0]["text"]
                    == json!("capability body sentinel"))
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws3.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn an_unconfirmed_route_refuses_a_body_spawn() {
    const BODY: &str = "unconfirmed body sentinel";
    const LITERAL: &str = "route literal sentinel";
    let body_dir = tempfile::tempdir().unwrap();
    let body_path = body_dir.path().join("role.md");
    fs::write(&body_path, BODY).unwrap();
    let ws = tempfile::tempdir().unwrap();
    let transcript_path = ws.path().join("transcript.jsonl");
    let bench = setup_agent(
        Limits::default(),
        &[
            ("ACP_PEER_CONTROLS", MODE_CONTROL),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            ("ACP_PEER_UNCONFIRMED", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript_path.to_str().expect("utf8 transcript path"),
            ),
        ],
        &format!(
            r#"
[[agent]]
name = "routed"
description = "Carries a body and a rejected selection"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {:?}
env = {{ ACP_PEER_LITERAL = "{LITERAL}" }}
"#,
            body_path.display().to_string(),
        ),
    );
    let error = spawn_agent(&bench.supervisor, "routed", None, ws.path(), "notify")().unwrap_err();
    assert!(
        matches!(
            &error,
            Fault::Protocol { reason } if *reason == "requested selection was not confirmed"
        ),
        "expected the unconfirmed route refusal, got {error}"
    );
    assert_eq!(error.code(), "worker_protocol");
    let entries = transcript_entries(&transcript_path);
    assert_eq!(
        entries
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["initialize", "session/new", "session/set_config_option"],
        "the body reaches session/new and no prompt follows",
    );
    assert_eq!(
        entries[1].1["systemPrompt"]["content"][0]["text"],
        json!(BODY),
        "the body was delivered before the route refusal",
    );
    let unit = started_unit(&bench.log);
    assert_eq!(bench.manager.show(&unit).unwrap().active, "inactive");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
    for line in bench.log.lock().unwrap().iter() {
        assert!(!line.contains(BODY), "the log carries the body: {line}");
        assert!(
            !line.contains(LITERAL),
            "the log carries the literal: {line}"
        );
    }
    assert!(!error.to_string().contains(BODY));
    assert!(!error.to_string().contains(LITERAL));
}

fn first_update_latches_one_kind_per_turn() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "usage")().expect("message turn");
    let telemetry = turn.telemetry.as_ref().expect("telemetry");
    assert!(
        telemetry.first_update_ms.is_some(),
        "a message chunk latches the first update"
    );
    assert_eq!(telemetry.usage_source, UsageSource::None);
    let handle = turn.handle.expect("handle");

    let warm = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "flood 1", &|| false)
        .expect("thought turn");
    assert!(
        warm.telemetry
            .as_ref()
            .expect("telemetry")
            .first_update_ms
            .is_some(),
        "a thought chunk latches on its own",
    );

    let warm = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "tools 1", &|| false)
        .expect("tool turn");
    assert!(
        warm.telemetry
            .as_ref()
            .expect("telemetry")
            .first_update_ms
            .is_some(),
        "a tool call latches on its own",
    );
    bench.supervisor.close(&handle, ws.path()).expect("close");

    // A usage update alone never latches, and measured zeros stay zeros.
    let bench = setup(
        Limits::default(),
        &[(
            "ACP_PEER_USAGE",
            r#"[{"sessionUpdate": "usage_update", "used": 0, "size": 0, "cost": {"amount": 0, "currency": "credits"}}]"#,
        )],
    );
    let ws = tempfile::tempdir().unwrap();
    let turn = spawn_source(&bench.supervisor, ws.path(), "silent")().expect("silent turn");
    let telemetry = turn.telemetry.as_ref().expect("telemetry");
    assert_eq!(
        telemetry.first_update_ms, None,
        "usage and metadata are not activity",
    );
    assert_eq!(telemetry.usage_source, UsageSource::AcpContext);
    assert_eq!(
        telemetry.usage,
        Some(TurnUsage {
            context_used: 0,
            context_size: 0,
            cost: Some(Cost {
                amount: serde_json::Number::from(0),
                currency: "credits".into(),
            }),
        }),
        "measured zeros stay zeros",
    );
    bench
        .supervisor
        .close(&turn.handle.expect("handle"), ws.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn snapshots_survive_overlap_abort_and_overflow() {
    let bench = setup(Limits::default(), &[]);
    let ws = tempfile::tempdir().unwrap();
    let spawned = spawn_source(&bench.supervisor, ws.path(), "notify")().expect("spawn");
    let handle = spawned.handle.expect("handle");
    let first = spawned.telemetry.clone().expect("telemetry");

    // Status queries that overlap a send keep reporting the last snapshot.
    let worker = {
        let supervisor = Arc::clone(&bench.supervisor);
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "slow 3000", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the send never turned busy",
    );
    for _ in 0..3 {
        let rows = bench.supervisor.status(ws.path(), Some(&handle)).unwrap();
        assert_eq!(rows[0].state, "busy");
        assert_eq!(
            rows[0].telemetry,
            Some(first.clone()),
            "the prior snapshot holds during a send",
        );
    }
    let warm = worker.join().expect("send thread").expect("warm turn");
    assert_eq!(warm.telemetry.as_ref().unwrap().spawn_ms, None);
    let second = warm.telemetry.expect("telemetry");
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(second.clone()),
    );

    // An abortable turn parks until the cancel: the prior snapshot holds
    // while it runs, and the worker's cancelled answer replaces it before
    // the session idles.
    let worker = {
        let supervisor = Arc::clone(&bench.supervisor);
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "await-cancel", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the abortable turn never turned busy",
    );
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(second.clone()),
        "the prior snapshot holds while the abortable turn runs",
    );
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    let aborted = worker.join().expect("send thread").expect("cancelled turn");
    assert_eq!(aborted.stop_reason, "cancelled");
    let cancelled = aborted.telemetry.expect("a cancelled turn reports");
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(cancelled.clone()),
        "the replacement lands before the session idles",
    );

    // A silent abort reclaims the session; nothing stays addressable.
    let worker = {
        let supervisor = Arc::clone(&bench.supervisor);
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.send(&mut Quiet, &handle, &workspace, "slow 3000", &|| false)
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), Some(&handle))
            .map(|rows| rows.iter().any(|row| row.state == "busy"))
            .unwrap_or(false)),
        "the aborting send never turned busy",
    );
    assert_eq!(
        bench.supervisor.status(ws.path(), Some(&handle)).unwrap()[0].telemetry,
        Some(cancelled.clone()),
        "the prior snapshot holds while the abort lands",
    );
    bench.supervisor.cancel(&handle, ws.path()).expect("cancel");
    assert!(
        matches!(worker.join().expect("send thread"), Err(Fault::Cancelled)),
        "expected the cancelled fault",
    );
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), None)
            .map(|rows| rows.is_empty())
            .unwrap_or(false)),
        "the reclaimed session stayed listed",
    );
    assert!(matches!(
        bench.supervisor.status(ws.path(), Some(&handle)),
        Err(Fault::UnknownHandle)
    ));

    // An overflowing answer reclaims the session with a bare fault.
    let spawned = spawn_source(&bench.supervisor, ws.path(), "notify")().expect("spawn");
    let handle = spawned.handle.expect("handle");
    let error = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "answer 1048576", &|| false)
        .unwrap_err();
    assert!(
        matches!(error, Fault::OutputLimit),
        "expected the output limit, got {error}"
    );
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), None)
            .map(|rows| rows.is_empty())
            .unwrap_or(false)),
        "the overflowing session stayed listed",
    );
    assert!(matches!(
        bench.supervisor.status(ws.path(), Some(&handle)),
        Err(Fault::UnknownHandle)
    ));
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn two_concurrent_handles_keep_their_own_snapshots() {
    let bench = setup(Limits::default(), &[]);
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();
    let pending = {
        let supervisor = Arc::clone(&bench.supervisor);
        let workspace = ws1.path().to_path_buf();
        thread::spawn(move || {
            supervisor.spawn(
                &mut Quiet,
                &Spawn::Source {
                    source: "peer".into(),
                    role: None,
                    fleet: None,
                },
                &workspace,
                "slow 3000",
                &|| false,
                None,
            )
        })
    };
    let fast = spawn_source(&bench.supervisor, ws2.path(), "notify")()
        .expect("the second spawn runs concurrently");
    let fast_handle = fast.handle.expect("handle");
    let fast_telemetry = fast.telemetry.clone().expect("telemetry");
    let rows = bench
        .supervisor
        .status(ws2.path(), Some(&fast_handle))
        .unwrap();
    assert_eq!(rows[0].telemetry, Some(fast_telemetry.clone()));

    let slow = pending.join().expect("spawn thread").expect("slow spawn");
    let slow_handle = slow.handle.expect("handle");
    let slow_telemetry = slow.telemetry.clone().expect("telemetry");
    assert_eq!(
        bench
            .supervisor
            .status(ws1.path(), Some(&slow_handle))
            .unwrap()[0]
            .telemetry,
        Some(slow_telemetry.clone()),
    );
    assert_eq!(
        bench
            .supervisor
            .status(ws2.path(), Some(&fast_handle))
            .unwrap()[0]
            .telemetry,
        Some(fast_telemetry.clone()),
        "the finished handle keeps its own snapshot",
    );
    assert!(matches!(
        bench.supervisor.status(ws1.path(), Some(&fast_handle)),
        Err(Fault::UnknownHandle)
    ));
    bench
        .supervisor
        .close(&slow_handle, ws1.path())
        .expect("close");
    bench
        .supervisor
        .close(&fast_handle, ws2.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn a_new_handle_starts_with_no_snapshot() {
    let bench = setup(
        Limits::default(),
        &[
            ("ACP_PEER_USAGE", USAGE_WITH_COST),
            ("ACP_PEER_USAGE_LATER", USAGE_NULL_COST),
        ],
    );
    let ws = tempfile::tempdir().unwrap();
    let spawned = spawn_source(&bench.supervisor, ws.path(), "usage")().expect("spawn");
    let first_handle = spawned.handle.expect("handle");
    let warm = bench
        .supervisor
        .send(&mut Quiet, &first_handle, ws.path(), "usage", &|| false)
        .expect("warm turn");
    let warm_telemetry = warm.telemetry.expect("telemetry");
    assert_eq!(
        bench
            .supervisor
            .status(ws.path(), Some(&first_handle))
            .unwrap()[0]
            .telemetry,
        Some(warm_telemetry.clone()),
    );
    bench
        .supervisor
        .close(&first_handle, ws.path())
        .expect("close");
    assert!(
        matches!(
            bench.supervisor.status(ws.path(), Some(&first_handle)),
            Err(Fault::UnknownHandle)
        ),
        "the closed snapshot is gone with its session",
    );

    // The replacement session exposes nothing until its own turn ends:
    // unfiltered rows carry no detail and no handle resolves yet.
    let pending = {
        let supervisor = Arc::clone(&bench.supervisor);
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || {
            supervisor.spawn(
                &mut Quiet,
                &Spawn::Source {
                    source: "peer".into(),
                    role: None,
                    fleet: None,
                },
                &workspace,
                "slow 3000",
                &|| false,
                None,
            )
        })
    };
    assert!(
        wait_until(Duration::from_secs(20), || bench
            .supervisor
            .status(ws.path(), None)
            .map(|rows| rows.iter().any(|row| row.state != "idle"))
            .unwrap_or(false)),
        "the replacement session never appeared",
    );
    let rows = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(rows[0].telemetry, None, "no completed turn, no detail");
    assert!(
        matches!(
            bench.supervisor.status(ws.path(), Some("deadbeef")),
            Err(Fault::UnknownHandle)
        ),
        "no snapshot answers before the handle exists",
    );
    let fresh = pending.join().expect("spawn thread").expect("fresh spawn");
    let fresh_handle = fresh.handle.expect("handle");
    let fresh_telemetry = fresh.telemetry.expect("telemetry");
    assert!(
        fresh_telemetry.spawn_ms.is_some(),
        "the new handle turns cold",
    );
    assert_eq!(
        bench
            .supervisor
            .status(ws.path(), Some(&fresh_handle))
            .unwrap()[0]
            .telemetry,
        Some(fresh_telemetry.clone()),
        "the new handle reports only its own turn",
    );
    bench
        .supervisor
        .close(&fresh_handle, ws.path())
        .expect("close");
    assert_eq!(fs::read_dir(bench.state.path()).unwrap().count(), 0);
}

fn main() {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    if let Some((command, rest)) = args.split_first()
        && command.to_str() == Some("gate")
    {
        let code = match gate::run(rest) {
            Ok(()) => 0,
            Err((code, message)) => {
                eprintln!("acporter: {message}");
                code
            }
        };
        std::process::exit(i32::from(code as u8));
    }
    let mut ignored = false;
    let mut filters: Vec<String> = Vec::new();
    for arg in &args {
        let Some(text) = arg.to_str() else { continue };
        if text == "--ignored" {
            ignored = true;
        } else if !text.starts_with('-') {
            filters.push(text.to_string());
        }
    }
    let scenarios: [(&str, fn()); 72] = [
        (
            "failed_close_holds_capacity_until_reap",
            failed_close_holds_capacity_until_reap,
        ),
        (
            "a_bundle_is_applied_in_order_before_the_prompt",
            a_bundle_is_applied_in_order_before_the_prompt,
        ),
        (
            "a_cancelled_partial_bundle_reclaims_the_worker_without_a_prompt",
            a_cancelled_partial_bundle_reclaims_the_worker_without_a_prompt,
        ),
        (
            "a_catalog_model_selection_publishes_only_an_approved_display_name",
            a_catalog_model_selection_publishes_only_an_approved_display_name,
        ),
        (
            "a_catalog_role_binding_publishes_no_role_but_proves_raw_provenance",
            a_catalog_role_binding_publishes_no_role_but_proves_raw_provenance,
        ),
        (
            "the_same_text_under_another_control_stays_unpublished",
            the_same_text_under_another_control_stays_unpublished,
        ),
        (
            "the_same_text_from_another_source_stays_unpublished",
            the_same_text_from_another_source_stays_unpublished,
        ),
        (
            "a_value_proven_name_stays_unpublished",
            a_value_proven_name_stays_unpublished,
        ),
        (
            "a_launch_default_publishes_only_an_approved_model",
            a_launch_default_publishes_only_an_approved_model,
        ),
        (
            "an_option_less_confirmation_still_publishes_the_selection",
            an_option_less_confirmation_still_publishes_the_selection,
        ),
        (
            "the_ready_fact_reports_the_read_only_lifecycle",
            the_ready_fact_reports_the_read_only_lifecycle,
        ),
        (
            "a_confirmed_but_unapproved_model_stays_unpublished",
            a_confirmed_but_unapproved_model_stays_unpublished,
        ),
        (
            "a_pinned_binding_never_escapes_the_fleet",
            a_pinned_binding_never_escapes_the_fleet,
        ),
        (
            "a_pinned_binding_never_falls_through",
            a_pinned_binding_never_falls_through,
        ),
        (
            "a_qualified_read_only_agent_never_writes_or_gets_approval",
            a_qualified_read_only_agent_never_writes_or_gets_approval,
        ),
        (
            "a_qualified_read_only_bundle_with_extras_and_body_stays_confined",
            a_qualified_read_only_bundle_with_extras_and_body_stays_confined,
        ),
        (
            "a_read_only_bundle_invalidated_by_a_later_selection_reclaims_without_fallback",
            a_read_only_bundle_invalidated_by_a_later_selection_reclaims_without_fallback,
        ),
        (
            "a_raw_source_outside_the_fleet_starts_no_worker",
            a_raw_source_outside_the_fleet_starts_no_worker,
        ),
        (
            "a_read_only_decline_reports_other",
            a_read_only_decline_reports_other,
        ),
        (
            "a_writable_agent_writes_the_workspace",
            a_writable_agent_writes_the_workspace,
        ),
        (
            "an_agent_outside_the_fleet_starts_no_worker",
            an_agent_outside_the_fleet_starts_no_worker,
        ),
        (
            "an_agent_starts_its_first_runnable_binding",
            an_agent_starts_its_first_runnable_binding,
        ),
        (
            "an_ordinary_worker_reaches_the_user_manager",
            an_ordinary_worker_reaches_the_user_manager,
        ),
        (
            "an_unconfirmed_bundle_reclaims_the_worker_without_a_prompt",
            an_unconfirmed_bundle_reclaims_the_worker_without_a_prompt,
        ),
        (
            "an_unknown_or_disabled_agent_starts_no_worker",
            an_unknown_or_disabled_agent_starts_no_worker,
        ),
        (
            "an_unpinned_agent_skips_bindings_outside_the_fleet",
            an_unpinned_agent_skips_bindings_outside_the_fleet,
        ),
        (
            "an_unqualified_read_only_binding_is_unavailable",
            an_unqualified_read_only_binding_is_unavailable,
        ),
        (
            "an_unknown_fleet_starts_no_worker",
            an_unknown_fleet_starts_no_worker,
        ),
        (
            "answer_budget_terminates_the_turn",
            answer_budget_terminates_the_turn,
        ),
        (
            "answer_bytes_survive_rejected_chunks_and_failures",
            answer_bytes_survive_rejected_chunks_and_failures,
        ),
        (
            "binding_env_reaches_only_its_worker",
            binding_env_reaches_only_its_worker,
        ),
        (
            "busy_and_capacity_with_small_limits",
            busy_and_capacity_with_small_limits,
        ),
        (
            "cancel_binds_to_the_admitted_token",
            cancel_binds_to_the_admitted_token,
        ),
        ("cancel_races_and_reclaims", cancel_races_and_reclaims),
        ("closed_emits_once_per_worker", closed_emits_once_per_worker),
        ("deadlines_report_their_phase", deadlines_report_their_phase),
        ("facts_follow_one_turn", facts_follow_one_turn),
        (
            "fleet_checks_follow_agent_checks",
            fleet_checks_follow_agent_checks,
        ),
        (
            "no_permitted_binding_is_unavailable",
            no_permitted_binding_is_unavailable,
        ),
        (
            "permission_outcomes_classify_every_path",
            permission_outcomes_classify_every_path,
        ),
        (
            "idle_session_closes_after_its_ttl",
            idle_session_closes_after_its_ttl,
        ),
        (
            "start_deadline_fails_and_reclaims",
            start_deadline_fails_and_reclaims,
        ),
        (
            "the_approved_multiword_model_publishes",
            the_approved_multiword_model_publishes,
        ),
        (
            "the_bundle_shares_one_startup_deadline",
            the_bundle_shares_one_startup_deadline,
        ),
        (
            "the_first_binding_wins_when_both_sources_resolve",
            the_first_binding_wins_when_both_sources_resolve,
        ),
        (
            "turn_counters_start_at_one_per_worker",
            turn_counters_start_at_one_per_worker,
        ),
        (
            "a_body_reaches_session_new_before_the_prompt",
            a_body_reaches_session_new_before_the_prompt,
        ),
        (
            "an_fx_worker_receives_the_body_as_one_text_block",
            an_fx_worker_receives_the_body_as_one_text_block,
        ),
        (
            "a_body_without_capability_refuses_before_session_new",
            a_body_without_capability_refuses_before_session_new,
        ),
        (
            "a_changed_body_applies_to_the_next_spawn_only",
            a_changed_body_applies_to_the_next_spawn_only,
        ),
        (
            "a_pinned_bad_body_reports_its_clause",
            a_pinned_bad_body_reports_its_clause,
        ),
        (
            "a_rejected_body_reports_only_the_code",
            a_rejected_body_reports_only_the_code,
        ),
        (
            "an_excluded_or_unqualified_binding_is_never_inspected",
            an_excluded_or_unqualified_binding_is_never_inspected,
        ),
        (
            "an_unrunnable_body_skips_to_the_next_binding",
            an_unrunnable_body_skips_to_the_next_binding,
        ),
        (
            "another_version_or_a_rejected_initialize_starts_no_prompt",
            another_version_or_a_rejected_initialize_starts_no_prompt,
        ),
        (
            "body_failure_classes_map_to_their_fixed_text",
            body_failure_classes_map_to_their_fixed_text,
        ),
        (
            "a_backpressured_body_write_ends_at_its_deadline_or_cancel",
            a_backpressured_body_write_ends_at_its_deadline_or_cancel,
        ),
        (
            "a_bound_literal_never_reaches_a_worker_error",
            a_bound_literal_never_reaches_a_worker_error,
        ),
        (
            "a_path_shaped_or_oversized_source_shows_the_placeholder",
            a_path_shaped_or_oversized_source_shows_the_placeholder,
        ),
        (
            "a_cold_turn_reports_its_measurements",
            a_cold_turn_reports_its_measurements,
        ),
        (
            "a_warm_send_reports_only_its_turn",
            a_warm_send_reports_only_its_turn,
        ),
        (
            "a_silent_turn_has_no_first_update",
            a_silent_turn_has_no_first_update,
        ),
        (
            "a_cancelled_response_still_reports",
            a_cancelled_response_still_reports,
        ),
        (
            "a_turn_without_usage_reports_none",
            a_turn_without_usage_reports_none,
        ),
        (
            "status_keeps_the_last_completed_turn",
            status_keeps_the_last_completed_turn,
        ),
        (
            "all_eight_skip_clauses_render_for_hidden_labels",
            all_eight_skip_clauses_render_for_hidden_labels,
        ),
        (
            "each_worker_evaluates_its_own_capabilities",
            each_worker_evaluates_its_own_capabilities,
        ),
        (
            "an_unconfirmed_route_refuses_a_body_spawn",
            an_unconfirmed_route_refuses_a_body_spawn,
        ),
        (
            "first_update_latches_one_kind_per_turn",
            first_update_latches_one_kind_per_turn,
        ),
        (
            "snapshots_survive_overlap_abort_and_overflow",
            snapshots_survive_overlap_abort_and_overflow,
        ),
        (
            "two_concurrent_handles_keep_their_own_snapshots",
            two_concurrent_handles_keep_their_own_snapshots,
        ),
        (
            "a_new_handle_starts_with_no_snapshot",
            a_new_handle_starts_with_no_snapshot,
        ),
    ];
    if !ignored {
        println!("running 0 tests");
        println!(
            "test result: ok. 0 passed; 0 failed; {} ignored; 0 measured; 0 filtered out",
            scenarios.len()
        );
        return;
    }
    let selected: Vec<&(&str, fn())> = scenarios
        .iter()
        .filter(|(name, _)| {
            filters.is_empty() || filters.iter().any(|filter| name.contains(filter))
        })
        .collect();
    println!("running {} tests", selected.len());
    let mut failed = 0usize;
    let began = Instant::now();
    for (name, test) in &selected {
        print!("test {name} ... ");
        io::stdout().flush().unwrap();
        match std::panic::catch_unwind(test) {
            Ok(()) => println!("ok"),
            Err(payload) => {
                failed += 1;
                println!("FAILED");
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                    .unwrap_or_else(|| String::from("panic"));
                println!("thread '{name}' panicked: {message}");
            }
        }
    }
    let status = if failed == 0 { "ok" } else { "FAILED" };
    println!(
        "test result: {status}. {} passed; {failed} failed; 0 ignored; 0 measured; {} filtered out; finished in {:.2?}s",
        selected.len() - failed,
        scenarios.len() - selected.len(),
        began.elapsed().as_secs_f64(),
    );
    if failed > 0 {
        std::process::exit(101);
    }
}
