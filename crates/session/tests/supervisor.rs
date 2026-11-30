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
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use session::acp::{Decision, Permission, TurnSink};
use session::manager::Manager;
use session::observe::{self, DeadlinePhase, Exit, Fact, Outcome, ToolKind, ToolStatus};
use session::registry::Registry;
use session::supervisor::{Config, Fault, Limits, MAX_ANSWER, Spawn, Supervisor, TurnToken};
use tempfile::TempDir;

struct Quiet;

impl TurnSink for Quiet {}

fn token() -> Arc<TurnToken> {
    Arc::new(TurnToken::new())
}

struct Bench {
    supervisor: Arc<Supervisor>,
    log: Arc<Mutex<Vec<String>>>,
    state: TempDir,
    manager: Manager,
}

fn write_registry(path: &Path) {
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acp_peer"));
    let text = format!(
        "[sources.peer]\ncommand = {:?}\nargs = []\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_START_DELAY_MS\", \"ACP_PEER_META_MODELS\"]\n",
        peer.display(),
    );
    fs::write(path, text).unwrap();
}

fn setup(limits: Limits, vars: &[(&str, &str)]) -> Bench {
    setup_with(limits, vars, observe::discard())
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
    (setup_with(limits, vars, observer), facts)
}

fn setup_with(
    limits: Limits,
    vars: &[(&str, &str)],
    observer: Arc<dyn observe::Observer>,
) -> Bench {
    let connect =
        || Manager::connect(|name| std::env::var_os(name)).expect("reachable user manager");
    let control = connect();
    let registry_home = tempfile::tempdir().unwrap();
    let registry_file = registry_home.path().join("sources.toml");
    write_registry(&registry_file);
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
        manager: connect(),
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
        if bench.supervisor.status(ws.path(), None).unwrap().is_empty() {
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
        !facts
            .lock()
            .unwrap()
            .iter()
            .any(|fact| matches!(fact, Fact::Ready { model: Some(_), .. })),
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
            Fact::Ready { model: Some(model), .. } if model == "Gemini 3.8 Flash"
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
                    role: None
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
        matches!(steps.next(), Some(Fact::TurnBegan { warm: false, .. })),
        "expected a cold TurnBegan"
    );
    assert!(
        matches!(steps.next(), Some(Fact::FirstAnswer { elapsed, .. }) if !elapsed.is_zero()),
        "expected FirstAnswer"
    );
    assert!(
        matches!(
            steps.next(),
            Some(Fact::ToolCall {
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
                outcome: Outcome::EndTurn,
                ..
            })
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
        matches!(warm_facts[0], Fact::TurnBegan { warm: true, .. }),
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
        elapsed,
        outcome: Outcome::EndTurn,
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
        matches!(permission_facts[0], Fact::TurnBegan { warm: true, .. }),
        "{:?}",
        permission_facts[0]
    );
    assert!(
        matches!(permission_facts[1], Fact::PermissionBegan { .. }),
        "{:?}",
        permission_facts[1]
    );
    let Fact::PermissionEnded { elapsed, .. } = &permission_facts[2] else {
        panic!("expected PermissionEnded, got {:?}", permission_facts[2]);
    };
    let Fact::TurnEnded {
        permissions,
        outcome: Outcome::EndTurn,
        ..
    } = &permission_facts[3]
    else {
        panic!("expected TurnEnded, got {:?}", permission_facts[3]);
    };
    assert!(*permissions >= *elapsed, "{permissions:?} < {elapsed:?}");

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
        matches!(events[2], Fact::PermissionEnded { .. }),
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
                phase: DeadlinePhase::Permission,
                elapsed,
                ..
            } if *elapsed >= Duration::from_millis(50)
        ),
        "{:?}",
        events[2]
    );
    assert!(
        matches!(events[3], Fact::PermissionEnded { .. }),
        "{:?}",
        events[3]
    );
    assert!(
        matches!(
            events[4],
            Fact::TurnEnded {
                outcome: Outcome::EndTurn,
                ..
            }
        ),
        "{:?}",
        events[4]
    );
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
    let scenarios: [(&str, fn()); 10] = [
        (
            "a_confirmed_but_unapproved_model_stays_unpublished",
            a_confirmed_but_unapproved_model_stays_unpublished,
        ),
        (
            "answer_budget_terminates_the_turn",
            answer_budget_terminates_the_turn,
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
        ("facts_follow_one_turn", facts_follow_one_turn),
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
        ("deadlines_report_their_phase", deadlines_report_their_phase),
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
