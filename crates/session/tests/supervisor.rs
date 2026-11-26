//! Manager-tier tests for supervised sessions.
//!
//! The target runs without the libtest harness so the supervisor's
//! `current_exe gate` invocation dispatches through the real acporter gate
//! source included below. The scenarios need a reachable user manager and run
//! only when `--ignored` is passed, like a libtest `#[ignore]` run.

#[path = "../../acporter/src/gate.rs"]
mod gate;

const USAGE: &str = "usage: acporter daemon [--memory-max-mib <MiB>] | acporter gate [--env NAME]... -- PROGRAM [ARG...]";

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

use session::acp::TurnSink;
use session::manager::Manager;
use session::registry::Registry;
use session::supervisor::{Config, Fault, Limits, Supervisor};
use tempfile::TempDir;

struct Quiet;

impl TurnSink for Quiet {}

struct Bench {
    supervisor: Arc<Supervisor>,
    log: Arc<Mutex<Vec<String>>>,
    state: TempDir,
    manager: Manager,
}

fn write_registry(path: &Path) {
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acp_peer"));
    let text = format!(
        "[sources.peer]\ncommand = {:?}\nargs = []\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_START_DELAY_MS\"]\n",
        peer.display(),
    );
    fs::write(path, text).unwrap();
}

fn setup(limits: Limits, vars: &[(&str, &str)]) -> Bench {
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
        .spawn(&mut Quiet, "peer", ws.path(), "echo")
        .expect("spawn");
    assert_eq!(turn.stop_reason, "end_turn");
    assert!(turn.handle.is_some());
    let status = bench.supervisor.status(ws.path(), None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].state, "idle");
    assert_eq!(status[0].source, "peer");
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
        .spawn(&mut Quiet, "peer", ws.path(), "echo")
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
        .spawn(&mut Quiet, "peer", ws.path(), "echo")
        .expect("spawn");
    let handle = first.handle.expect("handle");
    let worker = {
        let supervisor = bench.supervisor.clone();
        let handle = handle.clone();
        let workspace = ws.path().to_path_buf();
        thread::spawn(move || supervisor.send(&mut Quiet, &handle, &workspace, "slow 3000"))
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
                .send(&mut Quiet, &handle, ws.path(), "echo"),
            Err(Fault::Busy)
        ),
        "expected Busy"
    );
    assert!(
        matches!(
            bench
                .supervisor
                .spawn(&mut Quiet, "peer", ws.path(), "echo"),
            Err(Fault::Capacity)
        ),
        "expected Capacity"
    );
    let turn = worker.join().expect("turn thread").expect("turn result");
    assert_eq!(turn.stop_reason, "end_turn");
    let again = bench
        .supervisor
        .send(&mut Quiet, &handle, ws.path(), "echo")
        .expect("send after the turn");
    assert_eq!(again.stop_reason, "end_turn");
    bench.supervisor.close(&handle, ws.path()).expect("close");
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
    let scenarios: [(&str, fn()); 3] = [
        (
            "busy_and_capacity_with_small_limits",
            busy_and_capacity_with_small_limits,
        ),
        (
            "idle_session_closes_after_its_ttl",
            idle_session_closes_after_its_ttl,
        ),
        (
            "start_deadline_fails_and_reclaims",
            start_deadline_fails_and_reclaims,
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
