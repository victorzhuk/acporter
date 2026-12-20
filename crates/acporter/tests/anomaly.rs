//! Anomaly scenarios over the private socket: runtime findings, deadline
//! findings, retry loops, restart survival and local detector executables
//! under the engine protocol. Every test needs a user manager and runs
//! `#[ignore]`d, serially, behind the disposable manager wrapper.

mod support;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use support::{
    Client, Daemon, Reply, close, decision, hello, history, observe, private_dir, send, snapshot,
    spawn, status, unit_name, wait_until,
};

const CALL: Duration = Duration::from_secs(20);

/// Manager-tier scenarios assert their prerequisites instead of skipping.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid", "unshare"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

fn err_of(reply: Reply) -> (String, String) {
    match reply {
        Reply::Err { code, message } => (code, message),
        other => panic!("expected an error reply, got {other:?}"),
    }
}

fn handle_of(spawned: Value) -> String {
    spawned["handle"]
        .as_str()
        .expect("the spawn returns a handle")
        .to_string()
}

fn frame_line_of(client: &mut Client, deadline: Duration) -> Value {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    serde_json::from_str(&line).expect("the frame parses")
}

/// Reads through unrelated frames until the terminal frame of `id`.
fn terminal_of(client: &mut Client, id: u64, deadline: Duration) -> Value {
    let end = Instant::now() + deadline;
    loop {
        let now = Instant::now();
        assert!(
            now < end,
            "the terminal frame of operation {id} never arrived"
        );
        let frame = frame_line_of(client, end - now);
        if frame.get("observation").is_some() {
            continue;
        }
        if frame["id"].as_u64() != Some(id) {
            continue;
        }
        if frame.get("update").is_some()
            || frame.get("session").is_some()
            || frame.get("permission").is_some()
        {
            continue;
        }
        let ended = frame.get("error").is_some()
            || frame["ok"].get("stopReason").is_some()
            || frame["ok"].get("handle").is_some();
        if !ended {
            continue;
        }
        return frame;
    }
}

/// A client past the hello handshake, for scenarios that drive the raw wire.
fn raw_client(daemon: &Daemon) -> Client {
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = frame_line_of(&mut client, CALL);
    assert_eq!(reply["ok"]["revision"], 1, "the hello reply: {reply}");
    client
}

fn snapshot_of(client: &mut Client, cwd: Option<&Path>) -> Value {
    ok_of(client.call(snapshot(cwd), CALL))
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock works")
        .as_secs()
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 14_695_981_039_346_656_037;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

/// The workspace key the daemon derives, computed the same way independently.
fn expected_key(path: &Path) -> String {
    let canonical = fs::canonicalize(path).expect("the workspace canonicalizes");
    let bytes = canonical.to_string_lossy().as_bytes().to_vec();
    let mut reversed = bytes.clone();
    reversed.reverse();
    format!("{:016x}{:016x}", fnv1a(&bytes), fnv1a(&reversed))
}

fn workspace() -> (tempfile::TempDir, String) {
    let dir = private_dir();
    let key = expected_key(dir.path());
    (dir, key)
}

fn engine_of<'a>(snapshot: &'a Value, name: &str) -> &'a Value {
    snapshot["engines"]
        .as_array()
        .expect("the snapshot lists engines")
        .iter()
        .find(|engine| engine["name"] == json!(name))
        .unwrap_or_else(|| panic!("engine {name} is missing from the snapshot: {snapshot}"))
}

fn wait_engine(
    daemon: &Daemon,
    client: &mut Client,
    name: &str,
    budget: Duration,
    ok: impl Fn(&Value) -> bool,
) -> Value {
    let end = Instant::now() + budget;
    loop {
        let engine = engine_of(&snapshot_of(client, None), name).clone();
        if ok(&engine) {
            return engine;
        }
        if Instant::now() >= end {
            panic!(
                "engine {name} never satisfied the condition: {engine}\n{}",
                daemon.log()
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn findings_of(client: &mut Client, ws: &Path) -> Vec<Value> {
    // The exclusive upper bound is the next minute: findings of the current
    // minute stay outside a default window.
    let frame = history(Some(ws), None, None, Some(now_unix() / 60 + 1), None, None);
    ok_of(client.call(frame, CALL))["findings"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn wait_findings(
    client: &mut Client,
    ws: &Path,
    budget: Duration,
    ok: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let end = Instant::now() + budget;
    loop {
        let findings = findings_of(client, ws);
        if ok(&findings) {
            return findings;
        }
        if Instant::now() >= end {
            panic!("findings never satisfied the condition: {findings:?}");
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// One `[[telemetry.detector]]` registration line for the scripted peer.
fn detector(name: &str, mode: &str, dir: &Path) -> String {
    format!(
        "[[telemetry.detector]]\nname = {name:?}\nargv = [{:?}, {mode:?}, {:?}]\n",
        env!("CARGO_BIN_EXE_engine_peer"),
        dir.display()
    )
}

/// Asks the engine to send one finding that cites `seq`.
fn cite(dir: &Path, seq: u64, rule: &str) {
    fs::write(
        dir.join("cite"),
        format!(
            "{{\"seq\":{seq},\"rule\":\"{rule}\",\"severity\":\"info\",\"evidence\":{{\"seq\":{seq}}}}}\n"
        ),
    )
    .expect("the cite file is written");
}

/// Drains observation frames for `budget` and returns their members.
fn observe_lines(client: &mut Client, budget: Duration) -> Vec<Value> {
    let end = Instant::now() + budget;
    let mut events = Vec::new();
    while Instant::now() < end {
        match client.read_line(end - Instant::now()) {
            Some(line) => {
                if let Ok(value) = serde_json::from_str::<Value>(&line)
                    && let Some(observation) = value.get("observation")
                {
                    events.push(observation.clone());
                }
            }
            None => break,
        }
    }
    events
}

/// An observation stream on its own connection that records published
/// sequence numbers, so a scenario can prove what the daemon published.
struct Tap {
    stop: Arc<AtomicBool>,
    frames: Mutex<Option<thread::JoinHandle<Vec<u64>>>>,
}

impl Tap {
    fn start(daemon: &Daemon, ws: &Path) -> Tap {
        let mut client = raw_client(daemon);
        let mut frame = observe(Some(ws));
        frame["id"] = json!(900);
        client.send_raw(format!("{frame}\n").as_bytes());
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let frames = thread::spawn(move || {
            let mut seqs = Vec::new();
            while !flag.load(Ordering::SeqCst) {
                match client.read_line(Duration::from_millis(500)) {
                    Some(line) => {
                        if let Ok(value) = serde_json::from_str::<Value>(&line)
                            && let Some(seq) = value["observation"]["seq"].as_u64()
                        {
                            seqs.push(seq);
                        }
                    }
                    None => continue,
                }
            }
            seqs
        });
        Tap {
            stop,
            frames: Mutex::new(Some(frames)),
        }
    }

    fn stop(self) -> Vec<u64> {
        self.stop.store(true, Ordering::SeqCst);
        self.frames
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .expect("the reader runs")
            .join()
            .expect("the reader ends")
    }
}

/// Writes a raw spawn (no handle) or send of the permission prompt and
/// returns the action of the permission frame it produces.
fn ask_permission(client: &mut Client, ws: &Path, handle: Option<&str>, id: u64) -> String {
    let mut request = match handle {
        Some(handle) => send(ws, handle, "permission"),
        None => spawn(ws, "peer", "permission"),
    };
    request["id"] = json!(id);
    client.send_raw(format!("{request}\n").as_bytes());
    let end = Instant::now() + CALL;
    loop {
        let now = Instant::now();
        assert!(
            now < end,
            "the permission frame of operation {id} never arrived"
        );
        let frame = frame_line_of(client, end - now);
        if frame["id"].as_u64() == Some(id) && frame.get("permission").is_some() {
            return frame["permission"]["action"]
                .as_str()
                .expect("the permission carries an action")
                .to_string();
        }
        if frame["id"].as_u64() == Some(id) && frame.get("error").is_some() {
            panic!("operation {id} failed instead of asking: {frame}");
        }
    }
}

fn pid_of(path: &Path) -> Option<u32> {
    let text = fs::read_to_string(path).ok()?;
    text.lines().last()?.trim().parse().ok()
}

/// True while the process exists and is not a zombie.
fn alive(pid: u32) -> bool {
    let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) else {
        return false;
    };
    !status
        .lines()
        .any(|line| line.starts_with("State:") && line.contains('Z'))
}

fn kill(pid: u32) {
    let _ = unsafe { libc::kill(pid as i32, libc::SIGKILL) };
}

/// Every parsable JSON line of a file.
fn lines_of(path: &Path) -> Vec<Value> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

/// Serializes one JSON value and reports every needle it contains.
fn needle_hits(text: &str, needles: &[String]) -> Vec<String> {
    needles
        .iter()
        .filter(|needle| text.contains(needle.as_str()))
        .map(String::clone)
        .collect()
}

/// True when the text holds a run of at least 64 lowercase hex characters.
fn has_hex64(text: &str) -> bool {
    let mut run = 0usize;
    for character in text.chars() {
        if character.is_ascii_hexdigit() && !character.is_ascii_uppercase() {
            run += 1;
            if run >= 64 {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

fn wait_for<T>(budget: Duration, context: &str, mut poll: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + budget;
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(Instant::now() < end, "{context} within {budget:?}");
        thread::sleep(Duration::from_millis(100));
    }
}

/// True while any session of the workspace is running a turn.
fn busy_worker(client: &mut Client, ws: &Path) -> bool {
    let state = ok_of(client.call(status(ws), Duration::from_secs(2)));
    state["sessions"].as_array().is_some_and(|sessions| {
        sessions
            .iter()
            .any(|session| session["state"] == json!("busy"))
    })
}

/// Serializes findings to comparable `(detector, rule, at)` triples.
fn triples(findings: &[Value]) -> Vec<(String, String, u64)> {
    let mut triples: Vec<(String, String, u64)> = findings
        .iter()
        .map(|finding| {
            (
                finding["detector"].as_str().unwrap_or_default().to_owned(),
                finding["rule"].as_str().unwrap_or_default().to_owned(),
                finding["at"].as_u64().unwrap_or(0),
            )
        })
        .collect();
    triples.sort();
    triples
}

/// The trusted worker reference of every finding, sorted, so a restart
/// comparison sees the persisted attribution and not the history order.
fn worker_refs(findings: &[Value]) -> Vec<(String, String, String, u64)> {
    let mut refs: Vec<(String, String, String, u64)> = findings
        .iter()
        .map(|finding| {
            (
                finding["detector"].as_str().unwrap_or_default().to_owned(),
                finding["rule"].as_str().unwrap_or_default().to_owned(),
                finding["workerRef"]["instance"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                finding["workerRef"]["id"].as_u64().unwrap_or_default(),
            )
        })
        .collect();
    refs.sort();
    refs
}

#[test]
#[ignore]
fn runtime_findings_classify_closes_signals_and_oom() {
    require_prerequisites();
    let (ws, key) = workspace();
    let began = now_unix();
    let daemon = Daemon::start(&[], &[], &["--memory-max-mib", "64"]);
    let mut client = daemon.client();

    // Worker 1: an ordinary close adds no finding.
    let first = handle_of(ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL)));
    ok_of(client.call(close(ws.path(), &first), CALL));

    // Worker 2: a plain SIGKILL reads as an unexpected exit, never as OOM.
    let second = handle_of(ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL)));
    let slow = {
        let ws = ws.path().to_path_buf();
        let handle = second.clone();
        let mut client = daemon.client();
        thread::spawn(move || {
            client.call(send(&ws, &handle, "slow 30000"), Duration::from_secs(60))
        })
    };
    assert!(
        wait_until(Duration::from_secs(10), || busy_worker(
            &mut client,
            ws.path()
        )),
        "worker 2 never turned busy"
    );
    let dirs = daemon.state_dirs();
    assert_eq!(dirs.len(), 1, "one state directory is expected");
    let unit = unit_name(&dirs[0]);
    let killed = Command::new("systemctl")
        .args(["--user", "kill", "--signal=KILL", &unit])
        .status()
        .expect("systemctl --user kill runs");
    assert!(killed.success(), "systemctl --user kill failed");
    let (code, message) = err_of(slow.join().expect("the slow turn thread"));
    assert_eq!(code, "worker_failed", "the killed send reply: {message}");

    // Worker 3: the kernel OOM killer ends the unit inside its 64 MiB limit.
    let hog = {
        let ws = ws.path().to_path_buf();
        let mut client = daemon.client();
        thread::spawn(move || client.call(spawn(&ws, "peer", "hog"), Duration::from_secs(60)))
    };
    assert!(
        wait_until(Duration::from_secs(10), || busy_worker(
            &mut client,
            ws.path()
        )),
        "worker 3 never turned busy"
    );
    for dir in daemon.state_dirs() {
        let release = daemon
            .runtime
            .join("acporter")
            .join(&dir)
            .join("hog.release");
        fs::write(&release, b"").expect("the hog release file is written");
    }
    let (code, message) = err_of(hog.join().expect("the hog turn thread"));
    assert_eq!(code, "worker_failed", "the hog reply: {message}");
    assert!(
        message.contains("oom-kill"),
        "the hog reply names the OOM: {message}"
    );

    let findings = wait_findings(&mut client, ws.path(), Duration::from_secs(20), |f| {
        f.len() >= 2
    });
    assert_eq!(
        findings.len(),
        2,
        "a close adds nothing, the signal and the OOM add one each: {findings:?}"
    );
    let label = snapshot_of(&mut client, Some(ws.path()))["scope"]["label"].clone();
    let within = |finding: &Value| {
        let at = finding["at"].as_u64().expect("a numeric at");
        assert!(
            began <= at && at <= now_unix(),
            "the finding time {at} is in range"
        );
    };
    let unexpected = findings
        .iter()
        .find(|finding| finding["rule"] == json!("unexpected_exit"))
        .expect("the signal finding");
    assert_eq!(unexpected["detector"], "runtime");
    assert_eq!(unexpected["severity"], "warning");
    assert_eq!(unexpected["source"], "peer");
    assert_eq!(unexpected["workspace"], json!(key));
    assert_eq!(unexpected["label"], label);
    assert_eq!(
        unexpected["evidence"],
        json!({"worker": 2, "exitCode": 2, "exitStatus": 9})
    );
    within(unexpected);
    let oom = findings
        .iter()
        .find(|finding| finding["rule"] == json!("worker_oom"))
        .expect("the OOM finding");
    assert_eq!(oom["detector"], "runtime");
    assert_eq!(oom["severity"], "critical");
    assert_eq!(oom["source"], "peer");
    assert_eq!(oom["workspace"], json!(key));
    assert_eq!(
        oom["evidence"],
        json!({"worker": 3, "exitCode": 2, "exitStatus": 9})
    );
    within(oom);

    println!(
        "ANOMALY_RECORD | runtime | close=none signal=unexpected_exit:{} oom=worker_oom:{}",
        unexpected["evidence"]["exitStatus"], oom["evidence"]["exitStatus"]
    );
}

#[test]
#[ignore]
fn permission_deadline_is_a_finding_and_an_observation() {
    require_prerequisites();
    let (ws, _) = workspace();
    let daemon = Daemon::start(&[], &[], &["--permission-timeout-secs", "1"]);
    let mut watcher = raw_client(&daemon);
    let mut frame = observe(Some(ws.path()));
    frame["id"] = json!(900);
    watcher.send_raw(format!("{frame}\n").as_bytes());

    let mut client = daemon.client();
    let reply = client.call(
        spawn(ws.path(), "peer", "permission"),
        Duration::from_secs(15),
    );
    assert!(
        !matches!(reply, Reply::Timeout | Reply::Closed),
        "the permission spawn neither hangs nor closes: {reply:?}"
    );

    let events = observe_lines(&mut watcher, Duration::from_millis(500));
    let event = events
        .iter()
        .find(|event| event["kind"] == json!("deadline_expired"))
        .expect("the deadline observation");
    assert_eq!(event["outcome"], "permission");
    assert_eq!(event["measure"]["limitMs"], json!(1000));
    assert!(
        event["measure"]["elapsedMs"].as_u64() >= Some(1000),
        "the expired wait elapsed past its limit: {event}"
    );
    assert!(
        event["worker"].is_u64(),
        "the observation names the worker: {event}"
    );
    let fields: BTreeSet<&str> = event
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
            "worker",
            "workspace"
        ]
        .into_iter()
        .collect(),
        "the observation carries only the allowlisted fields"
    );

    let findings = wait_findings(&mut client, ws.path(), Duration::from_secs(10), |f| {
        !f.is_empty()
    });
    assert_eq!(findings.len(), 1, "one deadline finding: {findings:?}");
    let finding = &findings[0];
    assert_eq!(finding["rule"], "permission_deadline");
    assert_eq!(finding["severity"], "warning");
    assert_eq!(finding["source"], "peer");
    assert_eq!(finding["evidence"]["limitMs"], json!(1000));
    assert!(
        finding["evidence"]["elapsedMs"].as_u64() >= Some(1000),
        "the finding elapsed past its limit: {finding}"
    );
    assert_eq!(finding["evidence"]["worker"], event["worker"]);
}

#[test]
#[ignore]
fn retry_loop_needs_five_distinct_failures_in_one_turn() {
    require_prerequisites();
    let (ws, key) = workspace();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();

    for prompt in ["retry 4", "retry-break 5"] {
        let value = ok_of(client.call(spawn(ws.path(), "peer", prompt), Duration::from_secs(30)));
        assert_eq!(value["stopReason"], json!("end_turn"));
    }
    thread::sleep(Duration::from_secs(1));
    assert!(
        findings_of(&mut client, ws.path()).is_empty(),
        "runs below the threshold and broken runs stay silent"
    );

    ok_of(client.call(spawn(ws.path(), "peer", "retry 5"), Duration::from_secs(30)));
    let findings = wait_findings(&mut client, ws.path(), Duration::from_secs(10), |f| {
        !f.is_empty()
    });
    assert_eq!(findings.len(), 1, "one loop finding: {findings:?}");
    let finding = &findings[0];
    assert_eq!(finding["rule"], "possible_loop_execute");
    assert_eq!(finding["detector"], "retry");
    assert_eq!(finding["severity"], "warning");
    assert_eq!(finding["source"], "peer");
    assert_eq!(finding["workspace"], json!(key));
    assert_eq!(finding["evidence"]["worker"], json!(3));
    assert_eq!(finding["evidence"]["failures"], json!(5));
    let window = finding["evidence"]["windowMs"]
        .as_i64()
        .expect("a numeric window");
    assert!(
        (0..=60_000).contains(&window),
        "the window {window} is in range"
    );
}

#[test]
#[ignore]
fn findings_survive_a_restart_and_leave_turns_untouched() {
    require_prerequisites();
    let (ws, key) = workspace();
    let runtime = private_dir();
    let dir = private_dir();
    let toml = detector("watch", "scripted", dir.path());
    let began = now_unix();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("ready"),
    );

    // A turn parked on a permission decision stays parked while findings land.
    let session = handle_of(ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL)));
    let mut owner = raw_client(&daemon);
    let action = ask_permission(&mut owner, ws.path(), Some(&session), 3);
    ok_of(client.call(spawn(ws.path(), "peer", "retry 5"), Duration::from_secs(30)));
    wait_findings(
        &mut client,
        ws.path(),
        Duration::from_secs(10),
        |findings| {
            findings
                .iter()
                .any(|finding| finding["rule"] == json!("possible_loop_execute"))
        },
    );
    assert_eq!(
        owner.read_line(Duration::from_millis(500)),
        None,
        "the parked decision received no frame"
    );
    let state = ok_of(client.call(status(ws.path()), CALL));
    assert!(
        state["sessions"]
            .as_array()
            .expect("the status lists sessions")
            .iter()
            .any(|session| session["state"] == json!("busy")),
        "the parked session stays busy: {state}"
    );
    owner.send_raw(format!("{}\n", decision(3, &action, Some("allow"))).as_bytes());
    let end = terminal_of(&mut owner, 3, Duration::from_secs(30));
    assert_eq!(end["ok"]["stopReason"], json!("end_turn"));
    ok_of(client.call(close(ws.path(), &session), CALL));

    // The engine finding lands under the cited observation's workspace.
    let started = lines_of(&dir.path().join("frames.log"))
        .into_iter()
        .find(|frame| frame["kind"] == json!("worker_started"))
        .expect("the first observation");
    let seq = started["seq"]
        .as_u64()
        .expect("the observation carries a seq");
    let started_worker = started["worker"]
        .as_u64()
        .expect("the observation carries a worker");
    cite(dir.path(), seq, "saw_start");
    wait_findings(
        &mut client,
        ws.path(),
        Duration::from_secs(10),
        |findings| {
            findings
                .iter()
                .any(|finding| finding["detector"] == json!("watch"))
        },
    );

    let landed = findings_of(&mut client, ws.path());
    let before = triples(&landed);
    assert_eq!(before.len(), 2, "the retry finding and the engine finding");
    let instance = ok_of(client.call(snapshot(Some(ws.path())), CALL))["instance"]
        .as_str()
        .expect("the snapshot names the instance")
        .to_owned();
    let before_refs = worker_refs(&landed);
    for finding in &landed {
        let id = finding["workerRef"]["id"]
            .as_u64()
            .expect("the finding names its worker");
        assert_eq!(
            finding["workerRef"]["instance"].as_str(),
            Some(instance.as_str()),
            "the reference names the observing daemon: {finding}"
        );
        if finding["detector"] == json!("watch") {
            assert_eq!(
                id, started_worker,
                "the engine finding follows the cited observation: {finding}"
            );
        } else {
            assert_eq!(
                Some(id),
                finding["evidence"]["worker"].as_u64(),
                "the built-in finding cites its own worker: {finding}"
            );
        }
    }
    daemon.stop();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let after = triples(&findings_of(&mut client, ws.path()));
    assert_eq!(after, before, "the findings survive the restart unchanged");
    assert_eq!(
        worker_refs(&findings_of(&mut client, ws.path())),
        before_refs,
        "the worker references survive the restart unchanged"
    );
    for finding in findings_of(&mut client, ws.path()) {
        assert_eq!(finding["source"], json!("peer"));
        assert_eq!(finding["workspace"], json!(key));
        assert!(
            !finding["label"].as_str().unwrap_or_default().is_empty(),
            "every finding names its workspace: {finding}"
        );
        let at = finding["at"].as_u64().expect("a numeric at");
        assert!(
            began <= at && at <= now_unix(),
            "the finding time {at} is in range"
        );
        assert!(
            finding["evidence"]
                .as_object()
                .expect("the evidence is an object")
                .values()
                .all(|value| value.is_i64()),
            "the evidence is numeric: {finding}"
        );
    }
}

#[test]
#[ignore]
fn engine_negotiates_receives_observations_and_returns_a_validated_finding() {
    require_prerequisites();
    const MARKERS: [&str; 3] = ["MARK_PROMPT_7f3a", "MARK_ANSWER_91c2", "MARK_PATH_5be0"];
    let (ws, key) = workspace();
    let dir = private_dir();
    let toml = detector("watch", "scripted", dir.path());
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("ready"),
    );

    ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    ok_of(client.call(
        spawn(
            ws.path(),
            "peer",
            "reply MARK_PROMPT_7f3a MARK_ANSWER_91c2 MARK_PATH_5be0",
        ),
        CALL,
    ));
    let mut raw = raw_client(&daemon);
    let action = ask_permission(&mut raw, ws.path(), None, 3);
    raw.send_raw(format!("{}\n", decision(3, &action, Some("allow"))).as_bytes());
    terminal_of(&mut raw, 3, CALL);

    let log = dir.path().join("frames.log");
    assert!(
        wait_until(Duration::from_secs(10), || lines_of(&log)
            .iter()
            .filter(|frame| frame["kind"] == json!("tool_call"))
            .count()
            >= 2),
        "the engine never saw two tool calls"
    );
    let frames = lines_of(&log);
    let text = fs::read_to_string(&log).expect("the frames log reads");
    assert!(
        text.lines().all(|line| line.starts_with("{\"type\":\"")),
        "every pipe line is a protocol frame"
    );
    assert_eq!(frames[0]["type"], json!("hello"));
    assert_eq!(frames[0]["version"], json!(1));
    let seqs: Vec<u64> = frames
        .iter()
        .filter(|frame| frame["type"] == json!("observation"))
        .filter_map(|frame| frame["seq"].as_u64())
        .collect();
    assert!(
        seqs.len() >= 2,
        "the engine received observations: {seqs:?}"
    );
    assert!(
        seqs.windows(2).all(|pair| pair[1] > pair[0]),
        "observation sequences arrive in order: {seqs:?}"
    );
    let kinds: Vec<&str> = frames
        .iter()
        .filter_map(|frame| frame["kind"].as_str())
        .collect();
    for kind in [
        "worker_started",
        "worker_ready",
        "turn_started",
        "tool_call",
        "turn_ended",
        "permission_wait",
        "permission_decided",
    ] {
        assert!(
            kinds.contains(&kind),
            "the pipe never saw {kind}: {kinds:?}"
        );
    }

    let seq = frames
        .iter()
        .find(|frame| frame["kind"] == json!("tool_call"))
        .expect("a tool call")["seq"]
        .as_u64()
        .expect("the observation carries a seq");
    fs::write(
        dir.path().join("cite"),
        format!("{{\"seq\":{seq},\"rule\":\"stalled_tool\",\"severity\":\"warning\",\"evidence\":{{\"idleMs\":1200}}}}\n"),
    )
    .expect("the cite file is written");
    let findings = wait_findings(
        &mut client,
        ws.path(),
        Duration::from_secs(10),
        |findings| {
            findings
                .iter()
                .any(|finding| finding["detector"] == json!("watch"))
        },
    );
    let finding = findings
        .iter()
        .find(|finding| finding["detector"] == json!("watch"))
        .expect("the engine finding");
    assert_eq!(finding["rule"], json!("stalled_tool"));
    assert_eq!(finding["severity"], json!("warning"));
    assert_eq!(finding["source"], json!("peer"));
    assert_eq!(finding["workspace"], json!(key));
    assert_eq!(finding["evidence"], json!({"idleMs": 1200}));
    assert!(
        !finding["label"].as_str().unwrap_or_default().is_empty(),
        "the engine finding names its workspace: {finding}"
    );
    assert!(
        finding["at"].is_u64(),
        "the finding carries a numeric time: {finding}"
    );

    let engine_state = snapshot_of(&mut client, None);
    let engine = engine_of(&engine_state, "watch");
    assert_eq!(engine["state"], json!("ready"));
    assert_eq!(engine["restarts"], json!(0));
    assert_eq!(engine["rejected"], json!(0));
    assert_eq!(engine["gaps"], json!(0));
    assert_eq!(engine["dropped"], json!(0));
    assert_eq!(engine["findings"], json!(1));
    assert!(
        engine["delivered"].as_u64() >= Some(10),
        "the engine received every observation: {engine}"
    );

    // The pipe carries counters and kinds, never session payload.
    let needles: Vec<String> = MARKERS.iter().map(|marker| marker.to_string()).collect();
    let hits = needle_hits(&text, &needles);
    assert!(hits.is_empty(), "markers reached the pipe: {hits:?}");
    assert!(!has_hex64(&text), "a raw hash reached the pipe");
    for secret in ["call_1", "call_2", "List files", "Run tests"] {
        assert!(!text.contains(secret), "{secret} reached the pipe");
    }
    assert!(
        !text.contains(ws.path().to_string_lossy().as_ref()),
        "the workspace path reached the pipe"
    );

    println!(
        "ANOMALY_RECORD | engine | watch delivered={} findings={} rejected={}",
        engine["delivered"], engine["findings"], engine["rejected"]
    );
}

#[test]
#[ignore]
fn engine_rejects_invalid_output_and_keeps_sessions() {
    require_prerequisites();
    let (ws, _) = workspace();
    let a = private_dir();
    let b = private_dir();
    let c = private_dir();
    let toml = format!(
        "{}{}{}",
        detector("v2", "v2", a.path()),
        detector("loud", "loud", b.path()),
        detector("watch", "scripted", c.path())
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();

    let v2 = wait_engine(
        &daemon,
        &mut client,
        "v2",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("unsupported"),
    );
    assert_eq!(v2["lastError"], json!("unsupported version 2"));
    wait_engine(
        &daemon,
        &mut client,
        "loud",
        Duration::from_secs(10),
        |engine| engine["rejected"].as_u64() >= Some(10),
    );
    thread::sleep(Duration::from_secs(6));
    let loud_state = snapshot_of(&mut client, None);
    let loud = engine_of(&loud_state, "loud");
    assert_eq!(loud["state"], json!("ready"));
    assert_eq!(loud["restarts"], json!(0));
    assert_eq!(loud["findings"], json!(0));
    assert_eq!(loud["rejected"], json!(10));
    assert_eq!(loud["lastError"], json!("invalid finding"));
    thread::sleep(Duration::from_secs(2));
    let v2_state = snapshot_of(&mut client, None);
    let v2 = engine_of(&v2_state, "v2");
    assert_eq!(
        v2["restarts"],
        json!(0),
        "an unsupported engine never restarts"
    );

    // Rejected output never touches the sessions on the same daemon.
    let mut raw = raw_client(&daemon);
    let action = ask_permission(&mut raw, ws.path(), None, 3);
    assert_eq!(
        raw.read_line(Duration::from_millis(500)),
        None,
        "the parked decision received no frame"
    );
    raw.send_raw(format!("{}\n", decision(3, &action, Some("allow"))).as_bytes());
    let end = terminal_of(&mut raw, 3, CALL);
    assert_eq!(end["ok"]["stopReason"], json!("end_turn"));
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    thread::sleep(Duration::from_secs(1));
    assert!(
        !findings_of(&mut client, ws.path())
            .iter()
            .any(|finding| finding["detector"] == json!("loud")),
        "rejected engine output never becomes a finding"
    );
}

#[test]
#[ignore]
fn engine_references_die_with_the_process_and_with_queue_loss() {
    require_prerequisites();
    let (ws, _) = workspace();
    let dir = private_dir();
    let toml = detector("watch", "scripted", dir.path());
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let tap = Tap::start(&daemon, ws.path());
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("ready"),
    );
    let log = dir.path().join("frames.log");

    ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    let first = wait_for(
        Duration::from_secs(10),
        "the engine saw the turn",
        || -> Option<u64> {
            let frames = lines_of(&log);
            if frames
                .iter()
                .any(|frame| frame["kind"] == json!("turn_ended"))
            {
                let seq = frames
                    .iter()
                    .find(|frame| frame["kind"] == json!("tool_call"))?["seq"]
                    .as_u64()?;
                Some(seq)
            } else {
                None
            }
        },
    );

    cite(dir.path(), first, "saw_once");
    wait_findings(
        &mut client,
        ws.path(),
        Duration::from_secs(10),
        |findings| {
            findings
                .iter()
                .any(|finding| finding["rule"] == json!("saw_once"))
        },
    );
    let found = snapshot_of(&mut client, None);
    assert_eq!(engine_of(&found, "watch")["findings"], json!(1));
    cite(dir.path(), first, "saw_once");
    let engine = wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["rejected"].as_u64() == Some(1),
    );
    assert_eq!(engine["lastError"], json!("duplicate finding"));

    let old = pid_of(&dir.path().join("engine.pid")).expect("the engine pid file");
    kill(old);
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(20),
        |engine| engine["restarts"].as_u64() == Some(1) && engine["state"] == json!("ready"),
    );
    assert_ne!(pid_of(&dir.path().join("engine.pid")), Some(old));
    assert!(!alive(old), "the killed engine left a process behind");

    cite(dir.path(), first, "saw_once");
    let engine = wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["rejected"].as_u64() == Some(2),
    );
    assert_eq!(engine["lastError"], json!("unobserved sequence"));
    let findings = findings_of(&mut client, ws.path());
    assert_eq!(
        findings
            .iter()
            .filter(|finding| finding["rule"] == json!("saw_once"))
            .count(),
        1,
        "the replay after the restart never adds a finding"
    );

    let count = lines_of(&log).len();
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || lines_of(&log).len()
            >= count + 6),
        "the engine never saw the second turn"
    );
    let fresh = lines_of(&log)[count..]
        .iter()
        .find(|frame| frame["kind"].is_string())
        .expect("a new observation")["seq"]
        .as_u64()
        .expect("the observation carries a seq");
    cite(dir.path(), fresh, "saw_again");
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["findings"].as_u64() == Some(2),
    );

    fs::write(dir.path().join("hold"), b"").expect("the hold file is written");
    ok_of(client.call(
        spawn(ws.path(), "peer", "tools 3000"),
        Duration::from_secs(30),
    ));
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["dropped"].as_u64() >= Some(1),
    );
    fs::remove_file(dir.path().join("hold")).expect("the hold file is removed");
    thread::sleep(Duration::from_millis(500));
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));

    let (gap, next) = wait_for(Duration::from_secs(10), "the engine received a gap", || {
        let frames = lines_of(&log);
        let index = frames
            .iter()
            .rposition(|frame| frame["type"] == json!("gap"))?;
        let gap = &frames[index];
        let lost = gap["lost"].as_u64()?;
        let after = gap["afterSeq"].as_u64()?;
        let next = frames.get(index + 1)?;
        if next["type"] == json!("observation") && next["seq"].as_u64() == Some(after + lost + 1) {
            Some((gap.clone(), next.clone()))
        } else {
            None
        }
    });
    assert!(
        gap["lost"].as_u64() >= Some(1),
        "the gap counts the loss: {gap}"
    );
    let lost_seq = gap["afterSeq"].as_u64().expect("the gap names its after") + 1;
    let seen = tap.stop();
    assert!(
        seen.contains(&lost_seq),
        "the daemon never published the lost sequence ({} frames seen)",
        seen.len()
    );

    cite(dir.path(), lost_seq, "saw_lost");
    let engine = wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["rejected"].as_u64() == Some(3),
    );
    assert_eq!(engine["lastError"], json!("unobserved sequence"));
    assert_eq!(
        next["type"],
        json!("observation"),
        "a gap is followed by its observation"
    );
    assert!(
        !findings_of(&mut client, ws.path())
            .iter()
            .any(|finding| finding["rule"] == json!("saw_lost")),
        "a finding on a lost sequence never lands"
    );
    assert!(
        engine_of(&snapshot_of(&mut client, None), "watch")["gaps"].as_u64() >= Some(1),
        "the gap reaches the health counters"
    );
}

#[test]
#[ignore]
fn stalled_and_crash_looping_engines_leave_turns_running() {
    require_prerequisites();
    let (ws, _) = workspace();
    let a = private_dir();
    let b = private_dir();
    let c = private_dir();
    let toml = format!(
        "{}{}{}",
        detector("watch", "scripted", a.path()),
        detector("mute", "stall", b.path()),
        detector("flap", "crash", c.path())
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let mut second = daemon.client();
    wait_engine(
        &daemon,
        &mut client,
        "watch",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("ready"),
    );
    wait_engine(
        &daemon,
        &mut client,
        "mute",
        Duration::from_secs(10),
        |engine| engine["state"] == json!("ready"),
    );

    let ws2 = ws.path().to_path_buf();
    let slow = thread::spawn(move || {
        second.call(spawn(&ws2, "peer", "slow 5000"), Duration::from_secs(30))
    });
    ok_of(client.call(
        spawn(ws.path(), "peer", "tools 3000"),
        Duration::from_secs(30),
    ));
    assert_eq!(
        ok_of(slow.join().expect("the slow turn thread"))["stopReason"],
        json!("end_turn"),
        "the slow turn completes while the engines misbehave"
    );

    wait_engine(
        &daemon,
        &mut client,
        "mute",
        Duration::from_secs(25),
        |engine| engine["restarts"].as_u64() >= Some(1) && engine["dropped"].as_u64() >= Some(1),
    );
    wait_engine(
        &daemon,
        &mut client,
        "mute",
        Duration::from_secs(15),
        |engine| engine["state"] == json!("ready"),
    );
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    wait_engine(
        &daemon,
        &mut client,
        "mute",
        Duration::from_secs(10),
        |engine| engine["gaps"].as_u64() >= Some(1),
    );

    let state = snapshot_of(&mut client, None);
    let watch = engine_of(&state, "watch");
    assert_eq!(watch["state"], json!("ready"));
    assert_eq!(watch["restarts"], json!(0));
    assert_eq!(watch["dropped"], json!(0));
    assert_eq!(watch["gaps"], json!(0));
    assert!(
        watch["delivered"].as_u64() >= Some(3000),
        "the healthy engine received every observation: {watch}"
    );
    let flap = engine_of(&state, "flap");
    let flap_restarts = flap["restarts"].as_u64().expect("a numeric restart count");
    assert!(
        (3..=6).contains(&flap_restarts),
        "the crash loop restarts are bounded: {flap}"
    );
    assert!(
        matches!(flap["state"].as_str(), Some("starting") | Some("backoff")),
        "the crash loop sits between attempts: {flap}"
    );
    assert!(
        flap["lastError"]
            .as_str()
            .unwrap_or_default()
            .starts_with("exited"),
        "the crash loop names its exit: {flap}"
    );
    let mute = engine_of(&state, "mute");
    let mute_restarts = mute["restarts"].as_u64().expect("a numeric restart count");
    assert!(
        (1..=2).contains(&mute_restarts),
        "the stalled engine restarts are bounded: {mute}"
    );
    assert_eq!(
        mute["lastError"],
        json!("stopped answering the heartbeat"),
        "the stall is detected through the heartbeat: {mute}"
    );

    println!(
        "ANOMALY_RECORD | engines | watch={}/{}/{}/{} mute={}/{}/{} flap={}/{}",
        watch["state"],
        watch["restarts"],
        watch["dropped"],
        watch["delivered"],
        mute["state"],
        mute["restarts"],
        mute["dropped"],
        mute["gaps"],
        flap["restarts"]
    );
}

#[test]
#[ignore]
fn engine_restart_kills_its_descendants() {
    require_prerequisites();
    let dir = private_dir();
    let toml = detector("tree", "tree", dir.path());
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();

    assert!(
        wait_until(Duration::from_secs(10), || pid_of(
            &dir.path().join("child.pid")
        )
        .is_some()),
        "the tree engine never spawned its descendant"
    );
    let child = pid_of(&dir.path().join("child.pid")).expect("the child pid");
    assert!(alive(child), "the descendant runs");
    let tree = wait_engine(
        &daemon,
        &mut client,
        "tree",
        Duration::from_secs(25),
        |engine| engine["restarts"].as_u64() >= Some(1),
    );
    assert!(
        wait_until(Duration::from_secs(5), || !alive(child)),
        "the descendant outlived its engine"
    );
    assert_eq!(
        tree["lastError"],
        json!("stopped answering the heartbeat"),
        "the restart came from the heartbeat: {tree}"
    );

    println!(
        "ANOMALY_RECORD | descendants | child={child} gone=yes restarts={}",
        tree["restarts"]
    );
    if let Some(pid) = pid_of(&dir.path().join("child.pid")) {
        kill(pid);
    }
}
