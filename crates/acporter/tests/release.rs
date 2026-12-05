//! Release report measurements on the release candidate: stripped size,
//! cold worker start, warm IPC p95 with the board attached, one binding
//! turn's telemetry, and the catalog row shape. Needs a user manager and
//! runs `#[ignore]`d, serially, behind the disposable manager wrapper.

mod support;

use std::fs;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use support::{
    Daemon, Pty, Reply, Screen, assert_restored, close, frame_line_of, private_dir, raw_client,
    release_exe, require_prerequisites, snapshot, spawn, spawn_agent, wait_screen, wait_until,
};

const CALL: Duration = Duration::from_secs(20);

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

/// The sorted-sample percentile at `ceil(n * p) - 1`.
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let index = (p * sorted.len() as f64).ceil() as usize - 1;
    sorted[index]
}

/// Milliseconds with three decimals.
fn ms(value: Duration) -> String {
    format!("{:.3}", value.as_secs_f64() * 1000.0)
}

/// A histogram mean over its snapshot `count` and `sumMs`.
fn mean_ms(count: u64, sum_ms: f64) -> String {
    if count == 0 {
        return "0.000".to_owned();
    }
    format!("{:.3}", sum_ms / count as f64)
}

/// The first `model name` of `/proc/cpuinfo`.
fn cpu_model() -> String {
    fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                (key.trim() == "model name").then(|| value.trim().to_owned())
            })
        })
        .unwrap_or_default()
}

/// The systemd user manager version, or an empty string without one.
fn systemd_version() -> String {
    let output = Command::new("systemctl")
        .args(["--user", "show", "-p", "Version", "--value"])
        .output();
    match output {
        Ok(output) if output.status.success() => {
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        }
        _ => String::new(),
    }
}

/// `count` and `sumMs` of one snapshot histogram.
fn histogram_of(histograms: &Value, name: &str) -> (u64, f64) {
    let entry = &histograms[name];
    (
        entry["count"].as_u64().unwrap_or(0),
        entry["sumMs"].as_f64().unwrap_or(0.0),
    )
}

#[ignore]
#[test]
fn release_report() {
    require_prerequisites();
    let exe = release_exe();
    let fixture_peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    let release_peer = exe.with_file_name("acp_peer");
    if !release_peer.is_file() {
        fs::copy(&fixture_peer, &release_peer)
            .expect("the peer fixture is copied beside the release binary");
    }
    let bytes = fs::metadata(&exe).expect("the release binary exists").len();

    let version = Command::new(&exe)
        .arg("--version")
        .output()
        .expect("the release binary runs");
    assert!(
        version.status.success(),
        "--version failed: {}",
        version.status
    );
    let build = String::from_utf8_lossy(&version.stdout)
        .trim()
        .strip_prefix("acporter ")
        .expect("the release binary announces its build")
        .to_owned();
    let tag = std::env::var("ACP_RELEASE_TAG").ok();
    if let Some(tag) = &tag {
        assert_eq!(
            format!("v{build}"),
            *tag,
            "the tag does not match the build"
        );
    }

    let ws = private_dir();
    let idle = private_dir();
    // The daemon refuses to start without XDG_RUNTIME_DIR, so the launch
    // names a private runtime instead of the shared fallback.
    let runtime = private_dir();
    // The body sits in the owner-only runtime directory, so the spawn trust
    // checks (file and parent below 0o022) accept it.
    let body = runtime.path().join("release-body.md");
    fs::write(&body, "release body for the telemetry probe\n")
        .expect("the binding body is written");
    let registry = format!(
        "[[agent]]\nname = \"releaser\"\ndescription = \"Release telemetry probe.\"\n\n\
         [[agent.bind]]\nsource = \"peer\"\nbody = {body:?}\n\
         env = {{ ACP_PEER_LITERAL = \"release literal 42\", RELEASE_PROBE = \"probe-two\" }}\n\
         set = [{{ id = \"mode\", name = \"plan\" }}]\n",
    );
    // ACP_PEER_SYSTEM_PROMPT rides the manager client environment into the
    // worker, so the peer fixture advertises the systemPrompt session
    // capability the body delivery requires; ACP_PEER_MODES advertises the
    // `mode` option the bind `set` selection applies and confirms.
    let mut daemon = Daemon::launch_exe(
        &exe,
        &["ACP_PEER_MODES", "ACP_PEER_SYSTEM_PROMPT"],
        &[
            ("ACP_PEER_MODES", "plan=Plan mode"),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ],
        &[],
        &[],
        Some(runtime.path()),
        &registry,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let mut command = daemon.command_exe(&exe, &["board"]);
    command.current_dir(ws.path());
    let mut pty = Pty::spawn(&mut command, 120, 40);
    let mut screen = Screen::new(120, 40);
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(15), |text| {
            text.contains("  connected  sample")
        }),
        "the board never connected: {}",
        screen.text()
    );

    // Cold worker start: one spawn at a time, measured to its reply, closed,
    // and awaited until the worker is gone.
    let mut cold: Vec<Duration> = Vec::new();
    let mut work = raw_client(&daemon);
    for index in 1..=30u64 {
        let mut frame = spawn(ws.path(), "peer", "notify");
        frame["id"] = json!(index);
        let began = Instant::now();
        work.send_raw(format!("{frame}\n").as_bytes());
        let end = Instant::now() + Duration::from_secs(30);
        let handle = loop {
            let now = Instant::now();
            assert!(now < end, "the cold spawn {index} never answered");
            let (_, reply) = frame_line_of(&mut work, end - now);
            if reply.get("observation").is_some()
                || reply.get("update").is_some()
                || reply["id"].as_u64() != Some(index)
            {
                continue;
            }
            assert!(reply.get("ok").is_some(), "the cold spawn failed: {reply}");
            break reply["ok"]["handle"]
                .as_str()
                .expect("the handle")
                .to_owned();
        };
        cold.push(began.elapsed());
        let mut frame = close(ws.path(), &handle);
        frame["id"] = json!(1000 + index);
        work.send_raw(format!("{frame}\n").as_bytes());
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let now = Instant::now();
            assert!(now < end, "the close of cold worker {index} never answered");
            let (_, reply) = frame_line_of(&mut work, end - now);
            if reply.get("update").is_none() && reply["id"].as_u64() == Some(1000 + index) {
                break;
            }
        }
        assert!(
            wait_until(Duration::from_secs(30), || daemon.state_dirs().is_empty()),
            "the cold worker {index} never left"
        );
    }
    drop(work);

    // One persistent worker keeps the workspace busy for the warm phase.
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    thread::sleep(Duration::from_secs(11));

    // Warm IPC: idle workspace, one status request at a time, 5 ms apart.
    let mut raw = raw_client(&daemon);
    let mut warm: Vec<Duration> = Vec::new();
    let mut payload = 0usize;
    for index in 1..=200 {
        let frame = json!({"id": index, "op": "status", "cwd": idle.path().to_string_lossy()});
        let line = format!("{frame}\n");
        let began = Instant::now();
        raw.send_raw(line.as_bytes());
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            let now = Instant::now();
            assert!(now < end, "status round trip {index} never answered");
            let (reply_line, reply) = frame_line_of(&mut raw, end - now);
            if reply["id"].as_u64() == Some(index) && reply.get("update").is_none() {
                payload = reply_line.len() + 1;
                break;
            }
        }
        warm.push(began.elapsed());
        thread::sleep(Duration::from_millis(5));
    }
    drop(raw);

    // One binding agent turn through the release binary: the body rides
    // the session request, the literals reach only this worker, and the
    // reply carries the telemetry object of a turn without usage updates.
    let binding = ok_of(client.call(spawn_agent(ws.path(), "releaser", None, "binding"), CALL));
    assert_eq!(
        binding["stopReason"], "end_turn",
        "the binding turn completes: {binding}"
    );
    assert!(
        binding["answer"]
            .as_str()
            .is_some_and(|text| text.contains("literal=release literal 42")),
        "the binding literal reaches the worker: {binding}"
    );
    let object = binding["turnTelemetry"]
        .as_object()
        .expect("the binding turn reply carries turnTelemetry");
    assert_eq!(
        object["usageSource"], "none",
        "the binding turn sees no usage updates: {object:?}"
    );
    assert!(
        object["usage"].is_null(),
        "the usage stays null: {object:?}"
    );
    for name in [
        "spawnMs",
        "firstUpdateMs",
        "turnMs",
        "cpuUsec",
        "memoryBytes",
    ] {
        assert!(
            object[name].is_u64(),
            "the telemetry field {name} is a number: {object:?}"
        );
    }
    let measured = |name: &str| object[name].as_u64().expect("checked above");

    let listing = daemon
        .command_exe(&exe, &["--json", "agents"])
        .output()
        .expect("the candidate binary lists the catalog");
    assert!(listing.status.success(), "the catalog listing failed");
    let text = String::from_utf8_lossy(&listing.stdout);
    let catalog: Value = serde_json::from_str(text.trim()).expect("the catalog listing parses");
    let binds = catalog["agents"]
        .as_array()
        .expect("the catalog rows")
        .iter()
        .flat_map(|row| row["binds"].as_array().into_iter().flatten());
    let mut body_rows = 0;
    let mut env_keys = 0;
    let mut first_body = None;
    for bind in binds {
        if bind["body"].is_string() {
            body_rows += 1;
            first_body = first_body.or(Some(bind));
        }
        env_keys += bind["env"].as_array().map_or(0, |names| names.len());
    }
    let bind = first_body.expect("the catalog carries the binding body");
    assert_eq!(
        bind["body"],
        body.to_str().expect("the body path is UTF-8"),
        "the catalog carries the body path"
    );
    assert_eq!(
        bind["env"],
        json!(["ACP_PEER_LITERAL", "RELEASE_PROBE"]),
        "the catalog carries the binding names in order"
    );
    assert!(
        !text.contains("release literal 42") && !text.contains("probe-two"),
        "the catalog carries no binding value: {text}"
    );

    let exporter = ok_of(client.call(snapshot(None), CALL));
    let exporter_mode = exporter["exporter"]["mode"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let histograms = ok_of(client.call(snapshot(Some(ws.path())), CALL))["histograms"].clone();
    let (cold_count, cold_sum) = histogram_of(&histograms, "cold");
    let (answer_count, answer_sum) = histogram_of(&histograms, "firstAnswer");
    let (turn_count, turn_sum) = histogram_of(&histograms, "turn");

    pty.send(b"q");
    let status = pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(&pty, status);

    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|text| text.trim().to_owned())
        .unwrap_or_default();
    let loadavg = fs::read_to_string("/proc/loadavg").unwrap_or_default();
    let load: Vec<&str> = loadavg.split_whitespace().take(3).collect();
    let size_target = if bytes < 3_000_000 { "met" } else { "missed" };
    cold.sort();
    warm.sort();
    let p95 = percentile(&warm, 0.95);
    let latency_target = if p95 < Duration::from_millis(1) {
        "met"
    } else {
        "missed"
    };

    println!(
        "RELEASE_RECORD | release | tag={} build={build} bytes={bytes} limit=3000000 sizeTarget={size_target} target=x86_64-unknown-linux-musl",
        tag.as_deref().unwrap_or("untagged"),
    );
    println!(
        "RELEASE_RECORD | host | kernel={kernel} cpu={} systemd={} loadavg={}/{}/{} arch=x86_64",
        cpu_model(),
        systemd_version(),
        load.first().copied().unwrap_or("?"),
        load.get(1).copied().unwrap_or("?"),
        load.get(2).copied().unwrap_or("?"),
    );
    println!(
        "RELEASE_RECORD | cold-spawn | source=peer samples=30 concurrency=1 minMs={} p50Ms={} p95Ms={} maxMs={}",
        ms(cold[0]),
        ms(percentile(&cold, 0.50)),
        ms(percentile(&cold, 0.95)),
        ms(cold[cold.len() - 1]),
    );
    println!(
        "RELEASE_RECORD | daemon-timing | coldReadyCount={cold_count} coldReadyMeanMs={} firstAnswerCount={answer_count} firstAnswerMeanMs={} turnCount={turn_count} turnMeanMs={}",
        mean_ms(cold_count, cold_sum),
        mean_ms(answer_count, answer_sum),
        mean_ms(turn_count, turn_sum),
    );
    println!(
        "RELEASE_RECORD | warm-status-p95 | p95Us={} samples=200 concurrency=1 spacingMs=5 payloadBytes={payload} targetUs=1000 latencyTarget={latency_target} exporter={exporter_mode} board=attached daemon=release",
        p95.as_micros(),
    );
    println!(
        "RELEASE_RECORD | provider-time | providerTime=not-measured note=sources-run-without-timing"
    );
    println!(
        "RELEASE_RECORD | turn-telemetry | spawnMs={} firstUpdateMs={} turnMs={} cpuUsec={} memoryBytes={} usageSource=none",
        measured("spawnMs"),
        measured("firstUpdateMs"),
        measured("turnMs"),
        measured("cpuUsec"),
        measured("memoryBytes"),
    );
    println!("RELEASE_RECORD | catalog | body={body_rows} envKeys={env_keys} valuesAbsent=true");

    assert_eq!(cold.len(), 30, "every cold sample exists");
    assert_eq!(warm.len(), 200, "every warm sample exists");
    let worst = warm.last().copied().expect("the warm samples exist");
    assert!(
        worst < Duration::from_secs(5),
        "a status round trip took {worst:?}"
    );
    assert!(
        !exporter_mode.is_empty(),
        "the exporter mode is present in the snapshot"
    );
}
