//! Daemon scenarios over the private socket: ownership, isolation, capacity,
//! lifetime binding. Every test needs a user manager and runs `#[ignore]d`,
//! serially, behind the disposable manager wrapper.

mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use acporter_client::client::{CallError, Client as IpcClient, Frame, Op};
use acporter_client::ipc::Request;
use serde_json::{Value, json};

use support::{
    Client, Daemon, MAX_FRAME, PEER_ARG, Parked, Pty, Reply, Screen, agents, agents_in,
    assert_restored, cancel_op, cgroup_dir, claim, close, decision, frame_line_of, hello,
    interrupt, kill, message, parked_bare_unit, parked_worker_unit, private_dir, send, session_bus,
    snapshot, spawn, spawn_agent, spawn_agent_in, status, status_of, stop_unit, unit, unit_name,
    wait_screen, wait_until,
};

const CALL: Duration = Duration::from_secs(20);

/// The budget of one turn: the spawn handshake plus a slow prompt.
const TURN: Duration = Duration::from_secs(30);

fn handle_of(spawned: Value) -> String {
    spawned["handle"]
        .as_str()
        .expect("the spawn returns a handle")
        .to_string()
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

/// After a refusal the daemon must close the connection on its own: EOF has
/// to arrive well inside the deadline, never at it.
fn assert_connection_closed(client: &mut Client, frame: &str) {
    let began = Instant::now();
    match client.read_line(Duration::from_secs(5)) {
        Some(line) => panic!("{frame}: the refused connection answered {line:?}"),
        None if began.elapsed() >= Duration::from_secs(4) => {
            panic!("{frame}: the refused connection stayed open")
        }
        None => {}
    }
}

fn wait_busy(client: &mut Client, workspace: &Path, handle: &str) -> bool {
    wait_until(CALL, || {
        matches!(
            client.call(status_of(workspace, handle), Duration::from_secs(2)),
            Reply::Ok(value) if value["sessions"][0]["state"] == "busy"
        )
    })
}

/// The snapshot worker id of the workspace's single live worker.
fn worker_id(daemon: &Daemon, ws: &Path) -> u64 {
    let mut client = daemon.client();
    let mut snap = Value::Null;
    assert!(
        wait_until(CALL, || {
            snap = ok_of(client.call(support::snapshot(Some(ws)), CALL));
            snap["workers"][0]["id"].is_u64()
        }),
        "the workspace worker never appeared: {snap}"
    );
    snap["workers"][0]["id"]
        .as_u64()
        .expect("the worker id is a number")
}

/// Worker-addressed control: the hello advertises `workerControl`, an
/// interrupt ends the busy turn and keeps the session, a message runs a
/// turn and a busy worker refuses one, kill stops the session and its
/// unit, a foreign workspace and an unknown id are refused, and a spawn
/// from a test process (no host ancestor) stays unattributed.
#[ignore]
#[test]
fn worker_control_addresses_snapshot_ids() {
    let ws = private_dir();
    let other = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);

    let mut probe = Client::raw(&daemon.socket).expect("the socket accepts a probe");
    probe.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = probe
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(
        reply.contains("\"workerControl\":true"),
        "the hello advertises workerControl: {reply}"
    );

    let handle_a = handle_of(ok_of(
        daemon
            .client()
            .call(spawn(ws.path(), "peer", "slow 300"), CALL),
    ));
    let id_a = worker_id(&daemon, ws.path());

    let snap = ok_of(
        daemon
            .client()
            .call(support::snapshot(Some(ws.path())), CALL),
    );
    // The controller attribution reads the spawning connection's ancestry:
    // the test process has no host of its own, but the harness may run it
    // under one, so the value is either absent or a known host name — never
    // a path, a pid, or a handle.
    let controller = snap["workers"][0]["controller"].clone();
    match controller.as_str() {
        Some(name) => assert!(
            ["codex", "agy", "omp", "dsh", "pi", "gemini", "droid"].contains(&name),
            "the controller carries a known host name only: {controller}"
        ),
        None => assert!(
            controller.is_null(),
            "the controller is a host name or null: {controller}"
        ),
    }

    let ws_path = ws.path().to_path_buf();
    let handle_for_turn = handle_a.clone();
    let mut busy_client = daemon.client();
    let turn = thread::spawn(move || {
        busy_client.call(send(&ws_path, &handle_for_turn, "await-cancel"), CALL)
    });
    assert!(
        wait_busy(&mut daemon.client(), ws.path(), &handle_a),
        "the await-cancel turn never turns busy"
    );

    assert_eq!(
        ok_of(daemon.client().call(interrupt(ws.path(), id_a), CALL)),
        json!({}),
        "the interrupt is acknowledged"
    );
    assert_eq!(
        ok_of(turn.join().expect("the interrupted turn ends"))["stopReason"],
        "cancelled"
    );
    assert_eq!(
        ok_of(daemon.client().call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(Vec::len),
        Some(1),
        "the interrupt keeps the session"
    );

    assert_eq!(
        ok_of(
            daemon
                .client()
                .call(message(ws.path(), id_a, "notify"), CALL)
        )["stopReason"],
        "end_turn",
        "the message runs one turn"
    );

    // The turn must answer the cancel: the `slow` fixture sleeps past the
    // close grace and ignores `session/cancel`, so the turn would end
    // released instead of cancelled. `await-cancel` ends the turn with the
    // cancelled stop reason and leaves the session alive.
    let ws_path_b = ws.path().to_path_buf();
    let handle_b_handle = handle_a.clone();
    let mut slow_client = daemon.client();
    let slow = thread::spawn(move || {
        slow_client.call(send(&ws_path_b, &handle_b_handle, "await-cancel"), CALL)
    });
    assert!(
        wait_busy(&mut daemon.client(), ws.path(), &handle_a),
        "the slow turn never turns busy"
    );
    assert_eq!(
        err_of(daemon.client().call(message(ws.path(), id_a, "echo"), CALL)).0,
        "busy",
        "a busy worker refuses a message"
    );
    assert_eq!(
        ok_of(daemon.client().call(interrupt(ws.path(), id_a), CALL)),
        json!({})
    );
    assert_eq!(
        ok_of(slow.join().expect("the slow turn ends"))["stopReason"],
        "cancelled"
    );

    assert_eq!(
        err_of(daemon.client().call(kill(other.path(), id_a), CALL)).0,
        "unknown_worker",
        "a foreign workspace cannot address the worker"
    );
    assert_eq!(
        err_of(daemon.client().call(interrupt(ws.path(), 4096), CALL)).0,
        "unknown_worker",
        "an unknown id is refused"
    );
    assert_eq!(
        ok_of(daemon.client().call(status(other.path()), CALL))["sessions"]
            .as_array()
            .map(Vec::len),
        Some(0),
        "the foreign workspace lists no sessions"
    );

    assert_eq!(
        ok_of(daemon.client().call(kill(ws.path(), id_a), CALL)),
        json!({}),
        "the kill is acknowledged"
    );
    assert_eq!(
        ok_of(daemon.client().call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(Vec::len),
        Some(0),
        "the kill removes the session"
    );
    let dirs = daemon.state_dirs();
    if let Some(dir) = dirs.first() {
        let name = unit_name(dir);
        assert!(
            wait_until(Duration::from_secs(10), || unit(&name)["ActiveState"]
                != "active"),
            "the killed worker unit stops"
        );
    }
}

fn wait_one_active_worker(daemon: &Daemon) -> String {
    let mut dirs = Vec::new();
    assert!(
        wait_until(Duration::from_secs(30), || {
            dirs = daemon.state_dirs();
            dirs.len() == 1 && unit(&unit_name(&dirs[0]))["ActiveState"] == "active"
        }),
        "one active worker never appeared: {:?}\n--- daemon log ---\n{}",
        daemon.state_dirs(),
        daemon.log()
    );
    unit_name(&dirs[0])
}

/// The `linger` fixture leaves its `sleep` child in the unit cgroup next to
/// the worker process once `acporter gate` replaces itself via `exec`.
fn wait_for_descendants(cgroup: &Path) -> bool {
    let procs = cgroup.join("cgroup.procs");
    wait_until(Duration::from_secs(10), || {
        fs::read_to_string(&procs)
            .is_ok_and(|text| text.lines().filter(|line| !line.trim().is_empty()).count() >= 2)
    })
}

#[ignore]
#[test]
fn second_daemon_fails_and_live_socket_survives() {
    let ws = private_dir();
    let first = Daemon::start(&[], &[], &[]);
    let hour = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 3600
        - 1;
    // A truncated previous-hour segment: recovery rewrites such a tail, and
    // only the endpoint owner may reach telemetry after the bind.
    let segment = first
        .telemetry_dir()
        .join("daemon")
        .join(format!("seg-{hour}.jsonl"));
    fs::write(&segment, b"x").unwrap();
    let mut second = Daemon::launch(&[], &[], &[], &[], Some(first.runtime.as_path()));
    let exit = second.wait_exit(CALL).expect("the second daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    assert!(second.log().contains("another daemon owns"));
    let reply = first.client().call(status(ws.path()), CALL);
    assert_eq!(
        ok_of(reply)["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(0)
    );
    assert!(first.socket.exists());
    let starts: usize = fs::read_dir(first.telemetry_dir().join("daemon"))
        .unwrap()
        .map(|entry| fs::read_to_string(entry.unwrap().path()).unwrap())
        .map(|segment| {
            segment
                .lines()
                .filter(|line| line.starts_with("s "))
                .count()
        })
        .sum();
    assert_eq!(starts, 1, "only the endpoint owner records a start");
    assert_eq!(
        fs::read(&segment).unwrap(),
        b"x",
        "the losing daemon recovered telemetry"
    );
}

#[ignore]
#[test]
fn racing_startups_leave_one_owner() {
    let ws = private_dir();
    let runtime = private_dir();
    let mut racers: Vec<Daemon> = (0..2)
        .map(|_| Daemon::launch(&[], &[], &[], &[], Some(runtime.path())))
        .collect();
    let mut loser = None;
    let end = Instant::now() + Duration::from_secs(30);
    while loser.is_none() {
        for (index, racer) in racers.iter_mut().enumerate() {
            if let Some(status) = racer.poll_exit() {
                assert!(!status.success(), "a racer exited with success: {status}");
                loser = Some(index);
                break;
            }
        }
        if loser.is_none() && Instant::now() >= end {
            panic!("neither racer exited within 30s: {}", racers[0].log());
        }
        if loser.is_none() {
            thread::sleep(Duration::from_millis(20));
        }
    }
    let loser = loser.expect("a loser exited");
    thread::sleep(Duration::from_millis(100));
    let log = racers[loser].log();
    assert!(log.contains("another daemon owns"), "loser log: {log}");
    let winner = &mut racers[1 - loser];
    assert!(winner.poll_exit().is_none(), "exactly one racer may exit");
    let reply = winner.client().call(status(ws.path()), CALL);
    assert_eq!(
        ok_of(reply)["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(0)
    );
}

#[ignore]
#[test]
fn unsafe_endpoint_objects_survive() {
    let decoy = private_dir();
    fs::write(decoy.path().join("acporter.sock"), "keep").expect("the decoy file is written");
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(decoy.path()));
    let exit = daemon.wait_exit(CALL).expect("the daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    assert!(
        daemon
            .log()
            .contains("not a socket owned by this user; left in place")
    );
    assert_eq!(
        fs::read(decoy.path().join("acporter.sock")).expect("the decoy survives"),
        b"keep"
    );

    let loose = private_dir();
    fs::set_permissions(loose.path(), fs::Permissions::from_mode(0o755))
        .expect("the mode is relaxed");
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(loose.path()));
    let exit = daemon.wait_exit(CALL).expect("the daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    assert!(daemon.log().contains("mode must be 0700"));

    let absent = private_dir();
    let mut daemon = Daemon::launch(&[], &[], &[], &[], None);
    let exit = daemon.wait_exit(CALL).expect("the daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    assert!(daemon.log().contains("XDG_RUNTIME_DIR is not set"));
    assert!(!absent.path().join("acporter.sock").exists());
    assert!(!absent.path().join("acporter.lock").exists());
}

#[ignore]
#[test]
fn two_turns_reach_one_worker_and_wrong_workspace_fails() {
    let ws1 = private_dir();
    let ws2 = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);

    let spawned = ok_of(
        daemon
            .client()
            .call(spawn(ws1.path(), "peer", "echo"), CALL),
    );
    assert_eq!(spawned["stopReason"], "end_turn");
    let handle = handle_of(spawned);
    assert_eq!(handle.len(), 64);
    assert!(
        handle
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    let dirs = daemon.state_dirs();
    assert_eq!(dirs.len(), 1);
    let worker = unit_name(&dirs[0]);
    let facts = unit(&worker);
    assert_eq!(facts["ActiveState"], "active");
    let main_pid = facts["MainPID"].clone();

    let mut second = daemon.client();
    assert_eq!(
        ok_of(second.call(send(ws1.path(), &handle, "echo"), CALL))["stopReason"],
        "end_turn"
    );
    assert_eq!(daemon.state_dirs(), dirs);
    assert_eq!(unit(&worker)["MainPID"], main_pid);
    let prompts = fs::read_to_string(
        daemon
            .runtime
            .join("acporter")
            .join(&dirs[0])
            .join("prompts.log"),
    )
    .expect("the prompt log exists");
    let logged: Vec<&str> = prompts.lines().collect();
    assert_eq!(logged.len(), 2, "prompt log: {prompts:?}");
    let session_id = logged[0]
        .split_once(' ')
        .map(|(id, _)| id)
        .expect("the logged session id");
    assert!(
        logged[0].ends_with(" 1") && logged[1] == format!("{session_id} 2"),
        "prompt log: {prompts:?}"
    );

    for reply in [
        second.call(send(ws2.path(), &handle, "echo"), CALL),
        second.call(close(ws2.path(), &handle), CALL),
        second.call(status_of(ws2.path(), &handle), CALL),
    ] {
        assert_eq!(err_of(reply).0, "unknown_handle");
    }
    assert_eq!(
        ok_of(second.call(status(ws2.path()), CALL))["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(0)
    );
    let listed = ok_of(second.call(status_of(ws1.path(), &handle), CALL));
    assert_eq!(listed["sessions"][0]["state"], "idle");
    assert_eq!(listed["sessions"][0]["source"], "peer");

    assert_eq!(
        ok_of(second.call(send(ws1.path(), &handle, "echo"), CALL))["stopReason"],
        "end_turn"
    );
    assert_eq!(unit(&worker)["MainPID"], main_pid);
    let (code, message) = err_of(second.call(spawn(ws1.path(), "nosuch", "echo"), CALL));
    assert_eq!(code, "unknown_source");
    assert_eq!(message, "unknown source `nosuch`");
    assert_eq!(daemon.state_dirs(), dirs);
    assert_eq!(
        ok_of(second.call(close(ws1.path(), &handle), CALL)),
        json!({})
    );
    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

#[ignore]
#[test]
fn concurrent_turns_receive_busy() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle_a = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let handle_b = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));

    let ws_path = ws.path().to_path_buf();
    let slow_handle = handle_a.clone();
    let mut slow = daemon.client();
    let turn = thread::spawn(move || slow.call(send(&ws_path, &slow_handle, "slow 3000"), CALL));

    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &handle_a),
        "the turn never turns busy"
    );
    assert_eq!(
        err_of(
            daemon
                .client()
                .call(send(ws.path(), &handle_a, "echo"), Duration::from_secs(1))
        )
        .0,
        "busy"
    );
    assert_eq!(
        ok_of(
            daemon
                .client()
                .call(send(ws.path(), &handle_b, "echo"), CALL)
        )["stopReason"],
        "end_turn"
    );
    assert_eq!(
        ok_of(turn.join().expect("the slow turn thread ends"))["stopReason"],
        "end_turn"
    );
}

#[ignore]
#[test]
fn status_omits_handles_and_prompts() {
    let ws = private_dir();
    let mut daemon = Daemon::start(&[], &[], &[]);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("the clock works")
        .as_nanos();
    let seed = (u128::from(std::process::id()) << 64) | nanos;
    let marker = format!("PROMPT-{seed:032x}");
    assert_eq!(marker.len(), "PROMPT-".len() + 32);

    let handle = handle_of(ok_of(
        daemon
            .client()
            .call(spawn(ws.path(), "peer", &marker), CALL),
    ));
    assert_eq!(
        ok_of(
            daemon
                .client()
                .call(send(ws.path(), &handle, &marker), CALL)
        )["stopReason"],
        "end_turn"
    );

    for (handled, request) in [
        (false, status(ws.path())),
        (true, status_of(ws.path(), &handle)),
    ] {
        let reply = ok_of(daemon.client().call(request, CALL));
        assert_eq!(
            reply["sessions"].as_array().map(|sessions| sessions.len()),
            Some(1)
        );
        let text = reply.to_string();
        assert!(
            !text.contains(&handle),
            "the listing leaks the handle: {text}"
        );
        assert!(
            !text.contains(&marker),
            "the listing leaks the prompt: {text}"
        );
        for entry in reply["sessions"].as_array().expect("sessions") {
            let entry = entry.as_object().expect("a session entry");
            let mut keys: Vec<&str> = entry.keys().map(String::as_str).collect();
            keys.sort_unstable();
            if handled {
                assert_eq!(
                    keys,
                    [
                        "agent",
                        "cpuUsec",
                        "memoryBytes",
                        "model",
                        "source",
                        "state",
                        "turnTelemetry"
                    ]
                );
                let telemetry = entry["turnTelemetry"]
                    .as_object()
                    .expect("the telemetry object");
                assert_eq!(
                    telemetry.keys().map(String::as_str).collect::<Vec<_>>(),
                    [
                        "spawnMs",
                        "firstUpdateMs",
                        "turnMs",
                        "cpuUsec",
                        "memoryBytes",
                        "usageSource",
                        "usage"
                    ]
                );
            } else {
                assert_eq!(
                    keys,
                    [
                        "agent",
                        "cpuUsec",
                        "memoryBytes",
                        "model",
                        "source",
                        "state"
                    ]
                );
                assert!(
                    entry.get("turnTelemetry").is_none(),
                    "a list row carries telemetry: {entry:?}"
                );
            }
            assert!(
                entry["memoryBytes"].is_i64() || entry["memoryBytes"].is_u64(),
                "memoryBytes is not an integer: {entry:?}"
            );
            assert!(
                entry["cpuUsec"].is_i64() || entry["cpuUsec"].is_u64(),
                "cpuUsec is not an integer: {entry:?}"
            );
        }
    }

    let dirs = daemon.state_dirs();
    assert_eq!(dirs.len(), 1);
    let worker = unit_name(&dirs[0]);
    assert!(!worker.contains(&handle) && !worker.contains(&marker));
    assert_eq!(unit(&worker)["Description"], "acporter worker");

    assert_eq!(
        ok_of(daemon.client().call(
            send(ws.path(), &handle, &format!("echo-stderr {marker}")),
            CALL
        ))["stopReason"],
        "end_turn"
    );
    assert_eq!(
        ok_of(daemon.client().call(close(ws.path(), &handle), CALL)),
        json!({})
    );
    daemon.stop();
    thread::sleep(Duration::from_millis(100));
    let log = daemon.log();
    assert!(!log.contains(&handle), "the daemon log leaks the handle");
    assert!(!log.contains(&marker), "the daemon log leaks the prompt");
}

#[ignore]
#[test]
fn workers_get_the_exact_profile_environment() {
    let ws = private_dir();
    let runtime = private_dir();
    let report = runtime.path().join("report.json");
    let mut daemon = Daemon::launch(
        &["ACP_PEER_REPORT"],
        &[
            (
                "ACP_PEER_REPORT",
                report.to_str().expect("a UTF-8 runtime path"),
            ),
            ("UNAPPROVED_KEY", "leak"),
            ("HOME", "/home/u"),
            ("TMPDIR", "/tmp"),
        ],
        &[],
        &[],
        Some(runtime.path()),
    );
    daemon.await_ready();

    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    assert_eq!(
        ok_of(daemon.client().call(send(ws.path(), &handle, "echo"), CALL))["stopReason"],
        "end_turn"
    );

    let report: Value =
        serde_json::from_str(&fs::read_to_string(&report).expect("the report exists"))
            .expect("the report parses");
    let peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    assert_eq!(report["argv"][0], peer.to_string_lossy().as_ref());
    assert_eq!(report["argv"][1], PEER_ARG);
    assert_eq!(
        report["env_names"],
        json!([
            "ACP_PEER_HOME",
            "ACP_PEER_REPORT",
            "ACP_PEER_TOKEN",
            "HOME",
            "LANG",
            "PATH",
            "TMPDIR"
        ])
    );
    assert_eq!(
        report["cwd"],
        fs::canonicalize(ws.path())
            .expect("the workspace canonicalizes")
            .to_string_lossy()
            .as_ref()
    );
}

#[ignore]
#[test]
fn close_preempts_an_active_turn() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));

    let ws_path = ws.path().to_path_buf();
    let slow_handle = handle.clone();
    let mut slow = daemon.client();
    let turn = thread::spawn(move || {
        slow.call(
            send(&ws_path, &slow_handle, "slow 10000"),
            Duration::from_secs(10),
        )
    });

    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &handle),
        "the turn never turns busy"
    );
    assert_eq!(
        ok_of(daemon.client().call(close(ws.path(), &handle), CALL)),
        json!({})
    );
    assert_eq!(
        err_of(turn.join().expect("the turn thread ends")).0,
        "cancelled"
    );
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

#[ignore]
#[test]
fn close_stops_uncooperative_descendants() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon
            .client()
            .call(spawn(ws.path(), "peer", "stubborn"), CALL),
    ));
    let worker = wait_one_active_worker(&daemon);
    let cgroup = cgroup_dir(&worker).expect("the worker cgroup is known");
    assert!(cgroup.exists());

    let began = Instant::now();
    assert_eq!(
        ok_of(daemon.client().call(close(ws.path(), &handle), CALL)),
        json!({})
    );
    assert!(
        began.elapsed() >= Duration::from_secs(2),
        "the close must wait out the close grace or the stop timeout"
    );
    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert!(!cgroup.exists());
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

#[ignore]
#[test]
fn capacity_keeps_existing_clients_served() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);

    let mut clients: Vec<Client> = (0..64).map(|_| daemon.client()).collect();
    // The extra client is refused before the handshake, so it speaks raw.
    let mut extra = Client::raw(&daemon.socket).expect("the socket accepts a client");
    let refusal = extra
        .read_line(Duration::from_secs(2))
        .expect("the extra client is refused");
    let refusal: Value = serde_json::from_str(&refusal).expect("the refusal parses");
    assert_eq!(refusal["id"], Value::Null);
    assert_eq!(refusal["error"]["code"], "busy");
    assert_eq!(refusal["error"]["message"], "connection limit reached");
    assert_eq!(
        ok_of(clients[0].call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(0)
    );
    drop(clients);
    drop(extra);

    let mut handles = Vec::new();
    for _ in 0..16 {
        let spawned = ok_of(daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL));
        assert_eq!(spawned["stopReason"], "end_turn");
        handles.push(handle_of(spawned));
    }
    let mut observer = daemon.client();
    assert_eq!(
        err_of(
            daemon
                .client()
                .call(spawn(ws.path(), "nosuch", "echo"), CALL)
        )
        .0,
        "capacity"
    );
    assert_eq!(
        ok_of(observer.call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(16)
    );
    for handle in &handles {
        assert_eq!(
            ok_of(daemon.client().call(close(ws.path(), handle), CALL)),
            json!({})
        );
    }

    let delayed = Daemon::start(
        &["ACP_PEER_START_DELAY_MS"],
        &[("ACP_PEER_START_DELAY_MS", "4000")],
        &[],
    );
    let pending: Vec<Client> = (0..4).map(|_| delayed.client()).collect();
    let mut turns = Vec::new();
    for mut client in pending {
        let ws_path = ws.path().to_path_buf();
        turns.push(thread::spawn(move || {
            client.call(spawn(&ws_path, "peer", "echo"), Duration::from_secs(60))
        }));
    }
    let mut watcher = delayed.client();
    assert!(
        wait_until(Duration::from_secs(30), || matches!(
            watcher.call(status(ws.path()), Duration::from_secs(2)),
            Reply::Ok(value) if value["sessions"].as_array().is_some_and(|entries| {
                entries.len() == 4 && entries.iter().all(|entry| entry["state"] == "starting")
            })
        )),
        "four pending starts never appeared"
    );
    assert_eq!(
        err_of(
            delayed
                .client()
                .call(spawn(ws.path(), "peer", "echo"), Duration::from_secs(1))
        )
        .0,
        "capacity"
    );
    assert!(matches!(
        watcher.call(status(ws.path()), CALL),
        Reply::Ok(_)
    ));
    for turn in turns {
        assert_eq!(
            ok_of(turn.join().expect("the pending turn ends"))["stopReason"],
            "end_turn"
        );
    }
}

#[ignore]
#[test]
fn unavailable_isolation_fails_spawn_before_the_source_runs() {
    let ws = private_dir();
    let runtime = private_dir();
    let report = runtime.path().join("report.json");
    // The daemon is root inside a user namespace, which keeps the capability
    // to mount; a uid-only map loses every capability at exec. The empty
    // tmpfs is what a manager without the memory controller produces: the
    // unit cgroup has no `memory.max`.
    let mut daemon = Daemon::launch(
        &["ACP_PEER_REPORT"],
        &[(
            "ACP_PEER_REPORT",
            report.to_str().expect("a UTF-8 runtime path"),
        )],
        &["--memory-max-mib", "64"],
        &[
            "unshare",
            "--user",
            "--map-root-user",
            "--mount",
            "--",
            "sh",
            "-c",
            "mount -t tmpfs tmpfs /sys/fs/cgroup && exec \"$0\" \"$@\"",
        ],
        Some(runtime.path()),
    );
    daemon.await_ready();

    for _ in 0..2 {
        let (code, message) = err_of(daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL));
        assert_eq!(code, "isolation_unavailable");
        assert!(message.contains("memory controller"), "message: {message}");
    }
    assert!(!report.exists());
    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "the failed starts never release their state"
    );
    assert_eq!(
        ok_of(daemon.client().call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(0)
    );
}

#[ignore]
#[test]
fn memory_exhaustion_fails_one_session_only() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &["--memory-max-mib", "64"]);
    let handle_a = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let handle_b = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));

    for dir in daemon.state_dirs() {
        let worker = unit_name(&dir);
        let limit = fs::read_to_string(
            cgroup_dir(&worker)
                .expect("the worker cgroup is known")
                .join("memory.max"),
        )
        .expect("memory.max reads");
        assert_eq!(limit.trim(), "67108864");
    }

    let ws_path = ws.path().to_path_buf();
    let hog_handle = handle_a.clone();
    let mut hog = daemon.client();
    let hog_turn = thread::spawn(move || {
        hog.call(send(&ws_path, &hog_handle, "hog"), Duration::from_secs(60))
    });

    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &handle_a),
        "the hog turn never turns busy"
    );
    assert!(matches!(
        watcher.call(status(ws.path()), CALL),
        Reply::Ok(_)
    ));
    assert_eq!(
        ok_of(
            daemon
                .client()
                .call(send(ws.path(), &handle_b, "echo"), CALL)
        )["stopReason"],
        "end_turn"
    );

    // The gated hog holds its worker busy until the harness drops the
    // release file, so the busy phase above is deterministic and the kill
    // below is real memory exhaustion, not a race with a 5 ms window.
    for dir in daemon.state_dirs() {
        fs::write(
            daemon
                .runtime
                .join("acporter")
                .join(&dir)
                .join("hog.release"),
            "",
        )
        .expect("the hog gate writes");
    }

    let (code, message) = err_of(hog_turn.join().expect("the hog turn ends"));
    assert_eq!(code, "worker_failed");
    assert!(message.contains("oom-kill"), "message: {message}");
    println!("ISOLATION_RECORD hog={message} sibling=end_turn status=ok units_left=1");

    assert_eq!(
        ok_of(daemon.client().call(status(ws.path()), CALL))["sessions"]
            .as_array()
            .map(|sessions| sessions.len()),
        Some(1)
    );
    assert_eq!(
        ok_of(
            daemon
                .client()
                .call(send(ws.path(), &handle_b, "echo"), CALL)
        )["stopReason"],
        "end_turn"
    );
    assert_eq!(daemon.state_dirs().len(), 1);
    assert!(
        daemon.log().contains("oom-kill"),
        "daemon log: {}",
        daemon.log()
    );
}

#[ignore]
#[test]
fn foreground_sigterm_reclaims_workers_before_exit() {
    let ws = private_dir();
    let mut daemon = Daemon::start(&[], &[], &[]);
    assert!(daemon.log().contains("worker lifetime is not bound"));

    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let worker = wait_one_active_worker(&daemon);
    let cgroup = cgroup_dir(&worker).expect("the worker cgroup is known");
    let mut client = daemon.client();
    raw_send(&mut client, ws.path(), &handle, "linger", 9);
    assert!(wait_for_descendants(&cgroup));

    let start = Instant::now();
    let exit = daemon.terminate().expect("the foreground daemon exits");
    assert!(exit.success(), "{exit}: {}", daemon.log());
    assert!(start.elapsed() < CALL, "shutdown exceeded {CALL:?}");
    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert!(!cgroup.exists());
    assert!(daemon.state_dirs().is_empty());
}

#[ignore]
#[test]
fn foreground_sigterm_retries_a_failed_worker_stop() {
    let ws = private_dir();
    let tools = private_dir();
    let paths = std::env::var_os("PATH").unwrap();
    let tool = |name| {
        std::env::split_paths(&paths)
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .unwrap()
    };
    std::os::unix::fs::symlink(tool("systemd-run"), tools.path().join("systemd-run")).unwrap();
    let shim = tools.path().join("systemctl");
    fs::write(
        &shim,
        format!(
            r#"#!/bin/sh
case "$2 $3" in
    'stop acporter-w-'*)
        attempts="${{0%/*}}/stop-attempts"
        if [ ! -e "$attempts" ]; then
            printf '%s\n' "$3" > "$attempts"
            exit 1
        fi
        printf '%s\n' "$3" >> "$attempts"
        ;;
esac
exec '{}' "$@"
"#,
            tool("systemctl").display()
        ),
    )
    .unwrap();
    fs::set_permissions(shim, fs::Permissions::from_mode(0o700)).unwrap();
    let path = format!("{}:{}", tools.path().display(), paths.to_str().unwrap());
    let mut daemon = Daemon::start(&[], &[("PATH", &path)], &[]);

    let mut client = daemon.client();
    let handle = handle_of(ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL)));
    let worker = wait_one_active_worker(&daemon);
    let cgroup = cgroup_dir(&worker).expect("the worker cgroup is known");
    raw_send(&mut client, ws.path(), &handle, "linger", 9);
    assert!(wait_for_descendants(&cgroup));

    let start = Instant::now();
    let exit = daemon.terminate().expect("the foreground daemon exits");
    assert!(exit.success(), "{exit}: {}", daemon.log());
    assert!(start.elapsed() < CALL, "shutdown exceeded {CALL:?}");
    assert_eq!(
        fs::read_to_string(tools.path().join("stop-attempts")).unwrap(),
        format!("{worker}\n{worker}\n")
    );
    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert!(!cgroup.exists());
    assert!(daemon.state_dirs().is_empty());
}

#[ignore]
#[test]
fn foreground_sigterm_reclaims_a_starting_worker() {
    let ws = private_dir();
    let mut daemon = Daemon::start(
        &["ACP_PEER_START_DELAY_MS"],
        &[("ACP_PEER_START_DELAY_MS", "30000")],
        &[],
    );
    let mut client = daemon.client();
    raw_spawn(&mut client, ws.path(), "echo", 9);
    let worker = wait_one_active_worker(&daemon);
    let cgroup = cgroup_dir(&worker).expect("the starting worker cgroup is known");
    let rows = ok_of(daemon.client().call(status(ws.path()), CALL));
    assert_eq!(rows["sessions"][0]["state"], "starting");

    let start = Instant::now();
    let exit = daemon.terminate().expect("the foreground daemon exits");
    assert!(exit.success(), "{exit}: {}", daemon.log());
    assert!(start.elapsed() < CALL, "shutdown waited for startup");
    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert!(!cgroup.exists());
    assert!(daemon.state_dirs().is_empty());
}

#[ignore]
#[test]
fn restart_reclaims_workers_and_expires_handles() {
    let ws = private_dir();
    let mut first = Daemon::start(&[], &[], &[]);

    // A pre-restart handle that must expire with the daemon.
    let expired = handle_of(ok_of(
        first.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    assert_eq!(
        ok_of(first.client().call(close(ws.path(), &expired), CALL)),
        json!({})
    );

    // A second session keeps its handle across the daemon's death: a
    // lingering turn with a descendant the reclaim must take down. The
    // handle stays live, so the turn runs on a session that still exists.
    let live_handle = handle_of(ok_of(
        first.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let ws_path = ws.path().to_path_buf();
    let linger_handle = live_handle.clone();
    let mut lingering = first.client();
    let linger = thread::spawn(move || {
        lingering.call(
            send(&ws_path, &linger_handle, "linger"),
            Duration::from_secs(120),
        )
    });

    // The live handle must belong to the session running the linger turn
    // before the daemon dies.
    let mut watcher = first.client();
    let mut live = Reply::Timeout;
    assert!(
        wait_until(CALL, || {
            live = watcher.call(status_of(ws.path(), &live_handle), Duration::from_secs(2));
            matches!(&live, Reply::Ok(value) if value["sessions"][0]["state"] == "busy")
        }),
        "the live session never ran the linger turn: {live:?}\n--- daemon log ---\n{}",
        first.log()
    );
    let worker = wait_one_active_worker(&first);
    let cgroup = cgroup_dir(&worker).expect("the lingering worker cgroup is known");
    assert!(cgroup.exists());
    assert!(
        wait_for_descendants(&cgroup),
        "the descendant never joined the worker cgroup: {:?}",
        fs::read_to_string(cgroup.join("cgroup.procs"))
    );
    first.stop();
    assert_eq!(unit(&worker)["ActiveState"], "active");
    assert!(cgroup.exists());

    // Keep `first` alive: `second` borrows its runtime directory.
    let mut second = Daemon::launch(&[], &[], &[], &[], Some(first.runtime.as_path()));
    second.await_ready();

    assert_eq!(unit(&worker)["ActiveState"], "inactive");
    assert!(!cgroup.exists());
    assert_eq!(second.state_dirs(), Vec::<String>::new());
    // The handle of the closed session expired with the daemon, and so did
    // the handle of the session the killed daemon left running.
    assert_eq!(
        err_of(
            second
                .client()
                .call(send(ws.path(), &expired, "echo"), CALL)
        )
        .0,
        "unknown_handle"
    );
    assert_eq!(
        err_of(
            second
                .client()
                .call(send(ws.path(), &live_handle, "echo"), CALL)
        )
        .0,
        "unknown_handle"
    );
    assert_eq!(
        ok_of(second.client().call(spawn(ws.path(), "peer", "echo"), CALL))["stopReason"],
        "end_turn"
    );

    assert!(matches!(
        linger.join().expect("the lingering spawn ends"),
        Reply::Closed
    ));
}

#[ignore]
#[test]
fn worker_units_stop_with_the_daemon_unit() {
    let ws = private_dir();
    let runtime = private_dir();
    let daemon_unit = format!("acporter-test-d{}.service", std::process::id());
    let runtime_dir = runtime.path().display().to_string();
    let config_dir = runtime.path().join("xdg").display().to_string();
    let owned: Vec<String> = vec![
        "systemd-run".into(),
        "--user".into(),
        "--quiet".into(),
        "--unit".into(),
        daemon_unit.clone(),
        "-E".into(),
        format!("XDG_RUNTIME_DIR={runtime_dir}"),
        "-E".into(),
        format!("XDG_CONFIG_HOME={config_dir}"),
        "-E".into(),
        format!("DBUS_SESSION_BUS_ADDRESS={}", session_bus()),
        "-E".into(),
        "ACP_PEER_TOKEN=s3cret".into(),
        "-E".into(),
        "HOME".into(),
        "-E".into(),
        "PATH".into(),
        "-E".into(),
        "LANG=C".into(),
        "-E".into(),
        "TMPDIR".into(),
    ];
    let prefix: Vec<&str> = owned.iter().map(String::as_str).collect();
    let mut daemon = Daemon::launch(&[], &[], &["daemon"], &prefix, Some(runtime.path()));
    daemon.cleanup_unit(&daemon_unit);
    daemon.await_ready();

    let ws_path = ws.path().to_path_buf();
    let mut lingering = daemon.client();
    let linger = thread::spawn(move || {
        lingering.call(spawn(&ws_path, "peer", "linger"), Duration::from_secs(120))
    });

    let worker = wait_one_active_worker(&daemon);
    let cgroup = cgroup_dir(&worker).expect("the worker cgroup is known");
    assert!(cgroup.exists());
    let binds = unit(&worker)["BindsTo"].clone();
    assert!(binds.contains(daemon_unit.as_str()), "BindsTo: {binds}");

    stop_unit(&daemon_unit);

    // The fixture ignores SIGTERM, so the bound stop may escalate to SIGKILL
    // and systemd then records the unit as failed instead of inactive; both
    // are terminal. The captured cgroup path must vanish: a blank
    // ControlGroup property alone does not prove the directory was removed.
    assert!(
        wait_until(Duration::from_secs(15), || {
            matches!(unit(&worker)["ActiveState"].as_str(), "inactive" | "failed")
                && !cgroup.exists()
        }),
        "the worker never stops with its daemon unit: {:?}",
        unit(&worker)
    );
    daemon.cleanup_unit(&worker);
    assert!(matches!(
        linger.join().expect("the lingering spawn ends"),
        Reply::Closed
    ));
}

#[ignore]
#[test]
fn relative_workspace_is_refused() {
    let daemon = Daemon::start(&[], &[], &[]);
    let (code, _) = err_of(
        daemon
            .client()
            .call(spawn(Path::new("."), "peer", "echo"), CALL),
    );
    assert_eq!(code, "invalid_workspace");
    let (code, _) = err_of(
        daemon
            .client()
            .call(status(Path::new("relative/dir")), CALL),
    );
    assert_eq!(code, "invalid_workspace");
    assert!(daemon.state_dirs().is_empty());
}

#[ignore]
#[test]
fn control_named_source_environment_is_passed() {
    let ws = private_dir();
    let runtime = private_dir();
    let report = runtime.path().join("report.json");
    let mut daemon = Daemon::launch(
        &["ACP_PEER_REPORT", "XDG_RUNTIME_DIR"],
        &[(
            "ACP_PEER_REPORT",
            report.to_str().expect("a UTF-8 runtime path"),
        )],
        &[],
        &[],
        Some(runtime.path()),
    );
    daemon.await_ready();

    let spawned = ok_of(daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL));
    assert_eq!(spawned["stopReason"], "end_turn");
    let handle = handle_of(spawned);
    assert_eq!(
        ok_of(daemon.client().call(send(ws.path(), &handle, "echo"), CALL))["stopReason"],
        "end_turn"
    );

    let report: Value =
        serde_json::from_str(&fs::read_to_string(&report).expect("the report exists"))
            .expect("the report parses");
    let names = report["env_names"].as_array().expect("env_names is a list");
    assert!(
        names.iter().any(|name| name == "XDG_RUNTIME_DIR"),
        "env_names: {names:?}"
    );
}

#[ignore]
#[test]
fn oversize_and_malformed_frames_are_refused_with_a_frame() {
    let daemon = Daemon::start(&[], &[], &[]);

    let mut oversize = Client::raw(&daemon.socket).expect("the socket accepts a client");
    oversize.send_raw(format!("{}\n", hello()).as_bytes());
    assert_eq!(frame_of(&mut oversize, CALL)["ok"]["revision"], 1);
    let frame = vec![b'a'; MAX_FRAME + 1];
    oversize.send_raw(&frame);
    let refusal = oversize
        .read_line(Duration::from_secs(5))
        .expect("the daemon refuses the oversize frame");
    let refusal: Value = serde_json::from_str(&refusal).expect("the refusal parses");
    assert_eq!(refusal["id"], Value::Null);
    assert_eq!(refusal["error"]["code"], "invalid_request");
    assert_eq!(refusal["error"]["message"], "frame too large");
    assert_connection_closed(&mut oversize, "oversize frame");

    let mut malformed = Client::raw(&daemon.socket).expect("the socket accepts a client");
    malformed.send_raw(format!("{}\n", hello()).as_bytes());
    assert_eq!(frame_of(&mut malformed, CALL)["ok"]["revision"], 1);
    malformed.send_raw(b"{\"id\":1,\"op\":\"status\",\"cwd\":\"/tmp\",\"x\":\"\xff\"}\n");
    let refusal = malformed
        .read_line(Duration::from_secs(5))
        .expect("the daemon refuses the malformed frame");
    let refusal: Value = serde_json::from_str(&refusal).expect("the refusal parses");
    assert_eq!(refusal["id"], Value::Null);
    assert_eq!(refusal["error"]["code"], "invalid_request");
    assert_eq!(refusal["error"]["message"], "frame is not UTF-8");
    assert_connection_closed(&mut malformed, "malformed frame");

    let mut survivor = daemon.client();
    assert!(matches!(
        survivor.call(status(Path::new("/tmp")), CALL),
        Reply::Ok(_)
    ));
}

/// One enabled agent bound to the peer fixture's role control.
const AGENT_TOML: &str = "
[[agent]]
name = \"probe\"
description = \"Probes bundles\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";

#[ignore]
#[test]
fn agents_reply_lists_the_catalog_in_order() {
    let dir = private_dir();
    let toml = "
[[agent]]
name = \"alpha\"
description = \"First\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"zeta\"
description = \"Second\"
disabled = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        toml,
    );
    daemon.await_ready();

    let mut probe = Client::raw(&daemon.socket).expect("the socket accepts a probe");
    probe.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = probe
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(
        reply.contains("\"spawnAgent\":true"),
        "the hello advertises spawnAgent: {reply}"
    );

    let mut client = daemon.client();
    let catalog = ok_of(client.call(agents(), CALL));
    let rows = catalog["agents"].as_array().expect("agent rows");
    assert_eq!(
        rows.iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        ["alpha", "zeta"]
    );
    let keys: Vec<&str> = rows[0]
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
    assert_eq!(rows[0]["description"], "First");
    assert_eq!(rows[0]["disabled"], json!(false));
    assert_eq!(rows[0]["readOnly"], json!(false));
    assert_eq!(rows[0]["eligible"], json!(true));
    assert_eq!(
        rows[0]["binds"],
        json!([{"source": "peer", "set": [{"id": "role", "name": "plan"}]}])
    );
    assert_eq!(rows[1]["disabled"], json!(true));
    assert_eq!(rows[1]["eligible"], json!(false));
    assert_eq!(
        catalog["sources"],
        json!(["agy", "droid", "dsh", "omp", "peer"])
    );
}

#[ignore]
#[test]
fn agent_spawns_carry_identity_into_status() {
    let ws_agent = private_dir();
    let ws_raw = private_dir();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        AGENT_TOML,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let spawned = ok_of(client.call(spawn_agent(ws_agent.path(), "probe", None, "notify"), CALL));
    assert_eq!(spawned["stopReason"], "end_turn", "{spawned}");
    let listed = ok_of(client.call(status(ws_agent.path()), CALL));
    let sessions = listed["sessions"].as_array().expect("sessions");
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["agent"], "probe");
    assert_eq!(sessions[0]["source"], "peer");

    let raw = ok_of(client.call(spawn(ws_raw.path(), "peer", "notify"), CALL));
    assert_eq!(raw["stopReason"], "end_turn", "{raw}");
    let listed = ok_of(client.call(status(ws_raw.path()), CALL));
    let sessions = listed["sessions"].as_array().expect("sessions");
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["agent"], Value::Null);

    ok_of(client.call(close(ws_agent.path(), &handle_of(spawned)), CALL));
}

#[ignore]
#[test]
fn invalid_agent_spawn_frames_are_refused() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let cwd = ws.path().to_string_lossy().into_owned();
    let repeated = format!(
        "{{\"id\":1,\"op\":\"spawn\",\"cwd\":\"{cwd}\",\"agent\":\"probe\",\"agent\":\"peer\",\"prompt\":\"p\"}}"
    );
    let cases = [
        (
            json!({"id":1,"op":"spawn","cwd":cwd,"prompt":"p"}).to_string(),
            "source is required unless agent is set",
        ),
        (
            json!({"id":1,"op":"spawn","cwd":cwd,"agent":"probe","role":"r","prompt":"p"})
                .to_string(),
            "role and agent exclude each other",
        ),
        (
            json!({"id":1,"op":"spawn","cwd":cwd,"agent":"","prompt":"p"}).to_string(),
            "agent must be a non-empty string",
        ),
        (repeated, "a spawn field repeats"),
    ];
    for (frame, message) in cases {
        let mut client = Client::raw(&daemon.socket).expect("the socket accepts a probe");
        client.send_raw(format!("{}\n", hello()).as_bytes());
        let reply = client
            .read_line(Duration::from_secs(5))
            .expect("the hello reply arrives");
        assert!(reply.contains("\"ok\""), "the hello failed: {reply}");
        client.send_raw(format!("{frame}\n").as_bytes());
        let reply = client
            .read_line(Duration::from_secs(5))
            .expect("the refusal arrives");
        let refusal: Value = serde_json::from_str(reply.trim()).expect("the refusal is JSON");
        assert_eq!(refusal["error"]["code"], "invalid_request", "{refusal}");
        assert_eq!(refusal["error"]["message"], message, "{refusal}");
        assert_connection_closed(&mut client, &frame);
    }
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

#[ignore]
#[test]
fn unknown_disabled_and_unavailable_agents_start_no_worker() {
    let ws = private_dir();
    let dir = private_dir();
    let toml = "
[[agent]]
name = \"gone\"
description = \"Disabled\"
disabled = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"sealed\"
description = \"Unqualified read-only\"
read_only = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), toml);
    daemon.await_ready();
    let mut client = daemon.client();
    for (name, want_code, want_message) in [
        (
            "ghost",
            "unknown_agent",
            "no enabled agent matches this name",
        ),
        (
            "gone",
            "unknown_agent",
            "no enabled agent matches this name",
        ),
        (
            "sealed",
            "agent_unavailable",
            "the agent has no runnable binding",
        ),
    ] {
        let request = spawn_agent(ws.path(), name, None, "p");
        let (got_code, got_message) = err_of(client.call(request, CALL));
        assert_eq!(got_code, want_code, "{name}");
        assert_eq!(got_message, want_message, "{name}");
    }
    let (got_code, got_message) =
        err_of(client.call(spawn_agent(ws.path(), "sealed", Some("peer"), "p"), CALL));
    assert_eq!(got_code, "agent_unavailable");
    assert_eq!(got_message, "the agent has no runnable binding");
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

/// The wire message of a malformed `fleet` field.
const FLEET_WIRE_MESSAGE: &str = "fleet must be 1 to 64 characters of lowercase letters, digits or '-' that starts with a letter";

/// Two enabled agents, one disabled, a three-binding agent, and a fleet
/// that admits `alpha` and `multi` over `peer` and `dsh`.
const FLEET_TOML: &str = "
[fleets.review]
description = \"Review scope\"
agents = [\"alpha\", \"multi\"]
sources = [\"peer\", \"dsh\"]

[[agent]]
name = \"alpha\"
description = \"First\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"multi\"
description = \"Everywhere\"

[[agent.bind]]
source = \"agy\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent.bind]]
source = \"dsh\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"zeta\"
description = \"Off\"
disabled = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";

/// One agent inside the fleet and one outside it; the fleet admits only
/// the peer source.
const SPAWN_FLEET_TOML: &str = "
[fleets.review]
description = \"Spawn scope\"
agents = [\"probe\"]
sources = [\"peer\"]

[[agent]]
name = \"probe\"
description = \"Inside\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"other\"
description = \"Outside\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";

/// A read-only agent whose only binding is not a qualified read-only
/// bundle, admitted to a fleet that allows its source.
const SEALED_FLEET_TOML: &str = "
[fleets.review]
description = \"Sealed scope\"
agents = [\"sealed\"]
sources = [\"peer\"]

[[agent]]
name = \"sealed\"
description = \"Unqualified read-only\"
read_only = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"mode\"
name = \"plan\"
";

/// An agent admitted to the fleet whose every binding points at a source
/// the fleet excludes.
const EXCLUDED_FLEET_TOML: &str = "
[fleets.review]
description = \"Narrow scope\"
agents = [\"excluded\"]
sources = [\"peer\"]

[[agent]]
name = \"excluded\"
description = \"No allowed binding\"

[[agent.bind]]
source = \"agy\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent.bind]]
source = \"droid\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";

/// The `ACP_PEER_CONTROLS` value advertising the Read-only mode option.
const READ_ONLY_MODE_CONTROL: &str =
    r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}]"#;

/// The `peer` fixture binary, for extra sources a scenario defines.
fn peer_command() -> String {
    Path::new(env!("CARGO_BIN_EXE_acporter"))
        .with_file_name("acp_peer")
        .to_string_lossy()
        .into_owned()
}

/// A qualified read-only agent admitted by the fleet: its only binding is
/// the qualified `codex` bundle over a peer-shaped source.
fn qualified_fleet_toml() -> String {
    let peer = peer_command();
    format!(
        "[sources.codex]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_CONTROLS\"]\n\n[fleets.review]\ndescription = \"Qualified scope\"\nagents = [\"reviewer\"]\nsources = [\"codex\"]\n\n[[agent]]\nname = \"reviewer\"\ndescription = \"Qualified read-only\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\n\n[[agent.bind.set]]\nid = \"mode\"\nname = \"Read-only\"\n"
    )
}

/// One agent with two fleet-admitted bindings over `peer` and a
/// `second` source that reports its startup through `ACP_PEER_REPORT`.
fn twin_fleet_toml() -> String {
    let peer = peer_command();
    format!(
        "[sources.second]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_ROLES\", \"ACP_PEER_REPORT\"]\n\n[fleets.review]\ndescription = \"Twin scope\"\nagents = [\"twin\"]\nsources = [\"peer\", \"second\"]\n\n[[agent]]\nname = \"twin\"\ndescription = \"Two bindings\"\n\n[[agent.bind]]\nsource = \"peer\"\n\n[[agent.bind.set]]\nid = \"role\"\nname = \"plan\"\n\n[[agent.bind]]\nsource = \"second\"\n\n[[agent.bind.set]]\nid = \"role\"\nname = \"plan\"\n"
    )
}

#[ignore]
#[test]
fn a_fleet_catalog_lists_only_its_agents_and_bindings() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), FLEET_TOML);
    daemon.await_ready();

    let mut probe = Client::raw(&daemon.socket).expect("the socket accepts a probe");
    probe.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = probe
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(
        reply.contains("\"fleets\":true"),
        "the hello advertises fleets: {reply}"
    );

    let mut client = daemon.client();
    let scoped = ok_of(client.call(agents_in("review"), CALL));
    let rows = scoped["agents"].as_array().expect("agent rows");
    assert_eq!(
        rows.iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        ["alpha", "multi"],
        "the fleet keeps its enabled admitted agents in name order: {scoped}"
    );
    assert_eq!(rows[0]["disabled"], json!(false));
    assert_eq!(rows[0]["eligible"], json!(true));
    assert_eq!(scoped["sources"], json!(["dsh", "peer"]));

    let unscoped = ok_of(client.call(agents(), CALL));
    assert_eq!(
        unscoped["agents"]
            .as_array()
            .expect("agent rows")
            .iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        ["alpha", "multi", "zeta"],
        "the unscoped inventory keeps the disabled row"
    );
    assert_eq!(
        unscoped["sources"],
        json!(["agy", "droid", "dsh", "omp", "peer"])
    );
}

#[ignore]
#[test]
fn fleet_binding_order_is_preserved() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), FLEET_TOML);
    daemon.await_ready();
    let scoped = ok_of(daemon.client().call(agents_in("review"), CALL));
    let multi = scoped["agents"]
        .as_array()
        .expect("agent rows")
        .iter()
        .find(|row| row["name"] == "multi")
        .expect("the multi row");
    assert_eq!(
        multi["binds"]
            .as_array()
            .expect("binding rows")
            .iter()
            .map(|bind| bind["source"].as_str().expect("the source"))
            .collect::<Vec<_>>(),
        ["peer", "dsh"],
        "the excluded middle binding is dropped without reordering: {multi}"
    );
}

#[ignore]
#[test]
fn an_explicit_default_catalog_excludes_disabled_rows() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), FLEET_TOML);
    daemon.await_ready();
    let mut client = daemon.client();

    let default = ok_of(client.call(agents_in("default"), CALL));
    assert_eq!(
        default["agents"]
            .as_array()
            .expect("agent rows")
            .iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        ["alpha", "multi"],
        "the explicit default fleet drops disabled agents: {default}"
    );
    assert_eq!(
        default["sources"],
        json!(["agy", "droid", "dsh", "omp", "peer"])
    );
}

#[ignore]
#[test]
fn an_unknown_fleet_catalog_is_refused() {
    let daemon = Daemon::start(&[], &[], &[]);
    let (code, message) = err_of(daemon.client().call(agents_in("nope"), CALL));
    assert_eq!(code, "unknown_fleet");
    assert_eq!(message, "no configured fleet matches this name");
    assert!(
        matches!(
            daemon.client().call(status(Path::new("/tmp")), CALL),
            Reply::Ok(_)
        ),
        "the refusal answers without breaking the daemon"
    );
}

#[ignore]
#[test]
fn fleet_spawns_report_their_faults_and_start_no_worker() {
    let ws = private_dir();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        SPAWN_FLEET_TOML,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let mut raw_outside = spawn(ws.path(), "agy", "p");
    raw_outside["fleet"] = json!("review");
    let mut raw_unknown = spawn(ws.path(), "ghost-source", "p");
    raw_unknown["fleet"] = json!("review");

    for (frame, want_code, want_message, label) in [
        (
            spawn_agent_in(ws.path(), "probe", None, Some("nope"), "p"),
            "unknown_fleet",
            Some("no configured fleet matches this name"),
            "unknown fleet",
        ),
        (
            spawn_agent_in(ws.path(), "ghost", None, Some("review"), "p"),
            "unknown_agent",
            Some("no enabled agent matches this name"),
            "unknown agent before the fleet",
        ),
        (
            spawn_agent_in(ws.path(), "other", None, Some("review"), "p"),
            "not_in_fleet",
            Some("the requested agent or source is outside the selected fleet"),
            "agent outside the fleet",
        ),
        (
            raw_outside,
            "not_in_fleet",
            Some("the requested agent or source is outside the selected fleet"),
            "raw source outside the fleet",
        ),
        (
            raw_unknown,
            "unknown_source",
            None,
            "unregistered raw source",
        ),
    ] {
        let (code, message) = err_of(client.call(frame, CALL));
        assert_eq!(code, want_code, "{label}");
        match want_message {
            Some(want) => assert_eq!(message, want, "{label}"),
            None => assert!(message.contains("unknown source"), "{label}: {message}"),
        }
    }
    assert_eq!(
        daemon.state_dirs(),
        Vec::<String>::new(),
        "no denial started a worker"
    );

    let spawned = ok_of(client.call(
        spawn_agent_in(ws.path(), "probe", None, Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(spawned["stopReason"], "end_turn", "{spawned}");
    ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the closed fleet worker left state: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn an_unqualified_read_only_binding_is_omitted_from_a_fleet_catalog() {
    let ws = private_dir();
    let dir = private_dir();
    let mut daemon =
        Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), SEALED_FLEET_TOML);
    daemon.await_ready();
    let mut client = daemon.client();

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    assert_eq!(
        scoped["agents"].as_array().expect("agent rows").len(),
        0,
        "the unqualified binding leaves no row: {scoped}"
    );

    let (code, _) = err_of(client.call(
        spawn_agent_in(ws.path(), "sealed", None, Some("review"), "p"),
        CALL,
    ));
    assert_eq!(code, "agent_unavailable");
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

/// An agent admitted to the fleet whose every binding points at an
/// excluded source keeps no scoped row and starts no worker: one binding
/// to an allowed source is required.
#[ignore]
#[test]
fn an_agent_without_an_allowed_binding_is_omitted_from_a_fleet_catalog() {
    let ws = private_dir();
    let dir = private_dir();
    let mut daemon =
        Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), EXCLUDED_FLEET_TOML);
    daemon.await_ready();
    let mut client = daemon.client();

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    assert_eq!(
        scoped["agents"].as_array().expect("agent rows").len(),
        0,
        "the agent without an allowed binding keeps no row: {scoped}"
    );
    assert_eq!(scoped["sources"], json!(["peer"]));

    let unscoped = ok_of(client.call(agents(), CALL));
    let names: Vec<&str> = unscoped["agents"]
        .as_array()
        .expect("agent rows")
        .iter()
        .map(|row| row["name"].as_str().expect("the name"))
        .collect();
    assert!(
        names.contains(&"excluded"),
        "the unscoped catalog still lists the agent: {unscoped}"
    );

    let (code, _) = err_of(client.call(
        spawn_agent_in(ws.path(), "excluded", None, Some("review"), "p"),
        CALL,
    ));
    assert_eq!(code, "agent_unavailable");
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

/// A qualified read-only agent whose fleet allows its source stays in the
/// scoped catalog and runs: a fleet excludes read-only agents only when
/// no binding is qualified.
#[ignore]
#[test]
fn a_qualified_read_only_agent_is_admitted_to_a_fleet_catalog() {
    let ws = private_dir();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[("ACP_PEER_CONTROLS", READ_ONLY_MODE_CONTROL)],
        &[],
        &[],
        Some(dir.path()),
        &qualified_fleet_toml(),
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    let rows = scoped["agents"].as_array().expect("agent rows");
    assert_eq!(
        rows.iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        ["reviewer"],
        "the qualified read-only agent keeps its row: {scoped}"
    );
    assert_eq!(rows[0]["eligible"], json!(true));
    assert_eq!(scoped["sources"], json!(["codex"]));

    let spawned = ok_of(client.call(
        spawn_agent_in(ws.path(), "reviewer", None, Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(spawned["stopReason"], "end_turn", "{spawned}");
    ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the read-only fleet worker left state: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn a_qualified_read_only_bundle_with_extras_and_body_runs_through_a_fleet() {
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
    let ws = private_dir();
    let dir = private_dir();
    let body_dir = private_dir();
    let body_path = body_dir.path().join("reviewer.md");
    let body_text = "fleet read-only body sentinel";
    fs::write(&body_path, body_text).unwrap();
    fs::set_permissions(&body_path, fs::Permissions::from_mode(0o600)).unwrap();

    let transcript_dir = private_dir();
    let transcript = transcript_dir.path().join("transcript.jsonl");
    let peer = peer_command();
    let body_line = if allows_body {
        format!("body = {:?}\n", body_path.to_string_lossy())
    } else {
        String::new()
    };
    let toml = format!(
        "[sources.codex]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_CONTROLS\", \"ACP_PEER_SYSTEM_PROMPT\", \"ACP_PEER_TRANSCRIPT\"]\n\n\
         [fleets.review]\ndescription = \"Expanded qualified scope\"\nagents = [\"reviewer\"]\nsources = [\"codex\"]\n\n\
         [[agent]]\nname = \"reviewer\"\ndescription = \"Expanded qualified read-only\"\nread_only = true\n\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [\n  {{ id = \"mode\", name = \"Read-only\" }},\n  {{ id = \"model\", value = \"gpt-5\" }},\n  {{ id = \"reasoning_effort\", name = \"High\" }},\n  {{ id = \"fast-mode\", value = \"on\" }},\n]\n{body_line}"
    );
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[
            ("ACP_PEER_CONTROLS", controls),
            ("ACP_PEER_SYSTEM_PROMPT", "1"),
            (
                "ACP_PEER_TRANSCRIPT",
                transcript.to_str().expect("utf8 transcript path"),
            ),
        ],
        &[],
        &[],
        Some(dir.path()),
        &toml,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    let rows = scoped["agents"].as_array().expect("agent rows");
    assert_eq!(rows.len(), 1, "{scoped}");
    assert_eq!(rows[0]["name"], json!("reviewer"));
    assert_eq!(rows[0]["readOnly"], json!(true));
    assert_eq!(rows[0]["eligible"], json!(true));
    if allows_body {
        assert_eq!(
            rows[0]["binds"][0]["body"],
            json!(body_path.to_string_lossy())
        );
    }

    let spawned = ok_of(client.call(
        spawn_agent_in(ws.path(), "reviewer", None, Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(spawned["stopReason"], "end_turn", "{spawned}");
    if allows_body {
        let lines = fs::read_to_string(&transcript).expect("transcript exists");
        let session_new: Value = lines
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("json line"))
            .find(|entry| entry["method"] == "session/new")
            .expect("session/new request");
        assert_eq!(
            session_new["params"]["systemPrompt"],
            json!({
                "mode": "append",
                "content": [{"type": "text", "text": body_text}],
            })
        );
    }
    ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the expanded read-only worker left state: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn unqualified_read_only_variants_are_omitted_and_bad_body_reports_skip() {
    let allows_body = session::registry::QUALIFIED_READ_ONLY
        .iter()
        .find(|row| row.source == "codex")
        .expect("codex qualified row")
        .allows_body;
    let ws = private_dir();
    let dir = private_dir();
    let body_dir = private_dir();
    let missing_body = body_dir.path().join("missing.md");
    let untrusted_body = body_dir.path().join("untrusted.md");
    fs::write(&untrusted_body, "loose permissions").unwrap();
    fs::set_permissions(&untrusted_body, fs::Permissions::from_mode(0o666)).unwrap();

    let peer = peer_command();
    let toml = format!(
        "[sources.codex]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_CONTROLS\"]\n\n\
         [fleets.review]\ndescription = \"Read-only validation scope\"\n\
         agents = [\"bad-collab\", \"bad-env\", \"bad-value\", \"missing-body\", \"untrusted-body\"]\n\
         sources = [\"codex\"]\n\n\
         [[agent]]\nname = \"bad-collab\"\ndescription = \"Collab\"\nread_only = true\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [{{ id = \"mode\", name = \"Read-only\" }}, {{ id = \"collaboration_mode\", name = \"Plan\" }}]\n\
         body = {missing_body:?}\n\n\
         [[agent]]\nname = \"bad-value\"\ndescription = \"Value\"\nread_only = true\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [{{ id = \"mode\", value = \"Read-only\" }}]\n\
         body = {missing_body:?}\n\n\
         [[agent]]\nname = \"bad-env\"\ndescription = \"Env\"\nread_only = true\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [{{ id = \"mode\", name = \"Read-only\" }}]\n\
         body = {missing_body:?}\n\
         [agent.bind.env]\nEXTRA = \"1\"\n\n\
         [[agent]]\nname = \"missing-body\"\ndescription = \"Missing body\"\nread_only = true\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [{{ id = \"mode\", name = \"Read-only\" }}]\n\
         body = {missing_body:?}\n\n\
         [[agent]]\nname = \"untrusted-body\"\ndescription = \"Untrusted body\"\nread_only = true\n\
         [[agent.bind]]\nsource = \"codex\"\n\
         set = [{{ id = \"mode\", name = \"Read-only\" }}]\n\
         body = {untrusted_body:?}\n"
    );
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[("ACP_PEER_CONTROLS", READ_ONLY_MODE_CONTROL)],
        &[],
        &[],
        Some(dir.path()),
        &toml,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let unscoped = ok_of(client.call(agents(), CALL));
    let unscoped_rows = unscoped["agents"].as_array().expect("unscoped rows");
    assert_eq!(unscoped_rows.len(), 5, "{unscoped}");
    let unscoped_eligible = |name: &str| {
        unscoped_rows
            .iter()
            .find(|row| row["name"] == name)
            .expect("agent row")["eligible"]
            .clone()
    };
    for bad in ["bad-collab", "bad-env", "bad-value"] {
        assert_eq!(unscoped_eligible(bad), json!(false), "{bad}");
    }
    for body_agent in ["missing-body", "untrusted-body"] {
        assert_eq!(
            unscoped_eligible(body_agent),
            json!(allows_body),
            "{body_agent}"
        );
    }

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    let scoped_names: Vec<&str> = scoped["agents"]
        .as_array()
        .expect("scoped rows")
        .iter()
        .map(|row| row["name"].as_str().expect("name"))
        .collect();
    let expected_scoped: Vec<&str> = if allows_body {
        vec!["missing-body", "untrusted-body"]
    } else {
        vec![]
    };
    assert_eq!(scoped_names, expected_scoped, "{scoped}");

    for bad in ["bad-collab", "bad-env", "bad-value"] {
        for pin in [None, Some("codex")] {
            let (code, message) = err_of(client.call(
                spawn_agent_in(ws.path(), bad, pin, Some("review"), "notify"),
                CALL,
            ));
            assert_eq!(code, "agent_unavailable", "{bad} {pin:?}: {message}");
            assert_eq!(
                message, "the agent has no runnable binding",
                "{bad} {pin:?}: {message}"
            );
        }
    }

    let (code, message) = err_of(client.call(
        spawn_agent_in(ws.path(), "missing-body", None, Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(code, "agent_unavailable", "{message}");
    if allows_body {
        assert_eq!(
            message,
            "the agent has no runnable binding: binding 1 (codex): body missing"
        );
    } else {
        assert_eq!(message, "the agent has no runnable binding");
    }

    let (code, message) = err_of(client.call(
        spawn_agent_in(ws.path(), "untrusted-body", None, Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(code, "agent_unavailable", "{message}");
    if allows_body {
        assert_eq!(
            message,
            "the agent has no runnable binding: binding 1 (codex): body untrusted"
        );
    } else {
        assert_eq!(message, "the agent has no runnable binding");
    }
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

/// A fleet spawn whose selected binding starts and then fails is
/// reported once and never retried over the agent's other binding.
#[ignore]
#[test]
fn a_failed_first_turn_never_retries_the_next_fleet_binding() {
    let ws = private_dir();
    let dir = private_dir();
    let report = private_dir();
    let report_path = report.path().join("second-report.json");
    let report_text = report_path.to_string_lossy().into_owned();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[
            ("ACP_PEER_ROLES", "plan"),
            ("ACP_PEER_REPORT", &report_text),
        ],
        &[],
        &[],
        Some(dir.path()),
        &twin_fleet_toml(),
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let (code, message) = err_of(client.call(
        spawn_agent_in(ws.path(), "twin", None, Some("review"), "exit 7"),
        CALL,
    ));
    assert_eq!(code, "worker_failed", "{message}");
    assert!(
        !report_path.exists(),
        "the second binding started although the first failed"
    );
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the failed worker left state: {:?}",
        daemon.state_dirs()
    );

    let pinned = ok_of(client.call(
        spawn_agent_in(ws.path(), "twin", Some("second"), Some("review"), "notify"),
        CALL,
    ));
    assert_eq!(pinned["stopReason"], "end_turn", "{pinned}");
    ok_of(client.call(close(ws.path(), &handle_of(pinned)), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || report_path.exists()),
        "the pinned second binding never started: the probe cannot fire"
    );
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the pinned worker left state: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn a_malformed_fleet_frame_is_an_invalid_request() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let cwd = ws.path().to_string_lossy().into_owned();
    let cases = [
        (
            json!({"id":1,"op":"agents","fleet":"Bad_Name"}).to_string(),
            "an agents frame with a malformed fleet",
        ),
        (
            json!({"id":1,"op":"spawn","cwd":cwd,"source":"peer","prompt":"p","fleet":7})
                .to_string(),
            "a spawn frame with a non-string fleet",
        ),
        (
            json!({"id":1,"op":"agents","fleet":null}).to_string(),
            "an agents frame with an explicit null fleet",
        ),
        (
            json!({"id":1,"op":"spawn","cwd":cwd,"source":"peer","prompt":"p","fleet":null})
                .to_string(),
            "a spawn frame with an explicit null fleet",
        ),
    ];
    for (frame, label) in cases {
        let mut client = Client::raw(&daemon.socket).expect("the socket accepts a probe");
        client.send_raw(format!("{}\n", hello()).as_bytes());
        let reply = client
            .read_line(Duration::from_secs(5))
            .expect("the hello reply arrives");
        assert!(reply.contains("\"ok\""), "the hello failed: {reply}");
        client.send_raw(format!("{frame}\n").as_bytes());
        let reply = client
            .read_line(Duration::from_secs(5))
            .expect("the refusal arrives");
        let refusal: Value = serde_json::from_str(reply.trim()).expect("the refusal is JSON");
        assert_eq!(
            refusal["error"]["code"], "invalid_request",
            "{label}: {refusal}"
        );
        assert_eq!(
            refusal["error"]["message"], FLEET_WIRE_MESSAGE,
            "{label}: {refusal}"
        );
        assert_connection_closed(&mut client, &frame);
    }
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
}

#[ignore]
#[test]
fn a_catalog_above_the_frame_budget_refuses_startup() {
    let runtime = private_dir();
    let mut extra = String::new();
    for bind in 1..8 {
        extra.push_str(&format!("[sources.pad-{bind}]\ncommand = \"true\"\n\n"));
    }
    let value = "\"".repeat(256);
    for agent in 0..48 {
        extra.push_str(&format!(
            "[[agent]]\nname = \"agent-{agent:02}\"\ndescription = \"Fills the frame\"\n"
        ));
        for bind in 0..8 {
            let source = if bind == 0 {
                "peer".to_owned()
            } else {
                format!("pad-{bind}")
            };
            let set: Vec<String> = (0..8)
                .map(|s| format!("{{ id = \"sel-{s}\", value = '{value}' }}"))
                .collect();
            extra.push_str(&format!(
                "[[agent.bind]]\nsource = \"{source}\"\nset = [{}]\n\n",
                set.join(", ")
            ));
        }
    }
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &extra);
    let exit = daemon
        .wait_exit(Duration::from_secs(60))
        .expect("the daemon exits");
    assert!(!exit.success());
    let log = daemon.log();
    let check = daemon
        .command(&["--json", "config", "check"])
        .output()
        .unwrap();
    assert_eq!(check.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&check.stdout).unwrap();
    assert_eq!(report["ok"], false);
    assert_eq!(
        log.trim(),
        format!("acporter: {}", report["error"].as_str().unwrap())
    );
    assert!(log.contains("the agent catalog reply is "), "log: {log}");
    assert!(
        log.contains("above the 1048576-byte IPC frame"),
        "log: {log}"
    );
}

#[ignore]
#[test]
fn startup_fails_while_an_owned_unit_cannot_stop() {
    let runtime = private_dir();
    let parked = parked_worker_unit(&["RefuseManualStop=yes"]);
    let parked_unit = parked.to_string();
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    let exit = daemon
        .wait_exit(Duration::from_secs(20))
        .expect("the daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    let log = daemon.log();
    assert!(
        log.contains("systemctl --user stop acporter-w-"),
        "log: {log}"
    );
    assert!(!log.contains("listening on"), "log: {log}");
    assert_eq!(unit(&parked_unit)["ActiveState"], "active");
    drop(parked);
    assert_ne!(unit(&parked_unit)["ActiveState"], "active");
}

#[ignore]
#[test]
fn startup_fails_above_the_reclaim_limit() {
    let runtime = private_dir();
    let parked: Vec<Parked> = (0..65).map(|_| parked_bare_unit()).collect();
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    let exit = daemon
        .wait_exit(Duration::from_secs(30))
        .expect("the daemon exits");
    assert!(!exit.success());
    thread::sleep(Duration::from_millis(100));
    let log = daemon.log();
    assert!(
        log.contains("more than 64 owned worker units remain"),
        "log: {log}"
    );
    for name in &parked {
        assert_eq!(
            unit(name)["ActiveState"],
            "active",
            "{} left active",
            &**name
        );
    }
}

#[ignore]
#[test]
fn close_preempts_a_blocked_prompt_write() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "mute"), CALL),
    ));

    let ws_path = ws.path().to_path_buf();
    let mute_handle = handle.clone();
    let mut writer = daemon.client();
    let blocked = thread::spawn(move || {
        writer.call(send(&ws_path, &mute_handle, &"p".repeat(300_000)), CALL)
    });

    let mut watcher = daemon.client();
    assert!(
        wait_until(CALL, || matches!(
            watcher.call(status_of(ws.path(), &handle), Duration::from_secs(2)),
            Reply::Ok(value) if value["sessions"][0]["state"] == "busy"
        )),
        "the blocked write never turned busy\n--- daemon log ---\n{}",
        daemon.log()
    );
    assert_eq!(
        ok_of(daemon.client().call(close(ws.path(), &handle), CALL)),
        json!({})
    );
    assert_eq!(
        err_of(blocked.join().expect("the blocked turn ends")).0,
        "cancelled"
    );
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());
    let log = daemon.log();
    assert_eq!(
        log.lines()
            .filter(|line| line.contains("worker ") && line.contains(" ended ("))
            .count(),
        1,
        "log: {log}"
    );
}

#[ignore]
#[test]
fn a_second_close_reports_unknown_handle() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));

    let first_path = ws.path().to_path_buf();
    let second_path = ws.path().to_path_buf();
    let first_handle = handle.clone();
    let mut first = daemon.client();
    let mut second = daemon.client();
    let (one, two) = thread::scope(|scope| {
        let first_close = scope.spawn(move || first.call(close(&first_path, &first_handle), CALL));
        let second_close = scope.spawn(move || second.call(close(&second_path, &handle), CALL));
        (
            first_close.join().expect("the first closer ends"),
            second_close.join().expect("the second closer ends"),
        )
    });
    let outcome = |reply: Reply| match reply {
        Reply::Ok(_) => "ok".to_string(),
        Reply::Err { code, .. } => code,
        other => panic!("unexpected reply: {other:?}"),
    };
    let mut outcomes = [outcome(one), outcome(two)];
    outcomes.sort();
    assert_eq!(outcomes, ["ok", "unknown_handle"]);
}

/// One frame as JSON; the deadline fails the test, not the assertion.
fn frame_of(client: &mut Client, deadline: Duration) -> Value {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    serde_json::from_str(&line).expect("the frame parses")
}

/// Reads through session and progress frames until the terminal frame of `id`.
fn terminal_of(client: &mut Client, id: u64, deadline: Duration) -> Value {
    let end = Instant::now() + deadline;
    loop {
        let now = Instant::now();
        assert!(
            now < end,
            "the terminal frame of operation {id} never arrived"
        );
        let frame = frame_of(client, end - now);
        if frame["id"].as_u64() != Some(id) {
            continue;
        }
        if frame.get("update").is_some()
            || frame.get("session").is_some()
            || frame.get("permission").is_some()
        {
            continue;
        }
        return frame;
    }
}

#[test]
#[ignore]
fn claim_and_disconnect_choose_one_cleanup_owner() {
    let ws = private_dir();
    let tools = private_dir();
    let paths = std::env::var_os("PATH").unwrap();
    let tool = |name| {
        std::env::split_paths(&paths)
            .map(|p| p.join(name))
            .find(|p| p.is_file())
            .unwrap()
    };
    std::os::unix::fs::symlink(tool("systemd-run"), tools.path().join("systemd-run")).unwrap();
    let shim = tools.path().join("systemctl");
    fs::write(
        &shim,
        format!(
            r#"#!/bin/sh
dir=${{0%/*}}
if [ "$2" = stop ] && [ -f "$dir/hold" ]; then
    touch "$dir/stopping"
    while [ -f "$dir/hold" ]; do sleep 0.02; done
fi
exec '{}' "$@"
"#,
            tool("systemctl").display()
        ),
    )
    .unwrap();
    fs::set_permissions(shim, fs::Permissions::from_mode(0o700)).unwrap();
    let path = format!("{}:{}", tools.path().display(), paths.to_str().unwrap());
    let daemon = Daemon::start(&[], &[("PATH", &path)], &[]);
    let mut origin = raw_client(&daemon);
    let mut adopter = raw_client(&daemon);
    let mut handles = Vec::new();
    for id in 1..=3 {
        raw_spawn(&mut origin, ws.path(), "echo", id);
        handles.push(handle_of(terminal_of(&mut origin, id, CALL)["ok"].clone()));
    }
    raw_claim(&mut adopter, ws.path(), &handles[0]);
    let hold = tools.path().join("hold");
    fs::write(&hold, "").unwrap();
    drop(origin);
    let started = wait_until(CALL, || tools.path().join("stopping").exists());
    let refusals: Vec<_> = handles[1..]
        .iter()
        .map(|handle| adopter.call(claim(ws.path(), handle), CALL))
        .collect();
    fs::remove_file(hold).unwrap();
    assert!(started);
    for refusal in refusals {
        assert_eq!(err_of(refusal).0, "unknown_handle");
    }
    ok_of(adopter.call(send(ws.path(), &handles[0], "echo"), CALL));
    ok_of(adopter.call(close(ws.path(), &handles[0]), CALL));
    assert!(wait_until(CALL, || daemon.state_dirs().is_empty()));
}

#[test]
#[ignore]
fn an_observation_cannot_reuse_a_pending_turn_id() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    for mut duplicate in [agents(), snapshot(None)] {
        let mut client = raw_client(&daemon);
        let before = daemon.state_dirs();
        raw_spawn(&mut client, ws.path(), "echo", 1);
        let handle = handle_of(terminal_of(&mut client, 1, CALL)["ok"].clone());
        let dir = daemon
            .state_dirs()
            .into_iter()
            .find(|dir| !before.contains(dir))
            .expect("the echo spawn has a state dir");
        let worker = unit_name(&dir);
        raw_spawn(&mut client, ws.path(), "permission", 9);
        permission_of(&mut client, 9);
        duplicate["id"] = json!(9);
        let mut claim = claim(ws.path(), &handle);
        claim["id"] = json!(10);
        // Both frames sit in the reader buffer past the refusal: the claim
        // must not dispatch, or it removes the entry the disconnect reclaims.
        client.send_raw(format!("{duplicate}\n{claim}\n").as_bytes());
        let reply = frame_of(&mut client, CALL);
        assert_eq!(reply.get("id"), Some(&Value::Null));
        assert_eq!(reply["error"]["code"], "invalid_request");
        assert_connection_closed(&mut client, "duplicate operation ID");
        drop(client);
        assert!(
            wait_until(Duration::from_secs(2), || unit(&worker)
                .get("ActiveState")
                .is_none_or(|state| state != "active")),
            "the echo worker was not stopped before the claim expiry"
        );
        assert!(
            wait_until(Duration::from_secs(2), || !daemon
                .state_dirs()
                .contains(&dir)),
            "the pipelined claim kept the echo worker alive: {:?}",
            daemon.state_dirs()
        );
    }
}

/// The permission frame of one operation.
fn permission_of(client: &mut Client, id: u64) -> Value {
    let end = Instant::now() + CALL;
    loop {
        let now = Instant::now();
        assert!(
            now < end,
            "the permission frame of operation {id} never arrived"
        );
        let frame = frame_of(client, end - now);
        if frame["id"].as_u64() == Some(id) && frame.get("permission").is_some() {
            return frame["permission"].clone();
        }
    }
}

/// A client past the hello handshake, for scenarios that drive the raw wire.
fn raw_client(daemon: &Daemon) -> Client {
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = frame_of(&mut client, CALL);
    assert_eq!(reply["ok"]["revision"], 1);
    client
}

fn raw_spawn(client: &mut Client, ws: &Path, prompt: &str, id: u64) {
    let frame = json!({
        "id": id, "op": "spawn", "cwd": ws.to_string_lossy(),
        "source": "peer", "prompt": prompt,
    });
    client.send_raw(format!("{frame}\n").as_bytes());
}

fn raw_send(client: &mut Client, ws: &Path, handle: &str, prompt: &str, id: u64) {
    let frame = json!({
        "id": id, "op": "send", "cwd": ws.to_string_lossy(),
        "handle": handle, "prompt": prompt,
    });
    client.send_raw(format!("{frame}\n").as_bytes());
}

fn raw_claim(client: &mut Client, ws: &Path, handle: &str) {
    let mut frame = claim(ws, handle);
    frame["id"] = json!(99);
    client.send_raw(format!("{frame}\n").as_bytes());
    let reply = frame_of(client, CALL);
    assert!(reply.get("ok").is_some(), "the claim failed: {reply}");
}

/// Counts the frames of one operation on its own connection: the request
/// id decides first, so a foreign frame of any kind counts as foreign and
/// never as this operation's traffic. Returns the updates, the session
/// announcements of the operation, the foreign count, and the terminal.
fn count_updates(mut client: Client, id: u64) -> thread::JoinHandle<(usize, usize, usize, Value)> {
    thread::spawn(move || {
        let end = Instant::now() + CALL;
        let mut updates = 0usize;
        let mut announcements = 0usize;
        let mut foreign = 0usize;
        let terminal;
        loop {
            let now = Instant::now();
            assert!(now < end, "operation {id} never finished");
            let frame = frame_of(&mut client, end - now);
            if frame["id"].as_u64() != Some(id) {
                foreign += 1;
                continue;
            }
            if frame.get("update").is_some() {
                updates += 1;
                continue;
            }
            if frame.get("session").is_some() {
                announcements += 1;
                continue;
            }
            if frame.get("permission").is_some() || frame.get("action").is_some() {
                continue;
            }
            terminal = frame;
            break;
        }
        (updates, announcements, foreign, terminal)
    })
}

/// Every `<state>/<suffix>` fixture file with its content, so assertions can
/// tell the sessions apart by which files exist yet.
fn state_file(daemon: &Daemon, suffix: &str) -> Vec<(String, String)> {
    daemon
        .state_dirs()
        .into_iter()
        .filter_map(|dir| {
            fs::read_to_string(daemon.runtime.join("acporter").join(&dir).join(suffix))
                .ok()
                .map(|text| (dir, text))
        })
        .collect()
}

#[ignore]
#[test]
fn handshake_precedes_dispatch_and_reports_the_build() {
    let daemon = Daemon::start(&[], &[], &[]);

    // A status before the hello is refused and the connection closes.
    let mut early = Client::raw(&daemon.socket).expect("the socket accepts a client");
    early.send_raw(format!("{}\n", status(Path::new("/tmp"))).as_bytes());
    let refusal = frame_of(&mut early, CALL);
    assert_eq!(refusal["id"], Value::Null);
    assert_eq!(refusal["error"]["code"], "invalid_request");
    assert_eq!(
        refusal["error"]["message"],
        "the first frame must be a hello"
    );
    assert_connection_closed(&mut early, "status before hello");

    // A shared revision answers with the build and then serves requests.
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = frame_of(&mut client, CALL);
    assert_eq!(reply["ok"]["revision"], 1);
    assert_eq!(reply["ok"]["build"], env!("CARGO_PKG_VERSION"));
    let listed = ok_of(client.call(status(Path::new("/tmp")), CALL));
    assert_eq!(
        listed["sessions"].as_array().map(|sessions| sessions.len()),
        Some(0)
    );

    // A foreign revision is refused and the connection closes.
    let mut foreign = Client::raw(&daemon.socket).expect("the socket accepts a client");
    foreign.send_raw("{\"op\":\"hello\",\"versions\":[2]}\n".as_bytes());
    let refusal = frame_of(&mut foreign, CALL);
    assert_eq!(refusal["id"], Value::Null);
    assert_eq!(refusal["error"]["code"], "unsupported_version");
    assert_eq!(
        refusal["error"]["message"],
        "no shared IPC version; the daemon supports 1"
    );
    assert_connection_closed(&mut foreign, "hello revision 2");
}

#[ignore]
#[test]
fn shutdown_drops_incomplete_handshakes_and_removes_the_socket() {
    let mut daemon = Daemon::start(&[], &[], &[]);

    // Fill every connection slot with pending handshakes: half idle, half
    // holding a hello without its newline.
    let began = Instant::now();
    let mut peers = Vec::with_capacity(64);
    for index in 0..64 {
        let mut peer = Client::raw(&daemon.socket).expect("the socket accepts a client");
        if index % 2 == 1 {
            peer.send_raw(hello().to_string().as_bytes());
        }
        peers.push(peer);
    }

    // While the first wave holds the slots, an extra peer is refused without
    // correlation instead of waiting for a handshake.
    let mut extra = Client::raw(&daemon.socket).expect("the socket accepts a client");
    let refused = frame_of(&mut extra, CALL);
    assert_eq!(refused["id"], Value::Null);
    assert_eq!(refused["error"]["code"], "busy");
    assert_eq!(refused["error"]["message"], "connection limit reached");
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "the busy limit response waited for a slot to release: {:?}",
        began.elapsed()
    );

    // Every pending handshake expires once, reports the timeout, and closes
    // within one common deadline; the first expiry must wait for the deadline.
    let end = began + Duration::from_secs(10);
    let timed_out = std::io::Error::from(std::io::ErrorKind::TimedOut).to_string();
    for (index, peer) in peers.iter_mut().enumerate() {
        let now = Instant::now();
        assert!(
            now < end,
            "peer {index} outlived the common handshake deadline"
        );
        let refusal = frame_of(peer, end - now);
        if index == 0 {
            assert!(
                began.elapsed() >= Duration::from_secs(4),
                "the first handshake expired immediately: {:?}",
                began.elapsed()
            );
        }
        assert_eq!(refusal["id"], Value::Null);
        assert_eq!(refusal["error"]["code"], "invalid_request");
        assert_eq!(refusal["error"]["message"], timed_out);
        assert_connection_closed(peer, "pending handshake");
    }
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "pending handshakes outlived the common deadline: {:?}",
        began.elapsed()
    );

    // Released slots serve a normal status again.
    let mut healthy = daemon.client();
    let listed = ok_of(healthy.call(status(Path::new("/tmp")), CALL));
    assert_eq!(
        listed["sessions"].as_array().map(|sessions| sessions.len()),
        Some(0)
    );

    // Another incomplete hello and the healthy client stay open through the
    // signal; shutdown must close them and remove the socket.
    let mut incomplete = Client::raw(&daemon.socket).expect("the socket accepts a client");
    incomplete.send_raw(hello().to_string().as_bytes());
    let start = Instant::now();
    let exit = daemon.terminate().expect("the foreground daemon exits");
    assert!(exit.success(), "{exit}: {}", daemon.log());
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "shutdown exceeded 5s with open handshakes: {:?}",
        start.elapsed()
    );
    assert!(!daemon.socket.exists());
    drop(incomplete);
    drop(healthy);
    drop(peers);
    drop(extra);
}

#[ignore]
#[test]
fn operations_are_correlated_per_connection() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut a = raw_client(&daemon);
    let mut b = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "flood 200", 7);
    raw_spawn(&mut b, ws.path(), "flood 200", 9);
    let drained_a = count_updates(a, 7);
    let drained_b = count_updates(b, 9);
    let (updates_a, announcements_a, foreign_a, terminal_a) =
        drained_a.join().expect("the reader of a ends");
    let (updates_b, announcements_b, foreign_b, terminal_b) =
        drained_b.join().expect("the reader of b ends");
    assert_eq!(updates_a, 200);
    assert_eq!(updates_b, 200);
    assert_eq!(
        announcements_a, 1,
        "connection a sees exactly one announcement of its own spawn"
    );
    assert_eq!(
        announcements_b, 1,
        "connection b sees exactly one announcement of its own spawn"
    );
    assert_eq!(foreign_a + foreign_b, 0);
    assert_eq!(terminal_a["ok"]["stopReason"], "end_turn");
    assert_eq!(terminal_b["ok"]["stopReason"], "end_turn");
    assert_eq!(terminal_a["id"], 7);
    assert_eq!(terminal_b["id"], 9);
}

#[ignore]
#[test]
fn blocked_reader_loses_its_connection_only() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);

    let mut a = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "flood 20000", 1);

    // B works while A never reads.
    let mut b = raw_client(&daemon);
    raw_spawn(&mut b, ws.path(), "echo", 2);
    let terminal_b = terminal_of(&mut b, 2, CALL);
    assert_eq!(terminal_b["ok"]["stopReason"], "end_turn");

    // A never reads: B works while the daemon's writer to A stalls on the
    // full socket buffer and dies at the write timeout. After that A finds
    // only the buffered frames before EOF; the buffered remainder plus the
    // write timeout can take just over 15s on a loaded host.
    thread::sleep(Duration::from_secs(14));
    let began = Instant::now();
    let mut drained = 0usize;
    while a.read_line(Duration::from_secs(25)).is_some() {
        drained += 1;
    }
    assert!(
        began.elapsed() < Duration::from_secs(25),
        "the blocked reader saw EOF only after {:?} (drained {drained} frames)\n--- daemon log ---\n{}",
        began.elapsed(),
        daemon.log()
    );
    // The writer died on the stalled socket, so the daemon cannot have
    // delivered the whole turn to it.
    assert!(
        drained < 20001,
        "the daemon wrote every frame to a reader that never read: drained {drained}"
    );

    // B never claimed, so its disconnect releases its session.
    drop(b);
    assert!(
        wait_until(CALL, || daemon.state_dirs().is_empty()),
        "state dirs never emptied: {:?}\n--- daemon log ---\n{}",
        daemon.state_dirs(),
        daemon.log()
    );
}

#[ignore]
#[test]
fn decisions_are_bound_to_one_action() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut a = raw_client(&daemon);
    let mut b = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "permission", 1);
    raw_spawn(&mut b, ws.path(), "permission", 1);

    let permission_a = permission_of(&mut a, 1);
    let permission_b = permission_of(&mut b, 1);
    let action_a = permission_a["action"].as_str().expect("the action of a");
    let action_b = permission_b["action"].as_str().expect("the action of b");
    assert_ne!(action_a, action_b);
    for action in [action_a, action_b] {
        assert_eq!(action.len(), 32);
        assert!(action.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }

    // A decision on B's connection naming A's operation id and action is
    // refused, and no fixture answered anything yet.
    b.send_raw(format!("{}\n", decision(1, action_a, Some("allow"))).as_bytes());
    let rejected = frame_of(&mut b, CALL);
    assert_eq!(rejected["id"], 1);
    assert_eq!(rejected["action"], action_a);
    assert_eq!(rejected["error"]["code"], "unknown_action");
    assert_eq!(
        rejected["error"]["message"],
        format!("no pending action {action_a} on operation 1")
    );
    assert!(
        state_file(&daemon, "decisions.log").is_empty(),
        "a foreign decision answered a fixture: {:?}",
        state_file(&daemon, "decisions.log")
    );

    // A's own decision lands, the turn ends, and the fixture logged it.
    a.send_raw(format!("{}\n", decision(1, action_a, Some("allow"))).as_bytes());
    let accepted = frame_of(&mut a, CALL);
    assert_eq!(accepted["id"], 1);
    assert_eq!(accepted["action"], action_a);
    assert_eq!(accepted["accepted"], true);
    let terminal_a = terminal_of(&mut a, 1, CALL);
    assert_eq!(terminal_a["ok"]["stopReason"], "end_turn");
    let handle_a = terminal_a["ok"]["handle"]
        .as_str()
        .expect("the handle of a");
    raw_claim(&mut a, ws.path(), handle_a);
    assert!(
        wait_until(CALL, || state_file(&daemon, "permission.txt")
            .iter()
            .any(|(_, text)| text == "selected:allow\n")),
        "the permission of a never landed: {:?}",
        state_file(&daemon, "permission.txt")
    );

    // Two racing decisions for B's action: exactly one is accepted.
    let before = decided_dirs(&daemon);
    b.send_raw(format!("{}\n", decision(1, action_b, Some("allow"))).as_bytes());
    b.send_raw(format!("{}\n", decision(1, action_b, Some("reject"))).as_bytes());
    let first = frame_of(&mut b, CALL);
    assert_eq!(first["accepted"], true, "the first decision wins: {first}");
    let second = frame_of(&mut b, CALL);
    assert_eq!(second["error"]["code"], "unknown_action");
    let terminal_b = terminal_of(&mut b, 1, CALL);
    assert_eq!(terminal_b["ok"]["stopReason"], "end_turn");
    let handle_b = terminal_b["ok"]["handle"]
        .as_str()
        .expect("the handle of b");
    raw_claim(&mut b, ws.path(), handle_b);

    // B's log is the one that appeared with the race: A logged `allow`.
    assert!(
        wait_until(CALL, || state_file(&daemon, "decisions.log").len() == 2),
        "the race decisions never landed: {:?}",
        state_file(&daemon, "decisions.log")
    );
    let logs = state_file(&daemon, "decisions.log");
    let logged_b = logs
        .iter()
        .filter(|(dir, _)| !before.contains(dir))
        .collect::<Vec<_>>();
    assert_eq!(logged_b.len(), 1, "logs: {logs:?}");
    assert_eq!(logged_b[0].1, "call_2 selected:allow\n");
}

/// Directories that carry a decisions.log, for telling sessions apart.
fn decided_dirs(daemon: &Daemon) -> Vec<String> {
    state_file(daemon, "decisions.log")
        .into_iter()
        .map(|(dir, _)| dir)
        .collect()
}

#[ignore]
#[test]
fn permission_deadline_declines_and_expired_decisions_are_refused() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &["--permission-timeout-secs", "1"]);
    let mut a = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "permission", 1);
    let permission = permission_of(&mut a, 1);
    let action = permission["action"]
        .as_str()
        .expect("the action")
        .to_string();
    assert_eq!(permission["expiresInMs"].as_u64(), Some(1000));

    let began = Instant::now();
    let terminal = terminal_of(&mut a, 1, Duration::from_secs(5));
    assert!(began.elapsed() < Duration::from_secs(5));
    assert_eq!(terminal["ok"]["stopReason"], "end_turn");
    assert!(
        wait_until(Duration::from_secs(2), || state_file(
            &daemon,
            "permission.txt"
        )
        .iter()
        .any(|(_, text)| text == "selected:reject\n")),
        "the deadline decline never landed: {:?}",
        state_file(&daemon, "permission.txt")
    );

    a.send_raw(format!("{}\n", decision(1, &action, Some("allow"))).as_bytes());
    let rejected = frame_of(&mut a, CALL);
    assert_eq!(rejected["error"]["code"], "unknown_action");
}

#[ignore]
#[test]
fn cancel_acks_or_terminates() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));

    // A cancel during a pending permission answers the turn cancelled and
    // leaves the session idle.
    let mut turn = raw_client(&daemon);
    raw_send(&mut turn, ws.path(), &handle, "permission", 1);
    let _ = permission_of(&mut turn, 1);
    turn.send_raw(format!("{}\n", cancel_op(1)).as_bytes());
    let terminal = terminal_of(&mut turn, 1, Duration::from_secs(5));
    assert_eq!(terminal["ok"]["stopReason"], "cancelled");
    assert!(
        wait_until(Duration::from_secs(2), || state_file(
            &daemon,
            "permission.txt"
        )
        .iter()
        .any(|(_, text)| text == "cancelled:\n")),
        "the cancel never answered the permission: {:?}",
        state_file(&daemon, "permission.txt")
    );
    let listed = ok_of(daemon.client().call(status_of(ws.path(), &handle), CALL));
    assert_eq!(listed["sessions"][0]["state"], "idle");

    // A cancel on a turn that never answers releases the session.
    let mut linger = raw_client(&daemon);
    raw_send(&mut linger, ws.path(), &handle, "linger", 2);
    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &handle),
        "the linger turn never turned busy"
    );
    linger.send_raw(format!("{}\n", cancel_op(2)).as_bytes());
    // The release behind the cancelled turn stops a unit that carries the
    // linger descendant, so the terminal error can trail the cancel by the
    // unit stop rather than the close grace alone.
    let terminal = terminal_of(&mut linger, 2, Duration::from_secs(15));
    assert_eq!(terminal["error"]["code"], "cancelled");
    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "the released session left state behind: {:?}",
        daemon.state_dirs()
    );

    // A cancel the worker answers keeps the session. The linger cancel
    // above released its session, so this phase runs on a fresh one.
    let answered = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let mut awaiter = raw_client(&daemon);
    raw_send(&mut awaiter, ws.path(), &answered, "await-cancel", 3);
    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &answered),
        "the await-cancel turn never turned busy"
    );
    awaiter.send_raw(format!("{}\n", cancel_op(3)).as_bytes());
    let terminal = terminal_of(&mut awaiter, 3, Duration::from_secs(5));
    assert_eq!(terminal["ok"]["stopReason"], "cancelled");
    let listed = ok_of(daemon.client().call(status_of(ws.path(), &answered), CALL));
    assert_eq!(listed["sessions"][0]["state"], "idle");
    assert_eq!(
        ok_of(daemon.client().call(close(ws.path(), &answered), CALL)),
        json!({})
    );
}

#[ignore]
#[test]
fn answer_budget_fails_explicitly() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut a = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "answer 1048576", 1);
    let terminal = terminal_of(&mut a, 1, CALL);
    assert_eq!(terminal["error"]["code"], "output_limit");
    assert_eq!(
        terminal["error"]["message"],
        "the answer exceeds the output budget"
    );
    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "state dirs never emptied: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn abandoned_operations_are_reclaimed() {
    let ws = private_dir();

    // (a) A spawn abandoned while the source is still starting.
    let delayed = Daemon::start(
        &["ACP_PEER_START_DELAY_MS"],
        &[("ACP_PEER_START_DELAY_MS", "4000")],
        &[],
    );
    let mut a = raw_client(&delayed);
    raw_spawn(&mut a, ws.path(), "echo", 1);
    drop(a);
    assert!(
        wait_until(Duration::from_secs(10), || delayed.state_dirs().is_empty()),
        "the abandoned spawn never released its state: {:?}",
        delayed.state_dirs()
    );

    // (b) A send abandoned mid-turn cancels the session's turn.
    let daemon = Daemon::start(&[], &[], &[]);
    let handle = handle_of(ok_of(
        daemon.client().call(spawn(ws.path(), "peer", "echo"), CALL),
    ));
    let mut send_client = raw_client(&daemon);
    raw_send(&mut send_client, ws.path(), &handle, "slow 10000", 1);
    // The disconnect must land during the turn: an abandoned send that never
    // started leaves the session idle by design.
    let mut watcher = daemon.client();
    assert!(
        wait_busy(&mut watcher, ws.path(), &handle),
        "the abandoned send never turned busy"
    );
    drop(send_client);
    assert!(
        wait_until(Duration::from_secs(10), || {
            let reply = daemon
                .client()
                .call(status(ws.path()), Duration::from_secs(2));
            matches!(
                &reply,
                Reply::Ok(value) if value["sessions"].as_array().is_some_and(|sessions| {
                    sessions.is_empty()
                        || sessions.iter().all(|entry| entry["state"] == "idle")
                })
            )
        }),
        "the abandoned send never settled: {:?}",
        ok_of(daemon.client().call(status(ws.path()), CALL))
    );
    assert!(
        wait_until(Duration::from_secs(10), || daemon
            .state_dirs()
            .iter()
            .all(|dir| unit(&unit_name(dir))["ActiveState"] != "active")),
        "a worker unit stayed active: {:?}",
        daemon.state_dirs()
    );

    // (c) A spawn result nobody claims is reclaimed while the client stays
    // connected, and promptly when the client disconnects.
    let mut holder = raw_client(&daemon);
    raw_spawn(&mut holder, ws.path(), "echo", 1);
    handle_of(terminal_of(&mut holder, 1, CALL)["ok"].clone());
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the unclaimed spawn was never reclaimed: {:?}",
        daemon.state_dirs()
    );
    let mut leaver = raw_client(&daemon);
    let workspace = ws.path().join("workspace");
    fs::create_dir(&workspace).unwrap();
    raw_spawn(&mut leaver, &workspace, "echo", 1);
    let handle = handle_of(terminal_of(&mut leaver, 1, CALL)["ok"].clone());
    let dir = daemon
        .state_dirs()
        .pop()
        .expect("the spawn has a state dir");
    let worker = unit_name(&dir);
    fs::rename(&workspace, ws.path().join("moved")).unwrap();
    // The renamed path fails adoption, so the send reaches the supervisor's
    // workspace check and the entry stays for the disconnect to reclaim.
    raw_send(&mut leaver, &workspace, &handle, "echo", 2);
    assert_eq!(
        terminal_of(&mut leaver, 2, CALL)["error"]["code"],
        "invalid_workspace"
    );
    drop(leaver);
    assert!(
        wait_until(Duration::from_secs(2), || unit(&worker)
            .get("ActiveState")
            .is_none_or(|state| state != "active")),
        "the disconnected worker was not stopped before the claim expiry"
    );
    assert!(
        wait_until(Duration::from_secs(2), || daemon.state_dirs().is_empty()),
        "the disconnected spawn was never reclaimed: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn turn_telemetry_reaches_ipc_spawn_send_and_handled_status() {
    let ws = private_dir();
    let usage = r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100, "cost": {"amount": 1.5, "currency": "USD"}}]"#;
    let daemon = Daemon::start(&["ACP_PEER_USAGE"], &[("ACP_PEER_USAGE", usage)], &[]);
    let mut client = daemon.client();
    fn keys(value: &Value) -> Vec<&str> {
        value
            .as_object()
            .expect("an object")
            .keys()
            .map(String::as_str)
            .collect()
    }

    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "usage"), CALL));
    assert_eq!(
        keys(&spawned),
        ["stopReason", "answer", "handle", "turnTelemetry"]
    );
    let cold = &spawned["turnTelemetry"];
    assert_eq!(
        keys(cold),
        [
            "spawnMs",
            "firstUpdateMs",
            "turnMs",
            "cpuUsec",
            "memoryBytes",
            "usageSource",
            "usage"
        ]
    );
    assert!(
        cold["spawnMs"].is_u64(),
        "a cold turn reports the spawn: {cold}"
    );
    assert!(cold["firstUpdateMs"].is_u64(), "{cold}");
    assert!(
        cold["turnMs"].as_u64().expect("the turn length")
            >= cold["firstUpdateMs"].as_u64().expect("the first update"),
        "{cold}"
    );
    assert!(cold["cpuUsec"].is_u64(), "{cold}");
    assert!(cold["memoryBytes"].is_u64(), "{cold}");
    assert_eq!(cold["usageSource"], json!("acp_context"));
    assert_eq!(keys(&cold["usage"]), ["contextUsed", "contextSize", "cost"]);
    assert_eq!(keys(&cold["usage"]["cost"]), ["amount", "currency"]);
    assert_eq!(
        cold["usage"],
        json!({"contextUsed": 10, "contextSize": 100, "cost": {"amount": 1.5, "currency": "USD"}})
    );
    let handle = handle_of(spawned.clone());

    let sent = ok_of(client.call(send(ws.path(), &handle, "usage"), CALL));
    assert_eq!(keys(&sent), ["stopReason", "answer", "turnTelemetry"]);
    let warm = &sent["turnTelemetry"];
    assert_eq!(
        warm["spawnMs"],
        Value::Null,
        "a warm turn names no spawn: {warm}"
    );
    assert_eq!(warm["usageSource"], json!("acp_context"));
    assert_eq!(warm["usage"], cold["usage"]);

    let listed = ok_of(client.call(status_of(ws.path(), &handle), CALL));
    assert_eq!(
        listed["sessions"][0]["turnTelemetry"],
        sent["turnTelemetry"]
    );

    let unfiltered = ok_of(client.call(status(ws.path()), CALL));
    assert!(
        unfiltered["sessions"][0].get("turnTelemetry").is_none(),
        "a list row stays bare: {unfiltered}"
    );

    assert_eq!(
        ok_of(client.call(close(ws.path(), &handle), CALL)),
        json!({})
    );
}

#[ignore]
#[test]
fn binding_keys_reach_the_catalog_and_never_the_values() {
    let toml = concat!(
        "[[agent]]\nname = \"body-only\"\ndescription = \"B\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"mode\", name = \"Read-only\" }]\nbody = \"/etc/acporter-body.md\"\n",
        "[[agent]]\nname = \"env-only\"\ndescription = \"E\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"mode\", name = \"Read-only\" }]\n\n[agent.bind.env]\nACP_PROBE_Z = \"zeta-value\"\nACP_PROBE_A = \"alpha-value\"\n",
        "[[agent]]\nname = \"empty-env\"\ndescription = \"N\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"mode\", name = \"Read-only\" }]\n\n[agent.bind.env]\n",
        "[[agent]]\nname = \"both\"\ndescription = \"D\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"mode\", name = \"Read-only\" }]\nbody = \"/etc/acporter-both.md\"\n\n[agent.bind.env]\nACP_PROBE_ONE = \"one-value\"\n",
        "[[agent]]\nname = \"neither\"\ndescription = \"X\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"mode\", name = \"Read-only\" }]\n",
    );
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), toml);
    daemon.await_ready();
    let mut client = daemon.client();

    let catalog = ok_of(client.call(agents(), CALL));
    let rows = catalog["agents"].as_array().expect("agent rows");
    let bind = |name: &str| {
        rows.iter()
            .find(|row| row["name"] == name)
            .expect("the agent row")["binds"][0]
            .clone()
    };
    assert_eq!(
        bind("body-only"),
        json!({"source": "peer", "set": [{"id": "mode", "name": "Read-only"}], "body": "/etc/acporter-body.md"})
    );
    assert_eq!(
        bind("env-only"),
        json!({"source": "peer", "set": [{"id": "mode", "name": "Read-only"}], "env": ["ACP_PROBE_A", "ACP_PROBE_Z"]})
    );
    assert_eq!(
        bind("empty-env"),
        json!({"source": "peer", "set": [{"id": "mode", "name": "Read-only"}], "env": []})
    );
    assert_eq!(
        bind("both"),
        json!({"source": "peer", "set": [{"id": "mode", "name": "Read-only"}], "body": "/etc/acporter-both.md", "env": ["ACP_PROBE_ONE"]})
    );
    assert_eq!(
        bind("neither"),
        json!({"source": "peer", "set": [{"id": "mode", "name": "Read-only"}]})
    );
    let text = serde_json::to_string(&catalog).expect("the catalog serializes");
    for value in ["zeta-value", "alpha-value", "one-value"] {
        assert!(!text.contains(value), "{value} reached the catalog: {text}");
    }

    for args in [
        vec!["--json", "agents"],
        vec!["--json", "agents", "--fleet", "default"],
    ] {
        let output = daemon.command(&args).output().expect("the cli runs");
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let printed = String::from_utf8_lossy(&output.stdout);
        for value in ["zeta-value", "alpha-value", "one-value"] {
            assert!(
                !printed.contains(value),
                "{value} reached the cli: {printed}"
            );
        }
        let listed: Value = serde_json::from_str(printed.trim_end()).expect("one catalog line");
        for agent in listed["agents"].as_array().expect("agent rows") {
            for binding in agent["binds"].as_array().expect("binds") {
                assert!(
                    binding.get("body").is_none_or(|body| body.is_string()),
                    "{binding}"
                );
                if let Some(env) = binding.get("env") {
                    for name in env.as_array().expect("the env names") {
                        assert!(name.is_string(), "an env value surfaced: {binding}");
                    }
                }
            }
        }
    }
}

#[ignore]
#[test]
fn extra_ipc_spawn_fields_never_enter_the_plan() {
    let ws = private_dir();
    let dir = private_dir();
    let transcript = dir.path().join("transcript.jsonl");
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_TRANSCRIPT"],
        &[(
            "ACP_PEER_TRANSCRIPT",
            transcript.to_str().expect("a utf-8 path"),
        )],
        &[],
        &[],
        Some(dir.path()),
        "",
    );
    daemon.await_ready();
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a probe");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(reply.contains("\"ok\""), "the hello failed: {reply}");
    let cwd = ws.path().to_string_lossy().into_owned();
    let frame = json!({
        "id": 7,
        "op": "spawn",
        "cwd": cwd,
        "source": "peer",
        "prompt": "binding",
        "env": {"ACP_PEER_LITERAL": "leaked-value"},
        "body": "/tmp/injected-body.md",
    })
    .to_string();
    client.send_raw(format!("{frame}\n").as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the refusal arrives");
    let refusal: Value = serde_json::from_str(reply.trim()).expect("the refusal is JSON");
    assert_eq!(refusal["error"]["code"], "invalid_request", "{refusal}");
    assert_eq!(
        refusal["error"]["message"], "a spawn request carries an unknown field",
        "{refusal}"
    );
    assert!(refusal["id"].is_null(), "{refusal}");
    assert_connection_closed(&mut client, &frame);

    assert!(
        !transcript.exists(),
        "the refused spawn started a worker: {}",
        transcript.display()
    );
    assert_eq!(daemon.state_dirs(), Vec::<String>::new());

    let log = daemon.log();
    assert!(
        !log.contains("injected-body") && !log.contains("leaked-value"),
        "the extra fields reached the daemon log: {log}"
    );
}

#[ignore]
#[test]
fn catalog_frame_budget_counts_binding_keys() {
    fn budget_body() -> String {
        // Each `é` counts two bytes and each quote escapes to two, so the
        // wire bytes of the body exceed its scalar count.
        format!("/{}", "é\"".repeat(400))
    }

    fn budget_env_names() -> Vec<String> {
        (0..8)
            .map(|i| format!("E{i:02}{}", "x".repeat(61)))
            .collect()
    }

    fn budget_toml(body: &str, names: &[String], pads: &[usize]) -> String {
        let mut env_table = String::new();
        for name in names {
            env_table.push_str(&format!("{name} = \"v\"\n"));
        }
        let binding_sources = [
            "peer", "peer1", "peer2", "peer3", "peer4", "peer5", "peer6", "peer7",
        ];
        let mut bindings = String::new();
        for source in binding_sources {
            bindings.push_str(&format!(
                "\n[[agent.bind]]\nsource = \"{source}\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = '"
            ));
            bindings.push_str(body);
            bindings.push_str("'\n\n[agent.bind.env]\n");
            bindings.push_str(&env_table);
        }
        let mut text = String::new();
        for source in &binding_sources[1..] {
            text.push_str(&format!("[sources.{source}]\ncommand = \"/bin/true\"\n"));
        }
        for (i, pad) in pads.iter().enumerate() {
            text.push_str(&format!(
                "\n[[agent]]\nname = \"pad{i}\"\ndescription = \"{}\"\n{bindings}",
                "d".repeat(1 + pad),
            ));
        }
        text
    }

    /// The catalog reply the daemon produces for that registry, measured
    /// the way `catalog_overflow` measures it: the largest reply id and
    /// no framing newline.
    fn budget_catalog(body: &str, names: &[String], pads: &[usize]) -> Value {
        let binding_sources = [
            "peer", "peer1", "peer2", "peer3", "peer4", "peer5", "peer6", "peer7",
        ];
        let agents: Vec<Value> = pads
            .iter()
            .enumerate()
            .map(|(i, pad)| {
                json!({
                    "name": format!("pad{i}"),
                    "description": "d".repeat(1 + pad),
                    "disabled": false,
                    "readOnly": false,
                    "eligible": true,
                    "binds": binding_sources
                        .iter()
                        .map(|source| {
                            json!({
                                "source": source,
                                "set": [{"id": "mode", "name": "Read-only"}],
                                "body": body,
                                "env": names,
                            })
                        })
                        .collect::<Vec<_>>(),
                })
            })
            .collect();
        json!({
            "agents": agents,
            "sources": ["agy", "droid", "dsh", "omp", "peer", "peer1", "peer2", "peer3", "peer4", "peer5", "peer6", "peer7"],
            "mesh": true,
            "meshScope": "workspace",
        })
    }

    fn budget_envelope(catalog: &Value) -> usize {
        format!(
            "{{\"id\":{},\"ok\":{}}}",
            u64::MAX,
            serde_json::to_string(catalog).expect("the catalog serializes")
        )
        .len()
    }

    let body = budget_body();
    let names = budget_env_names();
    let measured = |pads: &[usize]| budget_envelope(&budget_catalog(&body, &names, pads));
    let mut count = 1usize;
    while measured(&vec![0usize; count + 1]) <= MAX_FRAME {
        count += 1;
    }
    let slack = MAX_FRAME - measured(&vec![0usize; count]);
    let mut pads = vec![slack / count; count];
    for pad in pads.iter_mut().take(slack % count) {
        *pad += 1;
    }
    assert!(
        pads.iter().all(|pad| *pad < 1024),
        "the description padding stays in its cap: {pads:?}"
    );
    assert_eq!(measured(&pads), MAX_FRAME, "the catalog lands on the frame");

    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(dir.path()),
        &budget_toml(&body, &names, &pads),
    );
    daemon.await_ready();
    let catalog = ok_of(daemon.client().call(agents(), CALL));
    assert_eq!(catalog["agents"][0]["binds"][0]["body"], json!(body));
    assert_eq!(
        catalog["agents"][0]["binds"][0]["env"]
            .as_array()
            .expect("the env names")
            .len(),
        8
    );

    let mut over = pads.clone();
    over[0] += 1;
    let dir_over = private_dir();
    let mut refused = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(dir_over.path()),
        &budget_toml(&body, &names, &over),
    );
    let exit = refused.wait_exit(Duration::from_secs(30));
    assert_eq!(
        exit.and_then(|status| status.code()),
        Some(1),
        "the over-budget daemon kept running: {:?}",
        refused.log()
    );
    let log = refused.log();
    assert!(log.contains("is 1048577 bytes"), "{log}");
    assert!(log.contains("above the 1048576-byte IPC frame"), "{log}");
}

#[ignore]
#[test]
fn turn_telemetry_stays_off_snapshots_history_events_analyst_and_board() {
    let ws = private_dir();
    let usage = r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100, "cost": {"amount": 1.5, "currency": "USD"}}]"#;
    let daemon = Daemon::start(&["ACP_PEER_USAGE"], &[("ACP_PEER_USAGE", usage)], &[]);
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "usage"), CALL));
    assert!(
        spawned
            .get("turnTelemetry")
            .is_some_and(|telemetry| telemetry["turnMs"].is_u64()),
        "the precondition turn carries telemetry: {spawned}"
    );
    let leaked = [
        "turnTelemetry",
        "spawnMs",
        "firstUpdateMs",
        "usageSource",
        "contextUsed",
    ];
    let absent = |value: &Value, surface: &str| {
        let text = serde_json::to_string(value).expect("the reply serializes");
        for key in leaked {
            assert!(!text.contains(key), "{key} reached {surface}: {text}");
        }
    };

    absent(
        &ok_of(client.call(snapshot(Some(ws.path())), CALL)),
        "the workspace snapshot",
    );
    absent(
        &ok_of(client.call(snapshot(None), CALL)),
        "the daemon snapshot",
    );

    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("the clock is set")
        .as_millis() as u64;
    absent(
        &ok_of(client.call(json!({"id": 0, "op": "history"}), CALL)),
        "the history page",
    );
    absent(
        &ok_of(client.call(
            json!({"id": 0, "op": "events", "from": now - 3_600_000, "to": now, "limit": 500}),
            CALL,
        )),
        "the journal page",
    );

    for args in [
        vec!["--json", "telemetry"],
        vec!["--json", "history", "--all"],
    ] {
        let output = daemon.command(&args).output().expect("the cli runs");
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        let printed = String::from_utf8_lossy(&output.stdout);
        for key in leaked {
            assert!(
                !printed.contains(key),
                "{key} reached the analyst output of {}: {printed}",
                args.join(" ")
            );
        }
    }

    // Progress frames keep their exact shape during a streamed turn: the
    // announcement precedes the first progress frame, no frame carries
    // both, and the terminal reply id aside every frame is one id and one
    // update.
    let mut raw = raw_client(&daemon);
    raw_spawn(&mut raw, ws.path(), "notify", 9);
    let mut updates = Vec::new();
    let mut announced = false;
    let end = Instant::now() + CALL;
    loop {
        let remaining = end
            .checked_duration_since(Instant::now())
            .expect("the streamed spawn never finished");
        let (_, frame) = frame_line_of(&mut raw, remaining);
        assert!(
            !(frame.get("session").is_some() && frame.get("update").is_some()),
            "one frame carries the announcement and an update: {frame}"
        );
        if frame.get("session").is_some() {
            assert_eq!(
                frame["id"].as_u64(),
                Some(9),
                "the announcement names its own spawn: {frame}"
            );
            assert!(!announced, "the spawn announced twice: {frame}");
            announced = true;
            continue;
        }
        if frame.get("update").is_some() {
            assert!(
                announced,
                "a progress frame arrived before the announcement: {frame}"
            );
            let text = serde_json::to_string(&frame).expect("the frame serializes");
            for key in ["turnTelemetry", "spawnMs", "firstUpdateMs", "usageSource"] {
                assert!(!text.contains(key), "{key} rode a progress frame: {text}");
            }
            assert_eq!(
                frame
                    .as_object()
                    .expect("a frame object")
                    .keys()
                    .collect::<Vec<_>>(),
                ["id", "update"],
                "a progress frame keeps its keys: {frame}"
            );
            let kind = frame["update"]["kind"].as_str().expect("the update kind");
            assert!(
                matches!(kind, "thought" | "tool_call" | "other"),
                "a progress frame of an unexpected shape: {frame}"
            );
            updates.push(frame);
            continue;
        }
        if frame["id"].as_u64() == Some(9) {
            break;
        }
    }
    assert!(announced, "the streamed spawn announced no early handle");
    assert!(
        !updates.is_empty(),
        "the notify turn streamed no progress frames"
    );

    let mut command = daemon.command(&["board"]);
    command.current_dir(ws.path());
    let mut pty = Pty::spawn(&mut command, 120, 40);
    let mut screen = Screen::new(120, 40);
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(15), |text| {
            text.contains("connected")
        }),
        "the board never connected: {}",
        screen.text()
    );
    let rendered = screen.text();
    for key in leaked {
        assert!(
            !rendered.contains(key),
            "{key} reached the board: {rendered}"
        );
    }
    pty.send(b"q");
    let status = pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(&pty, status);

    assert_eq!(
        ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL)),
        json!({})
    );
}

#[ignore]
#[test]
fn a_restricted_fleet_catalog_lists_bindings_without_values() {
    // The body file stays unwritten: discovery reads the registry only.
    let body_dir = private_dir();
    let body = body_dir.path().join("never-written.md");
    let peer = peer_command();
    let toml = format!(
        "[sources.second]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\n\n\
         [fleets.review]\ndescription = \"Restricted\"\nagents = [\"body-only\", \"both\", \"empty-env\", \"env-only\", \"neither\", \"split\"]\nsources = [\"peer\"]\n\n\
         [[agent]]\nname = \"body-only\"\ndescription = \"B\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = {body:?}\n\n\
         [[agent]]\nname = \"env-only\"\ndescription = \"E\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n[agent.bind.env]\nACP_PROBE_Z = \"zeta-value\"\nACP_PROBE_A = \"alpha-value\"\n\n\
         [[agent]]\nname = \"empty-env\"\ndescription = \"N\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n[agent.bind.env]\n\n\
         [[agent]]\nname = \"both\"\ndescription = \"D\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = {body:?}\n\n[agent.bind.env]\nACP_PROBE_ONE = \"one-value\"\n\n\
         [[agent]]\nname = \"neither\"\ndescription = \"X\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n\
         [[agent]]\nname = \"off-fleet\"\ndescription = \"O\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = {body:?}\n\n\
         [[agent]]\nname = \"split\"\ndescription = \"S\"\n\n[[agent.bind]]\nsource = \"second\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = {body:?}\n\n[agent.bind.env]\nACP_PROBE_TWO = \"two-value\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nbody = {body:?}\n\n[agent.bind.env]\nACP_PROBE_THREE = \"three-value\"\n"
    );
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();

    let scoped = ok_of(client.call(agents_in("review"), CALL));
    let rows = scoped["agents"].as_array().expect("agent rows");
    assert_eq!(
        rows.iter()
            .map(|row| row["name"].as_str().expect("the name"))
            .collect::<Vec<_>>(),
        [
            "body-only",
            "both",
            "empty-env",
            "env-only",
            "neither",
            "split"
        ],
        "the fleet keeps its admitted agents in name order: {scoped}"
    );
    let binds = |name: &str| {
        rows.iter()
            .find(|row| row["name"] == name)
            .expect("the row")["binds"]
            .as_array()
            .expect("the binding rows")
            .clone()
    };
    let set_row = json!([{"id": "mode", "name": "Read-only"}]);
    assert_eq!(
        binds("body-only")[0],
        json!({"source": "peer", "set": set_row, "body": body.to_string_lossy()}),
        "the configured body path lists without a read"
    );
    assert_eq!(
        binds("env-only")[0],
        json!({"source": "peer", "set": set_row, "env": ["ACP_PROBE_A", "ACP_PROBE_Z"]}),
        "the binding names list sorted"
    );
    assert_eq!(
        binds("empty-env")[0],
        json!({"source": "peer", "set": set_row, "env": []}),
        "an explicit empty env stays distinct from none"
    );
    assert_eq!(
        binds("both")[0],
        json!({"source": "peer", "set": set_row, "body": body.to_string_lossy(), "env": ["ACP_PROBE_ONE"]}),
    );
    assert_eq!(
        binds("neither")[0],
        json!({"source": "peer", "set": set_row}),
    );
    assert_eq!(
        binds("split"),
        vec![
            json!({"source": "peer", "set": set_row, "body": body.to_string_lossy(), "env": ["ACP_PROBE_THREE"]})
        ],
        "the binding outside the fleet sources is dropped without reordering"
    );
    let text = serde_json::to_string(&scoped).expect("the catalog serializes");
    for value in [
        "zeta-value",
        "alpha-value",
        "one-value",
        "two-value",
        "three-value",
    ] {
        assert!(
            !text.contains(value),
            "{value} reached the scoped catalog: {text}"
        );
    }
    assert!(
        !scoped["sources"]
            .as_array()
            .expect("the sources")
            .contains(&json!("second")),
        "the excluded source stays out of the scoped list: {scoped}"
    );

    let unscoped = ok_of(client.call(agents(), CALL));
    let split = unscoped["agents"]
        .as_array()
        .expect("agent rows")
        .iter()
        .find(|row| row["name"] == "split")
        .expect("the split row");
    assert_eq!(
        split["binds"].as_array().expect("the binding rows").len(),
        2,
        "the unscoped catalog keeps both bindings of split: {split}"
    );

    let output = daemon
        .command(&["--json", "agents", "--fleet", "review"])
        .output()
        .expect("the cli runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let printed = String::from_utf8_lossy(&output.stdout);
    for value in [
        "zeta-value",
        "alpha-value",
        "one-value",
        "two-value",
        "three-value",
    ] {
        assert!(
            !printed.contains(value),
            "{value} reached the cli: {printed}"
        );
    }
    let listed: Value = serde_json::from_str(printed.trim_end()).expect("one catalog line");
    assert_eq!(
        listed["agents"][0]["binds"][0]["body"],
        json!(body.to_string_lossy()),
        "the cli prints the configured body path"
    );

    assert!(
        !body.exists(),
        "the body file must stay absent for this proof"
    );
    let log = daemon.log();
    assert!(
        !log.contains("never-written.md"),
        "the daemon touched the missing body: {log}"
    );
}

// The early handle contracts, driven through the public `acporter_client`
// crate against the real daemon. Each scenario owns one daemon and one
// workspace and runs serially behind the manager.

/// A client past the hello handshake, as a controller library holds it.
fn crate_client_of(daemon: &Daemon) -> IpcClient {
    IpcClient::connect(&daemon.socket, CALL).expect("the daemon accepts the crate client")
}

fn cwd_of(workspace: &Path) -> String {
    workspace.to_string_lossy().to_string()
}

/// Spawns the peer source through the crate and returns the operation.
fn spawn_op(client: &IpcClient, cwd: &str, prompt: &str) -> Op {
    client
        .request(Request::Spawn {
            cwd: cwd.to_owned(),
            source: Some("peer".to_owned()),
            role: None,
            agent: None,
            fleet: None,
            prompt: prompt.to_owned(),
        })
        .expect("the daemon accepts the spawn")
}

/// The first frame of a spawn: the session announcement.
fn expect_started(
    op: &Op,
    budget: Duration,
) -> (String, u64, String, Option<String>, Option<String>) {
    match op.next(budget) {
        Ok(Some(Frame::Started {
            handle,
            worker,
            source,
            agent,
            model,
        })) => (handle, worker, source, agent, model),
        other => panic!("expected a session frame first, got {other:?}"),
    }
}

/// Reads frames until the terminal one and refuses a second announcement.
fn expect_terminal(op: &Op, budget: Duration) -> Frame {
    let end = Instant::now() + budget;
    loop {
        let left = end.saturating_duration_since(Instant::now());
        assert!(left > Duration::ZERO, "the terminal frame never arrived");
        match op.next(left) {
            Ok(Some(Frame::Started { handle, .. })) => {
                panic!("a second session frame announced {handle}")
            }
            Ok(Some(frame)) => match frame {
                Frame::Ok(_) | Frame::Error { .. } => return frame,
                _ => {}
            },
            Ok(None) => {}
            Err(failure) => panic!("the operation failed early: {failure}"),
        }
    }
}

fn ok_reply_of(frame: Frame) -> Value {
    match frame {
        Frame::Ok(reply) => reply,
        other => panic!("expected the ok reply, got {other:?}"),
    }
}

fn fault_code_of(frame: Frame) -> String {
    match frame {
        Frame::Error { code, .. } => code,
        other => panic!("expected the fault frame, got {other:?}"),
    }
}

/// The fault of a refused call: code and message.
fn expect_fault<T: std::fmt::Debug>(result: Result<T, CallError>) -> (String, String) {
    match result {
        Err(CallError::Fault { code, message }) => (code, message),
        other => panic!("expected a fault reply, got {other:?}"),
    }
}

/// The one status row of a handle.
fn status_row(client: &IpcClient, cwd: &str, handle: &str) -> Value {
    match client.call(
        Request::Status {
            cwd: cwd.to_owned(),
            handle: Some(handle.to_owned()),
        },
        CALL,
    ) {
        Ok(value) => value["sessions"][0].clone(),
        Err(error) => panic!("the status of {handle} failed: {error}"),
    }
}

/// The fault code of a refused status call.
fn refused_status(client: &IpcClient, cwd: &str, handle: &str) -> String {
    expect_fault(client.call(
        Request::Status {
            cwd: cwd.to_owned(),
            handle: Some(handle.to_owned()),
        },
        CALL,
    ))
    .0
}

/// Waits until the turn of the handle runs, so a bound interrupt cannot
/// land before the admission.
fn wait_turn_busy(client: &IpcClient, cwd: &str, handle: &str) {
    assert!(
        wait_until(CALL, || matches!(
            client.call(
                Request::Status {
                    cwd: cwd.to_owned(),
                    handle: Some(handle.to_owned()),
                },
                Duration::from_secs(2),
            ),
            Ok(value) if value["sessions"][0]["state"] == "busy"
        )),
        "the turn of {handle} never ran"
    );
}

#[test]
#[ignore]
fn early_handle_arrives_first_and_a_claim_is_busy_until_cancel() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);
    assert!(
        client.early_handle(),
        "the daemon must advertise the handle"
    );

    let op = spawn_op(&client, &cwd, "await-cancel");
    let (handle, _worker, source, agent, model) = expect_started(&op, CALL);
    assert_eq!(source, "peer");
    assert_eq!(agent, None);

    let row = status_row(&client, &cwd, &handle);
    assert_eq!(row["state"], "busy");
    assert_eq!(row["source"], "peer");
    assert!(row["agent"].is_null());
    assert_eq!(row["model"], json!(model));

    let (code, message) = expect_fault(client.claim(&cwd, &handle));
    assert_eq!(code, "busy");
    assert_eq!(message, "the session is running a turn");

    let fresh = crate_client_of(&daemon);
    let (code, message) = expect_fault(fresh.claim(&cwd, &handle));
    assert_eq!(code, "busy");
    assert_eq!(message, "the session is running a turn");

    assert!(op.cancel().is_ok(), "the daemon accepts the cancel");
    assert_eq!(fault_code_of(expect_terminal(&op, CALL)), "cancelled");
    assert_eq!(refused_status(&client, &cwd, &handle), "unknown_handle");
}

#[test]
#[ignore]
fn early_handle_matches_the_spawn_reply_and_claims_after_it() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);

    let op = spawn_op(&client, &cwd, "slow 1500");
    let (handle, ..) = expect_started(&op, TURN);

    let reply = ok_reply_of(expect_terminal(&op, TURN));
    assert_eq!(reply["handle"], json!(handle));
    assert_eq!(reply["stopReason"], "end_turn");

    assert_eq!(
        client.claim(&cwd, &handle).expect("the claim succeeds"),
        json!({})
    );

    let sent = client
        .call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle.clone(),
                prompt: "slow 100".to_owned(),
            },
            TURN,
        )
        .expect("the send succeeds");
    assert_eq!(sent["stopReason"], "end_turn");

    let closed = client
        .call(
            Request::Close {
                cwd: cwd.clone(),
                handle: handle.clone(),
            },
            CALL,
        )
        .expect("the close succeeds");
    assert_eq!(closed, json!({}));
    assert_eq!(refused_status(&client, &cwd, &handle), "unknown_handle");
}

#[test]
#[ignore]
fn early_handle_an_answered_interrupt_leaves_an_idle_session() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);

    let op = spawn_op(&client, &cwd, "await-cancel");
    let (handle, worker, ..) = expect_started(&op, CALL);

    assert_eq!(
        client
            .call(Request::Interrupt { cwd: None, worker }, CALL)
            .expect("the interrupt succeeds"),
        json!({})
    );

    let reply = ok_reply_of(expect_terminal(&op, CALL));
    assert_eq!(reply["handle"], json!(handle));
    assert_eq!(reply["stopReason"], "cancelled");

    assert_eq!(status_row(&client, &cwd, &handle)["state"], "idle");

    client
        .call(Request::Kill { cwd: None, worker }, CALL)
        .expect("the kill succeeds");
    assert_eq!(refused_status(&client, &cwd, &handle), "unknown_handle");
}

#[test]
#[ignore]
fn early_handle_an_unanswered_interrupt_leaves_no_session() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);

    let op = spawn_op(&client, &cwd, "slow 5000");
    let (handle, worker, ..) = expect_started(&op, TURN);

    assert_eq!(
        client
            .call(Request::Interrupt { cwd: None, worker }, CALL)
            .expect("the interrupt succeeds"),
        json!({})
    );

    assert_eq!(fault_code_of(expect_terminal(&op, CALL)), "cancelled");
    let (kill_code, _) = expect_fault(client.call(Request::Kill { cwd: None, worker }, CALL));
    assert_eq!(kill_code, "unknown_worker");
    assert_eq!(refused_status(&client, &cwd, &handle), "unknown_handle");
}

#[test]
#[ignore]
fn early_handle_guards_the_unregistered_window_and_the_second_claim() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);
    assert!(
        client.early_handle(),
        "the daemon must advertise the handle"
    );

    let op = spawn_op(&client, &cwd, "await-cancel");
    let (handle, worker, ..) = expect_started(&op, CALL);
    let peer = crate_client_of(&daemon);

    // The spawn still runs and the registry holds no entry: a send and a
    // close of the announced handle would adopt nothing, so they stay busy
    // instead of racing the reaper on either connection. The prompt never
    // finishes alone, so the window is deterministic.
    for probe in [&client, &peer] {
        let (send_code, _) = expect_fault(probe.call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle.clone(),
                prompt: "echo".to_owned(),
            },
            CALL,
        ));
        assert_eq!(send_code, "busy");
        let (close_code, _) = expect_fault(probe.call(
            Request::Close {
                cwd: cwd.clone(),
                handle: handle.clone(),
            },
            CALL,
        ));
        assert_eq!(close_code, "busy");
    }
    let (message_code, _) = expect_fault(client.call(
        Request::Message {
            cwd: Some(cwd.clone()),
            worker,
            prompt: "echo".to_owned(),
        },
        CALL,
    ));
    assert_eq!(message_code, "busy");

    // An answered interrupt registers the spawn result: the claim window
    // opens and the announced handle takes its normal paths again.
    assert_eq!(
        client
            .call(Request::Interrupt { cwd: None, worker }, CALL)
            .expect("the interrupt succeeds"),
        json!({})
    );
    let reply = ok_reply_of(expect_terminal(&op, CALL));
    assert_eq!(reply["handle"], json!(handle));
    assert_eq!(reply["stopReason"], "cancelled");

    assert_eq!(
        client.claim(&cwd, &handle).expect("the claim succeeds"),
        json!({})
    );
    let sent = client
        .call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle.clone(),
                prompt: "slow 100".to_owned(),
            },
            TURN,
        )
        .expect("the send works after the claim");
    assert_eq!(sent["stopReason"], "end_turn");

    // Keep a later turn busy until both repeated claims finish.
    let op = client
        .request(Request::Send {
            cwd: cwd.clone(),
            handle: handle.clone(),
            prompt: "await-cancel".to_owned(),
        })
        .expect("the daemon accepts the send");
    wait_turn_busy(&client, &cwd, &handle);
    assert_eq!(
        client
            .claim(&cwd, &handle)
            .expect("the same connection can claim twice"),
        json!({})
    );
    assert_eq!(
        peer.claim(&cwd, &handle).expect("the peer claim succeeds"),
        json!({})
    );
    assert!(op.cancel().is_ok(), "the daemon accepts the cancel");
    let reply = ok_reply_of(expect_terminal(&op, CALL));
    assert_eq!(reply["stopReason"], "cancelled");

    client
        .call(
            Request::Close {
                cwd: cwd.clone(),
                handle: handle.clone(),
            },
            CALL,
        )
        .expect("the close succeeds");
    assert_eq!(refused_status(&client, &cwd, &handle), "unknown_handle");
}

#[test]
#[ignore]
fn early_handle_round_trips_every_operation_through_the_crate() {
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let client = crate_client_of(&daemon);

    let catalog = client
        .call(Request::Agents { fleet: None }, CALL)
        .expect("the catalog answers");
    assert!(
        catalog["agents"].is_array(),
        "the catalog lists agents: {catalog}"
    );
    assert!(
        catalog["sources"].is_array(),
        "the catalog lists sources: {catalog}"
    );

    // Spawn A: the full lifecycle of an announced session.
    let op_a = spawn_op(&client, &cwd, "slow 300");
    let (handle_a, worker_a, ..) = expect_started(&op_a, TURN);
    let reply_a = ok_reply_of(expect_terminal(&op_a, TURN));
    assert_eq!(reply_a["handle"], json!(handle_a));
    assert_eq!(status_row(&client, &cwd, &handle_a)["state"], "idle");
    assert_eq!(
        client.claim(&cwd, &handle_a).expect("the claim succeeds"),
        json!({})
    );
    let sent = client
        .call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle_a.clone(),
                prompt: "slow 100".to_owned(),
            },
            TURN,
        )
        .expect("the send succeeds");
    assert_eq!(sent["stopReason"], "end_turn");

    // The observe operation streams the turn observation of one send.
    let observer = client
        .request(Request::Observe {
            cwd: Some(cwd.clone()),
        })
        .expect("the daemon accepts the observe");
    // The observe subscription attaches asynchronously, so a warm-up send
    // proves the stream is live before the turn the assertions target:
    // facts emitted before the attach never reach it.
    let warmup = client
        .call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle_a.clone(),
                prompt: "slow 100".to_owned(),
            },
            TURN,
        )
        .expect("the warm-up send succeeds");
    assert_eq!(warmup["stopReason"], "end_turn");
    let live = Instant::now() + CALL;
    loop {
        let remaining = live.saturating_duration_since(Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "the observation stream never delivered anything"
        );
        match observer.next(remaining) {
            Ok(Some(Frame::Observation(_))) => break,
            Ok(Some(_)) => break,
            Ok(None) => {}
            Err(failure) => panic!("the observation stream failed early: {failure}"),
        }
    }
    let triggered = client
        .call(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle_a.clone(),
                prompt: "slow 300".to_owned(),
            },
            TURN,
        )
        .expect("the trigger send succeeds");
    assert_eq!(triggered["stopReason"], "end_turn");
    // The observe bus can interleave facts of later turns: read until the
    // turn_ended observation of the trigger send's turn, the third turn of
    // worker_a, arrives.
    let end = Instant::now() + CALL;
    loop {
        let remaining = end.saturating_duration_since(Instant::now());
        assert!(
            remaining > Duration::ZERO,
            "the turn_ended observation of the trigger send never arrived"
        );
        match observer.next(remaining) {
            Ok(Some(Frame::Observation(value)))
                if value["kind"] == "turn_ended"
                    && value["worker"] == json!(worker_a)
                    && value["turn"] == json!(3) =>
            {
                break;
            }
            Ok(Some(_)) => {}
            Ok(None) => {}
            Err(failure) => panic!("the observation stream failed early: {failure}"),
        }
    }

    // An answered interrupt ends the send with the peer's stop reason.
    let send_op = client
        .request(Request::Send {
            cwd: cwd.clone(),
            handle: handle_a.clone(),
            prompt: "await-cancel".to_owned(),
        })
        .expect("the daemon accepts the send");
    wait_turn_busy(&client, &cwd, &handle_a);
    assert_eq!(
        client
            .call(
                Request::Interrupt {
                    cwd: None,
                    worker: worker_a
                },
                CALL
            )
            .expect("the interrupt succeeds"),
        json!({})
    );
    assert_eq!(
        ok_reply_of(expect_terminal(&send_op, CALL))["stopReason"],
        "cancelled"
    );
    assert_eq!(status_row(&client, &cwd, &handle_a)["state"], "idle");

    assert_eq!(
        client
            .call(
                Request::Close {
                    cwd: cwd.clone(),
                    handle: handle_a.clone(),
                },
                CALL,
            )
            .expect("the close succeeds"),
        json!({})
    );
    assert_eq!(refused_status(&client, &cwd, &handle_a), "unknown_handle");

    // Spawn B: a kill during the first turn ends the spawn cancelled.
    let op_b = spawn_op(&client, &cwd, "await-cancel");
    let (handle_b, worker_b, ..) = expect_started(&op_b, TURN);
    client
        .call(
            Request::Kill {
                cwd: None,
                worker: worker_b,
            },
            CALL,
        )
        .expect("the kill succeeds");
    assert_eq!(fault_code_of(expect_terminal(&op_b, CALL)), "cancelled");
    assert_eq!(refused_status(&client, &cwd, &handle_b), "unknown_handle");

    // Spawn C: the controller cancels the spawning operation itself.
    let op_c = spawn_op(&client, &cwd, "await-cancel");
    let (handle_c, ..) = expect_started(&op_c, TURN);
    assert!(op_c.cancel().is_ok(), "the daemon accepts the cancel");
    assert_eq!(fault_code_of(expect_terminal(&op_c, CALL)), "cancelled");
    assert_eq!(refused_status(&client, &cwd, &handle_c), "unknown_handle");
}

#[test]
#[ignore]
fn reload_updates_collector_sources_limits_and_identity_without_restart() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_MODELS"],
        &[("ACP_PEER_MODELS", "glm-5=glm-5")],
        &[],
        &[],
        Some(dir.path()),
        "",
    );
    daemon.await_ready();
    let client = crate_client_of(&daemon);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());

    let before = client.call(Request::Snapshot { cwd: None }, CALL).unwrap();
    let before_sources = before["sources"].as_array().expect("sources array");
    assert!(before_sources.contains(&json!("peer")), "{before}");
    assert!(!before_sources.contains(&json!("fx")), "{before}");

    // Pre-reload worker keeps its starting labels across reload.
    let pre = client
        .call(
            Request::Spawn {
                cwd: cwd.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "before".into(),
            },
            TURN,
        )
        .expect("pre-reload spawn succeeds");
    let pre_handle = pre["handle"].as_str().unwrap().to_owned();
    let pre_worker = worker_id(&daemon, ws.path());

    // Invalid drop-in reload is rejected without mutating live state.
    let chmod = |path: &Path, mode: u32| {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    };
    let drop_dir = dir.path().join("xdg/acporter/conf.d");
    fs::create_dir_all(&drop_dir).unwrap();
    chmod(&drop_dir, 0o700);
    let bad_path = drop_dir.join("10-bad.toml");
    fs::write(&bad_path, "not = [valid").unwrap();
    chmod(&bad_path, 0o600);
    assert!(client.call(Request::Reload, CALL).is_err());
    let unchanged = client.call(Request::Snapshot { cwd: None }, CALL).unwrap();
    assert_eq!(unchanged["sources"], before["sources"]);

    // Valid reload adds a source, limit override, and agent binding model.
    let peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    fs::write(
        &bad_path,
        format!(
            "[limits]\nmax_sessions = 7\n[sources.fx]\ncommand = {:?}\nargs = [\"--peer\"]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_MODELS\"]\n[[agent]]\nname = \"probe\"\ndescription = \"Probe.\"\n[[agent.bind]]\nsource = \"fx\"\nset = [{{ id = \"model\", value = \"glm-5\" }}]\n",
            peer.to_string_lossy()
        ),
    )
    .unwrap();
    chmod(&bad_path, 0o600);
    let reloaded = client.call(Request::Reload, CALL).expect("reload succeeds");
    assert_eq!(reloaded["reloaded"], json!(true));

    // Spawn the newly reloaded agent binding and check snapshot + events replay.
    let post = client
        .call(
            Request::Spawn {
                cwd: cwd.clone(),
                source: None,
                role: None,
                agent: Some("probe".into()),
                fleet: None,
                prompt: "after".into(),
            },
            TURN,
        )
        .expect("reloaded agent spawn succeeds");
    let post_handle = post["handle"].as_str().unwrap().to_owned();

    let after = client.call(Request::Snapshot { cwd: None }, CALL).unwrap();
    let after_sources = after["sources"].as_array().expect("sources array");
    assert!(after_sources.contains(&json!("peer")), "{after}");
    assert!(after_sources.contains(&json!("fx")), "{after}");
    assert_eq!(after["limits"]["maxSessions"], json!(7));
    let workers = after["workers"].as_array().expect("workers array");
    let pre_row = workers
        .iter()
        .find(|w| w["id"] == json!(pre_worker))
        .expect("pre-reload worker remains present");
    assert_eq!(pre_row["source"], json!("peer"));
    assert_eq!(pre_row["model"], Value::Null);
    let post_row = workers
        .iter()
        .find(|w| w["source"] == json!("fx") && w["agent"] == json!("probe"))
        .expect("reloaded agent worker appears in snapshot");
    assert_eq!(post_row["model"], json!("glm-5"));

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let mut events = Value::Null;
    assert!(
        wait_until(CALL, || {
            events = client
                .call(
                    Request::Events {
                        cwd: Some(cwd.clone().into()),
                        workspace: None,
                        source: Some("fx".into()),
                        agent: Some("probe".into()),
                        controller: None,
                        instance: None,
                        worker: None,
                        kind: None,
                        from: now_ms.saturating_sub(60_000),
                        to: Some(now_ms.saturating_add(60_000)),
                        cursor: None,
                        limit: 50,
                    },
                    CALL,
                )
                .expect("events replay succeeds");
            events["events"].as_array().is_some_and(|rows| {
                rows.iter()
                    .any(|row| row["source"] == json!("fx") && row["agent"] == json!("probe"))
            })
        }),
        "expected reloaded worker events in replay: {events}"
    );

    client
        .call(
            Request::Close {
                cwd: cwd.clone(),
                handle: post_handle,
            },
            CALL,
        )
        .unwrap();
    client
        .call(
            Request::Close {
                cwd,
                handle: pre_handle,
            },
            CALL,
        )
        .unwrap();
}

#[test]
#[ignore]
fn workspace_and_prompt_limits_enforce_without_fallback() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(dir.path()),
        "[limits]\nmax_per_workspace = 1\nmax_prompt_bytes = 6\n",
    );
    daemon.await_ready();
    let client = crate_client_of(&daemon);
    let ws1 = private_dir();
    let ws2 = private_dir();
    let alias_root = private_dir();
    let ws1_alias = alias_root.path().join("ws1-link");
    std::os::unix::fs::symlink(ws1.path(), &ws1_alias).unwrap();
    let cwd1 = cwd_of(ws1.path());
    let cwd2 = cwd_of(ws2.path());
    let alias_cwd = ws1_alias.to_string_lossy().into_owned();

    // Exact multibyte UTF-8 prompt (3 x 2 bytes = 6) succeeds.
    let exact = "\u{00e9}\u{00e9}\u{00e9}";
    assert_eq!(exact.len(), 6);
    let ok1 = client
        .call(
            Request::Spawn {
                cwd: cwd1.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: exact.into(),
            },
            TURN,
        )
        .expect("exact limit spawns");
    let h1 = ok1["handle"].as_str().unwrap().to_owned();
    let w1 = worker_id(&daemon, ws1.path());

    // +1 byte fails on spawn, send, Message, and CLI with prompt_too_large.
    let over = "éééx";
    assert_eq!(over.len(), 7);
    let spawn_err = client.call(
        Request::Spawn {
            cwd: cwd2.clone(),
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: over.into(),
        },
        CALL,
    );
    assert!(matches!(
        spawn_err,
        Err(CallError::Fault { ref code, .. }) if code == "prompt_too_large"
    ));
    let cli_out = daemon
        .command(&["spawn", "peer", over])
        .current_dir(ws2.path())
        .output()
        .expect("cli spawn runs");
    assert!(
        !cli_out.status.success(),
        "cli spawn must reject oversize prompt"
    );
    let cli_stderr = String::from_utf8_lossy(&cli_out.stderr);
    assert!(
        cli_stderr.contains("prompt") || cli_stderr.contains("limit"),
        "expected prompt limit error on stderr, got: {cli_stderr}"
    );
    let send_err = client.call(
        Request::Send {
            cwd: cwd1.clone(),
            handle: h1.clone(),
            prompt: over.into(),
        },
        CALL,
    );
    assert!(matches!(send_err, Err(CallError::Fault { code, .. }) if code == "prompt_too_large"));
    let msg_err = client.call(
        Request::Message {
            cwd: Some(cwd1.clone()),
            worker: w1,
            prompt: over.into(),
        },
        CALL,
    );
    assert!(matches!(msg_err, Err(CallError::Fault { code, .. }) if code == "prompt_too_large"));

    // Per-workspace cap rejects second spawn in ws1 and via symlink alias while ws2 succeeds.
    let cap_err = client.call(
        Request::Spawn {
            cwd: cwd1.clone(),
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "hi".into(),
        },
        CALL,
    );
    assert!(matches!(cap_err, Err(CallError::Fault { code, .. }) if code == "capacity"));

    let alias_err = client.call(
        Request::Spawn {
            cwd: alias_cwd,
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "hi".into(),
        },
        CALL,
    );
    assert!(matches!(alias_err, Err(CallError::Fault { code, .. }) if code == "capacity"));

    let ok2 = client
        .call(
            Request::Spawn {
                cwd: cwd2.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "hi".into(),
            },
            TURN,
        )
        .expect("sibling workspace spawns");
    let h2 = ok2["handle"].as_str().unwrap().to_owned();

    // Reloading with max_per_workspace = 1 keeps existing workers alive and still blocks ws1.
    let chmod = |path: &Path, mode: u32| {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    };
    let drop_dir = dir.path().join("xdg/acporter/conf.d");
    fs::create_dir_all(&drop_dir).unwrap();
    chmod(&drop_dir, 0o700);
    let cap_path = drop_dir.join("20-cap.toml");
    fs::write(
        &cap_path,
        "[limits]\nmax_per_workspace = 1\nmax_prompt_bytes = 6\n",
    )
    .unwrap();
    chmod(&cap_path, 0o600);
    client.call(Request::Reload, CALL).expect("reload succeeds");

    let still_capped = client.call(
        Request::Spawn {
            cwd: cwd1.clone(),
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "hi".into(),
        },
        CALL,
    );
    assert!(matches!(still_capped, Err(CallError::Fault { code, .. }) if code == "capacity"));

    // Existing session still accepts valid send within prompt limit.
    client
        .call(
            Request::Send {
                cwd: cwd1.clone(),
                handle: h1.clone(),
                prompt: "ok".into(),
            },
            TURN,
        )
        .expect("send still works");

    client
        .call(
            Request::Close {
                cwd: cwd1,
                handle: h1,
            },
            CALL,
        )
        .unwrap();
    client
        .call(
            Request::Close {
                cwd: cwd2,
                handle: h2,
            },
            CALL,
        )
        .unwrap();
}

#[ignore]
#[test]
fn progress_opt_out_and_off_sweeper_reap_keep_daemon_responsive() {
    let ws = private_dir();
    let cwd = cwd_of(ws.path());
    let daemon = Daemon::start(&[], &[], &[]);
    let client = crate_client_of(&daemon);
    assert!(
        client.progress_opt_out(),
        "daemon hello must advertise progressOptOut: true"
    );

    let t0 = Instant::now();
    let op_off = client
        .request_with_progress(
            Request::Spawn {
                cwd: cwd.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "flood 50".into(),
            },
            false,
        )
        .expect("opt-out spawn submits");
    let mut started_ms = None;
    let mut opt_out_updates = 0usize;
    let handle = loop {
        match op_off
            .next(TURN)
            .expect("opt-out frame")
            .expect("opt-out completes")
        {
            acporter_client::client::Frame::Started { .. } => {
                started_ms = Some(t0.elapsed().as_millis());
            }
            acporter_client::client::Frame::Update(_) => opt_out_updates += 1,
            acporter_client::client::Frame::Ok(value) => {
                break value["handle"].as_str().expect("spawn handle").to_owned();
            }
            other => panic!("unexpected opt-out frame: {other:?}"),
        }
    };
    let total_ms = t0.elapsed().as_millis();
    assert_eq!(
        opt_out_updates, 0,
        "progress=false must emit 0 update frames"
    );

    let op_on = client
        .request_with_progress(
            Request::Send {
                cwd: cwd.clone(),
                handle: handle.clone(),
                prompt: "flood 50".into(),
            },
            true,
        )
        .expect("opt-in send submits");
    let mut opt_in_updates = 0usize;
    loop {
        match op_on
            .next(TURN)
            .expect("opt-in frame")
            .expect("opt-in completes")
        {
            acporter_client::client::Frame::Update(_) => opt_in_updates += 1,
            acporter_client::client::Frame::Ok(_) => break,
            other => panic!("unexpected opt-in frame: {other:?}"),
        }
    }
    assert_eq!(
        opt_in_updates, 50,
        "240-char chunks exceed 256 combined, so opt-in delivers all 50 intact"
    );
    println!(
        "PROGRESS_OPT_OUT | cold_start_ms={:?} total_ms={total_ms} opt_out_updates={opt_out_updates} opt_in_updates={opt_in_updates}",
        started_ms
    );

    client
        .call(
            Request::Close {
                cwd: cwd.clone(),
                handle,
            },
            CALL,
        )
        .unwrap();

    // Verify a SIGTERM-ignoring worker being reclaimed does not stall status/snapshot.
    let linger_client = crate_client_of(&daemon);
    let linger_op = linger_client
        .request_with_progress(
            Request::Spawn {
                cwd: cwd.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "linger".into(),
            },
            false,
        )
        .expect("linger spawn submits");
    let linger_started = loop {
        match linger_op
            .next(TURN)
            .expect("linger frame")
            .expect("linger started")
        {
            acporter_client::client::Frame::Started { .. } => break true,
            acporter_client::client::Frame::Update(_) => continue,
            other => panic!("unexpected linger frame: {other:?}"),
        }
    };
    assert!(linger_started);
    let drop_thread = thread::spawn(move || {
        drop(linger_op);
        drop(linger_client);
    });
    let probe_start = Instant::now();
    client
        .call(Request::Status { cwd, handle: None }, CALL)
        .expect("status stays responsive");
    client
        .call(Request::Snapshot { cwd: None }, CALL)
        .expect("snapshot stays responsive");
    assert!(
        probe_start.elapsed() < Duration::from_secs(2),
        "status/snapshot stalled during linger teardown: {:?}",
        probe_start.elapsed()
    );
    drop_thread.join().unwrap();
}

#[test]
#[ignore]
fn reload_overlapping_active_work_applies_limits_and_identity_together() {
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_MODELS"],
        &[("ACP_PEER_MODELS", "glm-5=glm-5")],
        &[],
        &[],
        Some(dir.path()),
        "",
    );
    daemon.await_ready();
    let active_client = crate_client_of(&daemon);
    let reload_client = crate_client_of(&daemon);
    let ws = private_dir();
    let cwd = cwd_of(ws.path());

    let op = active_client
        .request_with_progress(
            Request::Spawn {
                cwd: cwd.clone(),
                source: Some("peer".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "permission".into(),
            },
            true,
        )
        .expect("in-flight spawn submits");
    let action = loop {
        match op.next(TURN).expect("spawn frame").expect("spawn ok") {
            Frame::Permission { action, .. } => break action,
            Frame::Started { .. } | Frame::Update(_) => continue,
            other => panic!("unexpected frame before permission: {other:?}"),
        }
    };

    let chmod = |path: &Path, mode: u32| {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    };
    let drop_dir = dir.path().join("xdg/acporter/conf.d");
    fs::create_dir_all(&drop_dir).unwrap();
    chmod(&drop_dir, 0o700);
    let drop_path = drop_dir.join("10-overlap.toml");
    let peer = Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    fs::write(
        &drop_path,
        format!(
            "[limits]\nmax_sessions = 7\nmax_prompt_bytes = 6\n[sources.fx]\ncommand = {:?}\nargs = [\"--peer\"]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_MODELS\"]\n[[agent]]\nname = \"probe\"\ndescription = \"Probe.\"\n[[agent.bind]]\nsource = \"fx\"\nset = [{{ id = \"model\", value = \"glm-5\" }}]\n",
            peer.to_string_lossy()
        ),
    )
    .unwrap();
    chmod(&drop_path, 0o600);

    let probe = std::os::unix::net::UnixStream::connect(&daemon.socket)
        .expect("the socket accepts a reload probe");
    let cred = session::peer::credentials(&probe).expect("the daemon peer credentials");
    assert!(cred.pid > 0, "the daemon pid is positive: {}", cred.pid);
    assert_eq!(
        unsafe { libc::kill(cred.pid, libc::SIGHUP) },
        0,
        "SIGHUP reaches the daemon"
    );
    drop(probe);

    let mut signalled = Value::Null;
    assert!(
        wait_until(CALL, || {
            signalled = reload_client
                .call(Request::Snapshot { cwd: None }, CALL)
                .expect("snapshot during the SIGHUP reload");
            signalled["limits"]["maxSessions"] == json!(7)
        }),
        "the SIGHUP reload applies max_sessions: {signalled}"
    );

    let reloaded = reload_client
        .call(Request::Reload, CALL)
        .expect("overlapping reload succeeds");
    assert_eq!(reloaded["reloaded"], json!(true));

    op.decide(&action, &session::acp::Decision::Select("allow".into()))
        .expect("permission decision writes");
    let pre_handle = loop {
        match op.next(TURN).expect("spawn completes").expect("spawn ok") {
            Frame::Ok(value) => break value["handle"].as_str().expect("pre handle").to_owned(),
            Frame::Accepted(_) | Frame::Started { .. } | Frame::Update(_) => continue,
            other => panic!("unexpected frame after permission: {other:?}"),
        }
    };
    let pre_worker = worker_id(&daemon, ws.path());
    active_client
        .claim(&cwd, &pre_handle)
        .expect("pre-reload handle claims");

    let snap = reload_client
        .call(Request::Snapshot { cwd: None }, CALL)
        .unwrap();
    assert_eq!(snap["limits"]["maxSessions"], json!(7));
    let over = reload_client.call(
        Request::Spawn {
            cwd: cwd.clone(),
            source: None,
            role: None,
            agent: Some("probe".into()),
            fleet: None,
            prompt: "1234567".into(),
        },
        CALL,
    );
    assert!(matches!(
        over,
        Err(CallError::Fault { ref code, .. }) if code == "prompt_too_large"
    ));

    let post = reload_client
        .call(
            Request::Spawn {
                cwd: cwd.clone(),
                source: None,
                role: None,
                agent: Some("probe".into()),
                fleet: None,
                prompt: "after".into(),
            },
            TURN,
        )
        .expect("reloaded agent spawn succeeds");
    let post_handle = post["handle"].as_str().unwrap().to_owned();

    let after = reload_client
        .call(Request::Snapshot { cwd: None }, CALL)
        .unwrap();
    let workers = after["workers"].as_array().expect("workers array");
    let pre_row = workers
        .iter()
        .find(|w| w["id"] == json!(pre_worker))
        .expect("pre-reload worker present");
    assert_eq!(pre_row["source"], json!("peer"));
    assert_eq!(pre_row["model"], Value::Null);
    let post_row = workers
        .iter()
        .find(|w| w["source"] == json!("fx") && w["agent"] == json!("probe"))
        .expect("reloaded agent worker present");
    assert_eq!(post_row["model"], json!("glm-5"));

    reload_client
        .call(
            Request::Close {
                cwd: cwd.clone(),
                handle: post_handle,
            },
            CALL,
        )
        .unwrap();
    active_client
        .call(
            Request::Close {
                cwd,
                handle: pre_handle,
            },
            CALL,
        )
        .unwrap();
}
