//! Daemon scenarios over the private socket: ownership, isolation, capacity,
//! lifetime binding. Every test needs a user manager and runs `#[ignore]d`,
//! serially, behind the disposable manager wrapper.

mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};

use support::{
    Client, Daemon, MAX_FRAME, PEER_ARG, Parked, Reply, cgroup_dir, close, parked_bare_unit,
    parked_worker_unit, private_dir, send, session_bus, spawn, status, status_of, stop_unit, unit,
    unit_name, wait_until,
};

const CALL: Duration = Duration::from_secs(20);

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

/// The `linger` fixture leaves a shell and its `sleep` in the unit cgroup
/// next to the worker process.
fn wait_for_descendants(cgroup: &Path) -> bool {
    let procs = cgroup.join("cgroup.procs");
    wait_until(Duration::from_secs(10), || {
        fs::read_to_string(&procs)
            .is_ok_and(|text| text.lines().filter(|line| !line.trim().is_empty()).count() >= 3)
    })
}

#[ignore]
#[test]
fn second_daemon_fails_and_live_socket_survives() {
    let ws = private_dir();
    let first = Daemon::start(&[], &[], &[]);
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

    for request in [status(ws.path()), status_of(ws.path(), &handle)] {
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
            assert_eq!(keys, ["cpuUsec", "memoryBytes", "source", "state"]);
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
    let mut extra = daemon.client();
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

    let mut oversize = daemon.client();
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

    let mut malformed = daemon.client();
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
