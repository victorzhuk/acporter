//! Live board scenarios over the private socket against the real daemon:
//! workspace and all-workspace views, scoped MCP status, retained history,
//! restart while selected, resize during an outage, and terminal
//! restoration. Every test needs a user manager and runs `#[ignore]`d,
//! serially, behind the disposable manager wrapper.

mod support;

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, sync_channel};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use support::{
    Client, Daemon, Pty, Reply, Screen, close, decision, has_hex64, private_dir, send, spawn,
    stop_unit, unit, unit_name, wait_screen, wait_until,
};

const CALL: Duration = Duration::from_secs(20);
const HOUR: u64 = 3600;
const BOUNDS: [f64; 15] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0,
    60000.0, 300000.0,
];

/// Manager-tier scenarios assert their prerequisites instead of skipping.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock works")
        .as_secs()
}

fn now_minute() -> u64 {
    now_unix() / 60
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 14_695_981_039_346_656_037;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

/// The workspace key the daemon derives, computed independently for seeding.
fn expected_key(path: &Path) -> String {
    let canonical = fs::canonicalize(path).expect("the workspace canonicalizes");
    let bytes = canonical.to_string_lossy().as_bytes().to_vec();
    let mut reversed = bytes.clone();
    reversed.reverse();
    format!("{:016x}{:016x}", fnv1a(&bytes), fnv1a(&reversed))
}

/// The two-component label the daemon derives from the canonical path.
fn label_of(path: &Path) -> String {
    let canonical = fs::canonicalize(path).expect("the workspace canonicalizes");
    format!(
        "{}/{}",
        canonical
            .parent()
            .expect("the parent")
            .file_name()
            .and_then(|name| name.to_str())
            .expect("the parent name"),
        canonical
            .file_name()
            .and_then(|name| name.to_str())
            .expect("the name"),
    )
}

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

/// One raw frame with its wire length, so callers can match replies.
fn frame_line_of(client: &mut Client, deadline: Duration) -> (String, Value) {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    let value = serde_json::from_str(&line).expect("the frame parses");
    (line, value)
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
        let (_, frame) = frame_line_of(client, end - now);
        if frame["id"].as_u64() == Some(id) && frame.get("permission").is_some() {
            return frame["permission"].clone();
        }
    }
}

fn snapshot_of(client: &mut Client, cwd: Option<&Path>) -> Value {
    let mut frame = json!({"id": 0, "op": "snapshot"});
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd.to_string_lossy());
    }
    ok_of(client.call(frame, CALL))
}

fn hist_json(count: u64, sum_ms: f64) -> Value {
    let mut buckets = [0u64; 16];
    if count > 0 {
        buckets[8] = count;
    }
    json!({"bounds": BOUNDS, "buckets": buckets, "count": count, "sumMs": sum_ms})
}

fn minute_body_json(source: Option<&str>, turns: u64) -> Value {
    json!({
        "v": 1,
        "source": source,
        "turns": turns,
        "outcomes": if turns > 0 { json!({"end_turn": turns}) } else { json!({}) },
        "traffic": {
            "ipc": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}},
            "acp": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}},
        },
        "cold": hist_json(0, 0.0),
        "firstAnswer": hist_json(0, 0.0),
        "turn": hist_json(turns, 1000.0 * turns as f64),
        "permission": hist_json(0, 0.0),
        "rejections": {"capacity": 0, "busy": 0, "connections": 0, "inFlight": 0},
        "backpressure": {"ipc": 0, "acp": 0},
    })
}

fn minute_line(minute: u64, source: Option<&str>, turns: u64) -> String {
    format!("m {minute} {}", minute_body_json(source, turns))
}

fn gap_line(from: u64, to_exclusive: u64, reason: &str) -> String {
    format!("g {from} {to_exclusive} {{\"v\":1,\"reason\":\"{reason}\"}}")
}

fn finding_line(at_seconds: u64, rule: &str, evidence: Value) -> String {
    let body = json!({
        "v": 1,
        "detector": "runtime",
        "rule": rule,
        "severity": "warning",
        "source": "peer",
        "evidence": evidence,
    });
    format!("f {at_seconds} {body}")
}

fn partition_dir_name(key: Option<&str>) -> String {
    match key {
        Some(key) => format!("w-{key}"),
        None => "daemon".to_owned(),
    }
}

/// The telemetry root of a runtime, with its parents created 0700.
fn ensure_telemetry_root(runtime: &Path) -> PathBuf {
    let root = runtime.join("state").join("acporter").join("telemetry");
    fs::create_dir_all(&root).expect("the telemetry root is created");
    for prefix in [
        runtime.join("state"),
        runtime.join("state/acporter"),
        root.clone(),
    ] {
        fs::set_permissions(&prefix, fs::Permissions::from_mode(0o700))
            .expect("the telemetry parents get mode 0700");
    }
    root
}

/// Appends whole lines to the `w-<key>` or `daemon` segment of one hour,
/// with the private modes the recovery checks expect.
fn seed_segment(root: &Path, partition: &str, hour: u64, lines: &[String]) {
    let dir = root.join(partition);
    fs::create_dir_all(&dir).expect("the partition directory is created");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
        .expect("the partition directory gets mode 0700");
    let path = dir.join(format!("seg-{hour}.jsonl"));
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .expect("the segment is created");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .expect("the segment gets mode 0600");
    for line in lines {
        file.write_all(line.as_bytes())
            .expect("the seed line lands");
        file.write_all(b"\n").expect("the seed newline lands");
    }
}

/// Seeds one line per minute of a range into the segments of its hours.
fn seed_minute_range(
    root: &Path,
    partition: &str,
    range: impl Iterator<Item = u64>,
    line: impl Fn(u64) -> String,
) {
    let mut hours: std::collections::BTreeMap<u64, Vec<String>> = Default::default();
    for minute in range {
        hours.entry(minute / 60).or_default().push(line(minute));
    }
    for (hour, lines) in hours {
        seed_segment(root, partition, hour, &lines);
    }
}

/// A private runtime whose telemetry root holds the aggregates of workspace
/// A (ten data minutes, a storage gap, five data minutes, one
/// permission-deadline finding) and the unexpected-exit finding of
/// workspace B.
fn seeded_runtime(a: &Path, b: &Path) -> (tempfile::TempDir, PathBuf) {
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let now = now_minute();
    let part_a = partition_dir_name(Some(&expected_key(a)));
    let part_b = partition_dir_name(Some(&expected_key(b)));
    seed_minute_range(&root, &part_a, now - 40..=now - 31, |minute| {
        minute_line(minute, Some("peer"), 3)
    });
    seed_segment(
        &root,
        &part_a,
        (now - 30) / 60,
        &[gap_line(now - 30, now - 28, "storage")],
    );
    seed_minute_range(&root, &part_a, now - 20..=now - 16, |minute| {
        minute_line(minute, Some("peer"), 3)
    });
    seed_segment(
        &root,
        &part_a,
        (now * 60 - 120) / HOUR,
        &[finding_line(
            now * 60 - 120,
            "permission_deadline",
            json!({"elapsedMs": 80000, "limitMs": 300000, "worker": 7}),
        )],
    );
    seed_segment(
        &root,
        &part_b,
        (now * 60 - 90) / HOUR,
        &[finding_line(
            now * 60 - 90,
            "unexpected_exit",
            json!({"exit": 1, "worker": 2}),
        )],
    );
    (runtime, root)
}

/// Sends a key with a gap, so the next key lands in its own poll slice.
fn press(pty: &Pty, keys: &[u8]) {
    pty.send(keys);
    thread::sleep(Duration::from_millis(300));
}

/// Polls the screen until `ready` holds or the deadline passes.
fn wait_board(
    pty: &Pty,
    screen: &mut Screen,
    deadline: Duration,
    mut ready: impl FnMut(&Screen) -> bool,
) -> bool {
    let end = Instant::now() + deadline;
    loop {
        screen.poll(pty);
        if ready(screen) {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// The line text without the leading border, selection marker and padding.
fn stripped(line: &str) -> &str {
    line.trim_start_matches(['\u{2502}', '>', ' '])
}

/// The first table row whose worker id opens the line.
fn row_of(screen: &Screen, id: u64) -> Option<String> {
    let marker = format!("{id} ");
    screen
        .lines()
        .into_iter()
        .find(|line| stripped(line).starts_with(&marker))
}

/// The rows of the workers table: lines whose first word is a number.
fn numeric_rows(screen: &Screen) -> usize {
    screen
        .lines()
        .into_iter()
        .filter(|line| {
            let head = stripped(line).split(' ').next().unwrap_or("");
            !head.is_empty() && head.chars().all(|c| c.is_ascii_digit())
        })
        .count()
}

fn series_line(screen: &Screen, name: &str) -> Option<String> {
    screen
        .lines()
        .into_iter()
        .find(|line| stripped(line).starts_with(name))
}

fn legend_gaps(screen: &Screen) -> u64 {
    let legend = screen
        .lines()
        .into_iter()
        .find(|line| line.contains("unavailable \u{2591} ("))
        .expect("the legend renders");
    legend
        .split("unavailable \u{2591} (")
        .nth(1)
        .and_then(|rest| rest.split(" min)").next())
        .and_then(|digits| digits.parse().ok())
        .expect("the legend carries a count")
}

fn assert_no_handle(screen: &mut Screen, pty: &Pty, context: &str) {
    screen.poll(pty);
    let text = screen.text();
    assert!(
        !has_hex64(&text),
        "no session handle reaches the screen ({context}): {text}"
    );
}

fn board_pty(daemon: &Daemon, exe: &Path, ws: &Path, args: &[&str]) -> (Pty, Screen) {
    let mut argv = vec!["board"];
    argv.extend_from_slice(args);
    let mut command = daemon.command_exe(exe, &argv);
    command.current_dir(ws);
    (Pty::spawn(&mut command, 120, 40), Screen::new(120, 40))
}

/// A worker that sits in a permission request: the spawn turns once, and a
/// send of `permission` on the same connection opens the pending action the
/// test decides later. The connection must stay open, or the daemon cancels
/// the action behind the closed client.
fn waiting_worker(daemon: &Daemon, ws: &Path, client: &mut Client) -> (String, u64, String) {
    let spawned = ok_of(client.call(spawn(ws, "peer", "notify"), Duration::from_secs(30)));
    let handle = spawned["handle"]
        .as_str()
        .expect("the spawn handle")
        .to_owned();
    let mut frame = send(ws, &handle, "permission");
    frame["id"] = json!(1);
    client.send_raw(format!("{frame}\n").as_bytes());
    let permission = permission_of(client, 1);
    let action = permission["action"]
        .as_str()
        .expect("the action")
        .to_owned();
    let mut reader = daemon.client();
    let mut snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            snap = snapshot_of(&mut reader, Some(ws));
            snap["workers"].as_array().is_some_and(|workers| {
                workers.iter().any(|worker| {
                    worker["permissionWaitMs"].is_u64() && worker["resources"]["state"] == "ok"
                })
            })
        }),
        "no busy worker with a permission wait appeared: {snap}"
    );
    let id = snap["workers"]
        .as_array()
        .and_then(|workers| {
            workers
                .iter()
                .find(|worker| worker["permissionWaitMs"].is_u64())
        })
        .and_then(|worker| worker["id"].as_u64())
        .expect("the waiting worker id");
    (handle, id, action)
}

/// A worker that stays busy for the rest of the scenario.
fn idle_worker(daemon: &Daemon, ws: &Path, client: &mut Client) -> (String, u64) {
    let spawned = ok_of(client.call(spawn(ws, "peer", "slow 300"), Duration::from_secs(30)));
    let handle = spawned["handle"]
        .as_str()
        .expect("the spawn handle")
        .to_owned();
    let mut reader = daemon.client();
    let mut snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            snap = snapshot_of(&mut reader, Some(ws));
            snap["workers"]
                .as_array()
                .is_some_and(|workers| !workers.is_empty())
        }),
        "no worker appeared in the workspace: {snap}"
    );
    let id = snap["workers"][0]["id"].as_u64().expect("the worker id");
    (handle, id)
}

/// A `stdio-bridge` child driven as an MCP client; the process is reaped on
/// every exit path.
struct BridgeProc {
    child: Child,
    stdin: Option<ChildStdin>,
    replies: Receiver<String>,
}

impl BridgeProc {
    fn start(daemon: &Daemon, workspace: &Path) -> BridgeProc {
        let mut command = daemon.command(&["stdio-bridge"]);
        command.current_dir(workspace);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command.spawn().expect("the bridge process starts");
        let stdin = child.stdin.take().expect("bridge stdin is piped");
        let stdout = child.stdout.take().expect("bridge stdout is piped");
        let (sender, receiver) = sync_channel(256);
        thread::spawn(move || {
            let reader = std::io::BufReader::new(stdout);
            use std::io::BufRead as _;
            for line in reader.lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        BridgeProc {
            child,
            stdin: Some(stdin),
            replies: receiver,
        }
    }

    /// Sends a notification that expects no reply.
    fn notify(&mut self, method: &str, params: Value) {
        let mut guard = self.stdin.take().expect("the bridge stdin is open");
        let request = json!({"jsonrpc": "2.0", "method": method, "params": params});
        guard
            .write_all(format!("{request}\n").as_bytes())
            .and_then(|()| guard.flush())
            .expect("the bridge accepts input");
        self.stdin = Some(guard);
    }

    fn call(&mut self, id: u64, method: &str, params: Value) -> Value {
        let mut guard = self.stdin.take().expect("the bridge stdin is open");
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        guard
            .write_all(format!("{request}\n").as_bytes())
            .and_then(|()| guard.flush())
            .expect("the bridge accepts input");
        self.stdin = Some(guard);
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let now = Instant::now();
            assert!(now < end, "the bridge reply of request {id} never arrived");
            match self.replies.recv_timeout(end - now) {
                Ok(line) => {
                    let Ok(value) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if value.get("method").is_some() {
                        continue;
                    }
                    if value.get("id").and_then(Value::as_u64) == Some(id) {
                        return value["result"].clone();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    panic!("the bridge reply of request {id} never arrived")
                }
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("the bridge closed before answering request {id}")
                }
            }
        }
    }
}

impl Drop for BridgeProc {
    fn drop(&mut self) {
        self.stdin = None;
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Every flag, control character and speed of a `termios` value matches the
/// state before the session.
fn assert_termios_restored(original: &libc::termios, restored: &libc::termios) {
    assert_eq!(original.c_iflag, restored.c_iflag, "c_iflag is restored");
    assert_eq!(original.c_oflag, restored.c_oflag, "c_oflag is restored");
    assert_eq!(original.c_cflag, restored.c_cflag, "c_cflag is restored");
    assert_eq!(original.c_lflag, restored.c_lflag, "c_lflag is restored");
    assert_eq!(original.c_line, restored.c_line, "c_line is restored");
    assert_eq!(original.c_cc, restored.c_cc, "c_cc is restored");
    assert_eq!(original.c_ispeed, restored.c_ispeed, "c_ispeed is restored");
    assert_eq!(original.c_ospeed, restored.c_ospeed, "c_ospeed is restored");
}

/// Exit status, terminal settings, alternate screen and cursor are back to
/// how they were before the board started.
fn assert_restored(pty: &Pty, status: ExitStatus) {
    assert_eq!(status.code(), Some(0), "the board exits cleanly: {status}");
    let original = pty.original_termios();
    let restored = pty.termios();
    assert_termios_restored(&original, &restored);
    let out = pty.output();
    assert!(
        out.starts_with(b"\x1b[?1049h"),
        "the alternate screen is entered first: {:?}",
        String::from_utf8_lossy(&out[..out.len().min(64)])
    );
    assert!(
        out.ends_with(b"\x1b[?1049l\x1b[?25h"),
        "the alternate screen and cursor are restored last"
    );
    assert!(
        out.windows(6).any(|part| part == b"\x1b[?25l"),
        "the cursor is hidden during the session"
    );
    let last = out
        .windows(8)
        .rposition(|part| part == b"\x1b[?1049l")
        .expect("the alternate screen is left");
    let paste_on = out
        .windows(8)
        .rposition(|part| part == b"\x1b[?2004h")
        .expect("bracketed paste is enabled");
    let paste_off = out
        .windows(8)
        .rposition(|part| part == b"\x1b[?2004l")
        .expect("bracketed paste is disabled");
    assert!(
        paste_off > paste_on && paste_off < last,
        "bracketed paste is disabled before leaving the alternate screen"
    );
    assert!(
        out[last + 8..] == *b"\x1b[?25h",
        "only the cursor-show follows the alternate screen exit: {:?}",
        String::from_utf8_lossy(&out[last + 8..])
    );
}

fn quit_restored(pty: &mut Pty) {
    pty.send(b"q");
    let status = pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(pty, status);
}

/// P1: the workspace and all-workspace views scope workers, history and MCP
/// status to their workspace, label every row, and never show a handle.
#[ignore]
#[test]
fn board_live_workspace_and_all_views_keep_mcp_status_scoped() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("a/proj");
    let b = base.path().join("b/proj");
    fs::create_dir_all(&a).expect("workspace a is created");
    fs::create_dir_all(&b).expect("workspace b is created");
    let label_a = label_of(&a);
    let label_b = label_of(&b);
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let (handle_a, id_a, action_a) = waiting_worker(&daemon, &a, &mut client);
    let (handle_b, id_b) = idle_worker(&daemon, &b, &mut client);

    let snap_a = snapshot_of(&mut client, Some(&a));
    let snap_b = snapshot_of(&mut client, Some(&b));
    for (snap, label) in [(&snap_a, &label_a), (&snap_b, &label_b)] {
        assert_eq!(
            snap["workers"].as_array().map(Vec::len),
            Some(1),
            "one worker per workspace: {snap}"
        );
        assert_eq!(
            snap["workers"][0]["workspace"], snap["scope"]["workspace"],
            "the worker names its workspace key: {snap}"
        );
        assert_eq!(
            snap["workers"][0]["label"],
            json!(label),
            "the worker carries the workspace label: {snap}"
        );
    }
    let snap_all = snapshot_of(&mut client, None);
    let workers = snap_all["workers"].as_array().expect("the daemon workers");
    assert_eq!(workers.len(), 2, "two daemon workers: {snap_all}");
    let keys: BTreeSet<&str> = workers
        .iter()
        .filter_map(|worker| worker["workspace"].as_str())
        .collect();
    assert_eq!(keys.len(), 2, "two workspace keys: {snap_all}");
    let labels: BTreeSet<&str> = workers
        .iter()
        .filter_map(|worker| worker["label"].as_str())
        .collect();
    assert_eq!(
        labels,
        BTreeSet::from([label_a.as_str(), label_b.as_str()]),
        "the daemon workers carry the two labels: {snap_all}"
    );
    let known = snap_all["workspaces"].as_array().expect("known workspaces");
    let known_keys: BTreeSet<&str> = known
        .iter()
        .filter_map(|entry| entry["key"].as_str())
        .collect();
    assert!(
        keys.is_subset(&known_keys),
        "the workspaces list holds both worker keys: {snap_all}"
    );
    // The manager hosts further sources; the daemon lists them sorted and
    // always includes the configured peer.
    let names: Vec<&str> = snap_all["sources"]
        .as_array()
        .expect("the sources")
        .iter()
        .filter_map(|source| source.as_str())
        .collect();
    assert!(
        names.windows(2).all(|pair| pair[0] < pair[1]) && names.contains(&"peer"),
        "the sources are sorted and name peer: {snap_all}"
    );

    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let workspace_header = format!("acporter board  {label_a}  connected  sample ");

    // Workspace scope: only workspace A is visible.
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &[]);
    let ready = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        let text = screen.text();
        text.contains(&workspace_header)
            && row_of(screen, id_a).is_some_and(|row| row.contains('>') && row.contains("waiting"))
    });
    assert!(
        ready,
        "the workspace board connects and selects: {}",
        screen.text()
    );
    assert!(
        row_of(&screen, id_b).is_none(),
        "the other workspace worker is absent: {}",
        screen.text()
    );
    assert_no_handle(&mut screen, &pty, "the workspace view");
    pty.resize(50, 24);
    screen.resize(50, 24);
    let narrow = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("WAIT") && row_of(screen, id_a).is_some_and(|row| row.contains("waiting"))
    });
    assert!(
        narrow,
        "the narrow view keeps state and wait age: {}",
        screen.text()
    );
    pty.resize(120, 40);
    screen.resize(120, 40);
    let wide = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("ROLE") && text.contains(&format!("Worker {id_a}"))
    });
    assert!(
        wide,
        "the wide view adds identity columns and the split inspector: {}",
        screen.text()
    );
    press(&pty, b"p");
    let hidden = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        screen.text().contains("MEM")
    });
    assert!(
        hidden,
        "hiding the inspector widens the table: {}",
        screen.text()
    );
    press(&pty, b"p");
    press(&pty, b"h");
    let history = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains(&format!("History  {label_a}  all sources"))
    });
    assert!(history, "the workspace history opens: {}", screen.text());
    assert_no_handle(&mut screen, &pty, "the workspace history");
    quit_restored(&mut pty);

    // Daemon scope: both workspaces with their labels, no cwd anywhere.
    // The manager carries workspaces of its own, so the header count only
    // has to cover both of ours.
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &["--all"]);
    let ready = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        let text = screen.text();
        text.contains("all workspaces (")
            && text.contains(&label_a)
            && text.contains(&label_b)
            && row_of(screen, id_a).is_some()
            && row_of(screen, id_b).is_some()
    });
    assert!(
        ready,
        "the all-workspace board renders both rows: {}",
        screen.text()
    );
    let header = screen
        .lines()
        .into_iter()
        .find(|line| line.contains("all workspaces ("))
        .expect("the all-workspaces header renders");
    let counted: usize = header
        .split("all workspaces (")
        .nth(1)
        .and_then(|rest| rest.split(')').next())
        .and_then(|digits| digits.parse().ok())
        .expect("the header carries a count");
    assert!(
        counted >= 2,
        "the header counts both of our workspaces: {header}"
    );
    assert_no_handle(&mut screen, &pty, "the all-workspace view");
    press(&pty, b"h");
    let opened = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains("History  all workspaces  all sources")
    });
    assert!(opened, "the unfiltered history opens: {}", screen.text());
    assert_no_handle(&mut screen, &pty, "the all-workspace history");
    let mut reached = false;
    for _ in 0..5 {
        press(&pty, b"w");
        reached = wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
            text.contains(&format!("History  {label_a}  "))
        });
        if reached {
            break;
        }
    }
    assert!(
        reached,
        "the workspace selector reaches {label_a}: {}",
        screen.text()
    );
    let mut source = false;
    for _ in 0..5 {
        press(&pty, b"s");
        source = wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
            text.contains(&format!("History  {label_a}  peer  "))
        });
        if source {
            break;
        }
    }
    assert!(
        source,
        "the source selector reaches peer on workspace a: {}",
        screen.text()
    );
    assert_no_handle(&mut screen, &pty, "the filtered history");

    // The MCP status of each workspace names exactly its own session.
    let mut bridge_a = BridgeProc::start(&daemon, &a);
    bridge_a.call(
        1,
        "initialize",
        json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "board-live", "version": "0"}}),
    );
    bridge_a.notify("notifications/initialized", json!({}));
    let status_a = bridge_a.call(
        2,
        "tools/call",
        json!({"name": "acp_status", "arguments": {}}),
    );
    let sessions_a = status_a["structuredContent"]["sessions"]
        .as_array()
        .expect("the sessions of workspace a");
    assert_eq!(sessions_a.len(), 1, "bridge a sees one session: {status_a}");
    let dump_a = status_a.to_string();
    assert!(
        !has_hex64(&dump_a),
        "no session handle reaches the MCP status: {status_a}"
    );
    let mut bridge_b = BridgeProc::start(&daemon, &b);
    bridge_b.call(
        1,
        "initialize",
        json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "board-live", "version": "0"}}),
    );
    bridge_b.notify("notifications/initialized", json!({}));
    let status_b = bridge_b.call(
        2,
        "tools/call",
        json!({"name": "acp_status", "arguments": {}}),
    );
    let sessions_b = status_b["structuredContent"]["sessions"]
        .as_array()
        .expect("the sessions of workspace b");
    assert_eq!(sessions_b.len(), 1, "bridge b sees one session: {status_b}");
    let dump_b = status_b.to_string();
    assert!(
        !has_hex64(&dump_b),
        "no session handle reaches the MCP status: {status_b}"
    );
    drop(bridge_a);
    drop(bridge_b);
    assert_no_handle(&mut screen, &pty, "after the status calls");
    quit_restored(&mut pty);

    // The pending permission rides the client that opened it.
    client.send_raw(format!("{}\n", decision(1, &action_a, None)).as_bytes());
    let mut reader = daemon.client();
    assert!(
        wait_until(Duration::from_secs(10), || {
            let snap = snapshot_of(&mut reader, Some(&a));
            snap["workers"].as_array().is_none_or(|workers| {
                workers
                    .iter()
                    .all(|worker| !worker["permissionWaitMs"].is_u64())
            })
        }),
        "the permission wait survives the cancel"
    );
    ok_of(client.call(close(&a, &handle_a), CALL));
    ok_of(client.call(close(&b, &handle_b), CALL));
}

/// P2: the seeded aggregates outlive a daemon restart; the outage keeps the
/// stale rows and the selection, the fresh daemon clears both.
#[ignore]
#[test]
fn board_live_restart_keeps_history_and_replaces_rows() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("a/proj");
    let b = base.path().join("b/proj");
    fs::create_dir_all(&a).expect("workspace a is created");
    fs::create_dir_all(&b).expect("workspace b is created");
    let label_a = label_of(&a);
    let (runtime, _root) = seeded_runtime(&a, &b);
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), "");
    daemon.await_ready();
    let mut client = daemon.client();
    let (_, id_w, _) = waiting_worker(&daemon, &a, &mut client);

    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let workspace_header = format!("acporter board  {label_a}  connected  sample ");
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &[]);
    let ready = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        let text = screen.text();
        text.contains(&workspace_header)
            && text.contains("permission_deadline")
            && !text.contains("unexpected_exit")
            && row_of(screen, id_w).is_some_and(|row| row.contains('>') && row.contains("waiting"))
    });
    assert!(
        ready,
        "the seeded workspace board renders: {}",
        screen.text()
    );
    assert_no_handle(&mut screen, &pty, "the seeded view");

    press(&pty, b"\t");
    let detail = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains("detector runtime")
            && text.contains("rule permission_deadline")
            && text.contains("evidence elapsedMs=80000")
            && text.contains("evidence limitMs=300000")
            && text.contains("evidence worker=7")
    });
    assert!(detail, "the finding detail renders: {}", screen.text());
    {
        let text = screen.text();
        assert!(text.contains("time 2"), "the RFC 3339 time shows: {text}");
        let elapsed = text
            .find("evidence elapsedMs=80000")
            .expect("the elapsed evidence");
        let limit = text
            .find("evidence limitMs=300000")
            .expect("the limit evidence");
        let worker = text.find("evidence worker=7").expect("the worker evidence");
        assert!(
            elapsed < limit && limit < worker,
            "the evidence stays sorted"
        );
    }

    press(&pty, b"\x1b");
    press(&pty, b"h");
    let history = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains(&format!("History  {label_a}  all sources")) && text.contains(" UTC  newest")
    });
    assert!(history, "the seeded history opens: {}", screen.text());
    {
        let turns = series_line(&screen, "turns").expect("the turns series renders");
        assert!(
            turns.contains('\u{2588}'),
            "the seeded data renders as blocks: {turns}"
        );
        assert!(
            turns.contains('\u{2591}'),
            "the seeded gap renders unavailable: {turns}"
        );
        assert!(
            legend_gaps(&screen) >= 1,
            "the legend counts unavailable minutes: {}",
            screen.text()
        );
    }
    press(&pty, b"\x1b");

    daemon.stop();
    let outage = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains("  disconnected") && text.contains("stale") && text.contains("Workers (stale")
    });
    assert!(outage, "the outage shows: {}", screen.text());
    let stale_row = row_of(&screen, id_w).expect("the stale row stays listed");
    assert!(
        stale_row.contains("waiting"),
        "the stale row keeps its state: {stale_row}"
    );
    pty.resize(50, 24);
    screen.resize(50, 24);
    let narrow = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("WAIT") && row_of(screen, id_w).is_some_and(|row| row.contains("waiting"))
    });
    assert!(
        narrow,
        "the narrow outage view keeps state and wait: {}",
        screen.text()
    );
    pty.resize(120, 40);
    screen.resize(120, 40);

    // A stopped daemon no longer sweeps its worker units; stop them here,
    // or the fresh daemon would reclaim the stale unit as a worker.
    for dir in daemon.state_dirs() {
        stop_unit(&unit_name(&dir));
    }
    drop(daemon);
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), "");
    daemon.await_ready();
    let fresh = wait_screen(&pty, &mut screen, Duration::from_secs(15), |text| {
        text.contains("  connected  ") && !text.contains("stale") && text.contains("workers 0 ")
    });
    assert!(
        fresh,
        "the board reconnects to the new daemon: {}",
        screen.text()
    );
    assert_eq!(
        numeric_rows(&screen),
        0,
        "no rows survive the restart: {}",
        screen.text()
    );
    let mut client = daemon.client();
    let _ = idle_worker(&daemon, &a, &mut client);
    // The detail and history detours left the focus on Findings; switch
    // back so the workers row carries the selection marker again.
    press(&pty, b"\t");
    let single = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        numeric_rows(screen) == 1
    });
    assert!(
        single,
        "the idle worker takes the only row: {}",
        screen.text()
    );
    let rows = screen
        .lines()
        .into_iter()
        .filter(|line| {
            let head = stripped(line).split(' ').next().unwrap_or("");
            !head.is_empty() && head.chars().all(|c| c.is_ascii_digit())
        })
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "exactly one row: {:?}", rows);
    assert!(
        rows[0].contains('>'),
        "the only row is selected: {}",
        rows[0]
    );

    press(&pty, b"h");
    let history = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains(&format!("History  {label_a}  all sources")) && text.contains(" UTC  newest")
    });
    assert!(
        history,
        "the history survives the restart: {}",
        screen.text()
    );
    let turns = series_line(&screen, "turns").expect("the turns series renders");
    assert!(
        turns.contains('\u{2588}') && turns.contains('\u{2591}'),
        "the seeded aggregates survived the restart: {turns}"
    );
    press(&pty, b"\x1b");
    quit_restored(&mut pty);
}

/// P3: the board's worker controls drive a live worker: a message turn ends
/// with a note, an interrupt cancels the busy turn and keeps the worker, a
/// confirmed kill removes the row and stops the unit, and no handle ever
/// reaches the screen.
#[ignore]
#[test]
fn board_live_control_keys_drive_the_workspace_worker() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("a/proj");
    fs::create_dir_all(&a).expect("workspace a is created");
    let label_a = label_of(&a);
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let (handle, id) = idle_worker(&daemon, &a, &mut client);

    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &[]);
    let ready = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        screen
            .text()
            .contains(&format!("acporter board  {label_a}  connected"))
            && row_of(screen, id).is_some()
    });
    assert!(ready, "the workspace board connects: {}", screen.text());
    assert_no_handle(&mut screen, &pty, "the live view");

    let detail = wait_screen(&pty, &mut screen, Duration::from_secs(5), |text| {
        text.contains(&format!("Worker {id}"))
    });
    assert!(
        detail,
        "the split inspector shows the selected worker: {}",
        screen.text()
    );
    assert_no_handle(&mut screen, &pty, "the inspector view");

    press(&pty, b"m");
    let editor = wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
        text.contains("message: _")
    });
    assert!(editor, "the message editor opens: {}", screen.text());
    pty.send(b"notify");
    thread::sleep(Duration::from_millis(200));
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
            text.contains("message: notify_")
        }),
        "the editor holds the prompt: {}",
        screen.text()
    );
    press(&pty, b"\r");
    let turn_note = wait_screen(&pty, &mut screen, Duration::from_secs(20), |text| {
        text.contains("turn: end_turn")
    });
    assert!(
        turn_note,
        "the message turn notes its outcome: {}",
        screen.text()
    );
    assert_no_handle(&mut screen, &pty, "the message note");

    // The turn must answer the cancel: the `slow` fixture sleeps past the
    // close grace and ignores `session/cancel`, so the turn would end
    // released instead of cancelled. `await-cancel` ends the turn with the
    // cancelled stop reason and leaves the session alive.
    let ws = a.clone();
    let slow_handle = handle.clone();
    let mut slow_client = daemon.client();
    let slow = thread::spawn(move || {
        slow_client.call(
            send(&ws, &slow_handle, "await-cancel"),
            Duration::from_secs(30),
        )
    });
    let mut reader = daemon.client();
    assert!(
        wait_until(Duration::from_secs(20), || {
            snapshot_of(&mut reader, Some(&a))["workers"]
                .as_array()
                .is_some_and(|workers| workers.iter().any(|worker| worker["state"] == "busy"))
        }),
        "the slow turn never turns busy"
    );
    press(&pty, b"i");
    let interrupted = wait_screen(&pty, &mut screen, Duration::from_secs(10), |text| {
        text.contains("interrupted")
    });
    assert!(interrupted, "the interrupt notes: {}", screen.text());
    let stop = slow.join().expect("the interrupted turn ends");
    assert_eq!(
        ok_of(stop)["stopReason"],
        "cancelled",
        "the interrupt cancels the busy turn"
    );
    assert_no_handle(&mut screen, &pty, "the interrupt");

    press(&pty, b"k");
    let confirm = wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
        text.contains(&format!("Kill worker {id}? y/N"))
    });
    assert!(confirm, "the kill confirmation shows: {}", screen.text());
    pty.send(b"n");
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
            !text.contains("Kill worker")
        }),
        "a declined kill keeps the row: {}",
        screen.text()
    );
    press(&pty, b"k");
    assert!(
        wait_screen(&pty, &mut screen, Duration::from_secs(3), |text| {
            text.contains(&format!("Kill worker {id}? y/N"))
        }),
        "the kill confirmation returns: {}",
        screen.text()
    );
    pty.send(b"y");
    let closed = wait_screen(&pty, &mut screen, Duration::from_secs(10), |text| {
        text.contains("closed")
    });
    assert!(closed, "the kill notes its outcome: {}", screen.text());
    let gone = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        numeric_rows(screen) == 0
    });
    assert!(gone, "the kill removes the row: {}", screen.text());
    assert_no_handle(&mut screen, &pty, "after the kill");
    assert!(
        wait_until(Duration::from_secs(10), || {
            snapshot_of(&mut reader, Some(&a))["workers"]
                .as_array()
                .is_none_or(Vec::is_empty)
        }),
        "the daemon drops the killed worker"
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
    quit_restored(&mut pty);
}

/// P4: the state filter cycles the flat table; an empty table refuses the
/// direct worker controls while the filter bar stays available, and the
/// cycle restores the row and the inspector.
#[ignore]
#[test]
fn board_live_state_filter_cycles_and_empty_table_refuses_controls() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("a/proj");
    fs::create_dir_all(&a).expect("workspace a is created");
    let label_a = label_of(&a);
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let (handle, id, action) = waiting_worker(&daemon, &a, &mut client);

    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &[]);
    let ready = wait_board(&pty, &mut screen, Duration::from_secs(15), |screen| {
        let text = screen.text();
        text.contains(&format!("acporter board  {label_a}  connected"))
            && row_of(screen, id).is_some_and(|row| row.contains("waiting"))
    });
    assert!(ready, "the workspace board connects: {}", screen.text());
    assert_no_handle(&mut screen, &pty, "the live view");

    press(&pty, b"f");
    let active = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("filters") && row_of(screen, id).is_some()
    });
    assert!(active, "the waiting worker stays active: {}", screen.text());
    press(&pty, b"f");
    let waiting = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("filters") && row_of(screen, id).is_some()
    });
    assert!(
        waiting,
        "the waiting filter keeps the permission wait: {}",
        screen.text()
    );

    press(&pty, b"f");
    let empty = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        numeric_rows(screen) == 0 && !text.contains(&format!("Worker {id}"))
    });
    assert!(
        empty,
        "the busy filter empties the table and the inspector: {}",
        screen.text()
    );
    for key in ["k", "i", "m"] {
        press(&pty, key.as_bytes());
        let refused = wait_board(&pty, &mut screen, Duration::from_secs(2), |screen| {
            let text = screen.text();
            !text.contains("Kill worker") && !text.contains("message: ")
        });
        assert!(
            refused,
            "the empty table refuses the {key} control: {}",
            screen.text()
        );
    }

    press(&pty, b"f");
    let idle = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        text.contains("filters") && numeric_rows(screen) == 0
    });
    assert!(
        idle,
        "the idle filter also empties the table: {}",
        screen.text()
    );
    press(&pty, b"f");
    let restored = wait_board(&pty, &mut screen, Duration::from_secs(3), |screen| {
        let text = screen.text();
        row_of(screen, id).is_some() && text.contains(&format!("Worker {id}"))
    });
    assert!(
        restored,
        "the cycle restores the row and the inspector: {}",
        screen.text()
    );

    client.send_raw(format!("{}\n", decision(1, &action, None)).as_bytes());
    ok_of(client.call(close(&a, &handle), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || {
            snapshot_of(&mut client, Some(&a))["workers"]
                .as_array()
                .is_none_or(Vec::is_empty)
        }),
        "the daemon drops the worker"
    );
    quit_restored(&mut pty);
}

#[ignore]
#[test]
fn board_live_mesh_peers_polling_messaging_and_telemetry_privacy() {
    use support::omp_mesh::{Behavior, FakeOmpDaemon, FakePeer, ReceiptMode};

    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("a/proj");
    let b = base.path().join("b/proj");
    fs::create_dir_all(&a).expect("workspace a is created");
    fs::create_dir_all(&b).expect("workspace b is created");
    let a_str = fs::canonicalize(&a).unwrap().to_string_lossy().into_owned();
    let b_str = fs::canonicalize(&b).unwrap().to_string_lossy().into_owned();
    let prompt_token = "BOARD-MESH-PROMPT-91827";
    let reply_token = "BOARD-MESH-REPLY-46352";
    let title_a = "PEER-TITLE-ALPHA-77112";
    let title_b = "PEER-TITLE-BETA-88223";
    let hostile_title = format!("{title_a}\u{1b}\u{202e}");

    let fake_omp = FakeOmpDaemon::start(
        Behavior {
            default_receipt: ReceiptMode::AdmitAndReply {
                outcome: "injected",
                reply: format!("line-one {reply_token}\nline-two"),
                reply_delay: Duration::from_millis(600),
            },
            ..Default::default()
        },
        vec![
            FakePeer::new(7101, &a_str, Some("sid-a-1"), Some(&hostile_title))
                .with_status("working")
                .with_agents(2),
            FakePeer::new(7102, &b_str, Some("sid-b-1"), Some(title_b))
                .with_status("idle")
                .with_agents(0),
        ],
    );
    let omp = fake_omp.handle();
    let runtime = private_dir();
    let mesh_toml = format!(
        "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
        fake_omp.path()
    );
    let mut daemon =
        Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &mesh_toml);
    daemon.await_ready();

    let mut client = daemon.client();
    let (_handle_a, id_a) = idle_worker(&daemon, &a, &mut client);
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));

    // Scoped board: Main worker totals ignore peers; 'a' shows only ws_a peer.
    let (mut pty, mut screen) = board_pty(&daemon, &exe, &a, &[]);
    assert!(wait_board(
        &pty,
        &mut screen,
        Duration::from_secs(15),
        |s| {
            let text = s.text();
            text.contains("workers 1") && text.contains("a peers") && row_of(s, id_a).is_some()
        }
    ));
    assert!(!screen.text().contains(title_a));
    assert_eq!(omp.room_attaches(), 0, "Main alone does not join OMP room");

    press(&pty, b"a");
    assert!(wait_board(
        &pty,
        &mut screen,
        Duration::from_secs(10),
        |s| {
            let text = s.text();
            text.contains("Attached peers") && text.contains(title_a) && text.contains("working")
        }
    ));
    assert!(!screen.text().contains(title_b));
    assert_eq!(omp.room_attaches(), 1);

    // Send message, return to Main while reply waits, confirm worker interrupt still works.
    press(&pty, b"m");
    pty.send(prompt_token.as_bytes());
    assert!(wait_board(&pty, &mut screen, Duration::from_secs(3), |s| {
        s.text().contains(prompt_token)
    }));
    press(&pty, b"\r");
    assert!(omp.wait_for_sends(1, Duration::from_secs(5)));
    press(&pty, b"\x1b");
    press(&pty, b"i");
    assert!(wait_board(&pty, &mut screen, Duration::from_secs(5), |s| {
        s.text().contains(&format!("w{id_a} interrupt"))
            || s.text().contains(&format!("w{id_a} interrupted"))
    }));

    // Reopen Attached peers and verify reply rendered cleanly.
    press(&pty, b"a");
    assert!(wait_board(
        &pty,
        &mut screen,
        Duration::from_secs(10),
        |s| {
            let text = s.text();
            text.contains("outcome replied")
                && text.contains(reply_token)
                && text.contains("line-two")
        }
    ));
    assert!(!screen.text().contains('\x1b'));
    quit_restored(&mut pty);

    // --all board sees both workspaces' peers.
    let (mut all_pty, mut all_screen) = board_pty(&daemon, &exe, &a, &["--all"]);
    assert!(wait_board(
        &all_pty,
        &mut all_screen,
        Duration::from_secs(15),
        |s| s.text().contains("a peers")
    ));
    press(&all_pty, b"a");
    assert!(wait_board(
        &all_pty,
        &mut all_screen,
        Duration::from_secs(10),
        |s| {
            let text = s.text();
            text.contains(title_a) && text.contains(title_b)
        }
    ));
    quit_restored(&mut all_pty);

    // Verify no peer title, prompt, or reply leaked into telemetry, history, events, or logs.
    let secrets = [title_a, title_b, prompt_token, reply_token];
    for args in [
        vec!["--json", "telemetry", "--all"],
        vec!["--json", "history", "--all"],
        vec!["--json", "events", "--all"],
    ] {
        let out = daemon.command(&args).output().expect("cli runs");
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        for secret in secrets {
            assert!(!text.contains(secret), "{args:?} leaked {secret}");
        }
    }
    let log = daemon.log();
    for secret in secrets {
        assert!(!log.contains(secret), "daemon log leaked {secret}");
    }
    let mut dirs = vec![daemon.telemetry_dir()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if let Ok(bytes) = fs::read(&path) {
                let text = String::from_utf8_lossy(&bytes);
                for secret in secrets {
                    assert!(
                        !text.contains(secret),
                        "retained telemetry file {} leaked {secret}",
                        path.display()
                    );
                }
            }
        }
    }
}
