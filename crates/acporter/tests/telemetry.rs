//! Workload telemetry scenarios over the private socket: byte-exact traffic
//! instruments, scoped snapshots, observation streams, paged history,
//! retention, storage degradation, export health, and payload privacy. Every
//! test needs a user manager and runs `#[ignore]d`, serially, behind the
//! disposable manager wrapper.

mod support;

use std::fs::{self, OpenOptions};
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as IpcStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use support::{
    Client, Daemon, PEER_ARG, Reply, close, decision, hello, history, observe, private_dir, send,
    snapshot, spawn, spawn_agent, status_of, wait_until,
};

const CALL: Duration = Duration::from_secs(20);
const MAX_FRAME: usize = 1 << 20;
const RETENTION_BYTES: u64 = 64 << 20;
const HOUR: u64 = 3600;
const BOUNDS: [f64; 15] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0,
    60000.0, 300000.0,
];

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

/// One raw frame with its wire length, so instruments can count bytes.
fn frame_line_of(client: &mut Client, deadline: Duration) -> (String, Value) {
    let line = client
        .read_line(deadline)
        .expect("the daemon sends a frame");
    let value = serde_json::from_str(&line).expect("the frame parses");
    (line, value)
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
        let (_, frame) = frame_line_of(client, end - now);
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
        // Decision acknowledgements answer with a bare ok; only a fault or
        // a turn result ends an operation.
        let ended = frame.get("error").is_some()
            || frame["ok"].get("stopReason").is_some()
            || frame["ok"].get("handle").is_some();
        if !ended {
            continue;
        }
        return frame;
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
        let (_, frame) = frame_line_of(client, end - now);
        if frame["id"].as_u64() == Some(id) && frame.get("permission").is_some() {
            return frame["permission"].clone();
        }
    }
}

/// A client past the hello handshake, for scenarios that drive the raw wire.
fn raw_client(daemon: &Daemon) -> Client {
    let mut client = Client::raw(&daemon.socket).expect("the socket accepts a client");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let (line, reply) = frame_line_of(&mut client, CALL);
    assert_eq!(reply["ok"]["revision"], 1, "the hello reply: {line}");
    client
}

fn raw_spawn(client: &mut Client, ws: &Path, prompt: &str, id: u64) -> String {
    let frame = json!({
        "id": id, "op": "spawn", "cwd": ws.to_string_lossy(),
        "source": "peer", "prompt": prompt,
    });
    let line = format!("{frame}\n");
    client.send_raw(line.as_bytes());
    line
}

fn snapshot_of(client: &mut Client, cwd: Option<&Path>) -> Value {
    ok_of(client.call(snapshot(cwd), CALL))
}

fn history_of(client: &mut Client, frame: Value) -> Result<Value, (String, String)> {
    match client.call(frame, CALL) {
        Reply::Ok(value) => Ok(value),
        Reply::Err { code, message } => Err((code, message)),
        other => panic!("the history call hung or closed: {other:?}"),
    }
}

/// A paged history request keyed by workspace, without a path.
fn keyed_history(
    key: Option<&str>,
    source: Option<&str>,
    from: Option<u64>,
    to: Option<u64>,
    cursor: Option<&str>,
    limit: Option<u64>,
) -> Value {
    let mut frame = json!({"id": 0, "op": "history"});
    if let Some(key) = key {
        frame["workspace"] = json!(key);
    }
    if let Some(source) = source {
        frame["source"] = json!(source);
    }
    if let Some(from) = from {
        frame["from"] = json!(from);
    }
    if let Some(to) = to {
        frame["to"] = json!(to);
    }
    if let Some(cursor) = cursor {
        frame["cursor"] = json!(cursor);
    }
    if let Some(limit) = limit {
        frame["limit"] = json!(limit);
    }
    frame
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

fn heartbeat_line(minute: u64) -> String {
    minute_line(minute, None, 0)
}

fn gap_line(from: u64, to_exclusive: u64, reason: &str) -> String {
    format!("g {from} {to_exclusive} {{\"v\":1,\"reason\":\"{reason}\"}}")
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

/// Appends whole lines to `w-<key>` or `daemon` segment of one hour, with
/// the private modes the recovery checks expect.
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

/// A sparse segment whose only parsed line sits at the very end, so
/// recovery sees no truncated tail and prune sees the full length.
fn seed_sparse_segment(path: &Path, target_len: u64, line: &str) {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .expect("the sparse segment is created");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
        .expect("the sparse segment gets mode 0600");
    let line = format!("{line}\n");
    file.set_len(target_len).expect("the sparse length is set");
    file.seek(SeekFrom::Start(target_len - line.len() as u64))
        .expect("the sparse seek works");
    file.write_all(line.as_bytes())
        .expect("the sparse line lands");
}

/// Segment sizes of one hour across every partition.
fn hour_bytes(root: &Path, hour: u64) -> u64 {
    let mut total = 0;
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path().join(format!("seg-{hour}.jsonl"));
        if let Ok(metadata) = fs::symlink_metadata(&path) {
            total += metadata.len();
        }
    }
    total
}

/// One whole record line of a segment: its byte range up to and
/// including the newline, the header kind, and for `m` records the
/// minute and the body's source field.
#[derive(Debug)]
struct SegmentRecord {
    end: u64,
    kind: char,
    minute: Option<u64>,
    source: Option<String>,
}

/// Parses every whole line of a segment; the caller checks the
/// trailing newline first.
fn segment_records(path: &Path) -> Vec<SegmentRecord> {
    let bytes = fs::read(path).expect("the segment reads");
    let mut records = Vec::new();
    let mut start = 0usize;
    for (offset, byte) in bytes.iter().enumerate() {
        if *byte != b'\n' {
            continue;
        }
        let line = &bytes[start..offset];
        let mut fields = line.splitn(3, |byte| *byte == b' ');
        let kind = fields
            .next()
            .and_then(|token| token.first().copied())
            .map(char::from)
            .unwrap_or('?');
        let minute = fields
            .next()
            .and_then(|token| std::str::from_utf8(token).ok())
            .and_then(|token| token.parse::<u64>().ok());
        let source = if kind == 'm' {
            fields
                .next()
                .and_then(|body| serde_json::from_slice::<Value>(body).ok())
                .and_then(|body| body["source"].as_str().map(str::to_owned))
        } else {
            None
        };
        records.push(SegmentRecord {
            end: offset as u64 + 1,
            kind,
            minute,
            source,
        });
        start = offset + 1;
    }
    records
}

fn segment_bytes(path: &Path) -> u64 {
    fs::symlink_metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

/// Waits for a minute record at or after `from_minute` in one partition;
/// returns the minute and its segment path.
fn wait_minute_record(
    root: &Path,
    partition: &str,
    from_minute: u64,
    deadline: Duration,
) -> Option<(u64, PathBuf)> {
    let dir = root.join(partition);
    let end = Instant::now() + deadline;
    while Instant::now() < end {
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(text) = fs::read_to_string(&path) else {
                    continue;
                };
                let mut best = None;
                for line in text.lines() {
                    let Some(rest) = line.strip_prefix("m ") else {
                        continue;
                    };
                    let Some(minute) = rest
                        .split(' ')
                        .next()
                        .and_then(|token| token.parse::<u64>().ok())
                    else {
                        continue;
                    };
                    if minute >= from_minute {
                        best = Some(match best {
                            Some((seen, _)) if seen >= minute => (seen, path.clone()),
                            _ => (minute, path.clone()),
                        });
                    }
                }
                if let Some(found) = best {
                    return Some(found);
                }
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    None
}

/// Sums a peer wire log into per-direction bytes and frames.
fn wire_sums(path: &Path) -> (u64, u64, u64, u64) {
    let text = fs::read_to_string(path).expect("the peer wire log exists");
    let mut sums = [0u64; 4];
    for line in text.lines() {
        let parts: Vec<&str> = line.split(' ').collect();
        assert_eq!(parts.len(), 3, "wire line {line:?}");
        let (bytes, frames) = (
            parts[1].parse::<u64>().expect("wire bytes"),
            parts[2].parse::<u64>().expect("wire frames"),
        );
        let slot = match parts[0] {
            "in" => 0,
            "out" => 2,
            other => panic!("wire direction {other:?}"),
        };
        sums[slot] += bytes;
        sums[slot + 1] += frames;
    }
    (sums[0], sums[1], sums[2], sums[3])
}

/// The `out` bytes of newline-terminated transfers only; the oversize
/// payload logs zero frames and must not dilute the framed bound.
fn wire_out_framed_bytes(path: &Path) -> u64 {
    let text = fs::read_to_string(path).expect("the peer wire log exists");
    text.lines()
        .filter_map(|line| {
            let mut parts = line.split(' ');
            let direction = parts.next()?;
            let bytes = parts.next()?.parse::<u64>().ok()?;
            let frames = parts.next()?.parse::<u64>().ok()?;
            (direction == "out" && frames == 1).then_some(bytes)
        })
        .sum()
}

/// The `peer` fixture binary, for the second source a scenario defines.
fn peer_command() -> String {
    Path::new(env!("CARGO_BIN_EXE_acporter"))
        .with_file_name("acp_peer")
        .to_string_lossy()
        .into_owned()
}

/// Polls until the worker row whose label ends with `suffix` satisfies
/// `condition`, then returns a clone of that row.
fn settled_row(client: &mut Client, suffix: &str, condition: impl Fn(&Value) -> bool) -> Value {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let snap = snapshot_of(client, None);
        if let Some(row) = snap["workers"].as_array().and_then(|rows| {
            rows.iter()
                .find(|row| {
                    row["label"]
                        .as_str()
                        .is_some_and(|key| key.ends_with(suffix))
                })
                .cloned()
        }) && condition(&row)
        {
            return row;
        }
        assert!(Instant::now() < end, "the {suffix} row never settled");
        thread::sleep(Duration::from_millis(50));
    }
}

/// A scripted OTLP collector: every request head and body is recorded.
struct FakeCollector {
    _listener: Arc<TcpListener>,
    port: u16,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    heads: Arc<Mutex<Vec<String>>>,
}

fn fake_collector(statuses: &[u16]) -> FakeCollector {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake collector binds");
    let port = listener
        .local_addr()
        .expect("the fake collector port")
        .port();
    let listener = Arc::new(listener);
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let heads = Arc::new(Mutex::new(Vec::new()));
    {
        let listener = Arc::clone(&listener);
        let bodies = Arc::clone(&bodies);
        let heads = Arc::clone(&heads);
        let statuses: Vec<u16> = statuses.to_vec();
        thread::spawn(move || {
            let mut served = 0usize;
            loop {
                if Arc::strong_count(&listener) == 1 {
                    break;
                }
                let Ok((mut stream, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                };
                let head = read_http_head(&mut stream);
                let body = read_http_body(&mut stream, &head);
                heads.lock().expect("the heads lock").push(head);
                bodies.lock().expect("the bodies lock").push(body);
                let status = statuses[served % statuses.len()];
                served += 1;
                let answer = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(answer.as_bytes());
            }
        });
    }
    FakeCollector {
        _listener: listener,
        port,
        bodies,
        heads,
    }
}

fn read_http_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).is_err() {
            break;
        }
        head.push(byte[0]);
        if head.len() > 16384 {
            break;
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

fn read_http_body(stream: &mut TcpStream, head: &str) -> Vec<u8> {
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    if stream.read_exact(&mut body).is_err() {
        body.clear();
    }
    body
}

/// A loopback port that is free right now.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("a probe listener binds")
        .local_addr()
        .expect("the probe port")
        .port()
}

/// An observation stream reader that stops on demand and returns what it saw.
struct StreamObserver {
    frames: thread::JoinHandle<Vec<Value>>,
    stop: Arc<AtomicBool>,
}

fn observe_stream(daemon: &Daemon, cwd: Option<&Path>, deadline: Duration) -> StreamObserver {
    let mut client = raw_client(daemon);
    let mut frame = observe(cwd);
    frame["id"] = json!(1);
    client.send_raw(format!("{frame}\n").as_bytes());
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&stop);
    let frames = thread::spawn(move || {
        let end = Instant::now() + deadline;
        let mut seen = Vec::new();
        while !stopped.load(Ordering::SeqCst) && Instant::now() < end {
            match client.read_line(Duration::from_millis(500)) {
                Some(line) => {
                    if let Ok(value) = serde_json::from_str::<Value>(&line)
                        && value.get("observation").is_some()
                    {
                        seen.push(value["observation"].clone());
                    }
                }
                None => continue,
            }
        }
        seen
    });
    StreamObserver { frames, stop }
}

impl StreamObserver {
    fn stop(self) -> Vec<Value> {
        self.stop.store(true, Ordering::SeqCst);
        self.frames.join().expect("the stream reader ends")
    }
}

fn observation_kinds(frames: &[Value]) -> Vec<String> {
    frames
        .iter()
        .filter_map(|frame| frame["kind"].as_str().map(str::to_owned))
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

/// The identity attribute keys an OTLP body must never carry. Protobuf
/// encodes every attribute key as one length-delimited string field, so a
/// key appears as `0x0a <len> <bytes>`; matching that exact shape keeps
/// legitimate values such as the `worker_error` outcome out of the check.
fn otlp_identity_attribute_hits(body: &[u8]) -> Vec<&'static str> {
    let forbidden: [(&[u8], &str); 4] = [
        (b"agent", "agent"),
        (b"controller", "controller"),
        (b"worker", "worker"),
        (b"workspace", "workspace"),
    ];
    let mut hits = Vec::new();
    for (key, name) in forbidden {
        let mut pattern = Vec::with_capacity(key.len() + 2);
        pattern.push(0x0a);
        pattern.push(key.len() as u8);
        pattern.extend_from_slice(key);
        if body.windows(pattern.len()).any(|window| window == pattern) {
            hits.push(name);
        }
    }
    hits
}

/// The turn-telemetry wire keys no exported body may carry.
const TURN_TELEMETRY_KEYS: [&str; 9] = [
    "turnTelemetry",
    "spawnMs",
    "firstUpdateMs",
    "turnMs",
    "cpuUsec",
    "memoryBytes",
    "usageSource",
    "contextUsed",
    "contextSize",
];

/// The turn-telemetry keys an exported body must never carry, in any
/// string member; protobuf encodes every string as one length-delimited
/// field, so a key appears as `0x0a <len> <bytes>`, the same shape the
/// identity check matches.
fn otlp_turn_telemetry_hits(body: &[u8]) -> Vec<&'static str> {
    let mut hits = Vec::new();
    for key in TURN_TELEMETRY_KEYS {
        let mut pattern = Vec::with_capacity(key.len() + 2);
        pattern.push(0x0a);
        pattern.push(key.len() as u8);
        pattern.extend_from_slice(key.as_bytes());
        if body.windows(pattern.len()).any(|window| window == pattern) {
            hits.push(key);
        }
    }
    hits
}

/// The native workspace label members of one operator reply: the only
/// positions the wire format allows to carry the filesystem-derived
/// bounded label.
fn native_workspace_labels(value: &Value) -> Vec<&Value> {
    let mut entries: Vec<Option<&Value>> = vec![value.get("scope"), value.get("workspace")];
    for worker in value
        .get("workers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(Some(worker));
    }
    for workspace in value
        .get("workspaces")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(Some(workspace));
    }
    for finding in value
        .get("findings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(Some(finding));
    }
    entries
        .into_iter()
        .filter_map(|entry| entry.and_then(|object| object.get("label")))
        .collect()
}

/// Direct suffix scan of one operator reply: every suffix occurrence in
/// the raw bytes must sit inside a native workspace label member that
/// carries exactly the bounded projection, and no other label may carry
/// the suffix at all.
fn suffix_outside_native_labels(
    what: &str,
    text: &str,
    value: &Value,
    bounded_label: &str,
    suffix_needles: &[String],
    offenders: &mut Vec<String>,
) {
    for needle in suffix_needles {
        let raw = text.matches(needle.as_str()).count();
        let mut allowed = 0usize;
        for label in native_workspace_labels(value) {
            let Some(label) = label.as_str() else {
                continue;
            };
            if !label.contains(needle.as_str()) {
                continue;
            }
            if label == bounded_label {
                allowed += label.matches(needle.as_str()).count();
            } else {
                offenders.push(format!(
                    "{what}: a native workspace label is not the bounded projection: {label}"
                ));
            }
        }
        if raw > allowed {
            offenders.push(format!(
                "{what}: {raw} raw suffix hits beyond {allowed} bounded-label hits"
            ));
        }
    }
}

/// Analyst label opacity: every native label position of an analyst
/// projection holds only the opaque `ws-` stand-in, the `*` sentinel or
/// null, never filesystem-derived text.
fn analyst_label_offenders(value: &Value) -> Vec<String> {
    let opaque = |label: &Value| match label.as_str() {
        Some(label) => {
            let stand_in = label.starts_with("ws-")
                && label.len() <= 19
                && label[3..]
                    .chars()
                    .all(|character| character.is_ascii_hexdigit());
            !(label == "*" || stand_in)
        }
        None => !label.is_null(),
    };
    let mut offenders = Vec::new();
    let mut entries: Vec<(&str, Option<&Value>)> = vec![
        ("scope", value.get("scope")),
        ("workspace", value.get("workspace")),
    ];
    for worker in value
        .get("workers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(("workers", Some(worker)));
    }
    for workspace in value
        .get("workspaces")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(("workspaces", Some(workspace)));
    }
    for finding in value
        .get("findings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        entries.push(("findings", Some(finding)));
    }
    for (what, entry) in entries {
        let Some(label) = entry.and_then(|object| object.get("label")) else {
            continue;
        };
        if opaque(label) {
            offenders.push(format!("{what}: an analyst label is not opaque: {label}"));
        }
    }
    offenders
}

fn walk_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk_files(&path, out);
        } else {
            out.push(path);
        }
    }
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

/// Instrumented traffic run: spawn, claim, send, close on one raw
/// connection, with the wire log and client-side counts as the instruments.
struct RunInstruments {
    ipc_in_bytes: u64,
    ipc_in_frames: u64,
    ipc_out_bytes: u64,
    ipc_out_frames: u64,
}

const WORKLOAD_IDS: [u64; 4] = [1, 2, 3, 99];

fn counts_as_out(meter: &mut RunInstruments, frame: &Value, length: usize) {
    if WORKLOAD_IDS.contains(&frame["id"].as_u64().unwrap_or(u64::MAX)) {
        meter.ipc_out_bytes += length as u64 + 1;
        meter.ipc_out_frames += 1;
    }
}

fn workload_toml(port: u16) -> String {
    format!(
        "[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:{port}/v1/metrics\"\ninterval_secs = 1\n"
    )
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

#[ignore]
#[test]
fn four_directional_counts_match_the_instruments_in_three_runs() {
    require_prerequisites();
    for label in ["A", "B", "C"] {
        run_traffic_instrument(label);
    }
}

fn run_traffic_instrument(label: &str) {
    let ws = private_dir();
    let runtime = private_dir();
    let wire = std::env::temp_dir().join(format!(
        "acporter-telemetry-wire-{}-{label}.log",
        std::process::id()
    ));
    let _ = fs::remove_file(&wire);
    let collector = if label == "B" {
        Some(fake_collector(&[200]))
    } else {
        None
    };
    // The endpoint must name the live collector port, so build the toml
    // after the collector exists.
    let extra = collector
        .as_ref()
        .map(|collector| workload_toml(collector.port))
        .unwrap_or_default();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_WIRE"],
        &[("ACP_PEER_WIRE", wire.to_string_lossy().as_ref())],
        &[],
        &[],
        Some(runtime.path()),
        &extra,
    );
    daemon.await_ready();
    let mut meter = RunInstruments {
        ipc_in_bytes: 0,
        ipc_in_frames: 0,
        ipc_out_bytes: 0,
        ipc_out_frames: 0,
    };
    let mut work = raw_client(&daemon);
    let observer = if label == "C" {
        Some(observe_stream(
            &daemon,
            Some(ws.path()),
            Duration::from_secs(90),
        ))
    } else {
        None
    };

    let spawn_line = raw_spawn(&mut work, ws.path(), "notify", 1);
    meter.ipc_in_bytes += spawn_line.len() as u64;
    meter.ipc_in_frames += 1;
    if label == "C" {
        let mut frame = snapshot(Some(ws.path()));
        frame["id"] = json!(4);
        work.send_raw(format!("{frame}\n").as_bytes());
    }
    let end = Instant::now() + Duration::from_secs(30);
    let handle = loop {
        let now = Instant::now();
        assert!(now < end, "the spawn reply never arrived");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame.get("observation").is_some() || frame["id"].as_u64() != Some(1) {
            continue;
        }
        if frame.get("session").is_some() {
            continue;
        }
        if frame.get("update").is_some() {
            continue;
        }
        assert!(frame.get("ok").is_some(), "the spawn failed: {frame}");
        break frame["ok"]["handle"]
            .as_str()
            .expect("the handle")
            .to_owned();
    };

    let mut claim = support::claim(ws.path(), &handle);
    claim["id"] = json!(99);
    let claim_line = format!("{claim}\n");
    work.send_raw(claim_line.as_bytes());
    meter.ipc_in_bytes += claim_line.len() as u64;
    meter.ipc_in_frames += 1;
    let (line, frame) = frame_line_of(&mut work, CALL);
    counts_as_out(&mut meter, &frame, line.len());
    assert!(frame.get("ok").is_some(), "the claim failed: {frame}");

    if label == "C" {
        let mut frame = snapshot(Some(ws.path()));
        frame["id"] = json!(5);
        work.send_raw(format!("{frame}\n").as_bytes());
    }
    let send_line = {
        let mut frame = send(ws.path(), &handle, "split");
        frame["id"] = json!(2);
        let line = format!("{frame}\n");
        work.send_raw(line.as_bytes());
        line
    };
    meter.ipc_in_bytes += send_line.len() as u64;
    meter.ipc_in_frames += 1;
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let now = Instant::now();
        assert!(now < end, "the split turn never finished");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame["id"].as_u64() == Some(2) && frame.get("update").is_none() {
            assert!(frame.get("ok").is_some(), "the split turn failed: {frame}");
            break;
        }
    }
    if label == "C" {
        for id in [6, 7] {
            let mut frame = snapshot(Some(ws.path()));
            frame["id"] = json!(id);
            work.send_raw(format!("{frame}\n").as_bytes());
        }
        let mut frame = history(Some(ws.path()), None, None, None, None, Some(10));
        frame["id"] = json!(8);
        work.send_raw(format!("{frame}\n").as_bytes());
    }

    let close_line = {
        let mut frame = close(ws.path(), &handle);
        frame["id"] = json!(3);
        let line = format!("{frame}\n");
        work.send_raw(line.as_bytes());
        line
    };
    meter.ipc_in_bytes += close_line.len() as u64;
    meter.ipc_in_frames += 1;
    if label == "C" {
        let mut frame = snapshot(Some(ws.path()));
        frame["id"] = json!(9);
        work.send_raw(format!("{frame}\n").as_bytes());
    }
    let end = Instant::now() + CALL;
    loop {
        let now = Instant::now();
        assert!(now < end, "the close reply never arrived");
        let (line, frame) = frame_line_of(&mut work, end - now);
        counts_as_out(&mut meter, &frame, line.len());
        if frame["id"].as_u64() == Some(3) && frame.get("update").is_none() {
            break;
        }
    }

    let observations = observer.map(|observer| observer.stop()).unwrap_or_default();
    drop(work);

    let mut reader = daemon.client();
    let snap = snapshot_of(&mut reader, Some(ws.path()));
    let sums = wire_sums(&wire);
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["bytes"].as_u64(),
        Some(meter.ipc_in_bytes),
        "run {label}: ipc in bytes: snapshot {} vs client {}",
        snap["traffic"]["ipc"]["in"]["bytes"],
        meter.ipc_in_bytes,
    );
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["frames"].as_u64(),
        Some(meter.ipc_in_frames),
        "run {label}: ipc in frames"
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["bytes"].as_u64(),
        Some(meter.ipc_out_bytes),
        "run {label}: ipc out bytes"
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["frames"].as_u64(),
        Some(meter.ipc_out_frames),
        "run {label}: ipc out frames"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums.2),
        "run {label}: acp in bytes vs wire out"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["frames"].as_u64(),
        Some(sums.3),
        "run {label}: acp in frames vs wire out"
    );
    assert_eq!(
        snap["traffic"]["acp"]["out"]["bytes"].as_u64(),
        Some(sums.0),
        "run {label}: acp out bytes vs wire in"
    );
    assert_eq!(
        snap["traffic"]["acp"]["out"]["frames"].as_u64(),
        Some(sums.1),
        "run {label}: acp out frames vs wire in"
    );
    if label == "C" {
        let kinds = observation_kinds(&observations);
        for kind in [
            "worker_started",
            "worker_ready",
            "turn_started",
            "tool_call",
            "turn_ended",
            "worker_closed",
        ] {
            assert!(
                kinds.iter().any(|seen| seen == kind),
                "run C observer never delivered {kind}: {kinds:?}"
            );
        }
    }
    println!(
        "TELEMETRY_RECORD | traffic | {label} | ipc {} {} {} {} | acp {} {} {} {}",
        meter.ipc_in_bytes,
        meter.ipc_in_frames,
        meter.ipc_out_bytes,
        meter.ipc_out_frames,
        snap["traffic"]["acp"]["in"]["bytes"],
        snap["traffic"]["acp"]["in"]["frames"],
        snap["traffic"]["acp"]["out"]["bytes"],
        snap["traffic"]["acp"]["out"]["frames"],
    );
    let _ = fs::remove_file(&wire);
}

#[ignore]
#[test]
fn cold_readiness_partial_timing_and_split_frames() {
    require_prerequisites();
    let ws = private_dir();
    let wire = std::env::temp_dir().join(format!(
        "acporter-telemetry-wire-{}.log",
        std::process::id()
    ));
    let _ = fs::remove_file(&wire);
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_START_DELAY_MS", "ACP_PEER_WIRE"],
        &[
            ("ACP_PEER_START_DELAY_MS", "400"),
            ("ACP_PEER_WIRE", wire.to_string_lossy().as_ref()),
        ],
        &[],
        &[],
        Some(runtime.path()),
        "",
    );
    daemon.await_ready();
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "slow 50"), Duration::from_secs(30)));
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();
    let _ = ok_of(client.call(send(ws.path(), &handle, "split"), Duration::from_secs(30)));

    let snap = snapshot_of(&mut client, Some(ws.path()));
    let cold = &snap["histograms"]["cold"];
    assert_eq!(
        cold["count"].as_u64(),
        Some(1),
        "cold: {}",
        snap["histograms"]
    );
    assert!(
        cold["sumMs"].as_f64().is_some_and(|sum| sum >= 400.0),
        "cold sumMs {} is below the start delay",
        cold["sumMs"]
    );
    assert_eq!(snap["histograms"]["turn"]["count"].as_u64(), Some(2));
    assert_eq!(snap["histograms"]["firstAnswer"]["count"].as_u64(), Some(1));
    let sums = wire_sums(&wire);
    assert_eq!(snap["traffic"]["acp"]["in"]["bytes"].as_u64(), Some(sums.2));
    assert_eq!(
        snap["traffic"]["acp"]["in"]["frames"].as_u64(),
        Some(sums.3)
    );
    let _ = fs::remove_file(&wire);
}

#[ignore]
#[test]
fn snapshot_rows_and_observations_carry_the_agent() {
    require_prerequisites();
    let ws_role = private_dir();
    let ws_approved = private_dir();
    let ws_hidden = private_dir();
    let ws_raw = private_dir();
    let runtime = private_dir();
    let toml = "
[[agent]]
name = \"z-review-general\"
description = \"Reviews a change.\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"z-model-approved\"
description = \"Selects an approved display label.\"

[[agent.bind]]
source = \"peer\"
set = [{ id = \"role\", name = \"plan\" }, { id = \"model\", value = \"flash\" }]

[[agent]]
name = \"z-model-hidden\"
description = \"Selects an unapproved display label.\"

[[agent.bind]]
source = \"peer\"
set = [{ id = \"role\", name = \"plan\" }, { id = \"model\", value = \"/opt/models/x\" }]
";
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES", "ACP_PEER_MODELS"],
        &[
            ("ACP_PEER_ROLES", "plan"),
            (
                "ACP_PEER_MODELS",
                "Gemini 3.8 Flash=flash,Hidden Path=/opt/models/x",
            ),
        ],
        &[],
        &[],
        Some(runtime.path()),
        toml,
    );
    daemon.await_ready();
    let mut client = daemon.client();
    let observations = observe_stream(&daemon, None, Duration::from_secs(40));

    let role = ok_of(client.call(
        spawn_agent(ws_role.path(), "z-review-general", None, "notify"),
        CALL,
    ));
    assert_eq!(role["stopReason"], "end_turn", "{role}");
    let approved = ok_of(client.call(
        spawn_agent(ws_approved.path(), "z-model-approved", None, "notify"),
        CALL,
    ));
    assert_eq!(approved["stopReason"], "end_turn", "{approved}");
    let hidden = ok_of(client.call(
        spawn_agent(ws_hidden.path(), "z-model-hidden", None, "notify"),
        CALL,
    ));
    assert_eq!(hidden["stopReason"], "end_turn", "{hidden}");

    let listed = snapshot_of(&mut client, Some(ws_role.path()));
    let rows = listed["workers"].as_array().expect("the workers list");
    assert_eq!(rows.len(), 1, "{listed}");
    assert_eq!(rows[0]["agent"], json!("z-review-general"), "{listed}");
    assert_eq!(rows[0]["model"], Value::Null, "{listed}");

    let listed = snapshot_of(&mut client, Some(ws_approved.path()));
    let rows = listed["workers"].as_array().expect("the workers list");
    assert_eq!(rows.len(), 1, "{listed}");
    assert_eq!(rows[0]["agent"], json!("z-model-approved"), "{listed}");
    assert_eq!(rows[0]["model"], json!("Gemini 3.8 Flash"), "{listed}");

    let listed = snapshot_of(&mut client, Some(ws_hidden.path()));
    let rows = listed["workers"].as_array().expect("the workers list");
    assert_eq!(rows.len(), 1, "{listed}");
    assert_eq!(rows[0]["agent"], json!("z-model-hidden"), "{listed}");
    assert_eq!(rows[0]["model"], Value::Null, "{listed}");

    let raw = ok_of(client.call(spawn(ws_raw.path(), "peer", "notify"), CALL));
    assert_eq!(raw["stopReason"], "end_turn", "{raw}");
    let listed = snapshot_of(&mut client, Some(ws_raw.path()));
    let rows = listed["workers"].as_array().expect("the workers list");
    assert_eq!(rows.len(), 1, "{listed}");
    assert_eq!(rows[0]["agent"], Value::Null, "{listed}");
    assert_eq!(rows[0]["model"], Value::Null, "{listed}");

    let role_handle = role["handle"].as_str().expect("the handle").to_owned();
    let approved_handle = approved["handle"].as_str().expect("the handle").to_owned();
    let hidden_handle = hidden["handle"].as_str().expect("the handle").to_owned();
    let raw_handle = raw["handle"].as_str().expect("the handle").to_owned();
    ok_of(client.call(close(ws_role.path(), &role_handle), CALL));
    ok_of(client.call(close(ws_approved.path(), &approved_handle), CALL));
    ok_of(client.call(close(ws_hidden.path(), &hidden_handle), CALL));
    ok_of(client.call(close(ws_raw.path(), &raw_handle), CALL));
    let frames = observations.stop();
    let started: Vec<&Value> = frames
        .iter()
        .filter(|frame| frame["kind"] == json!("worker_started"))
        .collect();
    assert!(
        started
            .iter()
            .any(|frame| frame["agent"] == json!("z-review-general")),
        "the agent start names the agent: {started:?}"
    );
    assert!(
        started
            .iter()
            .any(|frame| frame["agent"] == json!("z-model-approved")),
        "the approved start names the agent: {started:?}"
    );
    assert!(
        started
            .iter()
            .any(|frame| frame["agent"] == json!("z-model-hidden")),
        "the hidden start names the agent: {started:?}"
    );
    assert!(
        started.iter().any(|frame| frame["agent"].is_null()),
        "the raw start leaves the agent null: {started:?}"
    );
}

#[ignore]
#[test]
fn partial_ipc_and_acp_frames_count_bytes_only() {
    require_prerequisites();
    let ws = private_dir();
    let wire = std::env::temp_dir().join(format!(
        "acporter-telemetry-wire-{}.log",
        std::process::id()
    ));
    let _ = fs::remove_file(&wire);
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_WIRE"],
        &[("ACP_PEER_WIRE", wire.to_string_lossy().as_ref())],
        &[],
        &[],
        Some(runtime.path()),
        "",
    );
    daemon.await_ready();

    // One complete status frame written in three pieces: one in frame.
    let mut whole = raw_client(&daemon);
    let mut frame = support::status(ws.path());
    frame["id"] = json!(11);
    let line = format!("{frame}\n");
    let (head, rest) = line.split_at(line.len() / 3);
    let (middle, tail) = rest.split_at(rest.len() / 2);
    for piece in [head, middle, tail] {
        whole.send_raw(piece.as_bytes());
        thread::sleep(Duration::from_millis(10));
    }
    let end = Instant::now() + CALL;
    loop {
        let now = Instant::now();
        assert!(now < end, "the status reply never arrived");
        let (_, frame) = frame_line_of(&mut whole, end - now);
        if frame["id"].as_u64() == Some(11) && frame.get("update").is_none() {
            break;
        }
    }
    let mut reader = daemon.client();
    let snap = snapshot_of(&mut reader, Some(ws.path()));
    assert_eq!(snap["traffic"]["ipc"]["in"]["frames"].as_u64(), Some(1));
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["bytes"].as_u64(),
        Some(line.len() as u64)
    );

    // Half of a status frame, then EOF: bytes grow, frames do not.
    let daemon_before = snapshot_of(&mut reader, None)["traffic"]["ipc"]["in"].clone();
    let mut half = IpcStream::connect(&daemon.socket).expect("the socket accepts a client");
    let mut hello_frame = hello();
    hello_frame["versions"] = json!([1]);
    half.write_all(format!("{hello_frame}\n").as_bytes()).ok();
    let mut buffer = vec![0u8; 4096];
    let _ = std::io::Read::read(&mut half, &mut buffer);
    let mut frame = support::status(ws.path());
    frame["id"] = json!(12);
    let line = format!("{frame}\n");
    let piece = &line.as_bytes()[..line.len() / 2];
    half.write_all(piece).expect("the half frame is written");
    half.shutdown(std::net::Shutdown::Write)
        .expect("the write half closes");
    while std::io::Read::read(&mut half, &mut buffer).unwrap_or(0) > 0 {}
    drop(half);
    let daemon_after = snapshot_of(&mut reader, None)["traffic"]["ipc"]["in"].clone();
    assert_eq!(
        daemon_after["bytes"].as_u64().unwrap_or(0) - daemon_before["bytes"].as_u64().unwrap_or(0),
        piece.len() as u64,
        "the daemon counted the partial bytes"
    );
    assert_eq!(
        daemon_after["frames"].as_u64().unwrap_or(0),
        daemon_before["frames"].as_u64().unwrap_or(0),
        "a partial frame must not count a frame"
    );

    // An oversize payload: the turn ends in an error, the payload counts
    // bytes without frames.
    let mut over = raw_client(&daemon);
    let spawn_line = raw_spawn(&mut over, ws.path(), "oversize", 1);
    drop(spawn_line);
    let terminal = terminal_of(&mut over, 1, Duration::from_secs(30));
    assert!(
        terminal.get("error").is_some(),
        "oversize must end in an error: {terminal}"
    );
    drop(over);

    let snap = snapshot_of(&mut reader, Some(ws.path()));
    let sums = wire_sums(&wire);
    assert_eq!(
        snap["traffic"]["acp"]["in"]["frames"].as_u64(),
        Some(sums.3),
        "acp in frames vs framed wire out lines"
    );
    let framed_out = wire_out_framed_bytes(&wire);
    let b = snap["traffic"]["acp"]["in"]["bytes"]
        .as_u64()
        .unwrap_or(0)
        .saturating_sub(framed_out);
    assert!(
        (MAX_FRAME as u64 - 8191..=MAX_FRAME as u64).contains(&b),
        "unframed oversize bytes {b} outside the frame bound"
    );
    let _ = fs::remove_file(&wire);
}

#[ignore]
#[test]
fn permission_wait_is_visible_while_unattended() {
    require_prerequisites();
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut a = raw_client(&daemon);
    raw_spawn(&mut a, ws.path(), "permission", 1);
    let permission = permission_of(&mut a, 1);

    let mut reader = daemon.client();
    let mut snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            snap = snapshot_of(&mut reader, Some(ws.path()));
            snap["workers"].as_array().is_some_and(|workers| {
                workers.iter().any(|worker| {
                    worker["permissionWaitMs"].is_u64()
                        && worker["state"] == "busy"
                        && worker["turnAgeMs"].as_u64().is_some_and(|turn| {
                            turn >= worker["permissionWaitMs"].as_u64().unwrap_or(0)
                        })
                        && worker["resources"]["state"] == "ok"
                        && worker["resources"]["ageMs"].is_u64()
                })
            })
        }),
        "no busy worker with a permission wait appeared: {snap}"
    );

    let action = permission["action"]
        .as_str()
        .expect("the action")
        .to_owned();
    a.send_raw(format!("{}\n", decision(1, &action, Some("allow"))).as_bytes());
    let terminal = terminal_of(&mut a, 1, Duration::from_secs(10));
    assert_eq!(terminal["ok"]["stopReason"], "end_turn");

    let snap = snapshot_of(&mut reader, Some(ws.path()));
    let waiting = snap["workers"].as_array().is_some_and(|workers| {
        workers
            .iter()
            .any(|worker| worker["permissionWaitMs"].is_u64())
    });
    assert!(!waiting, "a permission wait survived the decision: {snap}");
    assert_eq!(
        snap["histograms"]["permission"]["count"].as_u64(),
        Some(1),
        "permission histogram: {}",
        snap["histograms"]
    );
}

#[ignore]
#[test]
fn mixed_connection_counts_only_the_turn() {
    require_prerequisites();
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut mixed = raw_client(&daemon);
    let mut observe_frame = observe(Some(ws.path()));
    observe_frame["id"] = json!(1);
    mixed.send_raw(format!("{observe_frame}\n").as_bytes());

    let spawn_frame = json!({
        "id": 2, "op": "spawn", "cwd": ws.path().to_string_lossy(),
        "source": "peer", "prompt": "notify",
    });
    let spawn_line = format!("{spawn_frame}\n");
    mixed.send_raw(spawn_line.as_bytes());
    for id in [3, 4, 5] {
        let mut frame = snapshot(Some(ws.path()));
        frame["id"] = json!(id);
        mixed.send_raw(format!("{frame}\n").as_bytes());
    }
    let mut frame = history(Some(ws.path()), None, None, None, None, Some(10));
    frame["id"] = json!(6);
    mixed.send_raw(format!("{frame}\n").as_bytes());

    let mut out_bytes = 0u64;
    let mut out_frames = 0u64;
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let now = Instant::now();
        assert!(now < end, "the spawn terminal never arrived");
        let (line, frame) = frame_line_of(&mut mixed, end - now);
        if frame.get("observation").is_some() {
            continue;
        }
        if frame["id"].as_u64() == Some(2) {
            out_bytes += line.len() as u64 + 1;
            out_frames += 1;
            if frame.get("session").is_some() {
                continue;
            }
            if frame.get("update").is_none() {
                assert!(frame.get("ok").is_some(), "the spawn failed: {frame}");
                break;
            }
        }
    }
    drop(mixed);

    let mut reader = daemon.client();
    let snap = snapshot_of(&mut reader, Some(ws.path()));
    assert_eq!(snap["traffic"]["ipc"]["in"]["frames"].as_u64(), Some(1));
    assert_eq!(
        snap["traffic"]["ipc"]["in"]["bytes"].as_u64(),
        Some(spawn_line.len() as u64)
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["frames"].as_u64(),
        Some(out_frames)
    );
    assert_eq!(
        snap["traffic"]["ipc"]["out"]["bytes"].as_u64(),
        Some(out_bytes)
    );
}

#[ignore]
#[test]
fn model_publication_follows_the_local_allowlist() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("ws-ok");
    let b = base.path().join("ws-off");
    fs::create_dir(&a).expect("workspace a is created");
    fs::create_dir(&b).expect("workspace b is created");
    let daemon = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[(
            "ACP_PEER_META_MODELS",
            "Gemini 3.8 Flash=gemini-3-8-flash,secret/model=q",
        )],
        &[],
    );
    let mut client = daemon.client();
    let approved = {
        let mut frame = spawn(&a, "peer", "notify");
        frame["role"] = json!("Gemini 3.8 Flash");
        ok_of(client.call(frame, Duration::from_secs(30)))
    };
    assert!(
        approved.get("handle").is_some(),
        "approved spawn result: {approved}"
    );
    let unapproved = {
        let mut frame = spawn(&b, "peer", "notify");
        frame["role"] = json!("secret/model");
        ok_of(client.call(frame, Duration::from_secs(30)))
    };
    assert!(
        unapproved.get("handle").is_some(),
        "confirmed but unapproved spawn result: {unapproved}"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let snap = loop {
        let snap = snapshot_of(&mut client, None);
        let settled = snap["workers"].as_array().is_some_and(|rows| {
            rows.len() == 2 && rows.iter().all(|row| row["state"] == json!("idle"))
        });
        if settled || Instant::now() >= deadline {
            break snap;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let rows = snap["workers"].as_array().expect("snapshot workers");
    assert_eq!(rows.len(), 2, "both workers listed: {snap}");
    let row_of = |suffix: &str| {
        rows.iter()
            .find(|row| {
                row["label"]
                    .as_str()
                    .is_some_and(|key| key.ends_with(suffix))
            })
            .unwrap_or_else(|| panic!("the {suffix} worker row is listed: {snap}"))
    };
    assert_eq!(
        row_of("ws-ok")["model"],
        json!("Gemini 3.8 Flash"),
        "the approved multiword label publishes: {snap}"
    );
    assert_eq!(
        row_of("ws-off")["model"],
        Value::Null,
        "the confirmed unapproved path stays undisclosed: {snap}"
    );
    for row in [row_of("ws-ok"), row_of("ws-off")] {
        assert_ne!(
            row["controller"],
            json!("unknown"),
            "the display bucket must not leak into telemetry: {row}"
        );
        assert!(
            row["controller"].is_null() || row["controller"].is_string(),
            "structured controller attribution: {row}"
        );
        let uptime = row["uptimeMs"].as_u64().expect("a measured uptime");
        assert!(uptime < 120_000, "the uptime is measured millis: {row}");
        assert_eq!(
            row["turns"],
            json!(1),
            "the completed turn is counted: {row}"
        );
        let last = row["lastTurnMs"].as_u64().expect("a measured last turn");
        assert!(
            last < 30_000,
            "the last turn keeps its elapsed millis: {row}"
        );
        assert!(
            row["readOnly"].is_boolean(),
            "the measured read-only flag publishes: {row}"
        );
        let traffic = &row["traffic"]["acp"];
        assert!(
            traffic["in"]["bytes"].as_u64().unwrap_or(0) > 0
                && traffic["in"]["frames"].as_u64().unwrap_or(0) > 0,
            "inbound acp frames are counted per worker: {row}"
        );
        assert!(
            traffic["out"]["bytes"].as_u64().unwrap_or(0) > 0
                && traffic["out"]["frames"].as_u64().unwrap_or(0) > 0,
            "outbound acp frames are counted per worker: {row}"
        );
        assert!(
            row["tools"].is_object(),
            "the sparse tool counters stay per worker: {row}"
        );
        for slot in ["role", "provider", "effort", "mode"] {
            assert!(
                row[slot].is_null() || row[slot].is_string(),
                "identity slots stay null or approved labels: {row}"
            );
        }
    }
}

#[ignore]
#[test]
fn two_interleaved_workers_match_independent_wire_counts() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("ws-a");
    let b = base.path().join("ws-b");
    fs::create_dir(&a).expect("workspace a is created");
    fs::create_dir(&b).expect("workspace b is created");
    let wire_a = std::env::temp_dir().join(format!(
        "acporter-telemetry-wire-{}-a.log",
        std::process::id()
    ));
    let wire_b = std::env::temp_dir().join(format!(
        "acporter-telemetry-wire-{}-b.log",
        std::process::id()
    ));
    let _ = fs::remove_file(&wire_a);
    let _ = fs::remove_file(&wire_b);
    // A second peer-shaped source and one instrument agent per source: each
    // binding releases its own `ACP_PEER_WIRE` literal, so each live worker
    // owns an independent byte and frame instrument.
    let peer = peer_command();
    let controls = r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}]"#;
    let second = format!(
        "[sources.peer2]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_CONTROLS\"]\n\n[[agent]]\nname = \"wire-a\"\ndescription = \"Wire instrument a\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nenv = {{ ACP_PEER_WIRE = {wire_a:?} }}\n\n[[agent]]\nname = \"wire-b\"\ndescription = \"Wire instrument b\"\n\n[[agent.bind]]\nsource = \"peer2\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\nenv = {{ ACP_PEER_WIRE = {wire_b:?} }}\n"
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_CONTROLS"],
        &[("ACP_PEER_CONTROLS", controls)],
        &[],
        &[],
        Some(runtime.path()),
        &second,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    // The workers alternate turns on one daemon: spawn, spawn, send, send.
    let spawned_a = ok_of(client.call(spawn_agent(&a, "wire-a", None, "notify"), CALL));
    let spawned_b = ok_of(client.call(spawn_agent(&b, "wire-b", None, "silent"), CALL));
    let handle_a = spawned_a["handle"]
        .as_str()
        .expect("the a handle")
        .to_owned();
    let handle_b = spawned_b["handle"]
        .as_str()
        .expect("the b handle")
        .to_owned();
    ok_of(client.call(send(&a, &handle_a, "notify"), CALL));
    ok_of(client.call(send(&b, &handle_b, "silent"), CALL));

    let deadline = Instant::now() + Duration::from_secs(10);
    let snap = loop {
        let snap = snapshot_of(&mut client, None);
        let settled = snap["workers"].as_array().is_some_and(|rows| {
            rows.len() == 2
                && rows
                    .iter()
                    .all(|row| row["state"] == json!("idle") && row["turns"].as_u64() == Some(2))
        });
        if settled || Instant::now() >= deadline {
            break snap;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let sums_a = wire_sums(&wire_a);
    let sums_b = wire_sums(&wire_b);
    assert_ne!(
        (sums_a.2, sums_a.3),
        (sums_b.2, sums_b.3),
        "the two wire profiles must differ or cross-assignment is undetectable"
    );
    // No oversize payload runs here, so every counted inbound byte is a
    // framed line: the per-worker frame counts stay within the framed bound.
    assert_eq!(
        wire_out_framed_bytes(&wire_a),
        sums_a.2,
        "worker a counts only framed outbound lines"
    );
    assert_eq!(
        wire_out_framed_bytes(&wire_b),
        sums_b.2,
        "worker b counts only framed outbound lines"
    );

    let rows = snap["workers"].as_array().expect("snapshot workers");
    assert_eq!(rows.len(), 2, "both workers listed: {snap}");
    fn row_of<'a>(rows: &'a [Value], suffix: &str) -> &'a Value {
        rows.iter()
            .find(|row| {
                row["label"]
                    .as_str()
                    .is_some_and(|key| key.ends_with(suffix))
            })
            .unwrap_or_else(|| panic!("the {suffix} worker row is listed"))
    }
    let row_a = row_of(rows, "ws-a");
    let row_b = row_of(rows, "ws-b");
    for (row, sums, label) in [(row_a, sums_a, "a"), (row_b, sums_b, "b")] {
        assert_eq!(
            row["traffic"]["acp"]["in"]["bytes"].as_u64(),
            Some(sums.2),
            "worker {label} inbound bytes match its own wire out"
        );
        assert_eq!(
            row["traffic"]["acp"]["in"]["frames"].as_u64(),
            Some(sums.3),
            "worker {label} inbound frames match its own wire out"
        );
        assert_eq!(
            row["traffic"]["acp"]["out"]["bytes"].as_u64(),
            Some(sums.0),
            "worker {label} outbound bytes match its own wire in"
        );
        assert_eq!(
            row["traffic"]["acp"]["out"]["frames"].as_u64(),
            Some(sums.1),
            "worker {label} outbound frames match its own wire in"
        );
    }

    // Scope isolation: a workspace scope lists only its worker with the
    // same exact counters, and the top-level totals follow the scope.
    let scoped_a = snapshot_of(&mut client, Some(&a));
    let rows_a = scoped_a["workers"].as_array().expect("scoped workers");
    assert_eq!(rows_a.len(), 1, "the a scope lists one worker: {scoped_a}");
    assert_eq!(
        row_of(rows_a, "ws-a")["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums_a.2),
        "the scoped row keeps its own inbound bytes"
    );
    assert_eq!(
        scoped_a["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums_a.2),
        "the a scope totals only worker a"
    );
    assert_eq!(
        scoped_a["traffic"]["acp"]["out"]["bytes"].as_u64(),
        Some(sums_a.0),
        "the a scope totals only worker a"
    );
    let scoped_b = snapshot_of(&mut client, Some(&b));
    assert_eq!(
        scoped_b["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums_b.2),
        "the b scope totals only worker b"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["bytes"].as_u64(),
        Some(sums_a.2 + sums_b.2),
        "the unscoped totals carry both workers"
    );
    assert_eq!(
        snap["traffic"]["acp"]["in"]["frames"].as_u64(),
        Some(sums_a.3 + sums_b.3),
        "the unscoped frame totals carry both workers"
    );
    assert_eq!(
        snap["traffic"]["acp"]["out"]["bytes"].as_u64(),
        Some(sums_a.0 + sums_b.0),
        "the unscoped totals carry both workers"
    );

    // Identity keys stay present even when unapproved: null is a value.
    for row in [row_a, row_b] {
        let map = row.as_object().expect("the row is an object");
        for slot in ["role", "provider", "effort", "mode"] {
            assert!(
                map.contains_key(slot),
                "the {slot} key is present even when null: {row}"
            );
            assert!(
                row[slot].is_null() || row[slot].is_string(),
                "the {slot} slot stays null or an approved label: {row}"
            );
        }
        assert_eq!(
            row["readOnly"],
            json!(false),
            "ordinary workers publish verified false: {row}"
        );
        assert_eq!(row["turns"], json!(2), "both terminal turns count: {row}");
        assert!(
            row["lastTurnMs"].as_u64().is_some_and(|ms| ms < 30_000),
            "the last turn keeps a measured duration: {row}"
        );
        assert!(row["tools"].is_object(), "tool counters stay sparse: {row}");
    }

    // The uptime clock advances between two settled reads.
    let was_a = row_a["uptimeMs"].as_u64().expect("a measured uptime");
    let was_b = row_b["uptimeMs"].as_u64().expect("a measured uptime");
    thread::sleep(Duration::from_millis(60));
    let later = snapshot_of(&mut client, None);
    let later_rows = later["workers"].as_array().expect("later workers");
    for (suffix, was) in [("ws-a", was_a), ("ws-b", was_b)] {
        let now = row_of(later_rows, suffix)["uptimeMs"]
            .as_u64()
            .expect("a later uptime");
        assert!(
            now > was,
            "the uptime of {suffix} advances between reads: {was} -> {now}"
        );
    }
    let _ = fs::remove_file(&wire_a);
    let _ = fs::remove_file(&wire_b);
}

#[ignore]
#[test]
fn one_worker_tracks_starting_readiness_fault_and_success() {
    require_prerequisites();
    let base = private_dir();
    let sealed = base.path().join("ws-sealed");
    let plain = base.path().join("ws-plain");
    fs::create_dir(&sealed).expect("workspace sealed is created");
    fs::create_dir(&plain).expect("workspace plain is created");
    // The qualified read-only bundle: the `codex` source key with the
    // exact `mode` Name selection the registry provenance requires, over
    // the same peer binary and the allowlisted fixture environment.
    let peer = peer_command();
    let sealed_agent = format!(
        "[sources.codex]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_START_DELAY_MS\", \"ACP_PEER_PROMPT_ERROR\", \"ACP_PEER_CONTROLS\"]\n\n[[agent]]\nname = \"sealed\"\ndescription = \"Verified read-only\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n"
    );
    let controls = r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}]"#;
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[
            "ACP_PEER_START_DELAY_MS",
            "ACP_PEER_PROMPT_ERROR",
            "ACP_PEER_CONTROLS",
        ],
        &[
            ("ACP_PEER_START_DELAY_MS", "4000"),
            ("ACP_PEER_PROMPT_ERROR", "-32000"),
            ("ACP_PEER_CONTROLS", controls),
        ],
        &[],
        &[],
        Some(runtime.path()),
        &sealed_agent,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    // An ordinary spawn publishes exactly false once verified ready.
    ok_of(client.call(spawn(&plain, "peer", "notify"), CALL));
    let row = settled_row(&mut client, "ws-plain", |row| row["state"] == json!("idle"));
    let map = row.as_object().expect("the row is an object");
    assert!(
        map.contains_key("readOnly"),
        "the readOnly key is present: {row}"
    );
    assert_eq!(
        row["readOnly"],
        json!(false),
        "an ordinary worker is exactly false: {row}"
    );
    for slot in ["role", "provider", "effort", "mode"] {
        assert!(map.contains_key(slot), "the {slot} key is present: {row}");
    }
    assert_eq!(
        row["turns"],
        json!(1),
        "the spawn prompt is one turn: {row}"
    );

    // The verified read-only agent holds its initialize, so the row is
    // observable between starting and readiness.
    let mut raw = raw_client(&daemon);
    let mut frame = spawn_agent(&sealed, "sealed", None, "notify");
    frame["id"] = json!(1);
    raw.send_raw(format!("{frame}\n").as_bytes());
    let deadline = Instant::now() + Duration::from_secs(9);
    let mut starting = None;
    while Instant::now() < deadline {
        let snap = snapshot_of(&mut client, None);
        if let Some(row) = snap["workers"].as_array().and_then(|rows| {
            rows.iter()
                .find(|row| {
                    row["label"]
                        .as_str()
                        .is_some_and(|key| key.ends_with("ws-sealed"))
                })
                .cloned()
        }) && row["state"] == json!("starting")
        {
            starting = Some(row);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let row = starting.expect("the starting row appears during the initialize delay");
    let map = row.as_object().expect("the row is an object");
    for slot in [
        "readOnly",
        "role",
        "provider",
        "effort",
        "mode",
        "lastTurnMs",
        "tools",
        "traffic",
        "uptimeMs",
    ] {
        assert!(
            map.contains_key(slot),
            "the {slot} key exists while starting: {row}"
        );
    }
    assert_eq!(
        row["readOnly"],
        Value::Null,
        "a starting worker is not yet read-only: {row}"
    );
    assert_eq!(
        row["turns"],
        json!(0),
        "no turn ends before readiness: {row}"
    );
    assert_eq!(
        row["lastTurnMs"],
        Value::Null,
        "no turn duration exists yet: {row}"
    );
    assert_eq!(row["tools"], json!({}), "tool counters start sparse: {row}");
    assert!(
        row["uptimeMs"].is_u64(),
        "the uptime is measured while starting: {row}"
    );
    let traffic = &row["traffic"]["acp"];
    for way in ["in", "out"] {
        for slot in ["bytes", "frames"] {
            assert!(
                traffic[way][slot].is_u64(),
                "starting traffic carries u64 counters: {row}"
            );
        }
    }

    // The session frame only announces the spawn; the terminal collector
    // reads through it to the reply.
    let reply = terminal_of(&mut raw, 1, Duration::from_secs(30));
    let handle = reply["ok"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();
    let row = settled_row(&mut client, "ws-sealed", |row| {
        row["state"] == json!("idle") && row["turns"].as_u64() == Some(1)
    });
    assert_eq!(
        row["readOnly"],
        json!(true),
        "the verified read-only agent is exactly true: {row}"
    );

    // A rejected prompt faults the turn, counts it, and keeps the worker.
    let fault = match client.call(send(&sealed, &handle, "fail"), CALL) {
        Reply::Err { code, message } => (code, message),
        other => panic!("the rejected prompt must fail: {other:?}"),
    };
    assert!(
        fault.1.contains("-32000"),
        "the fault carries the peer's rejection code: {fault:?}"
    );
    let row = settled_row(&mut client, "ws-sealed", |row| {
        row["state"] == json!("idle") && row["turns"].as_u64() == Some(2)
    });
    assert_eq!(
        row["lastOutcome"],
        json!("worker_error"),
        "the faulted turn is the latest outcome: {row}"
    );
    assert!(
        row["lastTurnMs"].as_u64().is_some_and(|ms| ms < 30_000),
        "the faulted turn keeps a measured duration: {row}"
    );
    assert_eq!(
        row["readOnly"],
        json!(true),
        "the worker survives the faulted turn: {row}"
    );

    // The next prompt succeeds on the same worker: the count reaches three
    // and the latest outcome flips.
    ok_of(client.call(send(&sealed, &handle, "notify"), CALL));
    let row = settled_row(&mut client, "ws-sealed", |row| {
        row["state"] == json!("idle") && row["turns"].as_u64() == Some(3)
    });
    assert_eq!(
        row["lastOutcome"],
        json!("end_turn"),
        "the successful turn is the latest outcome: {row}"
    );
    assert!(
        row["lastTurnMs"].as_u64().is_some_and(|ms| ms < 30_000),
        "the successful turn keeps a measured duration: {row}"
    );
    let plain_row = settled_row(&mut client, "ws-plain", |row| row["state"] == json!("idle"));
    assert_eq!(
        plain_row["turns"],
        json!(1),
        "the plain worker keeps its own turn count"
    );
}

#[ignore]
#[test]
fn snapshot_scopes_split_workspaces_and_report_samples() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("ws-a");
    let b = base.path().join("ws-b");
    fs::create_dir(&a).expect("workspace a is created");
    fs::create_dir(&b).expect("workspace b is created");
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let spawned_a = ok_of(client.call(spawn(&a, "peer", "slow 200"), Duration::from_secs(30)));
    let spawned_b = ok_of(client.call(spawn(&b, "peer", "slow 200"), Duration::from_secs(30)));
    let snap_a = snapshot_of(&mut client, Some(&a));
    let snap_b = snapshot_of(&mut client, Some(&b));
    let snap_all = snapshot_of(&mut client, None);
    for (snap, ws) in [(&snap_a, &a), (&snap_b, &b)] {
        let canonical = fs::canonicalize(ws).expect("the workspace canonicalizes");
        let expected = format!(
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
        );
        assert_eq!(
            snap["scope"]["label"],
            json!(expected),
            "scope label: {snap}"
        );
        assert_eq!(snap["scope"]["workspace"], json!(expected_key(ws)));
        assert_eq!(
            snap["workers"].as_array().map(Vec::len),
            Some(1),
            "workspace workers: {snap}"
        );
    }
    for (snap, _) in [(&snap_a, &a), (&snap_b, &b)] {
        let worker = snap["workers"]
            .as_array()
            .and_then(|rows| rows.first())
            .expect("the workspace worker is listed");
        assert_eq!(
            worker["workspace"], snap["scope"]["workspace"],
            "worker key: {snap}"
        );
    }
    assert_eq!(
        snap_all["workers"].as_array().map(Vec::len),
        Some(2),
        "daemon workers: {snap_all}"
    );
    let workers = snap_all["workers"]
        .as_array()
        .expect("the daemon workers are listed");
    let keys: std::collections::BTreeSet<&str> = workers
        .iter()
        .filter_map(|worker| worker["workspace"].as_str())
        .collect();
    assert_eq!(keys.len(), 2, "daemon workers carry both keys: {snap_all}");
    for (snap, _) in [(&snap_a, &a), (&snap_b, &b)] {
        let key = snap["scope"]["workspace"].as_str().expect("the scope key");
        let worker = workers
            .iter()
            .find(|worker| worker["workspace"].as_str() == Some(key))
            .expect("the worker pair is listed");
        assert_eq!(
            worker["label"], snap["scope"]["label"],
            "worker label: {snap_all}"
        );
    }
    let listed: Vec<&str> = snap_all["workspaces"]
        .as_array()
        .expect("the daemon workspaces are listed")
        .iter()
        .map(|entry| entry["key"].as_str().expect("the workspace key"))
        .collect();
    let mut expected: Vec<&str> = keys.into_iter().collect();
    expected.sort_unstable();
    for key in &expected {
        assert!(
            listed.contains(key),
            "daemon workspaces hold {key}: {snap_all}"
        );
    }
    assert!(
        listed.windows(2).all(|pair| pair[0] < pair[1]),
        "daemon workspaces sort by key: {snap_all}"
    );
    assert_eq!(
        snap_all["sources"],
        json!(["agy", "droid", "dsh", "omp", "peer"]),
        "daemon sources: {snap_all}"
    );
    assert_eq!(
        snap_a["sources"],
        json!(["agy", "droid", "dsh", "omp", "peer"]),
        "workspace sources: {snap_a}"
    );
    assert_eq!(
        snap_all["turns"]["completed"].as_u64(),
        Some(
            snap_a["turns"]["completed"].as_u64().unwrap_or(0)
                + snap_b["turns"]["completed"].as_u64().unwrap_or(0)
        )
    );
    assert!(
        wait_until(Duration::from_secs(20), || {
            let snap = snapshot_of(&mut client, None);
            snap["workers"].as_array().is_some_and(|workers| {
                workers.len() == 2
                    && workers.iter().all(|worker| {
                        worker["resources"]["cpuUtil"].is_number()
                            && worker["resources"]["memoryBytes"].as_u64().unwrap_or(0) > 0
                    })
            })
        }),
        "resource samples never appeared: {}",
        snapshot_of(&mut client, None)
    );
    let _ = ok_of(client.call(
        close(&a, spawned_a["handle"].as_str().expect("handle a")),
        CALL,
    ));
    let _ = ok_of(client.call(
        close(&b, spawned_b["handle"].as_str().expect("handle b")),
        CALL,
    ));
}

#[ignore]
#[test]
fn sequence_gap_reaches_a_stalled_subscriber() {
    require_prerequisites();
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut stalled = raw_client(&daemon);
    let mut frame = observe(Some(ws.path()));
    frame["id"] = json!(1);
    stalled.send_raw(format!("{frame}\n").as_bytes());

    let mut client = daemon.client();
    let spawned = ok_of(client.call(
        spawn(ws.path(), "peer", "tools 3000"),
        Duration::from_secs(60),
    ));
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();
    let mut closer = daemon.client();
    let _ = ok_of(closer.call(close(ws.path(), &handle), CALL));

    // The stall fills the daemon's socket buffer, so the stream thread
    // parks inside its write while the burst overflows the subscriber
    // queue. Reading again lets the parked write finish and drains the
    // backlog; the gap rides the next published observation, so a small
    // second turn follows the drain.
    let drain_deadline = Instant::now() + Duration::from_secs(15);
    let mut drained = 0usize;
    loop {
        let now = Instant::now();
        assert!(
            now < drain_deadline,
            "the stalled subscriber never drained: {drained} frames"
        );
        match stalled.read_line(Duration::from_millis(500)) {
            Some(line) => {
                if let Ok(frame) = serde_json::from_str::<Value>(&line)
                    && frame.get("observation").is_some()
                {
                    drained += 1;
                }
            }
            None if drained > 0 => break,
            None => {}
        }
    }

    let mut follower = daemon.client();
    let _ = ok_of(follower.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));

    let end = Instant::now() + Duration::from_secs(60);
    let mut gap = None;
    let mut after = None;
    while Instant::now() < end {
        let now = Instant::now();
        let Some(line) = stalled.read_line(end - now) else {
            continue;
        };
        let Ok(frame) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let Some(observation) = frame.get("observation") else {
            continue;
        };
        if observation["kind"] == "gap" {
            gap = Some(observation.clone());
            break;
        }
    }
    let gap = gap.unwrap_or_else(|| {
        panic!("no gap observation reached the stalled subscriber after {drained} frames")
    });
    assert!(
        gap["measure"]["lost"]
            .as_u64()
            .is_some_and(|lost| lost >= 1),
        "the gap reports no loss: {gap}"
    );
    let now = Instant::now();
    while now.elapsed() < Duration::from_secs(30) {
        let Some(line) = stalled.read_line(Duration::from_secs(1)) else {
            continue;
        };
        let Ok(frame) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let Some(observation) = frame.get("observation") else {
            continue;
        };
        if observation["kind"] == "gap" {
            continue;
        }
        after = Some(observation.clone());
        break;
    }
    let after = after.expect("no observation followed the gap");
    assert!(
        after["seq"].as_u64().unwrap_or(0) > gap["seq"].as_u64().unwrap_or(u64::MAX),
        "the observation after the gap does not continue the sequence: {gap} then {after}"
    );
    let mut reader = daemon.client();
    let snap = snapshot_of(&mut reader, Some(ws.path()));
    assert!(
        snap["coverage"]["lost"]
            .as_u64()
            .is_some_and(|lost| lost >= 1),
        "coverage lost is unset: {snap}"
    );
}

#[ignore]
#[test]
fn capacity_and_busy_rejections_are_counted() {
    require_prerequisites();
    let ws = private_dir();
    let daemon = Daemon::start(
        &["ACP_PEER_START_DELAY_MS"],
        &[("ACP_PEER_START_DELAY_MS", "1500")],
        &[],
    );
    let mut clients: Vec<Client> = (0..5).map(|_| raw_client(&daemon)).collect();
    for (index, client) in clients.iter_mut().enumerate() {
        let line = raw_spawn(client, ws.path(), "slow 600", (index + 1) as u64);
        assert!(!line.is_empty());
    }
    let mut capacity_errors = 0usize;
    let mut handle = None;
    let mut holder = 0usize;
    for (index, client) in clients.iter_mut().enumerate() {
        let frame = terminal_of(client, (index + 1) as u64, Duration::from_secs(30));
        if let Some(error) = frame.get("error") {
            assert_eq!(error["code"], "capacity", "unexpected refusal: {frame}");
            capacity_errors += 1;
        } else {
            holder = index;
            handle = Some(
                frame["ok"]["handle"]
                    .as_str()
                    .expect("the handle")
                    .to_owned(),
            );
        }
    }
    assert!(capacity_errors >= 1, "no spawn was refused for capacity");
    let handle = handle.expect("at least one spawn succeeded");

    let mut claim = support::claim(ws.path(), &handle);
    claim["id"] = json!(99);
    clients[holder].send_raw(format!("{claim}\n").as_bytes());
    let mut reader = daemon.client();
    assert!(
        wait_until(Duration::from_secs(15), || {
            matches!(
                reader.call(status_of(ws.path(), &handle), Duration::from_secs(2)),
                Reply::Ok(value) if value["sessions"][0]["state"] == "idle"
            )
        }),
        "the claimed session never became idle"
    );

    // Two concurrent sends race for the busy rejection; only the two
    // connections that wrote them owe a reply, the capacity-refused
    // connections stay silent.
    let rival = (holder + 1) % clients.len();
    let send_line = format!(
        "{}\n",
        json!({"id": 1, "op": "send", "cwd": ws.path().to_string_lossy(), "handle": handle, "prompt": "slow 300"})
    );
    clients[holder].send_raw(send_line.as_bytes());
    clients[rival].send_raw(send_line.as_bytes());
    let mut outcomes = Vec::new();
    for index in [holder, rival] {
        let client = &mut clients[index];
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let now = Instant::now();
            assert!(now < end, "a send reply never arrived");
            let (_, frame) = frame_line_of(client, end - now);
            if frame.get("observation").is_some() || frame["id"].as_u64().is_none_or(|id| id > 2) {
                continue;
            }
            if frame.get("update").is_some() {
                continue;
            }
            outcomes.push(frame);
            break;
        }
    }
    let busy = outcomes.iter().any(|frame| {
        frame
            .get("error")
            .is_some_and(|error| error["code"] == "busy")
    });
    let ok = outcomes.iter().any(|frame| frame.get("ok").is_some());
    assert!(busy, "no send was refused as busy: {outcomes:?}");
    assert!(ok, "no send completed: {outcomes:?}");

    let snap = snapshot_of(&mut reader, Some(ws.path()));
    assert!(
        snap["rejections"]["capacity"]
            .as_u64()
            .is_some_and(|count| count >= 1),
        "capacity rejection uncounted: {snap}"
    );
    assert!(
        snap["rejections"]["busy"]
            .as_u64()
            .is_some_and(|count| count >= 1),
        "busy rejection uncounted: {snap}"
    );
}

#[ignore]
#[test]
fn history_cursor_is_bound_to_scope_filter_and_instance() {
    require_prerequisites();
    let runtime = private_dir();
    let base = private_dir();
    let a = base.path().join("ws-a");
    let b = base.path().join("ws-b");
    fs::create_dir(&a).expect("workspace a is created");
    fs::create_dir(&b).expect("workspace b is created");

    // Bootstrap the keys through the daemon itself, then seed offline.
    let mut boot = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    boot.await_ready();
    let mut reader = boot.client();
    let key_a = snapshot_of(&mut reader, Some(&a))["scope"]["workspace"]
        .as_str()
        .expect("workspace a key")
        .to_owned();
    let key_b = snapshot_of(&mut reader, Some(&b))["scope"]["workspace"]
        .as_str()
        .expect("workspace b key")
        .to_owned();
    boot.stop();
    drop(boot);

    let now = now_minute();
    let root = ensure_telemetry_root(runtime.path());
    seed_minute_range(&root, "daemon", (now - 140)..=(now - 81), heartbeat_line);
    seed_segment(
        &root,
        "daemon",
        (now - 92) / 60,
        &[gap_line(now - 92, now - 89, "storage")],
    );
    for window in [(now - 140)..=(now - 131), (now - 120)..=(now - 111)] {
        seed_minute_range(&root, &partition_dir_name(Some(&key_a)), window, |minute| {
            minute_line(minute, Some("peer"), 3)
        });
    }
    for window in [(now - 105)..=(now - 96), (now - 120)..=(now - 111)] {
        seed_minute_range(&root, &partition_dir_name(Some(&key_a)), window, |minute| {
            minute_line(minute, Some("other"), 3)
        });
    }

    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    let first = history_of(
        &mut client,
        history(
            Some(&a),
            None,
            Some(now - 140),
            Some(now - 80),
            None,
            Some(30),
        ),
    )
    .expect("the first page answers");
    assert_eq!(first["workspace"]["key"], json!(key_a));
    assert_eq!(first["from"].as_u64(), Some(now - 110));
    assert_eq!(first["to"].as_u64(), Some(now - 80));
    let rows = page_rows(&first);
    // Pages read newest first.
    let mut expected: Vec<(u64, String)> = (now - 110..=now - 106)
        .map(|minute| (minute, "zero".to_string()))
        .chain((now - 105..=now - 96).map(|minute| (minute, "data".to_string())))
        .chain((now - 95..=now - 93).map(|minute| (minute, "zero".to_string())))
        .chain((now - 92..=now - 90).map(|minute| (minute, "gap".to_string())))
        .chain((now - 89..=now - 81).map(|minute| (minute, "zero".to_string())))
        .collect();
    expected.reverse();
    assert_eq!(rows, expected, "page 1 rows: {}", first["rows"]);
    for row in first["rows"].as_array().expect("rows") {
        if row["state"] == "data" {
            assert_eq!(row["turns"].as_u64(), Some(3), "page 1 data row: {row}");
            assert_eq!(
                row["source"],
                Value::Null,
                "merged rows hide the source: {row}"
            );
        }
        if row["state"] == "gap" {
            assert_eq!(row["reason"], json!("storage"), "page 1 gap: {row}");
        }
    }
    let cursor = first["cursor"]
        .as_str()
        .expect("page 1 issues a cursor")
        .to_owned();

    // The cursor is bound to its workspace.
    let (code, message) = history_of(
        &mut client,
        history(Some(&b), None, None, None, Some(&cursor), None),
    )
    .expect_err("a foreign workspace must not continue the cursor");
    assert_eq!(code, "foreign_cursor", "foreign cursor: {message}");

    // A foreign key must not continue the cursor. The binding is checked
    // while the token is live, so this runs before any page consumes it.
    let (code, _) = history_of(
        &mut client,
        keyed_history(Some(&key_b), None, None, None, Some(&cursor), None),
    )
    .expect_err("a foreign key must not continue the cursor");
    assert_eq!(code, "foreign_cursor");

    // The daemon scope must not continue a workspace cursor either.
    let (code, _) = history_of(
        &mut client,
        keyed_history(None, None, None, None, Some(&cursor), None),
    )
    .expect_err("the daemon scope must not continue the cursor");
    assert_eq!(code, "foreign_cursor");

    // The workspace key names the same partition without a path.
    let keyed = history_of(
        &mut client,
        keyed_history(
            Some(&key_a),
            None,
            Some(now - 140),
            Some(now - 80),
            None,
            Some(30),
        ),
    )
    .expect("the keyed page answers");
    assert_eq!(
        keyed["workspace"]["key"],
        json!(key_a),
        "keyed page: {keyed}"
    );
    assert_eq!(keyed["from"], first["from"], "keyed window: {keyed}");
    assert_eq!(keyed["to"], first["to"], "keyed window: {keyed}");
    assert_eq!(page_rows(&keyed), page_rows(&first), "keyed rows: {keyed}");

    // A different key is a different partition.
    let other = history_of(
        &mut client,
        keyed_history(
            Some(&key_b),
            None,
            Some(now - 140),
            Some(now - 80),
            None,
            Some(30),
        ),
    )
    .expect("the other keyed page answers");
    assert_eq!(
        other["workspace"]["key"],
        json!(key_b),
        "other key: {other}"
    );

    // An unknown key is refused.
    let (code, _) = history_of(
        &mut client,
        keyed_history(
            Some("0123456789abcdef0123456789abcdef"),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect_err("an unknown key must not answer");
    assert_eq!(code, "invalid_workspace");

    // Both selectors together are a grammar error that closes the wire.
    let mut raw = raw_client(&daemon);
    let both = json!({
        "id": 21,
        "op": "history",
        "cwd": a.to_string_lossy(),
        "workspace": key_a.clone(),
    });
    raw.send_raw(format!("{both}\n").as_bytes());
    let (line, reply) = frame_line_of(&mut raw, CALL);
    assert_eq!(reply["id"], Value::Null, "refusal id: {line}");
    assert_eq!(
        reply["error"]["code"],
        json!("invalid_request"),
        "refusal: {line}"
    );

    let second = history_of(
        &mut client,
        history(Some(&a), None, None, None, Some(&cursor), None),
    )
    .expect("the continuation page answers");
    let rows = page_rows(&second);
    let mut expected: Vec<(u64, String)> = (now - 140..=now - 131)
        .map(|minute| (minute, "data".to_string()))
        .chain((now - 130..=now - 121).map(|minute| (minute, "zero".to_string())))
        .chain((now - 120..=now - 111).map(|minute| (minute, "data".to_string())))
        .collect();
    expected.reverse();
    assert_eq!(rows, expected, "page 2 rows: {}", second["rows"]);
    for row in second["rows"].as_array().expect("rows") {
        if row["state"] == "data" {
            let minute = row["at"].as_u64().expect("row minute") / 60;
            let expected_turns = if (now - 120..=now - 111).contains(&minute) {
                6
            } else {
                3
            };
            assert_eq!(
                row["turns"].as_u64(),
                Some(expected_turns),
                "merged row: {row}"
            );
            assert_eq!(row["source"], Value::Null);
            assert_eq!(
                row["turn"]["count"].as_u64(),
                Some(expected_turns),
                "merged histogram: {row}"
            );
        }
    }
    assert!(second["cursor"].is_null(), "the last page issues no cursor");

    // The cursor continues under its workspace key.
    let keyed_cursor = keyed["cursor"]
        .as_str()
        .expect("the keyed page issues a cursor");
    let keyed_second = history_of(
        &mut client,
        keyed_history(Some(&key_a), None, None, None, Some(keyed_cursor), None),
    )
    .expect("the keyed continuation answers");
    assert_eq!(keyed_second["workspace"]["key"], json!(key_a));
    assert_eq!(
        page_rows(&keyed_second),
        page_rows(&second),
        "keyed continuation rows: {keyed_second}"
    );

    // The cursor is bound to its source filter.
    let filtered = history_of(
        &mut client,
        history(
            Some(&a),
            Some("other"),
            Some(now - 140),
            Some(now - 80),
            None,
            Some(30),
        ),
    )
    .expect("the filtered page answers");
    let rows = page_rows(&filtered);
    for (minute, state) in &rows {
        if *state == "data" {
            assert!(
                (now - 105..=now - 96).contains(minute),
                "the other filter surfaced foreign minutes: {minute} {state}"
            );
        }
    }
    assert!(
        rows.iter().any(|(_, state)| state == "data"),
        "the filtered page holds no data: {filtered}"
    );
    let filtered_cursor = filtered["cursor"].as_str().expect("a cursor").to_owned();
    let (code, _) = history_of(
        &mut client,
        history(
            Some(&a),
            Some("peer"),
            None,
            None,
            Some(&filtered_cursor),
            None,
        ),
    )
    .expect_err("a changed filter must not continue the cursor");
    assert_eq!(code, "foreign_cursor");
    let continued = history_of(
        &mut client,
        history(
            Some(&a),
            Some("other"),
            None,
            None,
            Some(&filtered_cursor),
            None,
        ),
    )
    .expect("the filtered continuation answers");
    let continued_rows = page_rows(&continued);
    let mut expected: Vec<(u64, String)> = (now - 140..=now - 121)
        .map(|minute| (minute, "zero".to_string()))
        .chain((now - 120..=now - 111).map(|minute| (minute, "data".to_string())))
        .collect();
    expected.reverse();
    assert_eq!(
        continued_rows, expected,
        "other-only continuation rows: {}",
        continued["rows"]
    );
    for row in continued["rows"].as_array().expect("rows") {
        if row["state"] == "data" {
            assert_eq!(row["turns"].as_u64(), Some(3), "other data row: {row}");
        }
    }

    let uncovered = history_of(
        &mut client,
        history(
            Some(&a),
            None,
            Some(now - 200),
            Some(now - 160),
            None,
            Some(60),
        ),
    )
    .expect("the uncovered page answers");
    for row in uncovered["rows"].as_array().expect("rows") {
        assert_eq!(
            row["state"],
            json!("gap"),
            "every uncovered row is a gap: {row}"
        );
        assert_eq!(row["reason"], json!("uncovered"));
    }

    // A cursor does not survive a daemon restart.
    daemon.stop();
    drop(daemon);
    let mut restarted = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    restarted.await_ready();
    let mut client = restarted.client();
    let (code, _) = history_of(
        &mut client,
        history(Some(&a), None, None, None, Some(&cursor), None),
    )
    .expect_err("a restarted daemon must not know the cursor");
    assert_eq!(code, "foreign_cursor");
}

fn page_rows(page: &Value) -> Vec<(u64, String)> {
    page["rows"]
        .as_array()
        .expect("the page carries rows")
        .iter()
        .map(|row| {
            (
                row["at"].as_u64().expect("row minute") / 60,
                row["state"].as_str().expect("row state").to_owned(),
            )
        })
        .collect()
}

#[ignore]
#[test]
fn history_cursor_expires_after_retention_prunes_its_page() {
    require_prerequisites();
    let runtime = private_dir();
    let base = private_dir();
    let a = base.path().join("ws-a");
    fs::create_dir(&a).expect("workspace a is created");
    let key = expected_key(&a);

    let h = now_unix() / HOUR;
    let root = ensure_telemetry_root(runtime.path());
    seed_minute_range(
        &root,
        "daemon",
        ((h - 2) * 60 + 30)..=((h - 2) * 60 + 59),
        heartbeat_line,
    );
    seed_minute_range(
        &root,
        "daemon",
        ((h - 1) * 60)..=((h - 1) * 60 + 29),
        heartbeat_line,
    );
    let ws_partition = partition_dir_name(Some(&key));
    for minute in [
        (h - 2) * 60 + 58,
        (h - 2) * 60 + 59,
        (h - 1) * 60,
        (h - 1) * 60 + 1,
    ] {
        seed_segment(
            &root,
            &ws_partition,
            minute / 60,
            &[minute_line(minute, Some("peer"), 1)],
        );
    }
    let pad = gap_line(0, 1, "uncovered");
    let pad_line = format!("{pad}\n");
    for partition in ["daemon", ws_partition.as_str()] {
        let path = root.join(partition).join(format!("seg-{}.jsonl", h - 2));
        let mut file = OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("the H-2 segment opens");
        while segment_bytes(&path) <= 16384 {
            file.write_all(pad_line.as_bytes())
                .expect("the pad line lands");
        }
    }

    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    let first = history_of(
        &mut client,
        history(
            Some(&a),
            None,
            Some((h - 2) * 60 + 30),
            Some((h - 1) * 60 + 30),
            None,
            Some(30),
        ),
    )
    .expect("the first page answers");
    assert_eq!(first["from"].as_u64(), Some((h - 1) * 60));
    let rows = page_rows(&first);
    assert_eq!(
        rows.len(),
        30,
        "page 1 covers half of hour H-1: {}",
        first["rows"]
    );
    assert_eq!(rows[0], ((h - 1) * 60 + 29, "zero".to_owned()));
    assert_eq!(rows[28], ((h - 1) * 60 + 1, "data".to_owned()));
    assert_eq!(rows[29], ((h - 1) * 60, "data".to_owned()));
    let cursor = first["cursor"]
        .as_str()
        .expect("page 1 issues a cursor")
        .to_owned();

    // Fill the retention budget so the smallest hour (H-2) is pruned.
    let s_h1 = hour_bytes(&root, h - 1);
    let sparse_len = RETENTION_BYTES.saturating_sub(s_h1).saturating_sub(16384);
    assert!(
        sparse_len > 16384,
        "the sparse segment would be too small: {sparse_len}"
    );
    seed_sparse_segment(
        &root.join("daemon").join(format!("seg-{h}.jsonl")),
        sparse_len,
        &gap_line(0, 1, "uncovered"),
    );

    assert!(
        wait_until(Duration::from_secs(80), || {
            hour_bytes(&root, h - 2) == 0 && hour_bytes(&root, h - 1) > 0
        }),
        "hour H-2 survived retention: H-2={} H-1={}",
        hour_bytes(&root, h - 2),
        hour_bytes(&root, h - 1),
    );

    let (code, message) = history_of(
        &mut client,
        history(Some(&a), None, None, None, Some(&cursor), None),
    )
    .expect_err("a pruned page must expire its cursor");
    assert_eq!(code, "expired_cursor", "expired cursor: {message}");
    let fresh = history_of(
        &mut client,
        history(
            Some(&a),
            None,
            Some((h - 1) * 60),
            Some((h - 1) * 60 + 30),
            None,
            Some(30),
        ),
    )
    .expect("a fresh query still answers");
    assert_eq!(page_rows(&fresh).len(), 30);
    daemon.stop();
}

#[ignore]
#[test]
fn restart_prunes_recovers_and_keeps_history_readable() {
    require_prerequisites();
    let runtime = private_dir();
    let ws = private_dir();
    let key = expected_key(ws.path());
    let now = now_minute();
    let root = ensure_telemetry_root(runtime.path());
    let partition = partition_dir_name(Some(&key));
    seed_segment(
        &root,
        &partition,
        (now - 5) / 60,
        &[
            heartbeat_line(now - 5),
            minute_line(now - 5, Some("peer"), 3),
        ],
    );

    let mut daemon_a = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon_a.await_ready();
    let mut client = daemon_a.client();
    let instance_a = snapshot_of(&mut client, Some(ws.path()))["instance"]
        .as_str()
        .expect("the instance")
        .to_owned();
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    let spawn_minute = now_minute();
    let (minute_m, segment_m) =
        wait_minute_record(&root, &partition, spawn_minute, Duration::from_secs(90))
            .expect("the workload minute record never appeared");
    daemon_a.stop();
    drop(daemon_a);

    // Cut ten bytes off the tail of the first record of the workload
    // minute. The minute keeps one record per label tuple, so it holds
    // several peer records; the cut drops the whole minute and leaves a
    // partial line for the recovery to mark.
    let pre_cut = segment_records(&segment_m);
    let minute_records: Vec<usize> = pre_cut
        .iter()
        .enumerate()
        .filter(|(_, record)| record.kind == 'm' && record.minute == Some(minute_m))
        .map(|(index, _)| index)
        .collect();
    assert!(
        minute_records
            .iter()
            .any(|index| pre_cut[*index].source.as_deref() == Some("peer")),
        "the queried minute {minute_m} holds no peer record: {segment_m:?}"
    );
    let cut_index = match minute_records.first() {
        Some(index) => *index,
        None => panic!("the queried minute {minute_m} holds no record: {segment_m:?}"),
    };
    let cut = pre_cut[cut_index].end - 11;
    let earlier_end = cut_index
        .checked_sub(1)
        .and_then(|index| pre_cut.get(index))
        .map(|record| record.end)
        .unwrap_or(0);
    assert!(cut > earlier_end, "the cut leaves ten record tail bytes");
    let surviving_minute_records = pre_cut[..cut_index]
        .iter()
        .filter(|record| record.kind == 'm' && record.minute == Some(minute_m))
        .count();
    let file = OpenOptions::new()
        .write(true)
        .open(&segment_m)
        .expect("the segment opens");
    file.set_len(cut).expect("the tail is cut");
    drop(file);

    // Over-budget and expired seeds for the restart prune.
    seed_segment(
        &root,
        "daemon",
        now / 60 - 15 * 24 - 1,
        &[gap_line(0, 1, "uncovered")],
    );
    let sparse_hour = now / 60 - 2;
    for fake in [
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    ] {
        let dir = root.join(partition_dir_name(Some(fake)));
        fs::create_dir_all(&dir).expect("the sparse partition is created");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("the sparse mode");
        seed_sparse_segment(
            &dir.join(format!("seg-{sparse_hour}.jsonl")),
            33 << 20,
            &gap_line(0, 1, "uncovered"),
        );
    }

    let mut daemon_b = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon_b.await_ready();
    let mut client = daemon_b.client();

    assert_eq!(
        hour_bytes(&root, now / 60 - 15 * 24 - 1),
        0,
        "the expired segment is gone"
    );
    let sparse_remaining: u64 = [
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    ]
    .iter()
    .map(|fake| {
        segment_bytes(
            &root
                .join(partition_dir_name(Some(fake)))
                .join(format!("seg-{sparse_hour}.jsonl")),
        )
    })
    .filter(|size| *size > (32 << 20))
    .sum();
    assert_eq!(
        sparse_remaining >> 20,
        33,
        "exactly one 33 MiB segment remains"
    );
    let mut total = 0u64;
    for entry in fs::read_dir(&root).expect("the telemetry root lists") {
        let Ok(entry) = entry else { continue };
        if entry.path().is_dir() {
            for file in fs::read_dir(entry.path())
                .expect("the partition lists")
                .flatten()
            {
                total += segment_bytes(&file.path());
            }
        }
    }
    assert!(
        total <= RETENTION_BYTES,
        "retention exceeds the byte cap: {total}"
    );

    let kept_bytes = fs::read(&segment_m).expect("the cut segment reads");
    assert_eq!(
        kept_bytes.last(),
        Some(&b'\n'),
        "recovery truncated to a line boundary"
    );
    let truncated_line = format!(
        "g {minute_m} {} {{\"v\":1,\"reason\":\"truncated\"}}",
        minute_m + 1
    );
    let kept_text = String::from_utf8(kept_bytes).expect("the segment is utf-8");
    assert_eq!(
        kept_text.matches(&truncated_line).count(),
        1,
        "recovery marks exactly the cut record of minute {minute_m}: {kept_text}"
    );
    let mut partition_dump = String::new();
    for partition_name in [partition.as_str(), "daemon"] {
        partition_dump.push_str(&format!("--- {partition_name} ---\n"));
        for entry in fs::read_dir(root.join(partition_name))
            .expect("the partition lists")
            .flatten()
        {
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            partition_dump.push_str(&format!(
                "--- {} ---\n{}",
                entry.file_name().to_string_lossy(),
                String::from_utf8_lossy(&bytes)
            ));
        }
    }

    let health = snapshot_of(&mut client, Some(ws.path()))["history"].clone();
    assert_eq!(health["state"], json!("ok"), "history health: {health}");

    // The queried pair lost its only record: the truncated gap answers.
    let peer_page = history_of(
        &mut client,
        history(
            Some(ws.path()),
            Some("peer"),
            Some(now - 15),
            Some(now + 10),
            None,
            Some(60),
        ),
    )
    .expect("the history page answers");
    let mut truncated = false;
    let mut seeded = false;
    for row in peer_page["rows"].as_array().expect("rows") {
        let minute = row["at"].as_u64().expect("row minute") / 60;
        if minute == minute_m {
            assert_eq!(
                row["state"],
                json!("gap"),
                "the cut minute {minute_m} in segment {segment_m:?}: {row}\n{partition_dump}"
            );
            assert_eq!(row["reason"], json!("truncated"));
            truncated = true;
        }
        if minute == now - 5 {
            assert_eq!(row["state"], json!("data"), "the seeded minute: {row}");
            assert_eq!(row["turns"].as_u64(), Some(3));
            seeded = true;
        }
    }
    assert!(
        truncated,
        "no truncated gap for minute {minute_m}: {}",
        peer_page["rows"]
    );
    assert!(
        seeded,
        "the seeded minute disappeared: {}",
        peer_page["rows"]
    );

    // A record that survived the cut outranks the gap record.
    let merged_page = history_of(
        &mut client,
        history(
            Some(ws.path()),
            None,
            Some(now - 15),
            Some(now + 10),
            None,
            Some(60),
        ),
    )
    .expect("the history page answers");
    let merged_row = merged_page["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .find(|row| row["at"].as_u64() == Some(minute_m * 60))
        .expect("the cut minute answers a row");
    if surviving_minute_records == 0 {
        assert_eq!(
            merged_row["state"],
            json!("gap"),
            "no record survives the cut of minute {minute_m}: {merged_row}\n{partition_dump}"
        );
        assert_eq!(merged_row["reason"], json!("truncated"));
    } else {
        assert_eq!(
            merged_row["state"],
            json!("data"),
            "data outranks the gap for surviving sources: {merged_row}"
        );
    }

    let instance_b = snapshot_of(&mut client, Some(ws.path()))["instance"]
        .as_str()
        .expect("the instance")
        .to_owned();
    assert_ne!(instance_a, instance_b, "a restart must mint a new instance");
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
}

/// Mount a 96k tmpfs on the history root, create the journal directory,
/// and fill the volume to the last page. Every step must succeed, and the
/// final probe write must fail with the ENOSPC diagnostic specifically: a
/// sandbox that is not provably full exits nonzero before the daemon
/// starts. The journal directory is created before the fill, so the
/// writer's segment creation fails, not the directory setup.
fn full_volume_fill_script() -> String {
    "mount -t tmpfs -o size=96k,mode=0700 tmpfs \"$ACP_TEST_HIST\" || exit 3; \
     mkdir -m 700 \"$ACP_TEST_HIST/journal\" || exit 7; \
     n=0; \
     while dd if=/dev/zero of=\"$ACP_TEST_HIST/f$n\" bs=4096 count=1 status=none 2>/dev/null; \
     do n=$((n + 1)); done; \
     [ \"$n\" -gt 0 ] || exit 4; \
     if probe=$(dd if=/dev/zero of=\"$ACP_TEST_HIST/probe\" bs=512 count=1 status=none 2>&1); \
     then exit 5; fi; \
     case \"$probe\" in *\"No space left on device\"*) ;; *) exit 6;; esac"
        .to_string()
}

/// The fill script followed by the daemon exec, for a launch prefix.
fn full_volume_script() -> String {
    format!("{}; exec \"$0\" \"$@\"", full_volume_fill_script())
}

/// The tmpfs sandbox prefix. The mount helper refuses a nonzero euid, so
/// the namespace maps this user to uid 0 instead of an identity map.
fn full_volume_prefix(script: &str) -> Vec<String> {
    vec![
        "unshare".to_owned(),
        "--user".to_owned(),
        "--map-user=0".to_owned(),
        "--map-group=0".to_owned(),
        "--mount".to_owned(),
        "sh".to_owned(),
        "-c".to_owned(),
        script.to_owned(),
    ]
}

#[ignore]
#[test]
fn full_state_volume_keeps_turns_alive() {
    require_prerequisites();
    let runtime = private_dir();
    let ws = private_dir();
    let hist = ensure_telemetry_root(runtime.path());
    let script = full_volume_script();
    let prefix_owned = full_volume_prefix(&script);
    let prefix: Vec<&str> = prefix_owned.iter().map(String::as_str).collect();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[("ACP_TEST_HIST", hist.to_string_lossy().as_ref())],
        &[],
        &prefix,
        Some(runtime.path()),
        "",
    );
    // A failed sandbox script or a daemon that never listens must fail
    // loudly.
    let ready = wait_until(Duration::from_secs(30), || {
        IpcStream::connect(&daemon.socket).is_ok() || daemon.poll_exit().is_some()
    });
    if daemon.poll_exit().is_some() {
        panic!("the tmpfs sandbox failed: {}", daemon.log());
    }
    assert!(
        ready,
        "the daemon never became ready on its tmpfs volume: {}",
        daemon.log()
    );
    let mut client = daemon.client();
    let reply = client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30));
    let spawned = match reply {
        Reply::Ok(value) => value,
        Reply::Err { code, message } => panic!("the spawn failed: {code}: {message}"),
        other => panic!("the spawn hung or closed: {other:?}"),
    };
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let mut snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(90), || {
            snap = snapshot_of(&mut client, Some(ws.path()));
            snap["history"]["state"] == "degraded"
                && snap["history"]["lastError"]
                    .as_str()
                    .is_some_and(|error| error.contains("No space left on device"))
        }),
        "the history never degraded on the full volume: {snap}"
    );
    let mut journal = Value::Null;
    assert!(
        wait_until(Duration::from_secs(60), || {
            let snap = snapshot_of(&mut client, Some(ws.path()));
            journal = snap["history"]["journal"].clone();
            journal["state"] == "degraded"
                && journal["lastError"] == "write_failed"
                && journal["dropped"].as_u64().is_some_and(|count| count >= 1)
        }),
        "the journal never degraded with counted drops on the full volume: {journal}"
    );
    // The static code hides the OS path, and not a single byte reached a
    // segment: the full volume refuses every write, so the loss stays a
    // pending gap and no gap envelope was written either. An empty failed
    // segment may still report its stamp as the retention origin.
    assert_eq!(journal["lastError"], json!("write_failed"), "{journal}");
    assert_eq!(journal["retainedBytes"], json!(0), "{journal}");
    assert_eq!(journal["gaps"], json!(0), "{journal}");
    // A volume without one writable byte never touches the turn path: the
    // follow-up turn still reaches its terminal success.
    let follow_up = ok_of(client.call(
        send(ws.path(), &handle, "reply again"),
        Duration::from_secs(30),
    ));
    assert_eq!(follow_up["stopReason"], json!("end_turn"), "{follow_up}");
}

#[ignore]
#[test]
fn noop_export_opens_no_connection() {
    require_prerequisites();
    let ws = private_dir();
    let port = free_port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("the probe listener binds");
    let counter = Arc::clone(&accepted);
    let probe = thread::spawn(move || {
        listener
            .set_nonblocking(true)
            .expect("the probe goes nonblocking");
        for _ in 0..6000 {
            if listener.accept().is_ok() {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            thread::sleep(Duration::from_millis(10));
        }
    });
    let toml = format!(
        "[telemetry]\nexport = \"noop\"\nendpoint = \"http://127.0.0.1:{port}/v1/metrics\"\n"
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    thread::sleep(Duration::from_secs(5));

    let snap = snapshot_of(&mut client, None);
    assert_eq!(snap["exporter"]["mode"], json!("noop"));
    assert_eq!(snap["exporter"]["attempted"].as_u64(), Some(0));
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "the noop exporter opened a connection"
    );

    let started = now_minute();
    let root = daemon.telemetry_dir();
    assert!(
        wait_minute_record(&root, "daemon", started, Duration::from_secs(90)).is_some(),
        "no heartbeat minute record appeared: {:?}",
        fs::read_dir(&root).map(|entries| entries
            .flatten()
            .map(|entry| entry.path())
            .collect::<Vec<_>>())
    );
    probe.join().expect("the probe ends");
}

#[ignore]
#[test]
fn export_reports_health_against_a_fake_collector() {
    require_prerequisites();
    let ws = private_dir();
    let collector = fake_collector(&[503, 200]);
    let toml = format!(
        "[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:{}/v1/metrics\"\ninterval_secs = 1\n",
        collector.port
    );
    let usage = r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100, "cost": {"amount": 1.5, "currency": "USD"}}]"#;
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_USAGE"],
        &[("ACP_PEER_USAGE", usage)],
        &[],
        &[],
        Some(runtime.path()),
        &toml,
    );
    daemon.await_ready();
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "usage"), Duration::from_secs(30)));

    // Positive control: the turn really carried its measurements, so the
    // exported bodies below have something real to miss.
    let telemetry = &spawned["turnTelemetry"];
    assert_eq!(
        telemetry["usageSource"],
        json!("acp_context"),
        "the turn carried no usage: {spawned}"
    );
    assert_eq!(
        telemetry["usage"],
        json!({"contextUsed": 10, "contextSize": 100, "cost": {"amount": 1.5, "currency": "USD"}}),
        "the turn carried no usage counts: {spawned}"
    );

    let mut snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            snap = snapshot_of(&mut client, None);
            snap["exporter"]["succeeded"]
                .as_u64()
                .is_some_and(|count| count >= 1)
                && snap["exporter"]["lastSuccess"].is_string()
        }),
        "no successful export within 20 s: {}",
        snap["exporter"]
    );
    let bodies = collector.bodies.lock().expect("the bodies lock").clone();
    assert!(
        bodies.len() >= 2,
        "the collector saw {} requests",
        bodies.len()
    );
    assert_eq!(
        bodies[0], bodies[1],
        "the retried batch must be byte-identical"
    );
    let heads = collector.heads.lock().expect("the heads lock").clone();
    for head in &heads {
        assert!(
            head.to_ascii_lowercase()
                .contains("content-type: application/x-protobuf"),
            "the request head lacks the protobuf content type: {head:?}"
        );
    }
    let keys: Vec<String> = TURN_TELEMETRY_KEYS
        .iter()
        .map(|key| (*key).to_owned())
        .collect();
    for (index, body) in bodies.iter().enumerate() {
        let text = String::from_utf8_lossy(body);
        if let Some(needle) = needle_hits(&text, &keys).first() {
            panic!("the OTLP body {index} carries the turn-telemetry key {needle}");
        }
        if let Some(key) = otlp_turn_telemetry_hits(body).first() {
            panic!("the OTLP body {index} carries the turn-telemetry field {key}");
        }
    }
}

#[ignore]
#[test]
fn payload_markers_never_reach_telemetry() {
    require_prerequisites();
    let ws = private_dir();
    let marked = ws.path().join("ws-MARK_WS_6d1c");
    fs::create_dir_all(&marked).expect("the marked workspace directory is created");
    let markers = [
        "MARK_PROMPT_7f3a",
        "MARK_ANSWER_91c2",
        "MARK_PATH_5be0",
        "MARK_STDERR_d41f",
        "MARK_TOOLARG_4e8b",
        "MARK_PERMARG_7c5d",
        "MARK_CRED_8a3f",
        "MARK_CFG_2b9e",
        "MARK_ERR_5f7a",
    ];
    // The workspace suffix marker is scanned directly in every surface's
    // bytes: only the native operator workspace label members may carry
    // it, and only as the bounded two-component projection. Analyst
    // projections mask labels to opaque stand-ins, so their bytes never
    // carry it at all.
    let suffix_needles: Vec<String> = vec!["MARK_WS_6d1c".to_owned()];
    let collector = fake_collector(&[200]);
    let detect_dir = private_dir();
    let detector_toml = format!(
        "[[telemetry.detector]]\nname = \"watch\"\nargv = [{:?}, \"scripted\", {:?}]\n",
        env!("CARGO_BIN_EXE_engine_peer"),
        detect_dir.path()
    );
    let toml = format!(
        "[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:{}/v1/metrics-MARK_CFG_2b9e\"\ninterval_secs = 1\n{}",
        collector.port, detector_toml
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let workload_minute = now_minute();
    let events_from = now_millis() - 60_000;
    let marked_str = marked.to_str().expect("the marked workspace path is utf-8");
    let observer = observe_stream(&daemon, Some(&marked), Duration::from_secs(150));

    // One CLI spawn carrying prompt and answer markers.
    let mut command = daemon.command(&[
        "spawn",
        "peer",
        "reply MARK_PROMPT_7f3a MARK_ANSWER_91c2 MARK_PATH_5be0",
    ]);
    command.current_dir(ws.path());
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let output = command.output().expect("the acporter command runs");
    assert!(output.status.success(), "the CLI spawn failed");

    // One scripted turn carrying the tool argument, permission argument
    // and credential markers, with its permission allowed on the raw wire.
    let probe_prompt =
        "privacy-probe probe-payload MARK_TOOLARG_4e8b MARK_PERMARG_7c5d MARK_CRED_8a3f";
    let mut raw = raw_client(&daemon);
    raw_spawn(&mut raw, &marked, probe_prompt, 3);
    let permission = permission_of(&mut raw, 3);
    let action = permission["action"]
        .as_str()
        .expect("the action")
        .to_owned();
    raw.send_raw(format!("{}\n", decision(3, &action, Some("allow"))).as_bytes());
    let probe_terminal = terminal_of(&mut raw, 3, Duration::from_secs(15));
    assert_eq!(probe_terminal["ok"]["stopReason"], "end_turn");

    // One failed turn: the peer exits nonzero, so an error outcome is
    // recorded while its diagnostics stay out of telemetry.
    let mut client = daemon.client();
    match client.call(spawn(ws.path(), "peer", "exit 7"), Duration::from_secs(30)) {
        Reply::Ok(_) | Reply::Err { .. } => {}
        other => panic!("the failed turn never terminated: {other:?}"),
    }

    // One bridge acp_spawn whose workload writes the stderr markers.
    let mut bridge = BridgeProc::start(&daemon, ws.path());
    bridge.call(
        1,
        "initialize",
        json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "telemetry", "version": "0"}}),
    );
    bridge.notify("notifications/initialized", json!({}));
    let spawn_result = bridge.call(
        3,
        "tools/call",
        json!({"name": "acp_spawn", "arguments": {"source": "peer", "prompt": "echo-stderr MARK_STDERR_d41f MARK_ERR_5f7a"}}),
    );
    let bridge_handle = spawn_result["structuredContent"]["handle"]
        .as_str()
        .map(str::to_owned);
    assert!(
        bridge_handle.is_some(),
        "the bridge spawn returned no handle for the handle marker"
    );
    if let Some(handle) = &bridge_handle {
        bridge.call(
            4,
            "tools/call",
            json!({"name": "acp_close", "arguments": {"handle": handle}}),
        );
    }
    drop(bridge);

    // One raw permission decided with cancel.
    let mut raw_cancel = raw_client(&daemon);
    raw_spawn(&mut raw_cancel, ws.path(), "permission", 1);
    let permission = permission_of(&mut raw_cancel, 1);
    let action = permission["action"]
        .as_str()
        .expect("the action")
        .to_owned();
    raw_cancel.send_raw(format!("{}\n", decision(1, &action, None)).as_bytes());
    let terminal = terminal_of(&mut raw_cancel, 1, Duration::from_secs(15));
    assert_eq!(terminal["ok"]["stopReason"], "cancelled");

    // Positive controls: the markers reached the peer and its private
    // state, so every later absence check has something real to miss.
    let mut runtime_files = Vec::new();
    walk_files(runtime.path(), &mut runtime_files);
    let echo_path = runtime_files.iter().find(|path| {
        path.file_name()
            .is_some_and(|name| name == "privacy-echo.txt")
    });
    assert!(
        echo_path.is_some(),
        "the peer echo control file never appeared under the runtime"
    );
    let echo_text = fs::read_to_string(echo_path.expect("the echo control path"))
        .expect("the echo control file reads");
    for marker in ["MARK_TOOLARG_4e8b", "MARK_PERMARG_7c5d", "MARK_CRED_8a3f"] {
        assert!(
            echo_text.contains(marker),
            "the positive control lost {marker}: {echo_text}"
        );
    }
    let credential_path = runtime_files.iter().find(|path| {
        path.file_name()
            .is_some_and(|name| name == "privacy-credential.txt")
    });
    assert!(
        credential_path.is_some(),
        "the peer credential control file never appeared under the runtime"
    );
    let credential_text = fs::read_to_string(credential_path.expect("the credential control path"))
        .expect("the credential control file reads");
    assert!(
        credential_text.contains("MARK_CRED_8a3f"),
        "the credential control lost its marker: {credential_text}"
    );

    let root = daemon.telemetry_dir();
    let partition = partition_dir_name(Some(&expected_key(ws.path())));
    assert!(
        wait_minute_record(&root, &partition, workload_minute, Duration::from_secs(90)).is_some(),
        "no workspace minute record appeared"
    );
    let marked_partition = partition_dir_name(Some(&expected_key(&marked)));
    assert!(
        wait_minute_record(
            &root,
            &marked_partition,
            workload_minute,
            Duration::from_secs(90)
        )
        .is_some(),
        "no marked workspace minute record appeared"
    );
    let observations = observer.stop();

    let mut needles: Vec<String> = markers.iter().map(|marker| (*marker).to_owned()).collect();
    let canonical = fs::canonicalize(ws.path()).expect("the workspace canonicalizes");
    needles.push(canonical.to_string_lossy().into_owned());
    let canonical_marked = fs::canonicalize(&marked).expect("the marked workspace canonicalizes");
    needles.push(canonical_marked.to_string_lossy().into_owned());
    needles.push("call_1".to_owned());
    needles.push("call_2".to_owned());
    needles.push("call_7".to_owned());
    needles.push("call_8".to_owned());
    needles.push("Run tests".to_owned());
    if let Some(handle) = &bridge_handle
        && handle.len() >= 6
    {
        needles.push(handle.clone());
    }

    let mut offenders = Vec::new();
    let mut reader = daemon.client();
    let snapshot_ws = snapshot_of(&mut reader, Some(&marked));
    let snapshot_root = snapshot_of(&mut reader, Some(ws.path()));
    let snapshot_all = snapshot_of(&mut reader, None);
    let history_page = history_of(
        &mut reader,
        history(
            Some(ws.path()),
            None,
            Some(workload_minute - 5),
            None,
            None,
            Some(60),
        ),
    )
    .expect("the history page answers");
    let marked_history = history_of(
        &mut reader,
        history(
            Some(&marked),
            None,
            Some(workload_minute - 5),
            None,
            None,
            Some(60),
        ),
    )
    .expect("the marked history page answers");
    let events_page = events_of(
        &mut reader,
        keyed_events(
            Some(marked_str),
            None,
            Some(events_from),
            None,
            None,
            None,
            None,
            Some(500),
            None,
        ),
    )
    .expect("the events page answers");
    for (what, value) in [
        ("marked snapshot", &snapshot_ws),
        ("workspace snapshot", &snapshot_root),
        ("daemon snapshot", &snapshot_all),
        ("history page", &history_page),
        ("marked history page", &marked_history),
        ("events page", &events_page),
    ] {
        let text = serde_json::to_string(value).expect("the reply serializes");
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("{what}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("{what}: a 64-character hex run"));
        }
    }

    // The sanctioned label channel is exactly the two-component
    // projection; anything beyond it would be a path leak.
    let expected_label = format!(
        "{}/{}",
        canonical_marked
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
            .unwrap_or(""),
        canonical_marked
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("")
    );
    assert_eq!(
        snapshot_ws["scope"]["label"],
        json!(expected_label),
        "the workspace label is not the bounded projection: {}",
        snapshot_ws["scope"]
    );
    assert_eq!(
        marked_history["workspace"]["label"],
        json!(expected_label),
        "the history label is not the bounded projection: {}",
        marked_history["workspace"]
    );

    // Direct suffix scan of the labeled operator replies: every suffix
    // occurrence in the raw bytes must sit inside a native workspace
    // label member that carries exactly the bounded projection.
    for (what, value) in [
        ("marked snapshot", &snapshot_ws),
        ("workspace snapshot", &snapshot_root),
        ("daemon snapshot", &snapshot_all),
        ("history page", &history_page),
        ("marked history page", &marked_history),
    ] {
        let text = serde_json::to_string(value).expect("the reply serializes");
        suffix_outside_native_labels(
            what,
            &text,
            value,
            &expected_label,
            &suffix_needles,
            &mut offenders,
        );
    }

    // The events reply is an analyst projection: labels are opaque
    // stand-ins, so its raw bytes never carry the suffix.
    let events_text = serde_json::to_string(&events_page).expect("the events page serializes");
    for needle in needle_hits(&events_text, &suffix_needles) {
        offenders.push(format!("events page path-free: {needle}"));
    }
    for offender in analyst_label_offenders(&events_page) {
        offenders.push(format!("events page {offender}"));
    }

    // The marked minute body proves every content-free channel actually
    // carried the workload: turns, prompt and answer bytes, tool calls,
    // and the allowed permission decision.
    let marked_rows = marked_history["rows"].as_array().expect("history rows");
    let data_rows = marked_rows
        .iter()
        .filter(|row| row["state"] == json!("data"))
        .collect::<Vec<_>>();
    let sum_of = |rows: &[&Value], key: &str| -> u64 {
        rows.iter().map(|row| row[key].as_u64().unwrap_or(0)).sum()
    };
    let tool_total: u64 = data_rows
        .iter()
        .map(|row| {
            row["tools"]
                .as_object()
                .map(|tools| tools.values().filter_map(|value| value.as_u64()).sum())
                .unwrap_or(0)
        })
        .sum();
    assert!(
        sum_of(&data_rows, "turns") >= 1,
        "the marked minute history lost the probe turn: {marked_history}"
    );
    assert!(
        sum_of(&data_rows, "promptBytes") > 0,
        "the marked minute history never counted the probe prompt"
    );
    assert!(
        sum_of(&data_rows, "answerBytes") > 0,
        "the marked minute history never counted the probe answer"
    );
    assert!(
        tool_total >= 1,
        "the marked minute history never counted the probe tool call"
    );
    assert!(
        data_rows
            .iter()
            .map(|row| row["decisions"]["allow"].as_u64().unwrap_or(0))
            .sum::<u64>()
            >= 1,
        "the marked minute history never counted the allowed permission"
    );
    assert!(
        data_rows
            .iter()
            .map(|row| row["outcomes"]["end_turn"].as_u64().unwrap_or(0))
            .sum::<u64>()
            >= 1,
        "the marked minute history lost the end_turn outcome"
    );

    // The root minute body proves the failed turn reached the outcome
    // counters under a content-free name.
    let root_rows = history_page["rows"].as_array().expect("history rows");
    let root_outcomes: Vec<&str> = root_rows
        .iter()
        .filter(|row| row["state"] == json!("data"))
        .filter_map(|row| row["outcomes"].as_object())
        .flat_map(|outcomes| outcomes.keys())
        .map(|key| key.as_str())
        .collect();
    assert!(
        root_outcomes
            .iter()
            .any(|name| *name != "end_turn" && *name != "cancelled"),
        "the failed turn never reached the root outcome counters: {root_outcomes:?}"
    );

    // The events page proves the journal actually recorded the probe.
    let event_kinds: Vec<&str> = event_rows(&events_page)
        .iter()
        .filter_map(|row| row["kind"].as_str())
        .collect();
    for kind in ["turn_started", "turn_ended", "tool_call"] {
        assert!(
            event_kinds.contains(&kind),
            "the journal never recorded a {kind} for the probe: {event_kinds:?}"
        );
    }

    // The journal health is green and holds real bytes.
    let journal_health = &snapshot_all["history"]["journal"];
    assert_eq!(
        journal_health["state"],
        json!("ok"),
        "the journal is not healthy: {journal_health}"
    );
    assert!(
        journal_health["retainedBytes"].as_u64().unwrap_or(0) > 0,
        "the journal retained no bytes: {journal_health}"
    );
    assert_eq!(
        journal_health["dropped"],
        json!(0),
        "the journal dropped lines: {journal_health}"
    );
    let mut journal_files = Vec::new();
    walk_files(&root.join("journal"), &mut journal_files);
    assert!(
        !journal_files.is_empty(),
        "the journal never wrote a segment"
    );
    let mut journal_text = String::new();
    for path in &journal_files {
        journal_text.push_str(&fs::read_to_string(path).expect("the journal segment reads"));
    }
    for kind in ["\"kind\":\"turn_started\"", "\"kind\":\"turn_ended\""] {
        assert!(
            journal_text.contains(kind),
            "the journal segments lack {kind}"
        );
    }
    for needle in needle_hits(&journal_text, &suffix_needles) {
        offenders.push(format!("journal path-free: {needle}"));
    }

    // The detector protocol carried the observations: the scripted peer's
    // frames log holds the probe turn without any marker.
    let frames_path = detect_dir.path().join("frames.log");
    assert!(
        wait_until(Duration::from_secs(20), || fs::read_to_string(&frames_path)
            .map(|text| text.contains("turn_started"))
            .unwrap_or(false)),
        "the detector protocol never carried a probe observation"
    );
    let frames_text = fs::read_to_string(&frames_path).expect("the frames log reads");
    for needle in needle_hits(&frames_text, &needles) {
        offenders.push(format!("detector frames.log: {needle}"));
    }
    for needle in needle_hits(&frames_text, &suffix_needles) {
        offenders.push(format!("detector frames.log path-free: {needle}"));
    }

    // The analyst CLI: text and JSON of all three reads, scanned and
    // checked for workload evidence.
    let minute_arg = (workload_minute - 5).to_string();
    let events_arg = events_from.to_string();
    let mut cli_outputs: Vec<(String, std::process::Output)> = Vec::new();
    for (what, args) in [
        (
            "json telemetry",
            vec!["--json", "telemetry", "--workspace", marked_str],
        ),
        (
            "json history",
            vec![
                "--json",
                "history",
                "--workspace",
                marked_str,
                "--from",
                minute_arg.as_str(),
                "--limit",
                "60",
            ],
        ),
        (
            "json events",
            vec![
                "--json",
                "events",
                "--workspace",
                marked_str,
                "--from",
                events_arg.as_str(),
                "--limit",
                "500",
            ],
        ),
        (
            "text telemetry",
            vec!["telemetry", "--workspace", marked_str],
        ),
        (
            "text history",
            vec![
                "history",
                "--workspace",
                marked_str,
                "--from",
                minute_arg.as_str(),
                "--limit",
                "60",
            ],
        ),
        (
            "text events",
            vec![
                "events",
                "--workspace",
                marked_str,
                "--from",
                events_arg.as_str(),
                "--limit",
                "500",
            ],
        ),
    ] {
        let mut command = daemon.command(&args);
        let output = command.output().expect("the acporter command runs");
        assert!(
            output.status.success(),
            "the analyst run {what} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        cli_outputs.push((what.to_owned(), output));
    }
    for (what, output) in &cli_outputs {
        for stream in [
            (
                "stdout",
                String::from_utf8_lossy(&output.stdout).into_owned(),
            ),
            (
                "stderr",
                String::from_utf8_lossy(&output.stderr).into_owned(),
            ),
        ] {
            for needle in needle_hits(&stream.1, &needles) {
                offenders.push(format!("cli {what} {}: {needle}", stream.0));
            }
            for needle in needle_hits(&stream.1, &suffix_needles) {
                offenders.push(format!("cli {what} {}: {needle}", stream.0));
            }
            if stream.1.contains("workerRef") {
                offenders.push(format!(
                    "cli {what} {}: an analyst output carries a worker reference",
                    stream.0
                ));
            }
            if has_hex64(&stream.1) {
                offenders.push(format!("cli {what} {}: a 64-character hex run", stream.0));
            }
        }
    }
    let cli_value = |what: &str| -> Value {
        let (_, output) = cli_outputs
            .iter()
            .find(|(name, _)| name == what)
            .expect("the analyst run ran");
        serde_json::from_str(String::from_utf8_lossy(&output.stdout).trim())
            .unwrap_or_else(|error| panic!("the {what} output is not one JSON line: {error}"))
    };
    let cli_json_telemetry = cli_value("json telemetry");
    assert!(
        cli_json_telemetry.get("slots").is_some(),
        "the json telemetry output lacks its scope members: {cli_json_telemetry}"
    );
    let cli_json_history = cli_value("json history");
    let cli_history_rows = cli_json_history["rows"]
        .as_array()
        .expect("cli history rows");
    assert!(
        cli_history_rows
            .iter()
            .filter(|row| row["state"] == json!("data"))
            .map(|row| row["turns"].as_u64().unwrap_or(0))
            .sum::<u64>()
            >= 1,
        "the cli history lost the probe turn: {cli_json_history}"
    );
    let cli_json_events = cli_value("json events");
    let cli_event_rows = cli_json_events["events"]
        .as_array()
        .expect("cli event rows");
    assert!(
        cli_event_rows
            .iter()
            .any(|row| row["kind"] == json!("turn_started")),
        "the cli events lost the probe turn: {cli_json_events}"
    );
    for (what, fragment) in [
        ("text telemetry", "Turns:"),
        ("text history", "turns="),
        ("text events", "turn_started"),
    ] {
        let (_, output) = cli_outputs
            .iter()
            .find(|(name, _)| name == what)
            .expect("the analyst run ran");
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            text.contains(fragment),
            "the {what} output lacks workload evidence ({fragment}): {text}"
        );
    }

    // Analyst JSON replies are opaque: their native label positions hold
    // only masked stand-ins.
    for offender in analyst_label_offenders(&cli_json_telemetry) {
        offenders.push(format!("cli json telemetry {offender}"));
    }
    for offender in analyst_label_offenders(&cli_json_history) {
        offenders.push(format!("cli json history {offender}"));
    }
    for offender in analyst_label_offenders(&cli_json_events) {
        offenders.push(format!("cli json events {offender}"));
    }

    // Deterministic CLI error replies for a marked failed scope: the
    // daemon refuses it with the static public code, the exit code is
    // fixed, and the marked scope never echoes into either stream.
    let missing_scope = format!("{marked_str}/missing-MARK_WS_6d1c");
    for (command, args) in [
        (
            "telemetry",
            vec!["telemetry", "--workspace", missing_scope.as_str()],
        ),
        (
            "history",
            vec![
                "history",
                "--workspace",
                missing_scope.as_str(),
                "--from",
                minute_arg.as_str(),
            ],
        ),
        (
            "events",
            vec![
                "events",
                "--workspace",
                missing_scope.as_str(),
                "--from",
                events_arg.as_str(),
            ],
        ),
    ] {
        let mut failing = daemon.command(&args);
        let output = failing.output().expect("the analyst error run runs");
        assert_eq!(
            output.status.code(),
            Some(1),
            "the {command} error exit code: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        let code_line = format!("acporter: {command}: invalid_workspace");
        assert!(
            stderr.contains(&code_line),
            "the {command} error run lacks the static code: {stderr}"
        );
        for (stream, text) in [
            (
                "stdout",
                String::from_utf8_lossy(&output.stdout).into_owned(),
            ),
            ("stderr", stderr),
        ] {
            for needle in needle_hits(&text, &needles) {
                offenders.push(format!("cli {command} error {stream}: {needle}"));
            }
            for needle in needle_hits(&text, &suffix_needles) {
                offenders.push(format!("cli {command} error {stream}: {needle}"));
            }
            if has_hex64(&text) {
                offenders.push(format!(
                    "cli {command} error {stream}: a 64-character hex run"
                ));
            }
        }
    }

    // A grammar refusal exits 2 before any daemon contact, and its bytes
    // stay free of scope and payload material.
    let mut refusing = daemon.command(&["events", "--workspace", marked_str, "--all"]);
    let usage = refusing.output().expect("the usage error run runs");
    assert_eq!(usage.status.code(), Some(2), "the usage error exit code");
    for (stream, text) in [
        (
            "stdout",
            String::from_utf8_lossy(&usage.stdout).into_owned(),
        ),
        (
            "stderr",
            String::from_utf8_lossy(&usage.stderr).into_owned(),
        ),
    ] {
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("cli usage error {stream}: {needle}"));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("cli usage error {stream}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("cli usage error {stream}: a 64-character hex run"));
        }
    }

    // The MCP bridge: all three tools, scanned with their envelopes.
    let mut tbridge = TelemetryBridgeProc::start(&daemon);
    let (_, bridge_snapshot) = tbridge.call(10, "acp_telemetry", json!({"cwd": marked_str}));
    assert!(
        bridge_snapshot.get("error").is_none(),
        "acp_telemetry failed: {bridge_snapshot}"
    );
    assert!(
        bridge_snapshot["result"]["structuredContent"].is_object(),
        "acp_telemetry returned no snapshot: {bridge_snapshot}"
    );
    let (_, bridge_history) = tbridge.call(
        11,
        "acp_history",
        json!({"cwd": marked_str, "from": workload_minute - 5, "limit": 60}),
    );
    assert!(
        bridge_history["result"]["structuredContent"]["rows"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty()),
        "acp_history returned no rows: {bridge_history}"
    );
    let (_, bridge_events) = tbridge.call(
        12,
        "acp_events",
        json!({"cwd": marked_str, "from": events_from, "limit": 500}),
    );
    assert!(
        bridge_events["result"]["structuredContent"]["events"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty()),
        "acp_events returned no events: {bridge_events}"
    );

    // Deterministic telemetry MCP error replies: argument refusals carry
    // the static invalid_arguments code before any daemon contact, and a
    // marked scope the daemon does not serve passes the static
    // invalid_workspace code through.
    let (_, bridge_unknown) =
        tbridge.call(13, "acp_telemetry", json!({"cwd": marked_str, "bogus": 1}));
    let (_, bridge_mistyped) =
        tbridge.call(14, "acp_events", json!({"cwd": marked_str, "from": "late"}));
    let (_, bridge_worker) = tbridge.call(15, "acp_events", json!({"worker": 1}));
    let (_, bridge_missing) = tbridge.call(16, "acp_telemetry", json!({"cwd": missing_scope}));
    drop(tbridge);
    for (what, reply) in [
        ("acp_telemetry", &bridge_snapshot),
        ("acp_history", &bridge_history),
        ("acp_events", &bridge_events),
    ] {
        let text = serde_json::to_string(reply).expect("the bridge reply serializes");
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("bridge {what}: {needle}"));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("bridge {what}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("bridge {what}: a 64-character hex run"));
        }
        for offender in analyst_label_offenders(&reply["result"]["structuredContent"]) {
            offenders.push(format!("bridge {what} {offender}"));
        }
    }
    for (what, code, reply) in [
        (
            "acp_telemetry unknown field",
            "invalid_arguments",
            &bridge_unknown,
        ),
        (
            "acp_events mistyped from",
            "invalid_arguments",
            &bridge_mistyped,
        ),
        (
            "acp_events worker without instance",
            "invalid_arguments",
            &bridge_worker,
        ),
        (
            "acp_telemetry missing scope",
            "invalid_workspace",
            &bridge_missing,
        ),
    ] {
        assert_eq!(
            reply["error"]["data"]["code"],
            json!(code),
            "the {what} error reply lacks the static code: {reply}"
        );
        assert!(
            reply.get("result").is_none(),
            "the {what} error reply carries a result: {reply}"
        );
        let text = serde_json::to_string(reply).expect("the bridge reply serializes");
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("bridge {what}: {needle}"));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("bridge {what}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("bridge {what}: a 64-character hex run"));
        }
    }

    for (index, observation) in observations.iter().enumerate() {
        let text = serde_json::to_string(observation).expect("the observation serializes");
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("observation {index}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("observation {index}: a 64-character hex run"));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("observation {index} path-free: {needle}"));
        }
    }
    let mut files = Vec::new();
    walk_files(&root, &mut files);
    for path in files {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        if name == "workspaces.json" {
            continue;
        }
        let bytes = fs::read(&path).expect("the file reads");
        let text = String::from_utf8_lossy(&bytes);
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("{}: {}", path.display(), needle));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("{}: {}", path.display(), needle));
        }
        if has_hex64(&text) {
            offenders.push(format!("{}: a 64-character hex run", path.display()));
        }
    }

    // The OTLP exporter actually shipped the workload: its endpoint is the
    // marked config value and its batches carry no identity attributes.
    let mut export_snap = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            export_snap = snapshot_of(&mut reader, None);
            export_snap["exporter"]["succeeded"]
                .as_u64()
                .is_some_and(|count| count >= 1)
        }),
        "no successful export within 20 s: {}",
        export_snap["exporter"]
    );
    let heads = collector.heads.lock().expect("the heads lock").clone();
    assert!(
        heads
            .iter()
            .any(|head| head.to_ascii_lowercase().contains("metrics-mark_cfg_2b9e")),
        "the exporter never posted to the marked endpoint: {heads:?}"
    );
    let bodies = collector.bodies.lock().expect("the bodies lock").clone();
    assert!(!bodies.is_empty(), "the collector saw no OTLP batches");
    for (index, body) in bodies.iter().enumerate() {
        let text = String::from_utf8_lossy(body);
        for needle in needle_hits(&text, &needles) {
            offenders.push(format!("collector body {index}: {needle}"));
        }
        for needle in needle_hits(&text, &suffix_needles) {
            offenders.push(format!("collector body {index}: {needle}"));
        }
        if has_hex64(&text) {
            offenders.push(format!("collector body {index}: a 64-character hex run"));
        }
        for key in otlp_identity_attribute_hits(body) {
            offenders.push(format!(
                "collector body {index}: an identity attribute {key}"
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "payload material reached telemetry: {offenders:?}"
    );
}

#[ignore]
#[test]
fn analyst_reads_never_register_unknown_workspaces() {
    require_prerequisites();
    let ws = private_dir();
    let runtime = private_dir();
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");
    let from_minute = now_minute().saturating_sub(5);
    let from_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is set")
        .as_millis() as u64;
    let root = daemon.telemetry_dir();
    // The readiness probe registers the runtime directory through its
    // native status request, so the fixture pins exact table equality
    // across the analyst reads instead of file absence.
    let index = || fs::read_to_string(root.join("workspaces.json")).unwrap_or_default();
    let before = index();

    let _ = ok_of(client.call(
        json!({ "id": 1, "op": "analyst-snapshot", "cwd": cwd }),
        CALL,
    ));
    let _ = ok_of(client.call(
        json!({
            "id": 2,
            "op": "analyst-history",
            "cwd": cwd,
            "from": from_minute,
            "to": from_minute + 2,
            "limit": 10
        }),
        CALL,
    ));
    let _ = ok_of(client.call(
        json!({ "id": 3, "op": "events", "cwd": cwd, "from": from_ms - 60_000 }),
        CALL,
    ));
    assert_eq!(
        index(),
        before,
        "an analyst read changed the workspace index"
    );
    assert!(
        !before.contains(cwd),
        "the unknown workspace is indexed before the native scope"
    );

    // The native scope keeps its registration side effect.
    let _ = ok_of(client.call(json!({ "id": 4, "op": "snapshot", "cwd": cwd }), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || index().contains(cwd)),
        "the native snapshot never registered the workspace"
    );
}

#[ignore]
#[test]
fn warm_status_p95_and_limits_are_recorded() {
    require_prerequisites();
    let ws = private_dir();
    let idle = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let _ = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));

    let mut raw = raw_client(&daemon);
    let mut samples: Vec<Duration> = Vec::new();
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
        samples.push(began.elapsed());
    }
    samples.sort();
    let p95 = samples[189];
    assert!(p95 > Duration::ZERO, "the p95 sample is zero");
    let worst = samples.last().copied().expect("the samples exist");
    assert!(
        worst < Duration::from_secs(5),
        "a status round trip took {worst:?}"
    );

    let snap = snapshot_of(&mut client, None);
    let limits = &snap["limits"];
    let histograms = snapshot_of(&mut client, Some(ws.path()))["histograms"].clone();
    println!(
        "TELEMETRY_RECORD | limits | maxSessions={} maxPendingStarts={} maxConnections={} memoryMax={} memorySwapMax={} tasksMax={} startTimeoutMs={} turnTimeoutMs={} permissionTimeoutMs={}",
        limits["maxSessions"],
        limits["maxPendingStarts"],
        limits["maxConnections"],
        limits["memoryMax"],
        limits["memorySwapMax"],
        limits["tasksMax"],
        limits["startTimeoutMs"],
        limits["turnTimeoutMs"],
        limits["permissionTimeoutMs"],
    );
    println!(
        "TELEMETRY_RECORD | elapsed | coldReadinessMs={} turnDurationMs={} turnSamples={} permissionWaitMs={}",
        histograms["cold"]["sumMs"],
        histograms["turn"]["sumMs"],
        histograms["turn"]["count"],
        histograms["permission"]["sumMs"],
    );
    println!(
        "TELEMETRY_RECORD | warm-status-p95 | p95Us={} samples=200 concurrency=1 payloadBytes={payload}",
        p95.as_micros()
    );
}

#[ignore]
#[test]
fn vector_forwards_metrics_with_bounded_labels() {
    require_prerequisites();
    let path = std::env::var_os("PATH").unwrap_or_default();
    assert!(
        std::env::split_paths(&path).any(|dir| dir.join("vector").is_file()),
        "missing prerequisite: vector must be on PATH"
    );
    let ws = private_dir();
    let home = private_dir();
    let p1 = free_port();
    let p2 = free_port();
    let p3 = free_port();
    let data = home.path().join("data");
    fs::create_dir_all(&data).expect("the vector data dir is created");
    let config = format!(
        "data_dir = \"{}\"\n\
         sources.in.type = \"opentelemetry\"\n\
         sources.in.grpc.address = \"127.0.0.1:{p1}\"\n\
         sources.in.http.address = \"127.0.0.1:{p2}\"\n\
         sinks.out.type = \"http\"\n\
         sinks.out.inputs = [\"in.metrics\"]\n\
         sinks.out.uri = \"http://127.0.0.1:{p3}/v1/metrics\"\n\
         sinks.out.encoding.codec = \"json\"\n\
         sinks.out.healthcheck.enabled = false\n",
        data.display()
    );
    let config_path = home.path().join("vector.toml");
    fs::write(&config_path, config).expect("the vector config is written");
    let mut vector = Command::new("vector")
        .arg("--config")
        .arg(&config_path)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("vector starts");
    let vector_log = Arc::new(Mutex::new(Vec::<u8>::new()));
    let reader = {
        let log = Arc::clone(&vector_log);
        let mut pipe = vector.stderr.take().expect("vector stderr is piped");
        thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            use std::io::Read as _;
            while let Ok(read) = pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                log.lock()
                    .expect("the vector log lock")
                    .extend_from_slice(&chunk[..read]);
            }
        })
    };
    let sink = Arc::new(Mutex::new(Vec::new()));
    let sink_stop = Arc::new(AtomicBool::new(false));
    let sink_thread = {
        let sink = Arc::clone(&sink);
        let stop = Arc::clone(&sink_stop);
        let listener = TcpListener::bind(("127.0.0.1", p3)).expect("the sink listener binds");
        thread::spawn(move || {
            listener
                .set_nonblocking(true)
                .expect("the sink listener accepts nonblocking");
            let deadline = Instant::now() + Duration::from_secs(180);
            while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream
                            .set_nonblocking(false)
                            .expect("the sink connection blocks");
                        let head = read_http_head(&mut stream);
                        let body = read_http_body(&mut stream, &head);
                        sink.lock().expect("the sink lock").push(body);
                        let answer =
                            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(answer.as_bytes());
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => break,
                }
            }
        })
    };
    let _fixture = VectorFixture {
        vector: Some(vector),
        reader: Some(reader),
        sink_stop,
        sink_thread: Some(sink_thread),
    };
    assert!(
        wait_until(Duration::from_secs(30), || {
            TcpStream::connect(("127.0.0.1", p2)).is_ok()
        }),
        "vector never opened its HTTP endpoint: {}",
        vector_log_text(&vector_log)
    );

    let toml = format!(
        "[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:{p2}/v1/metrics\"\ninterval_secs = 1\n"
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();
    let _ = ok_of(client.call(close(ws.path(), &handle), CALL));
    let diagnostics = || {
        format!(
            "vector log tail: {}\ndaemon log: {}",
            vector_log_text(&vector_log),
            daemon.log()
        )
    };

    // The exporter stamps every batch with a fresh point time, so batches
    // settle only once that timestamp metadata is removed.
    let mut batches: Vec<Vec<u8>> = Vec::new();
    assert!(
        wait_until(Duration::from_secs(60), || {
            batches = sink.lock().expect("the sink lock").clone();
            batches.len() >= 2
                && normalized_batch(&batches[batches.len() - 1])
                    == normalized_batch(&batches[batches.len() - 2])
        }),
        "the exported cumulative metric sets never stabilize: {} batches, first difference: {}",
        batches.len(),
        batches
            .len()
            .checked_sub(2)
            .map(|index| first_difference(&batches[index], &batches[index + 1]))
            .unwrap_or_else(|| "fewer than two batches arrived".to_owned()),
    );
    let events = metric_events(&batches[batches.len() - 1]);
    // The export is daemon-wide and carries no workspace attribute, so the
    // sums are compared against the daemon snapshot, whose traffic also
    // includes the unattributed status polling of the startup readiness wait.
    let snap = snapshot_of(&mut client, None);

    for (metric, link, way, pointer) in [
        (
            "acporter_traffic_bytes_total",
            "ipc",
            "in",
            "traffic/ipc/in/bytes",
        ),
        (
            "acporter_traffic_bytes_total",
            "ipc",
            "out",
            "traffic/ipc/out/bytes",
        ),
        (
            "acporter_traffic_bytes_total",
            "acp",
            "in",
            "traffic/acp/in/bytes",
        ),
        (
            "acporter_traffic_bytes_total",
            "acp",
            "out",
            "traffic/acp/out/bytes",
        ),
        (
            "acporter_frames_total",
            "ipc",
            "in",
            "traffic/ipc/in/frames",
        ),
        (
            "acporter_frames_total",
            "ipc",
            "out",
            "traffic/ipc/out/frames",
        ),
        (
            "acporter_frames_total",
            "acp",
            "in",
            "traffic/acp/in/frames",
        ),
        (
            "acporter_frames_total",
            "acp",
            "out",
            "traffic/acp/out/frames",
        ),
    ] {
        let field = pointer_of(&snap, pointer);
        let expected = field
            .as_f64()
            .unwrap_or_else(|| panic!("the snapshot field {pointer} is not numeric: {field}"));
        // Vector may pack several exports into one POST. Every copy of a
        // cumulative series must agree, and the distinct series sum to the
        // snapshot, so copies are grouped, never summed across.
        let mut series: std::collections::BTreeMap<String, f64> = std::collections::BTreeMap::new();
        for event in &events {
            if event["name"] != json!(metric)
                || event["tags"]["link"] != json!(link)
                || event["tags"]["direction"] != json!(way)
            {
                continue;
            }
            let value = metric_value(event).unwrap_or_else(|| {
                panic!("{metric} {link}/{way} carries no numeric value: {event}")
            });
            let tags = serde_json::to_string(&event["tags"]).expect("the tags serialize");
            if let Some(previous) = series.insert(tags.clone(), value) {
                assert_eq!(
                    previous, value,
                    "the cumulative series {tags} repeats with a different value: {event}"
                );
            }
        }
        assert!(
            !series.is_empty(),
            "no {metric} series for {link}/{way}; {}",
            diagnostics()
        );
        let total: f64 = series.values().sum();
        assert_eq!(
            total,
            expected,
            "{metric} {link}/{way}: vector {total} vs snapshot {expected}; {}",
            diagnostics()
        );
    }
    let end_turn_field = &snap["turns"]["outcomes"]["end_turn"];
    let mut end_turn_series: std::collections::BTreeMap<String, f64> =
        std::collections::BTreeMap::new();
    for event in &events {
        if event["name"] != json!("acporter_turns_total")
            || event["tags"]["outcome"] != json!("end_turn")
            || event["tags"]["source"] != json!("peer")
        {
            continue;
        }
        let value = metric_value(event)
            .unwrap_or_else(|| panic!("the end_turn counter carries no numeric value: {event}"));
        let tags = serde_json::to_string(&event["tags"]).expect("the tags serialize");
        if let Some(previous) = end_turn_series.insert(tags, value) {
            assert_eq!(
                previous, value,
                "the cumulative end_turn series repeats with a different value: {event}"
            );
        }
    }
    assert_eq!(
        end_turn_series.len(),
        1,
        "one end_turn series expected: {end_turn_series:?}"
    );
    let end_turn = end_turn_series.values().next().copied().unwrap_or(0.0);
    assert_eq!(
        end_turn,
        end_turn_field
            .as_f64()
            .unwrap_or_else(|| panic!("turns.outcomes.end_turn is not numeric: {end_turn_field}")),
        "the end_turn outcome counter mismatches the snapshot: vector {end_turn}; {}",
        diagnostics()
    );
    assert!(
        events.iter().any(|event| {
            event["name"] == json!("acporter_frames_total")
                && event["tags"]["operation"] == json!("spawn")
                && event["tags"]["source"] == json!("peer")
        }),
        "no spawn operation event with the peer source; {}",
        diagnostics()
    );
    let workers: Vec<f64> = events
        .iter()
        .filter(|event| event["name"] == json!("acporter_workers"))
        .map(|event| {
            metric_value(event)
                .unwrap_or_else(|| panic!("the workers gauge carries no numeric value: {event}"))
        })
        .collect();
    assert!(
        !workers.is_empty(),
        "no acporter_workers gauge was exported; {}",
        diagnostics()
    );
    for value in &workers {
        assert_eq!(
            *value,
            0.0,
            "the workers gauge must be exactly zero: {workers:?}; {}",
            diagnostics()
        );
    }
    let cold: Vec<&Value> = events
        .iter()
        .filter(|event| event["name"] == json!("acporter_cold_readiness_ms"))
        .collect();
    assert!(
        !cold.is_empty(),
        "no cold readiness histogram event; {}",
        diagnostics()
    );
    for event in &cold {
        let histogram = event["aggregated_histogram"]
            .as_object()
            .unwrap_or_else(|| panic!("the cold readiness histogram: {event}"));
        let buckets = histogram["buckets"]
            .as_array()
            .unwrap_or_else(|| panic!("the cold readiness buckets: {event}"));
        assert_eq!(buckets.len(), 16, "the cold histogram buckets: {event}");
        let count = histogram["count"]
            .as_u64()
            .unwrap_or_else(|| panic!("the cold histogram count: {event}"));
        let bucket_total: u64 = buckets
            .iter()
            .map(|bucket| {
                bucket["count"]
                    .as_u64()
                    .unwrap_or_else(|| panic!("a cold bucket count: {event}"))
            })
            .sum();
        assert_eq!(count, 1, "one cold sample: {event}");
        assert_eq!(
            bucket_total, 1,
            "the cold sample sits in one bucket: {event}"
        );
        let last = &buckets[buckets.len() - 1]["upper_limit"];
        let infinite =
            last.as_str() == Some("inf") || last.as_f64().is_some_and(|value| value.is_infinite());
        assert!(infinite, "the last bucket bound must be infinite: {last}");
    }
    let exporter = &snap["exporter"];
    assert_eq!(
        exporter["mode"],
        json!("otlp"),
        "the exporter must run in otlp mode: {exporter}"
    );
    assert!(
        exporter["succeeded"].as_u64().unwrap_or(0) >= 1,
        "the exporter health reports no success: {exporter}; {}",
        diagnostics()
    );
    assert!(
        exporter["lastSuccess"].is_string(),
        "the exporter never recorded a successful export: {exporter}; {}",
        diagnostics()
    );
    assert!(
        exporter["lastError"].is_null(),
        "the exporter recorded an error: {exporter}; {}",
        diagnostics()
    );
    let allowed = [
        "link",
        "direction",
        "operation",
        "outcome",
        "reason",
        "source",
        "resource.service.name",
        "resource.service.version",
        "scope.name",
        "scope.version",
    ];
    let canonical = fs::canonicalize(ws.path()).expect("the workspace canonicalizes");
    for event in &events {
        assert_eq!(event["kind"], json!("absolute"), "event kind: {event}");
        if let Some(tags) = event["tags"].as_object() {
            for (key, value) in tags {
                assert!(
                    allowed.contains(&key.as_str()),
                    "unbounded tag {key} on {event}"
                );
                assert!(
                    !value
                        .as_str()
                        .is_some_and(|text| text.contains(canonical.to_string_lossy().as_ref())),
                    "the workspace path leaked into tag {key}"
                );
            }
        }
    }
    let version = Command::new("vector")
        .arg("--version")
        .output()
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .unwrap_or_default();
    println!(
        "TELEMETRY_RECORD | vector | {version} | events={}",
        events.len()
    );
}

fn pointer_of(snap: &Value, path: &str) -> Value {
    let mut value = snap;
    for part in path.split('/') {
        value = &value[part];
    }
    value.clone()
}

/// Counters and gauges arrive from Vector as f64 values.
fn metric_value(event: &Value) -> Option<f64> {
    event["counter"]["value"]
        .as_f64()
        .or_else(|| event["gauge"]["value"].as_f64())
}

fn metric_events(body: &[u8]) -> Vec<Value> {
    let text = String::from_utf8_lossy(body);
    let value: Value = serde_json::from_str(text.trim())
        .unwrap_or_else(|error| panic!("a vector batch is not one JSON array: {error}: {text}"));
    value
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("a vector batch is not an array: {text}"))
}

/// The exported point time is fresh per batch; sorting the timestamp-stripped
/// events turns every batch into a comparable cumulative metric set.
fn normalized_batch(body: &[u8]) -> String {
    let mut events = metric_events(body);
    for event in &mut events {
        if let Some(fields) = event.as_object_mut() {
            fields.shift_remove("timestamp");
        }
    }
    let mut encoded: Vec<String> = events
        .iter()
        .map(|event| serde_json::to_string(event).expect("an event serializes"))
        .collect();
    encoded.sort();
    serde_json::to_string(&encoded).expect("a normalized batch serializes")
}

fn first_difference(left: &[u8], right: &[u8]) -> String {
    let left = normalized_batch(left);
    let right = normalized_batch(right);
    let at = left
        .bytes()
        .zip(right.bytes())
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| left.len().min(right.len()));
    let start = at.saturating_sub(80);
    let end = (start + 240).min(left.len().max(right.len()));
    format!(
        "byte {at} left ...{} right ...{}",
        &left[start..end.min(left.len())],
        &right[start..end.min(right.len())]
    )
}

fn vector_log_text(log: &Mutex<Vec<u8>>) -> String {
    let bytes = log.lock().expect("the vector log lock");
    let text = String::from_utf8_lossy(&bytes);
    let mut start = text.len().saturating_sub(2000);
    while start > 0 && !text.is_char_boundary(start) {
        start -= 1;
    }
    text[start..].to_owned()
}

/// Stops the sink loop, then terminates Vector and joins every helper thread.
struct VectorFixture {
    vector: Option<Child>,
    reader: Option<thread::JoinHandle<()>>,
    sink_stop: Arc<AtomicBool>,
    sink_thread: Option<thread::JoinHandle<()>>,
}

impl Drop for VectorFixture {
    fn drop(&mut self) {
        self.sink_stop.store(true, Ordering::SeqCst);
        if let Some(sink) = self.sink_thread.take() {
            let _ = sink.join();
        }
        if let Some(mut vector) = self.vector.take() {
            let _ = vector.kill();
            let _ = vector.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

/// One disposable daemon run: a fixture turn publishes observations, the
/// signal stop drains the journal, and the persisted event carries the
/// matching instance and sequence.
#[ignore]
#[test]
fn the_journal_persists_a_fixture_event_and_drains_at_the_signal() {
    require_prerequisites();
    let ws = private_dir();
    let mut daemon = Daemon::start(&[], &[], &[]);
    // The observer registers before the turn, so the fixture frame set is
    // known before the signal lands.
    let stream = observe_stream(&daemon, None, Duration::from_secs(30));
    ok_of(
        daemon
            .client()
            .call(spawn(ws.path(), "peer", "notify"), CALL),
    );
    let frames = stream.stop();
    let fixture = frames
        .iter()
        .find(|frame| frame.get("seq").is_some() && frame.get("instance").is_some())
        .expect("the turn publishes observations")
        .clone();
    let seq = fixture["seq"].as_u64().expect("the sequence");
    let instance = fixture["instance"]
        .as_str()
        .expect("the instance")
        .to_owned();
    let kind = fixture["kind"].as_str().expect("the kind").to_owned();

    // The journal reports its drained state while the daemon still runs.
    let mut client = daemon.client();
    let health = snapshot_of(&mut client, None)["history"]["journal"].clone();
    drop(client);
    assert_eq!(health["state"], "ok", "the live journal stays healthy");
    assert_eq!(health["dropped"], 0);
    assert_eq!(health["gaps"], 0);

    let status = daemon.terminate().expect("the daemon process is running");
    assert!(status.success(), "the signal stop exits cleanly: {status}");

    let root = daemon.telemetry_dir().join("journal");
    let mut persisted = None;
    for entry in fs::read_dir(&root).expect("the journal directory") {
        let path = entry.expect("the entry").path();
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            let Ok(value) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if value["kind"] == kind && value["seq"] == seq && value["instance"] == instance {
                persisted = Some(value);
            }
        }
    }
    let persisted = persisted.expect("the fixture event is persisted in the journal");
    assert_eq!(persisted["instance"], instance);
    assert_eq!(persisted["seq"], seq);
}

/// A regular file squatting on the journal path keeps the journal
/// unavailable without touching the foreign file: two sibling fixture
/// workers turn successfully, and live counters, scoped snapshots and
/// minute history keep counting while the history storage stays healthy.
#[ignore]
#[test]
fn a_blocked_journal_keeps_sibling_workers_and_telemetry_healthy() {
    require_prerequisites();
    let runtime = private_dir();
    let ws_a = private_dir();
    let ws_b = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let blocked = root.join("journal");
    const SENTINEL: &str = "foreign regular file the journal must never touch";
    fs::write(&blocked, SENTINEL).expect("the blocking file is written");

    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    let first = ok_of(client.call(spawn(ws_a.path(), "peer", "notify"), CALL));
    let second = ok_of(client.call(spawn(ws_b.path(), "peer", "notify"), CALL));
    assert_eq!(first["stopReason"], json!("end_turn"), "{first}");
    assert_eq!(second["stopReason"], json!("end_turn"), "{second}");

    let mut snap_all = Value::Null;
    assert!(
        wait_until(Duration::from_secs(20), || {
            snap_all = snapshot_of(&mut client, None);
            snap_all["history"]["journal"]["state"] == "unavailable"
        }),
        "the journal never reported the blocked path: {snap_all}"
    );
    let journal = snap_all["history"]["journal"].clone();
    assert_eq!(journal["lastError"], json!("unsafe_directory"), "{journal}");
    assert_eq!(journal["dropped"], json!(0), "{journal}");
    assert_eq!(journal["gaps"], json!(0), "{journal}");
    assert_eq!(journal["retainedBytes"], json!(0), "{journal}");
    assert_eq!(journal["retainedFrom"], Value::Null, "{journal}");
    assert_eq!(snap_all["history"]["state"], json!("ok"), "{snap_all}");

    let workers = snap_all["workers"].as_array().expect("snapshot workers");
    assert_eq!(workers.len(), 2, "both workers stay visible: {snap_all}");
    assert_ne!(
        workers[0]["id"], workers[1]["id"],
        "the sibling workers hold distinct identities: {snap_all}"
    );
    assert_eq!(snap_all["turns"]["completed"], json!(2), "{snap_all}");
    assert_eq!(
        snap_all["turns"]["outcomes"]["end_turn"],
        json!(2),
        "{snap_all}"
    );
    let turns_a = snapshot_of(&mut client, Some(ws_a.path()))["turns"].clone();
    let turns_b = snapshot_of(&mut client, Some(ws_b.path()))["turns"].clone();
    assert_eq!(turns_a["completed"], json!(1), "{turns_a}");
    assert_eq!(turns_b["completed"], json!(1), "{turns_b}");
    assert_eq!(turns_a["outcomes"]["end_turn"], json!(1), "{turns_a}");
    assert_eq!(turns_b["outcomes"]["end_turn"], json!(1), "{turns_b}");

    // The minute history keeps recording while the journal stays blocked.
    // The history window counts minutes, and the default limit of 60 rows
    // reaches back past any turn in this fixture.
    let from = now_minute().saturating_sub(3);
    for (name, ws) in [("first", ws_a.path()), ("second", ws_b.path())] {
        let mut observed = 0u64;
        assert!(
            wait_until(Duration::from_secs(80), || {
                let page = history_of(
                    &mut client,
                    history(Some(ws), None, Some(from), None, None, None),
                )
                .expect("the history answers while the journal is blocked");
                observed = page["rows"]
                    .as_array()
                    .expect("the history page carries rows")
                    .iter()
                    .filter(|row| row["state"] == json!("data"))
                    .filter_map(|row| row["turns"].as_u64())
                    .sum();
                observed >= 1
            }),
            "the {name} workspace lost its minute rows behind the blocked journal"
        );
    }

    let status = daemon.terminate().expect("the daemon process is running");
    assert!(status.success(), "the signal stop exits cleanly: {status}");
    let metadata = fs::symlink_metadata(&blocked).expect("the blocking file survives");
    assert!(metadata.is_file(), "the blocking path stays a regular file");
    let text = fs::read_to_string(&blocked).expect("the blocking file still reads");
    assert_eq!(text, SENTINEL, "the foreign file was modified or truncated");
}

// ---------------------------------------------------------------------------
// Event replay scenarios: seeded private journal segments, real IPC pages,
// and modern MCP pagination through the real telemetry bridge.
// ---------------------------------------------------------------------------

const EVENTS_PAGE_BUDGET: usize = ((1 << 20) - 512) / 2;
/// Stems of the synthetic canonical 32-hex runtime instance ids; each id is
/// one stem repeated twice, so no high-entropy literal sits in this file.
const SEED_INSTANCE_STEM: &str = "a3f19c4d2e5b7086";
const PRIOR_INSTANCE_STEM: &str = "b7e29d5f3a6c8097";
const MCP_PROTOCOL_META: &str = "io.modelcontextprotocol/protocolVersion";
const MCP_CLIENT_CAPABILITIES_META: &str = "io.modelcontextprotocol/clientCapabilities";
const MCP_MODERN: &str = "2026-07-28";
/// A synthetic marker no real payload carries; the seeded journal holds it
/// only where the replay projection must never forward it.
const JOURNAL_MARK: &str = "JMARK_4c1d";

/// Doubles one 16-hex stem into a canonical 32-hex instance id.
fn hex_instance(stem: &str) -> String {
    assert_eq!(
        stem.len(),
        16,
        "one stem repeats into a canonical 32-hex id"
    );
    format!("{stem}{stem}")
}

fn seed_instance() -> String {
    hex_instance(SEED_INSTANCE_STEM)
}

fn prior_instance() -> String {
    hex_instance(PRIOR_INSTANCE_STEM)
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock works")
        .as_millis() as u64
}

/// The RFC 3339 stamp a seeded observation carries beside its `atMs`.
fn rfc3339_of(ms: u64) -> String {
    let secs = ms / 1000;
    let millis = ms % 1000;
    let days = secs / 86400;
    let rem = secs % 86400;
    let (hour, minute, second) = (rem / 3600, rem % 3600 / 60, rem % 60);
    // Howard Hinnant's civil-from-days, so no dependency is added.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 146_096);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// One content-free observation line shaped like the collector publishes:
/// a canonical 32-hex instance, a catalog slug for the agent, and the
/// known host `omp` for the controller, so the projection keeps the row.
fn journal_event(
    seq: u64,
    at_ms: u64,
    instance: &str,
    workspace: Option<&str>,
    kind: &str,
    source: &str,
    measure: Value,
) -> Value {
    json!({
        "seq": seq,
        "kind": kind,
        "at": rfc3339_of(at_ms),
        "atMs": at_ms,
        "instance": instance,
        "workspace": workspace,
        "source": source,
        "worker": 1,
        "agent": "peer",
        "controller": "omp",
        "turn": 1,
        "measure": measure,
        "outcome": null,
        "tool": null,
    })
}

/// The gap envelope the writer emits for one lost run.
fn journal_gap(at_ms: u64, after_seq: u64, lost: u64) -> Value {
    json!({
        "kind": "gap",
        "at": rfc3339_of(at_ms),
        "atMs": at_ms,
        "instance": seed_instance(),
        "seq": null,
        "measure": { "afterSeq": after_seq, "lost": lost },
        "workspace": null,
    })
}

/// Appends whole lines to a private `journal/seg-<ms>.jsonl` segment, so
/// recovery accepts it, caps its read at the sampled length and reopens it
/// for the real writer.
fn seed_journal_segment(telemetry_root: &Path, ms: u64, lines: &[Value]) {
    let dir = telemetry_root.join("journal");
    fs::create_dir_all(&dir).expect("the journal directory is created");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
        .expect("the journal directory gets mode 0700");
    let path = dir.join(format!("seg-{ms}.jsonl"));
    let mut body = String::new();
    for line in lines {
        body.push_str(&line.to_string());
        body.push('\n');
    }
    fs::write(&path, body).expect("the journal segment is written");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .expect("the journal segment gets mode 0600");
}

fn events_of(client: &mut Client, frame: Value) -> Result<Value, (String, String)> {
    match client.call(frame, CALL) {
        Reply::Ok(value) => Ok(value),
        Reply::Err { code, message } => Err((code, message)),
        other => panic!("the events call hung or closed: {other:?}"),
    }
}

/// An events request keyed the way the scenarios drive it: an absolute
/// workspace path or a workspace key, a window, filters and a cursor.
#[allow(clippy::too_many_arguments)]
fn keyed_events(
    cwd: Option<&str>,
    workspace: Option<&str>,
    from: Option<u64>,
    to: Option<u64>,
    instance: Option<&str>,
    worker: Option<u64>,
    kind: Option<&str>,
    limit: Option<u64>,
    cursor: Option<&str>,
) -> Value {
    let mut frame = json!({ "id": 0, "op": "events" });
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd);
    }
    if let Some(workspace) = workspace {
        frame["workspace"] = json!(workspace);
    }
    if let Some(from) = from {
        frame["from"] = json!(from);
    }
    if let Some(to) = to {
        frame["to"] = json!(to);
    }
    if let Some(instance) = instance {
        frame["instance"] = json!(instance);
    }
    if let Some(worker) = worker {
        frame["worker"] = json!(worker);
    }
    if let Some(kind) = kind {
        frame["kind"] = json!(kind);
    }
    if let Some(limit) = limit {
        frame["limit"] = json!(limit);
    }
    if let Some(cursor) = cursor {
        frame["cursor"] = json!(cursor);
    }
    frame
}

/// The events array of one reply page, borrowed. A page without one names
/// its keys and cursor instead of guessing at a shape.
fn event_rows(page: &Value) -> &[Value] {
    page["events"].as_array().unwrap_or_else(|| {
        panic!(
            "the page carries the events array; keys {:?}, cursor {:?}",
            page.as_object()
                .map(|fields| fields.keys().collect::<Vec<_>>()),
            page.get("cursor"),
        )
    })
}

/// The sequences of one page, newest first as the daemon walks them, so a
/// scenario names exact rows instead of guessing at counts.
fn seqs_of(rows: &[Value]) -> Vec<u64> {
    rows.iter()
        .map(|row| row["seq"].as_u64().expect("every event row carries a seq"))
        .collect()
}

/// The raw reply line of one events frame on its own connection, with the
/// daemon's `ok` page moved out, so the IPC framing can be measured. A
/// refusal surfaces with its exact frame instead of a missing field.
fn measured_events_frame(daemon: &Daemon, frame: &Value) -> (String, Value) {
    let mut client = raw_client(daemon);
    client.send_raw(format!("{frame}\n").as_bytes());
    let (line, mut reply) = frame_line_of(&mut client, CALL);
    let ok_page = reply.get("ok").is_some_and(Value::is_object);
    if !ok_page {
        panic!("the daemon refused the events request, raw frame: {reply}");
    }
    (line, reply["ok"].take())
}

/// A `telemetry-bridge` child against a live daemon, driven as a modern
/// MCP client; every reply line is kept as raw text, so the actual
/// complete encoded MCP line can be measured.
struct TelemetryBridgeProc {
    child: Child,
    stdin: Option<ChildStdin>,
    replies: Receiver<String>,
}

impl TelemetryBridgeProc {
    fn start(daemon: &Daemon) -> TelemetryBridgeProc {
        let mut command = daemon.command(&["telemetry-bridge"]);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command.spawn().expect("the telemetry bridge starts");
        let stdin = child.stdin.take().expect("the bridge stdin is piped");
        let stdout = child.stdout.take().expect("the bridge stdout is piped");
        let (sender, receiver) = sync_channel(64);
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
        TelemetryBridgeProc {
            child,
            stdin: Some(stdin),
            replies: receiver,
        }
    }

    /// One modern `tools/call`; the returned length is the raw byte
    /// length of the complete encoded reply line.
    fn call(&mut self, id: impl Into<Value>, tool: &str, arguments: Value) -> (usize, Value) {
        let id: Value = id.into();
        let mut guard = self.stdin.take().expect("the bridge stdin is open");
        let params = json!({
            "name": tool,
            "arguments": arguments,
            "_meta": {
                MCP_PROTOCOL_META: MCP_MODERN,
                MCP_CLIENT_CAPABILITIES_META: {},
            },
        });
        let request =
            json!({"jsonrpc": "2.0", "id": &id, "method": "tools/call", "params": params});
        guard
            .write_all(format!("{request}\n").as_bytes())
            .and_then(|()| guard.flush())
            .expect("the bridge accepts input");
        self.stdin = Some(guard);
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let now = Instant::now();
            assert!(now < end, "the bridge reply of request {id} never arrived");
            match self.replies.recv_timeout(end - now) {
                Ok(line) => {
                    let Ok(value) = serde_json::from_str::<Value>(&line) else {
                        panic!("the telemetry bridge wrote a non-JSON line: {line}")
                    };
                    if value.get("method").is_some() {
                        continue;
                    }
                    if value["id"] == id {
                        return (line.len(), value);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    panic!("the telemetry bridge reply of request {id} never arrived")
                }
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("the telemetry bridge closed before answering request {id}")
                }
            }
        }
    }
}

impl Drop for TelemetryBridgeProc {
    fn drop(&mut self) {
        self.stdin = None;
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[ignore]
#[test]
fn events_pages_walk_every_seeded_row_once_under_the_default_limit() {
    require_prerequisites();
    let ws = private_dir();
    let key = expected_key(ws.path());
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let old_segment = t0 - HOUR * 1000;
    let turn = json!({});
    let instance = seed_instance();
    let old_lines = vec![
        journal_event(
            1,
            t0,
            &instance,
            Some(&key),
            "turn_started",
            "peer",
            turn.clone(),
        ),
        journal_event(
            2,
            t0 + 1000,
            &instance,
            Some(&key),
            "turn_started",
            "peer",
            turn.clone(),
        ),
        journal_event(
            3,
            t0 + 2000,
            &instance,
            Some(&key),
            "turn_started",
            "peer",
            turn.clone(),
        ),
        journal_gap(t0 + 3000, 3, 4),
    ];
    let new_segment = t0 + HOUR * 1000;
    let new_lines: Vec<Value> = (0..505u64)
        .map(|index| {
            journal_event(
                1000 + index,
                t0 + index * 10_000,
                &instance,
                Some(&key),
                "turn_started",
                "peer",
                turn.clone(),
            )
        })
        .collect();
    seed_journal_segment(&root, old_segment, &old_lines);
    seed_journal_segment(&root, new_segment, &new_lines);
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    // The omitted limit holds the page at the default of 500 rows and the
    // omitted end is the request time, which sits above every seed.
    let first = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the first page answers");
    let rows = event_rows(&first);
    assert_eq!(rows.len(), 500, "the default limit bounds the page");
    assert_eq!(rows[0]["seq"], json!(1504), "newest first: {}", rows[0]);
    assert_eq!(rows[0]["atMs"], json!(t0 + 504 * 10_000));
    assert_eq!(seqs_of(rows)[499], 1005, "the page ends at its oldest row");
    assert_eq!(first["from"], json!(t0));
    let default_end = first["to"].as_u64().expect("the default end");
    assert!(
        default_end > t0 + 504 * 10_000,
        "the default end sits above the newest seeded timestamp: {default_end}"
    );
    assert_eq!(first["retainedFrom"], json!(old_segment));
    assert_eq!(first["workspace"]["key"], json!(key));
    assert_eq!(
        first["coverage"]["gaps"],
        json!(1),
        "the global gap stays in the scoped coverage"
    );
    assert_eq!(first["coverage"]["lost"], json!(4), "seeded gap loss");
    let mut cursor = first["cursor"]
        .as_str()
        .expect("a default page continues")
        .to_owned();

    // The cursor chain walks every seeded scoped row exactly once, newest
    // first; a scoped walk hides the global gap envelope.
    let mut expected: Vec<(u64, u64)> = (0..505u64)
        .map(|index| (t0 + index * 10_000, 1000 + index))
        .collect();
    expected.extend([(t0, 1), (t0 + 1000, 2), (t0 + 2000, 3)]);
    expected.sort_by(|left, right| right.cmp(left));
    let mut walked: Vec<(u64, u64)> = rows
        .iter()
        .map(|row| {
            (
                row["atMs"].as_u64().expect("atMs"),
                row["seq"].as_u64().expect("seq"),
            )
        })
        .collect();
    let mut pages = 1usize;
    loop {
        let page = events_of(
            &mut client,
            keyed_events(
                Some(cwd),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(&cursor),
            ),
        )
        .expect("the next page answers");
        pages += 1;
        walked.extend(event_rows(&page).iter().map(|row| {
            (
                row["atMs"].as_u64().expect("atMs"),
                row["seq"].as_u64().expect("seq"),
            )
        }));
        match page["cursor"].as_str() {
            Some(token) => cursor = token.to_owned(),
            None => break,
        }
    }
    assert_eq!(pages, 2, "one continuation past the default page");
    assert_eq!(
        walked, expected,
        "every scoped row is walked exactly once, newest first"
    );

    // The gap check runs separately: only a daemon-wide walk lists the
    // global envelope, while the scoped walk above still counted it.
    let wide = events_of(
        &mut client,
        keyed_events(
            None,
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(2000),
            None,
        ),
    )
    .expect("the daemon-wide walk answers");
    let wide_rows = event_rows(&wide);
    let gaps: Vec<&Value> = wide_rows
        .iter()
        .filter(|row| row["kind"] == json!("gap"))
        .collect();
    assert_eq!(gaps.len(), 1, "one gap envelope walks daemon-wide");
    let gap = gaps[0];
    assert_eq!(gap["workspace"], Value::Null);
    assert_eq!(gap["instance"], json!(instance));
    assert_eq!(gap["measure"]["afterSeq"], json!(3));
    assert_eq!(gap["measure"]["lost"], json!(4));
    assert_eq!(
        wide_rows.len(),
        509,
        "the wide walk adds exactly the gap row"
    );

    // The window is half-open: `from` is included, `to` is excluded.
    let at_from = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0),
            Some(t0 + 1000),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the boundary window answers");
    assert_eq!(
        seqs_of(event_rows(&at_from)),
        vec![1000, 1],
        "from is included with its tied keys, newest first"
    );
    let below_end = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0 + 1000),
            Some(t0 + 2000),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the upper window answers");
    assert_eq!(seqs_of(event_rows(&below_end)), vec![2], "to is excluded");
    let next_grid = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0 + 10_000),
            Some(t0 + 20_000),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the ten second window answers");
    assert_eq!(
        seqs_of(event_rows(&next_grid)),
        vec![1001],
        "from is included on the newer grid and its next row is excluded"
    );

    // An empty window is an empty page without a cursor.
    let instant = t0 + 40 * 60 * 1000;
    let empty = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(instant),
            Some(instant),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the empty window answers");
    assert_eq!(event_rows(&empty).len(), 0, "an empty window holds no rows");
    assert_eq!(empty["cursor"], Value::Null);
    assert_eq!(empty["coverage"]["gaps"], json!(0));
    assert_eq!(empty["coverage"]["lost"], json!(0));
    daemon.stop();
}

#[ignore]
#[test]
fn events_cursor_rejects_other_bindings_while_the_original_survives() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("ws-a");
    let b = base.path().join("ws-b");
    fs::create_dir(&a).expect("workspace a is created");
    fs::create_dir(&b).expect("workspace b is created");
    let key_a = expected_key(&a);
    let key_b = expected_key(&b);
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let closed = json!({
        "expected": true,
        "oom": false,
        "exitCode": 0,
        "exitStatus": 0,
    });
    let turn = json!({});
    let instance = seed_instance();
    let mut lines = Vec::new();
    for index in 1..=5u64 {
        lines.push(journal_event(
            9 + index,
            t0 + index * 1000,
            &instance,
            Some(&key_a),
            "turn_started",
            "peer",
            turn.clone(),
        ));
    }
    lines.push(journal_event(
        15,
        t0 + 6000,
        &instance,
        Some(&key_a),
        "worker_closed",
        "peer",
        closed.clone(),
    ));
    lines.push(journal_event(
        16,
        t0 + 7000,
        &instance,
        Some(&key_a),
        "worker_closed",
        "peer",
        closed,
    ));
    for index in 1..=2u64 {
        lines.push(journal_event(
            index,
            t0 + index * 1000,
            &instance,
            Some(&key_b),
            "turn_started",
            "peer",
            turn.clone(),
        ));
    }
    seed_journal_segment(&root, t0 + HOUR * 1000, &lines);
    let _ = key_b;
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    // Both workspace keys must be known before keyed filters resolve.
    snapshot_of(&mut client, Some(&a));
    snapshot_of(&mut client, Some(&b));

    let first = events_of(
        &mut client,
        keyed_events(
            None,
            Some(&key_a),
            Some(t0),
            Some(t0 + 60_000),
            None,
            None,
            Some("turn_started"),
            Some(2),
            None,
        ),
    )
    .expect("the first page answers");
    assert_eq!(
        seqs_of(event_rows(&first)),
        vec![14, 13],
        "the filter and limit bound the page"
    );
    let rows = event_rows(&first);
    assert_eq!(
        rows[0]["controller"],
        json!("omp"),
        "the known host controller survives the projection"
    );
    let cursor = first["cursor"]
        .as_str()
        .expect("the page continues")
        .to_owned();

    // A changed filter, another workspace and another operation all refuse
    // the token as foreign, and the token survives every refusal.
    let wrong_kind = events_of(
        &mut client,
        keyed_events(
            None,
            Some(&key_a),
            None,
            None,
            None,
            None,
            Some("worker_closed"),
            None,
            Some(&cursor),
        ),
    )
    .expect_err("a changed filter is foreign");
    assert_eq!(wrong_kind.0, "foreign_cursor", "wrong kind: {wrong_kind:?}");
    let other_scope = events_of(
        &mut client,
        keyed_events(
            Some(b.to_str().expect("the path is utf-8")),
            None,
            None,
            None,
            None,
            None,
            Some("turn_started"),
            None,
            Some(&cursor),
        ),
    )
    .expect_err("another workspace is foreign");
    assert_eq!(
        other_scope.0, "foreign_cursor",
        "other workspace: {other_scope:?}"
    );
    let other_operation = client.call(
        json!({"id": 0, "op": "history", "workspace": &key_a, "cursor": &cursor}),
        CALL,
    );
    let Reply::Err { code, .. } = other_operation else {
        panic!("an events token is not a history cursor: {other_operation:?}")
    };
    assert_eq!(code, "foreign_cursor", "cross-operation: {code}");

    // The original binding still walks its pages; the frozen limit of two
    // bounds every page of the chain, not just the first one.
    let mut frame = keyed_events(
        None,
        Some(&key_a),
        None,
        None,
        None,
        None,
        Some("turn_started"),
        None,
        Some(&cursor),
    );
    let mut remaining: Vec<Vec<u64>> = Vec::new();
    let mut last = String::new();
    loop {
        let page = events_of(&mut client, frame).expect("the original binding survives");
        remaining.push(seqs_of(event_rows(&page)));
        match page["cursor"].as_str() {
            Some(token) => {
                last = token.to_owned();
                frame = keyed_events(
                    None,
                    Some(&key_a),
                    None,
                    None,
                    None,
                    None,
                    Some("turn_started"),
                    None,
                    Some(token),
                );
            }
            None => break,
        }
    }
    assert_eq!(
        remaining,
        [vec![12, 11], vec![10]],
        "the remaining rows walk newest first, two per frozen page"
    );

    // The consumed token is expired on reuse.
    let consumed = events_of(
        &mut client,
        keyed_events(
            None,
            Some(&key_a),
            None,
            None,
            None,
            None,
            Some("turn_started"),
            None,
            Some(&last),
        ),
    )
    .expect_err("a consumed token is expired");
    assert_eq!(consumed.0, "expired_cursor", "consumed: {consumed:?}");
    daemon.stop();
}

#[ignore]
#[test]
fn events_scope_normalization_reads_one_workspace() {
    require_prerequisites();
    let base = private_dir();
    let a = base.path().join("ws-a");
    let b = base.path().join("ws-b");
    fs::create_dir_all(a.join("sub")).expect("workspace a and its sub dir are created");
    fs::create_dir(&b).expect("workspace b is created");
    let key_a = expected_key(&a);
    let key_b = expected_key(&b);
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let turn = json!({});
    let instance = seed_instance();
    let mut lines = Vec::new();
    for index in 1..=2u64 {
        lines.push(journal_event(
            index,
            t0 + index * 1000,
            &instance,
            Some(&key_a),
            "turn_started",
            "peer",
            turn.clone(),
        ));
        lines.push(journal_event(
            10 + index,
            t0 + index * 1000,
            &instance,
            Some(&key_b),
            "turn_started",
            "peer",
            turn.clone(),
        ));
    }
    seed_journal_segment(&root, t0 + HOUR * 1000, &lines);
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();
    snapshot_of(&mut client, Some(&a));
    snapshot_of(&mut client, Some(&b));

    let canonical = fs::canonicalize(&a).expect("the workspace canonicalizes");
    let canonical = canonical.to_str().expect("the path is utf-8").to_owned();
    let spellings = [
        canonical.clone(),
        format!("{canonical}/."),
        format!("{canonical}/sub/.."),
        format!("{canonical}/"),
    ];
    for spelling in &spellings {
        let page = events_of(
            &mut client,
            keyed_events(
                Some(spelling),
                None,
                Some(t0),
                Some(t0 + 60_000),
                None,
                None,
                None,
                None,
                None,
            ),
        )
        .unwrap_or_else(|error| panic!("the spelling {spelling} answers: {error:?}"));
        let rows = event_rows(&page);
        assert_eq!(
            seqs_of(rows),
            vec![2, 1],
            "the spelling {spelling} reads one workspace"
        );
        assert!(
            rows.iter().all(|row| row["workspace"] == json!(key_a)),
            "the spelling {spelling} never crosses into another workspace"
        );
        assert_eq!(page["workspace"]["key"], json!(key_a));
    }

    // The workspace key filter reads the same rows as the canonical path.
    let keyed = events_of(
        &mut client,
        keyed_events(
            None,
            Some(&key_a),
            Some(t0),
            Some(t0 + 60_000),
            None,
            None,
            None,
            None,
            None,
        ),
    )
    .expect("the keyed page answers");
    let rows = event_rows(&keyed);
    assert_eq!(seqs_of(rows), vec![2, 1]);
    assert!(rows.iter().all(|row| row["workspace"] == json!(key_a)));
    let _ = key_b;
    daemon.stop();
}

#[ignore]
#[test]
fn two_daemon_runs_share_the_journal_and_reuse_worker_one() {
    require_prerequisites();
    let ws = private_dir();
    let key = expected_key(ws.path());
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");
    let base = private_dir();
    let state = base.path().join("state");
    let root = ensure_telemetry_root(base.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let prior = prior_instance();
    seed_journal_segment(
        &root,
        t0 - HOUR * 1000,
        &[
            journal_event(1, t0, &prior, Some(&key), "turn_started", "peer", json!({})),
            journal_event(
                2,
                t0 + 1000,
                &prior,
                Some(&key),
                "turn_started",
                "peer",
                json!({}),
            ),
        ],
    );
    let state_env = [(
        "XDG_STATE_HOME",
        state.to_str().expect("the state path is utf-8"),
    )];
    let runtime = private_dir();

    // Run A: one fixture turn whose worker is numbered 1.
    let mut first = Daemon::launch(&[], &state_env, &[], &[], Some(runtime.path()));
    first.await_ready();
    let mut client = first.client();
    let run_a = now_millis();
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    let mut row_a: Option<Value> = None;
    assert!(
        wait_until(Duration::from_secs(30), || {
            let Ok(page) = events_of(
                &mut client,
                keyed_events(
                    Some(cwd),
                    None,
                    Some(run_a - 1000),
                    None,
                    None,
                    None,
                    Some("turn_started"),
                    None,
                    None,
                ),
            ) else {
                return false;
            };
            row_a = event_rows(&page)
                .iter()
                .find(|row| row["worker"] == json!(1))
                .cloned();
            row_a.is_some()
        }),
        "run a never recorded a worker 1 turn: {}",
        first.log()
    );
    let row_a = row_a.expect("the run a turn row");
    let instance_a = row_a["instance"].as_str().expect("the instance").to_owned();
    assert_ne!(instance_a, prior);
    let (line, _) = measured_events_frame(
        &first,
        &keyed_events(
            Some(cwd),
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(1),
            None,
        ),
    );
    assert!(line.len() <= MAX_FRAME, "the run a page fits one frame");
    let paged = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(1),
            None,
        ),
    )
    .expect("the run a page answers");
    let cursor_a = paged["cursor"]
        .as_str()
        .expect("rows below the page continue")
        .to_owned();
    let status = first.terminate().expect("the daemon process is running");
    assert!(status.success(), "the signal stop exits cleanly: {status}");

    // Run B over the same journal: its worker is numbered 1 again and its
    // instance differs, so both runs' rows coexist.
    let mut second = Daemon::launch(&[], &state_env, &[], &[], Some(runtime.path()));
    second.await_ready();
    let mut client = second.client();
    let run_b = now_millis();
    ok_of(client.call(spawn(ws.path(), "peer", "notify"), Duration::from_secs(30)));
    let mut row_b: Option<Value> = None;
    assert!(
        wait_until(Duration::from_secs(30), || {
            let Ok(page) = events_of(
                &mut client,
                keyed_events(
                    Some(cwd),
                    None,
                    Some(run_b - 1000),
                    None,
                    None,
                    None,
                    Some("turn_started"),
                    None,
                    None,
                ),
            ) else {
                return false;
            };
            row_b = event_rows(&page)
                .iter()
                .find(|row| row["worker"] == json!(1) && row["instance"] != json!(instance_a))
                .cloned();
            row_b.is_some()
        }),
        "run b never recorded a worker 1 turn: {}",
        second.log()
    );
    let row_b = row_b.expect("the run b turn row");
    let instance_b = row_b["instance"].as_str().expect("the instance").to_owned();
    assert_ne!(instance_b, instance_a, "each run names its own instance");
    assert_ne!(instance_b, prior);

    // Worker 1 rows exist in both runs and the instance filter splits them.
    for (daemon, instance, label) in [
        (&second, instance_a.as_str(), "a"),
        (&second, instance_b.as_str(), "b"),
    ] {
        let mut client = daemon.client();
        let page = events_of(
            &mut client,
            keyed_events(
                Some(cwd),
                None,
                Some(t0),
                None,
                Some(instance),
                Some(1),
                Some("turn_started"),
                None,
                None,
            ),
        )
        .unwrap_or_else(|error| panic!("the {label} worker filter answers: {error:?}"));
        let rows = event_rows(&page);
        assert!(!rows.is_empty(), "the {label} run lists worker 1 turns");
        assert!(
            rows.iter()
                .all(|row| row["instance"] == json!(instance) && row["worker"] == json!(1)),
            "the {label} filter keeps only its own worker 1 rows"
        );
    }

    // A cursor minted by run a is foreign to run b: another daemon instance.
    let foreign = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(&cursor_a),
        ),
    )
    .expect_err("a cursor of another run is foreign");
    assert_eq!(foreign.0, "foreign_cursor", "run b: {foreign:?}");

    // One daemon-wide walk holds every run: the prior seed, run a and run b.
    let all = events_of(
        &mut client,
        keyed_events(
            None,
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(2000),
            None,
        ),
    )
    .expect("the daemon-wide walk answers");
    let instances: std::collections::BTreeSet<String> = event_rows(&all)
        .iter()
        .map(|row| row["instance"].as_str().expect("the instance").to_owned())
        .collect();
    assert_eq!(
        instances,
        std::collections::BTreeSet::from([prior, instance_a.clone(), instance_b.clone()]),
        "both live runs share the journal with the seeded prior run"
    );
    second.stop();
}

#[ignore]
#[test]
fn two_thousand_large_events_traverse_under_both_framing_limits() {
    require_prerequisites();
    let ws = private_dir();
    let key = expected_key(ws.path());
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let instance = seed_instance();

    // Large valid rows: the size sits in one long path-free source label
    // the registry accepts, declared beside the fixture peer source.
    let long_source = format!("peer-{}", "s".repeat(120));
    let peer = PathBuf::from(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer");
    let extra_toml = format!(
        "[sources.{long_source}]\ncommand = {:?}\nargs = [{:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\"]\n",
        peer.to_string_lossy(),
        PEER_ARG,
    );
    let segment = t0 + HOUR * 1000;
    let mut lines = Vec::with_capacity(2000);
    for index in 0..2000u64 {
        let row = journal_event(
            1 + index,
            t0 + index * 10_000,
            &instance,
            Some(&key),
            "turn_started",
            &long_source,
            json!({}),
        );
        let encoded = row.to_string();
        let size = encoded.len();
        assert!(
            (380..560).contains(&size),
            "the seeded row {index} is not large but valid: {size} bytes"
        );
        lines.push(row);
    }
    seed_journal_segment(&root, segment, &lines);
    let mut daemon =
        Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), &extra_toml);
    daemon.await_ready();

    // The raw IPC walk: the events array respects its page budget, so the
    // explicit limit of 2000 splits into a bounded page and a continuation,
    // and every frame stays inside the IPC framing bound.
    let window = t0 + 20_100_000;
    let (first_line, first_page) = measured_events_frame(
        &daemon,
        &keyed_events(
            Some(cwd),
            None,
            Some(t0),
            Some(window),
            None,
            None,
            None,
            Some(2000),
            None,
        ),
    );
    let rows = event_rows(&first_page);
    assert!(
        !rows.is_empty() && rows.len() < 2000,
        "the page budget splits the explicit limit: {} rows",
        rows.len()
    );
    let encoded = serde_json::to_string(&first_page["events"]).expect("the page encodes");
    assert!(
        encoded.len() <= EVENTS_PAGE_BUDGET,
        "the events array respects the page budget: {} bytes",
        encoded.len()
    );
    assert!(
        first_line.len() <= MAX_FRAME,
        "the IPC frame of page one is bounded: {} bytes",
        first_line.len()
    );
    let mut visited = rows.len();
    let mut seqs: std::collections::BTreeSet<u64> = seqs_of(rows).into_iter().collect();
    let cursor = first_page["cursor"]
        .as_str()
        .expect("a budget-bounded page continues")
        .to_owned();
    let (second_line, second_page) = measured_events_frame(
        &daemon,
        &keyed_events(
            Some(cwd),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(&cursor),
        ),
    );
    let rest = event_rows(&second_page);
    visited += rest.len();
    seqs.extend(seqs_of(rest));
    assert_eq!(second_page["cursor"], Value::Null, "the walk ends");
    assert!(
        second_line.len() <= MAX_FRAME,
        "the IPC frame of page two is bounded: {} bytes",
        second_line.len()
    );
    let expected: std::collections::BTreeSet<u64> = (1..=2000).collect();
    assert_eq!(visited, 2000, "the walk lists exactly 2000 rows");
    assert_eq!(seqs, expected, "each of the 2000 insertions traverses once");

    // The modern MCP walk through the real telemetry bridge: every page
    // travels as one complete encoded line inside the framing bound.
    let mut bridge = TelemetryBridgeProc::start(&daemon);
    let mut seen: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    let mut measured_max = 0usize;
    let mut counted = 0usize;
    let mut long_source_emitted = false;
    let mut arguments = json!({"cwd": cwd, "from": t0, "to": window, "limit": 700});
    loop {
        let id = format!("{:0>510}", 20 + counted);
        assert_eq!(
            serde_json::to_string(&id)
                .expect("the bridge id encodes")
                .len(),
            512,
            "the encoded string id is 512 bytes"
        );
        let (measured, reply) = bridge.call(id, "acp_events", arguments);
        assert!(
            reply.get("error").is_none(),
            "the page traverses the framing bound: {} bytes, {}",
            measured,
            reply
        );
        let result = &reply["result"];
        let page = &result["structuredContent"];
        let rows = event_rows(page);
        counted += rows.len();
        seen.extend(seqs_of(rows));
        long_source_emitted |= rows
            .iter()
            .any(|row| row["source"].as_str() == Some(long_source.as_str()));
        measured_max = measured_max.max(measured);
        match page["cursor"].as_str() {
            Some(token) => arguments = json!({"cwd": cwd, "cursor": token}),
            None => break,
        }
    }
    drop(bridge);
    assert_eq!(counted, 2000, "the MCP walk lists exactly 2000 rows");
    assert_eq!(seen, expected, "the MCP walk covers every row exactly once");
    assert!(
        long_source_emitted,
        "at least one emitted row keeps the long source label"
    );
    assert!(
        measured_max > 200_000,
        "the measured MCP lines are genuinely large: {measured_max} bytes"
    );
    assert!(
        measured_max < MAX_FRAME,
        "the complete encoded MCP line fits the framing bound: {} bytes",
        measured_max
    );
    daemon.stop();
}

#[ignore]
#[test]
fn events_projection_drops_unlisted_fields() {
    require_prerequisites();
    let ws = private_dir();
    let key = expected_key(ws.path());
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");
    let runtime = private_dir();
    let root = ensure_telemetry_root(runtime.path());
    let t0 = now_millis() - 2 * HOUR * 1000;
    let instance = seed_instance();
    let segment = t0 + HOUR * 1000;
    let mut event = journal_event(
        1,
        t0,
        &instance,
        Some(&key),
        "turn_started",
        "peer",
        json!({}),
    );
    event["note"] = json!(JOURNAL_MARK);
    let mut second = journal_event(
        2,
        t0 + 1000,
        &instance,
        Some(&key),
        "turn_started",
        "peer",
        json!({}),
    );
    second["note"] = json!(JOURNAL_MARK);
    let closed = journal_event(
        3,
        t0 + 2000,
        &instance,
        Some(&key),
        "worker_closed",
        "peer",
        json!({"expected": true, "oom": false, "exitCode": 0, "exitStatus": 0}),
    );
    seed_journal_segment(
        &root,
        segment,
        &[event, second, closed, journal_gap(t0 + 3000, 3, 5)],
    );
    let mut daemon = Daemon::launch(&[], &[], &[], &[], Some(runtime.path()));
    daemon.await_ready();
    let mut client = daemon.client();

    // Positive control: the marker sits in the accepted segment, so the
    // read below proves the projection, not an empty journal.
    let seeded = fs::read_to_string(root.join("journal").join(format!("seg-{segment}.jsonl")))
        .expect("the seeded segment reads");
    assert!(
        seeded.contains(JOURNAL_MARK),
        "the seeded marker is in the journal bytes"
    );

    // A scoped page lists the three workspace rows, never the global gap
    // envelope, while the coverage still counts the gap's loss.
    let page = events_of(
        &mut client,
        keyed_events(
            Some(cwd),
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(2000),
            None,
        ),
    )
    .expect("the events page answers");
    let rows = event_rows(&page);
    assert_eq!(
        seqs_of(rows),
        vec![3, 2, 1],
        "the scoped page lists exactly the seeded rows"
    );
    assert!(
        rows.iter().all(|row| row["instance"] == json!(instance)
            && row["agent"] == json!("peer")
            && row["controller"] == json!("omp")
            && row["kind"].is_string()),
        "the content-free identity survives the projection"
    );
    let text = serde_json::to_string(&page).expect("the page serializes");
    assert!(
        !text.contains(JOURNAL_MARK),
        "an unlisted field never reaches the events reply: {text}"
    );
    assert_eq!(page["coverage"]["gaps"], json!(1), "gap coverage is kept");
    assert_eq!(page["coverage"]["lost"], json!(5), "gap loss is kept");

    // The gap check runs separately: the daemon-wide walk lists the
    // envelope, which itself carries no unlisted field.
    let wide = events_of(
        &mut client,
        keyed_events(
            None,
            None,
            Some(t0),
            None,
            None,
            None,
            None,
            Some(2000),
            None,
        ),
    )
    .expect("the daemon-wide walk answers");
    let wide_rows = event_rows(&wide);
    let gaps: Vec<&Value> = wide_rows
        .iter()
        .filter(|row| row["kind"] == json!("gap"))
        .collect();
    assert_eq!(gaps.len(), 1, "one gap envelope walks daemon-wide");
    let gap = gaps[0];
    assert_eq!(gap["workspace"], Value::Null);
    assert_eq!(gap["measure"]["afterSeq"], json!(3));
    assert_eq!(gap["measure"]["lost"], json!(5));
    assert_eq!(wide_rows.len(), 4, "the wide walk adds exactly the gap row");
    let wide_text = serde_json::to_string(&wide).expect("the wide page serializes");
    assert!(
        !wide_text.contains(JOURNAL_MARK),
        "the gap walk never forwards unlisted fields: {wide_text}"
    );
    daemon.stop();
}

/// An agent whose first binding rejects session creation falls over to the
/// healthy peer binding and replays exactly one fallback event.
#[ignore]
#[test]
fn a_start_failure_falls_back_to_the_healthy_source_and_replays() {
    require_prerequisites();
    let ws = private_dir();
    let runtime = private_dir();
    let cwd = ws.path().to_str().expect("the workspace path is utf-8");

    // Only the first source whitelists the session rejection; the peer
    // binding stays healthy. Both advertise the mode option their bind sets.
    let controls = r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]}]"#;
    let peer = peer_command();
    let comm = fs::read_to_string("/proc/self/comm")
        .expect("the test process comm reads")
        .trim()
        .to_lowercase();
    let alias = json!(comm).to_string();
    let extra_toml = format!(
        "[sources.first]\ncommand = {peer:?}\nargs = [{PEER_ARG:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_TOKEN\", \"ACP_PEER_CONTROLS\", \"ACP_PEER_SESSION_ERROR\"]\n\n\
         [[agent]]\nname = \"flaky\"\ndescription = \"Fails over past a rejected start\"\nfallback_on = [\"start_failed\"]\n\n\
         [[agent.bind]]\nsource = \"first\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n\
         [[agent.bind]]\nsource = \"peer\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n\
         [controllers.aliases]\n{alias} = \"omp\"\n",
    );
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_CONTROLS"],
        &[
            ("ACP_PEER_CONTROLS", controls),
            ("ACP_PEER_SESSION_ERROR", "-32602"),
        ],
        &[],
        &[],
        Some(runtime.path()),
        &extra_toml,
    );
    daemon.await_ready();
    let mut client = daemon.client();

    let from = now_millis().saturating_sub(1000);
    let spawned = ok_of(client.call(spawn_agent(ws.path(), "flaky", None, "notify"), CALL));
    assert_eq!(spawned["stopReason"], json!("end_turn"), "{spawned}");
    let snap = snapshot_of(&mut client, Some(ws.path()));
    assert!(
        snap["workers"].as_array().is_some_and(|workers| workers
            .iter()
            .any(|worker| worker["source"] == json!("peer"))),
        "the healthy peer binding did not host the turn: {snap}"
    );

    let mut rows = Vec::new();
    assert!(
        wait_until(Duration::from_secs(20), || {
            let page = events_of(
                &mut client,
                keyed_events(
                    Some(cwd),
                    None,
                    Some(from),
                    None,
                    None,
                    None,
                    Some("fallback"),
                    Some(2000),
                    None,
                ),
            )
            .expect("the fallback replay answers");
            rows = event_rows(&page).to_vec();
            !rows.is_empty()
        }),
        "the fallback event never reached the replay"
    );
    assert_eq!(rows.len(), 1, "exactly one fallback row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row["kind"], json!("fallback"), "{row}");
    assert_eq!(row["fromSource"], json!("first"), "{row}");
    assert_eq!(row["toSource"], json!("peer"), "{row}");
    assert_eq!(row["agent"], json!("flaky"), "{row}");
    assert_eq!(row["controller"], json!("omp"), "{row}");
    assert_eq!(row["outcome"], json!("start_failed"), "{row}");

    let mut cli = daemon.command(&["--json", "events", "--all", "--kind", "fallback"]);
    let output = cli.output().expect("the events command runs");
    assert!(
        output.status.success(),
        "the analyst events run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cli_page = serde_json::from_slice::<Value>(&output.stdout)
        .expect("the events command writes one JSON page");
    let cli_rows = event_rows(&cli_page);
    assert_eq!(
        cli_rows.len(),
        1,
        "one fallback row from the CLI: {cli_rows:?}"
    );

    let mut bridge = TelemetryBridgeProc::start(&daemon);
    let (_, reply) = bridge.call(1, "acp_events", json!({"kind": "fallback"}));
    assert!(
        reply.get("error").is_none(),
        "acp_events answers without error: {reply}"
    );
    let bridge_page = &reply["result"]["structuredContent"];
    let bridge_rows = event_rows(bridge_page);
    assert_eq!(
        bridge_rows.len(),
        1,
        "one fallback row from the bridge: {bridge_rows:?}"
    );
    drop(bridge);
    for analyst in [&cli_rows[0], &bridge_rows[0]] {
        for field in [
            "kind",
            "fromSource",
            "toSource",
            "agent",
            "controller",
            "outcome",
        ] {
            assert_eq!(
                analyst[field], row[field],
                "{field} differs from the native row: {analyst}"
            );
        }
    }
    daemon.stop();
}
