//! Scripted fake OMP daemon speaking control protocol 1 and agent mesh
//! protocol 3 over a private Unix socket, with wire samples copied from
//! OMP 19.8.14 and programmable fault injection.

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

pub const DEFAULT_TOKEN: &str = "fake-omp-mesh-token-0123456789abcdef";
pub const UNIT_ID: &str = "unit-agents-room-1";
pub const LEASE_ID: &str = "lease-agents-room-1";

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How the fake room responds to an outbound `send` frame.
#[derive(Clone, Debug)]
pub enum ReceiptMode {
    /// Immediately emit a positive receipt with `outcome` (`injected`, `woken`, `revived`).
    Admit(&'static str),
    /// Immediately emit a failed receipt with exact `error` text.
    Fail(String),
    /// Hold the receipt until `release_delayed` is called, then emit `then`.
    Delayed { tag: String, then: Box<ReceiptMode> },
    /// Emit a matching final reply `deliver` before emitting the receipt (or with none).
    ReplyBeforeReceipt {
        reply: String,
        receipt: Option<Box<ReceiptMode>>,
        receipt_delay: Duration,
    },
    /// Emit a matching final reply `deliver` right after admitting.
    AdmitAndReply {
        outcome: &'static str,
        reply: String,
        reply_delay: Duration,
    },
    /// Close the room socket after receiving `send`, emitting no receipt.
    DropConnection,
    /// Never emit a receipt (for client-side deadline or cancel tests).
    Silent,
    /// Emit a raw non-JSON line after receiving `send`.
    Malformed(String),
    /// Emit an oversized line (> `ipc::MAX_FRAME`) after receiving `send`.
    Oversized,
}

#[derive(Clone, Debug)]
pub struct FakePeer {
    pub pid: u32,
    pub project: String,
    pub cwd: Option<String>,
    pub session_id: Option<String>,
    pub session_file: Option<String>,
    pub status: String,
    pub last_activity: Option<u64>,
    pub title: Option<String>,
    pub agents: Value,
}

impl FakePeer {
    pub fn new(pid: u32, project: &str, session_id: Option<&str>, title: Option<&str>) -> Self {
        Self {
            pid,
            project: project.to_owned(),
            cwd: None,
            session_id: session_id.map(str::to_owned),
            session_file: Some(format!("{project}/.omp/sessions/s-{pid}.jsonl")),
            status: "idle".to_owned(),
            last_activity: Some(1_760_000_000_000),
            title: title.map(str::to_owned),
            agents: json!([]),
        }
    }

    pub fn with_cwd(mut self, cwd: &str) -> Self {
        self.cwd = Some(cwd.to_owned());
        self
    }

    pub fn with_status(mut self, status: &str) -> Self {
        self.status = status.to_owned();
        self
    }

    pub fn with_agents(mut self, count: usize) -> Self {
        let items: Vec<Value> = (0..count)
            .map(|i| json!({"id": format!("sub-{i}"), "status": "running", "sessionFile": format!("/sub-{i}.jsonl")}))
            .collect();
        self.agents = Value::Array(items);
        self
    }

    pub fn to_wire(&self) -> Value {
        let mut obj = json!({
            "pid": self.pid,
            "project": self.project,
            "sessionFile": self.session_file,
            "status": self.status,
            "agents": self.agents,
        });
        if let Some(cwd) = &self.cwd {
            obj["cwd"] = json!(cwd);
        }
        if let Some(sid) = &self.session_id {
            obj["sessionId"] = json!(sid);
        }
        if let Some(last) = self.last_activity {
            obj["lastActivity"] = json!(last);
        }
        if let Some(title) = &self.title {
            obj["title"] = json!(title);
        }
        obj
    }
}

#[derive(Clone, Debug)]
pub struct Behavior {
    pub control_version: u64,
    pub caps: Value,
    pub expected_token: String,
    pub split_chunks: Option<usize>,
    pub split_delay: Duration,
    pub joined_extra_roster: bool,
    pub join_delay: Duration,
    pub send_malformed_on_roster: bool,
    pub send_oversized_on_roster: bool,
    pub stall_room_reads: bool,
    pub drop_mid_read_after: Option<usize>,
    pub default_receipt: ReceiptMode,
    pub receipt_queue: VecDeque<ReceiptMode>,
    pub send_raw_after_join: Option<String>,
}

impl Default for Behavior {
    fn default() -> Self {
        Self {
            control_version: 1,
            caps: json!({"agents": 3}),
            expected_token: DEFAULT_TOKEN.to_owned(),
            split_chunks: None,
            split_delay: Duration::from_millis(2),
            joined_extra_roster: false,
            join_delay: Duration::ZERO,
            send_malformed_on_roster: false,
            send_oversized_on_roster: false,
            stall_room_reads: false,
            drop_mid_read_after: None,
            default_receipt: ReceiptMode::Admit("injected"),
            receipt_queue: VecDeque::new(),
            send_raw_after_join: None,
        }
    }
}

#[derive(Default)]
struct State {
    behavior: Behavior,
    peers: Vec<FakePeer>,
    tokens_received: Vec<String>,
    control_ops: Vec<String>,
    control_hellos: Vec<Value>,
    published_states: Vec<Value>,
    sends_received: Vec<Value>,
    receipts_received: Vec<Value>,
    connections_accepted: usize,
    room_attaches: usize,
    room_writer: Option<Arc<Mutex<UnixStream>>>,
    room_streams: Vec<UnixStream>,
    all_streams: Vec<UnixStream>,
    delayed_releases: Vec<(String, Box<dyn FnOnce() + Send>)>,
    last_send_id: u64,
    joined_at_least_once: bool,
    room_closed: bool,
}

#[derive(Clone)]
pub struct FakeOmpHandle {
    state: Arc<Mutex<State>>,
    cv: Arc<Condvar>,
    stopped: Arc<AtomicBool>,
}

impl FakeOmpHandle {
    pub fn set_peers(&self, peers: Vec<FakePeer>) {
        lock(&self.state).peers = peers;
    }

    pub fn push_roster(&self, peers: Vec<FakePeer>) {
        let writer = {
            let mut state = lock(&self.state);
            state.peers = peers.clone();
            state.room_writer.clone()
        };
        if let Some(writer) = writer {
            let frame = format!(
                "{}\n",
                json!({
                    "t": "roster",
                    "peers": peers.iter().map(FakePeer::to_wire).collect::<Vec<_>>(),
                })
            );
            let _ = write_all_split(&writer, frame.as_bytes(), None, Duration::ZERO);
        }
    }

    pub fn push_peer(&self, peer: FakePeer) {
        let writer = {
            let mut state = lock(&self.state);
            state.peers.retain(|p| p.pid != peer.pid);
            state.peers.push(peer.clone());
            state.room_writer.clone()
        };
        if let Some(writer) = writer {
            let frame = format!("{}\n", json!({"t": "peer", "peer": peer.to_wire()}));
            let _ = write_all_split(&writer, frame.as_bytes(), None, Duration::ZERO);
        }
    }

    pub fn push_deliver(
        &self,
        id: &str,
        from_pid: u32,
        from: &str,
        to: &str,
        body: &str,
        progress: bool,
    ) {
        let writer = lock(&self.state).room_writer.clone();
        if let Some(writer) = writer {
            let mut obj = json!({
                "t": "deliver",
                "id": id,
                "fromPid": from_pid,
                "from": from,
                "to": to,
                "body": body,
            });
            if progress {
                obj["progress"] = json!(true);
            }
            let frame = format!("{obj}\n");
            let _ = write_all_split(&writer, frame.as_bytes(), None, Duration::ZERO);
        }
    }

    pub fn push_raw_line(&self, line: &str) {
        let writer = lock(&self.state).room_writer.clone();
        if let Some(writer) = writer {
            let _ = write_all_split(
                &writer,
                format!("{line}\n").as_bytes(),
                None,
                Duration::ZERO,
            );
        }
    }

    pub fn push_receipt(&self, id: &str, to: &str, outcome: &str, error: Option<&str>) {
        let writer = lock(&self.state).room_writer.clone();
        if let Some(writer) = writer {
            let mut receipt = json!({"to": to, "outcome": outcome});
            if let Some(error) = error {
                receipt["error"] = json!(error);
            }
            let frame = format!(
                "{}\n",
                json!({"t": "receipt", "id": id, "receipt": receipt})
            );
            let _ = write_all_split(&writer, frame.as_bytes(), None, Duration::ZERO);
        }
    }

    pub fn push_receipt_mode(&self, mode: ReceiptMode) {
        lock(&self.state).behavior.receipt_queue.push_back(mode);
    }

    pub fn set_default_receipt(&self, mode: ReceiptMode) {
        lock(&self.state).behavior.default_receipt = mode;
    }

    pub fn release_delayed(&self, tag: &str) -> usize {
        let mut to_run = Vec::new();
        {
            let mut state = lock(&self.state);
            let mut kept = Vec::new();
            for (t, f) in state.delayed_releases.drain(..) {
                if t == tag {
                    to_run.push(f);
                } else {
                    kept.push((t, f));
                }
            }
            state.delayed_releases = kept;
        }
        let count = to_run.len();
        for f in to_run {
            f();
        }
        count
    }

    pub fn drop_room_connection(&self) {
        let streams = {
            let mut state = lock(&self.state);
            state.room_writer = None;
            state.room_closed = true;
            std::mem::take(&mut state.room_streams)
        };
        for s in streams {
            let _ = s.shutdown(Shutdown::Both);
        }
        self.cv.notify_all();
    }

    pub fn tokens_received(&self) -> Vec<String> {
        lock(&self.state).tokens_received.clone()
    }

    pub fn control_ops(&self) -> Vec<String> {
        lock(&self.state).control_ops.clone()
    }

    pub fn control_hellos(&self) -> Vec<Value> {
        lock(&self.state).control_hellos.clone()
    }

    pub fn published_states(&self) -> Vec<Value> {
        lock(&self.state).published_states.clone()
    }

    pub fn sends_received(&self) -> Vec<Value> {
        lock(&self.state).sends_received.clone()
    }

    pub fn receipts_received(&self) -> Vec<Value> {
        lock(&self.state).receipts_received.clone()
    }

    pub fn connections_accepted(&self) -> usize {
        lock(&self.state).connections_accepted
    }

    pub fn room_attaches(&self) -> usize {
        lock(&self.state).room_attaches
    }

    pub fn wait_for_sends(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = lock(&self.state);
        while state.sends_received.len() < count {
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            state = self
                .cv
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    pub fn wait_for_receipts(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = lock(&self.state);
        while state.receipts_received.len() < count {
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            state = self
                .cv
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    pub fn wait_for_room_close(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = lock(&self.state);
        while !state.room_closed {
            if self.stopped.load(Ordering::Acquire) {
                return true;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            state = self
                .cv
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    pub fn wait_for_attaches(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = lock(&self.state);
        while state.room_attaches < count {
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            state = self
                .cv
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }
}

pub struct FakeOmpDaemon {
    _dir: Option<tempfile::TempDir>,
    pub dir: PathBuf,
    pub socket: PathBuf,
    pub token_path: PathBuf,
    handle: FakeOmpHandle,
    stopped: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    workers: Arc<Mutex<Vec<JoinHandle<()>>>>,
    seq: Arc<AtomicU64>,
}

impl FakeOmpDaemon {
    pub fn start(behavior: Behavior, peers: Vec<FakePeer>) -> Self {
        let temp = tempfile::tempdir().expect("fake omp tempdir");
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let dir = temp.path().to_path_buf();
        Self::start_in_dir(Some(temp), dir, behavior, peers)
    }

    pub fn start_at(dir: PathBuf, behavior: Behavior, peers: Vec<FakePeer>) -> Self {
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        Self::start_in_dir(None, dir, behavior, peers)
    }

    fn start_in_dir(
        temp: Option<tempfile::TempDir>,
        dir: PathBuf,
        behavior: Behavior,
        peers: Vec<FakePeer>,
    ) -> Self {
        let token_path = dir.join("token");
        fs::write(&token_path, &behavior.expected_token).unwrap();
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();

        let socket = dir.join("daemon.sock");
        let listener = UnixListener::bind(&socket).expect("bind fake omp daemon socket");
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        listener.set_nonblocking(true).unwrap();

        let state = Arc::new(Mutex::new(State {
            behavior,
            peers,
            ..State::default()
        }));
        let cv = Arc::new(Condvar::new());
        let stopped = Arc::new(AtomicBool::new(false));
        let workers: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
        let seq = Arc::new(AtomicU64::new(1));

        let accept_state = Arc::clone(&state);
        let accept_cv = Arc::clone(&cv);
        let accept_stopped = Arc::clone(&stopped);
        let accept_workers = Arc::clone(&workers);
        let accept_seq = Arc::clone(&seq);

        let accept_thread = thread::spawn(move || {
            while !accept_stopped.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        if let Ok(dup) = stream.try_clone() {
                            lock(&accept_state).all_streams.push(dup);
                        }
                        lock(&accept_state).connections_accepted += 1;
                        let st = Arc::clone(&accept_state);
                        let cv = Arc::clone(&accept_cv);
                        let stop = Arc::clone(&accept_stopped);
                        let id = accept_seq.fetch_add(1, Ordering::Relaxed);
                        let jh = thread::spawn(move || serve_conn(id, stream, st, cv, stop));
                        lock(&accept_workers).push(jh);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            _dir: temp,
            dir,
            socket,
            token_path,
            handle: FakeOmpHandle {
                state,
                cv,
                stopped: Arc::clone(&stopped),
            },
            stopped,
            accept_thread: Some(accept_thread),
            workers,
            seq,
        }
    }

    pub fn handle(&self) -> FakeOmpHandle {
        self.handle.clone()
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn seq(&self) -> u64 {
        self.seq.load(Ordering::Relaxed)
    }
}

impl Drop for FakeOmpDaemon {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        let streams = std::mem::take(&mut lock(&self.handle.state).all_streams);
        for s in streams {
            let _ = s.shutdown(Shutdown::Both);
        }
        lock(&self.handle.state).delayed_releases.clear();
        self.handle.cv.notify_all();
        if let Some(t) = self.accept_thread.take() {
            let _ = t.join();
        }
        let workers = std::mem::take(&mut *lock(&self.workers));
        for w in workers {
            let _ = w.join();
        }
    }
}

fn write_all_split(
    writer: &Arc<Mutex<UnixStream>>,
    bytes: &[u8],
    chunks: Option<usize>,
    delay: Duration,
) -> io::Result<()> {
    let mut stream = lock(writer);
    match chunks {
        Some(n) if n > 1 && bytes.len() > 1 => {
            let step = (bytes.len() / n).max(1);
            for part in bytes.chunks(step) {
                stream.write_all(part)?;
                stream.flush()?;
                if !delay.is_zero() {
                    thread::sleep(delay);
                }
            }
            Ok(())
        }
        _ => {
            stream.write_all(bytes)?;
            stream.flush()
        }
    }
}

fn serve_conn(
    _conn_id: u64,
    stream: UnixStream,
    state: Arc<Mutex<State>>,
    cv: Arc<Condvar>,
    stopped: Arc<AtomicBool>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let Ok(writer_stream) = stream.try_clone() else {
        return;
    };
    let writer = Arc::new(Mutex::new(writer_stream));
    let mut reader = BufReader::new(stream);
    let mut line = String::new();

    loop {
        if stopped.load(Ordering::Acquire) {
            return;
        }
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => break,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => return,
        }
    }
    let Ok(hello) = serde_json::from_str::<Value>(line.trim()) else {
        let _ = write_all_split(
            &writer,
            br#"{"error":"Malformed daemon hello"}"#,
            None,
            Duration::ZERO,
        );
        return;
    };
    let (join_delay, ctrl_ver, caps, expected_token, split_chunks, split_delay) = {
        let mut st = lock(&state);
        if let Some(tok) = hello.get("token").and_then(Value::as_str) {
            st.tokens_received.push(tok.to_owned());
        }
        st.control_hellos.push(hello.clone());
        (
            st.behavior.join_delay,
            st.behavior.control_version,
            st.behavior.caps.clone(),
            st.behavior.expected_token.clone(),
            st.behavior.split_chunks,
            st.behavior.split_delay,
        )
    };
    if !join_delay.is_zero() {
        thread::sleep(join_delay);
    }
    if hello.get("token").and_then(Value::as_str) != Some(expected_token.as_str()) {
        let _ = write_all_split(
            &writer,
            b"{\"error\":\"Daemon authentication failed\"}\n",
            split_chunks,
            split_delay,
        );
        return;
    }
    if hello.get("v").and_then(Value::as_u64) != Some(1) {
        let msg = format!(
            "{{\"error\":\"Daemon protocol 1 does not match client protocol {:?}\"}}\n",
            hello.get("v")
        );
        let _ = write_all_split(&writer, msg.as_bytes(), split_chunks, split_delay);
        return;
    }
    let welcome = format!(
        "{}\n",
        json!({
            "v": ctrl_ver,
            "daemon": {
                "pid": std::process::id(),
                "build": "19.8.14",
                "startedAt": 1_760_000_000_000u64,
            },
            "caps": caps,
        })
    );
    if write_all_split(&writer, welcome.as_bytes(), split_chunks, split_delay).is_err() {
        return;
    }

    loop {
        if stopped.load(Ordering::Acquire) {
            return;
        }
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => return,
        }
        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
            return;
        };
        let id = req.get("id").and_then(Value::as_str).unwrap_or("unknown");
        let op = req.get("op").and_then(Value::as_str).unwrap_or("");
        lock(&state).control_ops.push(op.to_owned());
        match op {
            "open" => {
                let reply = format!(
                    "{}\n",
                    json!({
                        "id": id,
                        "ok": true,
                        "result": {
                            "unit": { "id": UNIT_ID, "kind": "agents", "key": "room" },
                            "lease": LEASE_ID,
                            "created": true,
                        }
                    })
                );
                if write_all_split(&writer, reply.as_bytes(), split_chunks, split_delay).is_err() {
                    return;
                }
            }
            "attach" => {
                let reply = format!(
                    "{}\n",
                    json!({
                        "id": id,
                        "ok": true,
                        "result": {
                            "unit": { "id": UNIT_ID, "kind": "agents", "key": "room" },
                        }
                    })
                );
                let (roster, joined, malformed, oversized, stall, drop_after, raw_after) = {
                    let mut st = lock(&state);
                    st.room_attaches += 1;
                    st.room_closed = false;
                    st.joined_at_least_once = true;
                    st.room_writer = Some(Arc::clone(&writer));
                    if let Ok(dup) = lock(&writer).try_clone() {
                        st.room_streams.push(dup);
                    }
                    let peers = st.peers.iter().map(FakePeer::to_wire).collect::<Vec<_>>();
                    let b = st.behavior.clone();
                    (
                        peers,
                        b.joined_extra_roster,
                        b.send_malformed_on_roster,
                        b.send_oversized_on_roster,
                        b.stall_room_reads,
                        b.drop_mid_read_after,
                        b.send_raw_after_join,
                    )
                };
                cv.notify_all();
                let mut initial = reply.into_bytes();
                if malformed {
                    initial.extend_from_slice(b"{not valid json\n");
                } else if oversized {
                    let big = format!(
                        "{{\"t\":\"roster\",\"peers\":[{{\"pid\":1,\"project\":\"/\",\"status\":\"idle\",\"title\":\"{}\"}}]}}\n",
                        "x".repeat((1 << 20) + 128)
                    );
                    initial.extend_from_slice(big.as_bytes());
                } else {
                    let r1 = format!("{}\n", json!({"t": "roster", "peers": roster}));
                    if joined {
                        initial.extend_from_slice(r1.as_bytes());
                        initial.extend_from_slice(r1.as_bytes());
                    } else {
                        if write_all_split(&writer, &initial, split_chunks, split_delay).is_err() {
                            mark_room_closed(&state, &cv);
                            return;
                        }
                        initial = r1.into_bytes();
                    }
                }
                if write_all_split(&writer, &initial, split_chunks, split_delay).is_err() {
                    mark_room_closed(&state, &cv);
                    return;
                }
                if let Some(raw) = raw_after {
                    let _ = write_all_split(
                        &writer,
                        format!("{raw}\n").as_bytes(),
                        split_chunks,
                        split_delay,
                    );
                }
                if stall {
                    while !stopped.load(Ordering::Acquire) {
                        thread::sleep(Duration::from_millis(20));
                    }
                    mark_room_closed(&state, &cv);
                    return;
                }
                if let Some(n) = drop_after {
                    let mut buf = vec![0u8; n];
                    let _ = reader.read(&mut buf);
                    mark_room_closed(&state, &cv);
                    return;
                }
                serve_room(reader, writer, state, cv, stopped);
                return;
            }
            _ => {
                let reply = format!(
                    "{}\n",
                    json!({"id": id, "ok": false, "error": format!("Unknown daemon operation {op}")})
                );
                let _ = write_all_split(&writer, reply.as_bytes(), split_chunks, split_delay);
            }
        }
    }
}

fn mark_room_closed(state: &Arc<Mutex<State>>, cv: &Arc<Condvar>) {
    let mut st = lock(state);
    st.room_writer = None;
    st.room_closed = true;
    cv.notify_all();
}

fn serve_room(
    mut reader: BufReader<UnixStream>,
    writer: Arc<Mutex<UnixStream>>,
    state: Arc<Mutex<State>>,
    cv: Arc<Condvar>,
    stopped: Arc<AtomicBool>,
) {
    let mut line = String::new();
    loop {
        if stopped.load(Ordering::Acquire) {
            break;
        }
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }
        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
            break;
        };
        let t = msg.get("t").and_then(Value::as_str).unwrap_or("");
        match t {
            "state" => {
                lock(&state).published_states.push(msg);
                cv.notify_all();
            }
            "receipt" => {
                lock(&state).receipts_received.push(msg);
                cv.notify_all();
            }
            "send" => {
                let mode = {
                    let mut st = lock(&state);
                    st.sends_received.push(msg.clone());
                    st.last_send_id += 1;
                    st.behavior
                        .receipt_queue
                        .pop_front()
                        .unwrap_or_else(|| st.behavior.default_receipt.clone())
                };
                cv.notify_all();
                let id = msg
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let to_pid = msg.get("toPid").and_then(Value::as_u64).unwrap_or(0) as u32;
                let to = msg
                    .get("to")
                    .and_then(Value::as_str)
                    .unwrap_or("Main")
                    .to_owned();
                let from = msg
                    .get("from")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                dispatch_send_mode(mode, id, to_pid, to, from, &writer, &state, &cv);
            }
            _ => {}
        }
    }
    mark_room_closed(&state, &cv);
}

#[allow(clippy::too_many_arguments)]
fn dispatch_send_mode(
    mode: ReceiptMode,
    id: String,
    to_pid: u32,
    to: String,
    from: String,
    writer: &Arc<Mutex<UnixStream>>,
    state: &Arc<Mutex<State>>,
    cv: &Arc<Condvar>,
) {
    let (split_chunks, split_delay) = {
        let st = lock(state);
        (st.behavior.split_chunks, st.behavior.split_delay)
    };
    match mode {
        ReceiptMode::Admit(outcome) => {
            let frame = format!(
                "{}\n",
                json!({"t": "receipt", "id": id, "receipt": {"to": to, "outcome": outcome}})
            );
            let _ = write_all_split(writer, frame.as_bytes(), split_chunks, split_delay);
        }
        ReceiptMode::Fail(err) => {
            let frame = format!(
                "{}\n",
                json!({"t": "receipt", "id": id, "receipt": {"to": to, "outcome": "failed", "error": err}})
            );
            let _ = write_all_split(writer, frame.as_bytes(), split_chunks, split_delay);
        }
        ReceiptMode::Delayed { tag, then } => {
            let w = Arc::clone(writer);
            let st = Arc::clone(state);
            let c = Arc::clone(cv);
            lock(state).delayed_releases.push((
                tag,
                Box::new(move || dispatch_send_mode(*then, id, to_pid, to, from, &w, &st, &c)),
            ));
        }
        ReceiptMode::ReplyBeforeReceipt {
            reply,
            receipt,
            receipt_delay,
        } => {
            let deliver = format!(
                "{}\n",
                json!({
                    "t": "deliver",
                    "id": format!("deliv-{id}"),
                    "fromPid": to_pid,
                    "from": "Main",
                    "to": from,
                    "body": reply,
                })
            );
            let _ = write_all_split(writer, deliver.as_bytes(), split_chunks, split_delay);
            if let Some(rcpt) = receipt {
                let w = Arc::clone(writer);
                let st = Arc::clone(state);
                let c = Arc::clone(cv);
                thread::spawn(move || {
                    if !receipt_delay.is_zero() {
                        thread::sleep(receipt_delay);
                    }
                    dispatch_send_mode(*rcpt, id, to_pid, to, from, &w, &st, &c);
                });
            }
        }
        ReceiptMode::AdmitAndReply {
            outcome,
            reply,
            reply_delay,
        } => {
            let rcpt = format!(
                "{}\n",
                json!({"t": "receipt", "id": id, "receipt": {"to": to, "outcome": outcome}})
            );
            let _ = write_all_split(writer, rcpt.as_bytes(), split_chunks, split_delay);
            let w = Arc::clone(writer);
            thread::spawn(move || {
                if !reply_delay.is_zero() {
                    thread::sleep(reply_delay);
                }
                let deliver = format!(
                    "{}\n",
                    json!({
                        "t": "deliver",
                        "id": format!("deliv-{id}"),
                        "fromPid": to_pid,
                        "from": "Main",
                        "to": from,
                        "body": reply,
                    })
                );
                let _ = write_all_split(&w, deliver.as_bytes(), split_chunks, split_delay);
            });
        }
        ReceiptMode::DropConnection => {
            let _ = lock(writer).shutdown(Shutdown::Both);
            mark_room_closed(state, cv);
        }
        ReceiptMode::Silent => {}
        ReceiptMode::Malformed(line) => {
            let _ = write_all_split(
                writer,
                format!("{line}\n").as_bytes(),
                split_chunks,
                split_delay,
            );
        }
        ReceiptMode::Oversized => {
            let big = format!(
                "{{\"t\":\"receipt\",\"id\":\"{id}\",\"receipt\":{{\"to\":\"{to}\",\"outcome\":\"failed\",\"error\":\"{}\"}}}}\n",
                "e".repeat((1 << 20) + 128)
            );
            let _ = write_all_split(writer, big.as_bytes(), None, Duration::ZERO);
        }
    }
}
