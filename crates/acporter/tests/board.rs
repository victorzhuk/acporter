//! Board scenarios on a pseudo-terminal against a scripted daemon peer:
//! request scope, deterministic rendering, late and expired pages, narrow
//! layouts, unsafe labels, offline startup, restart while selected, and
//! terminal restoration. No user manager.

use std::ffi::OsStr;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::Shutdown;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

mod support;

use support::{Pty, Screen, has_hex64, wait_screen};

/// The default tier needs `setsid` to give the board its own session.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    assert!(
        std::env::split_paths(&path).any(|dir| dir.join("setsid").is_file()),
        "missing prerequisite: setsid must be on PATH"
    );
}

fn write_frame(mut stream: &UnixStream, frame: &str) {
    stream
        .write_all(frame.as_bytes())
        .expect("the fake frame reaches the board");
}

fn ok_frame(id: u64, value: &Value) -> String {
    format!("{{\"id\":{id},\"ok\":{value}}}\n")
}

fn error_frame(id: u64, code: &str, message: &str) -> String {
    format!("{{\"id\":{id},\"error\":{{\"code\":{code:?},\"message\":{message:?}}}}}\n")
}

/// `cwd|workspace|source|cursor|from|to|limit` of one history request, with
/// `-` for an absent field.
fn history_signature(request: &Value) -> String {
    let name = |key: &str| {
        request
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| "-".to_owned())
    };
    let number = |key: &str| {
        request
            .get(key)
            .and_then(Value::as_u64)
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_owned())
    };
    format!(
        "{}|{}|{}|{}|{}|{}|{}",
        name("cwd"),
        name("workspace"),
        name("source"),
        name("cursor"),
        number("from"),
        number("to"),
        number("limit"),
    )
}

fn signature_matches(pattern: &str, signature: &str) -> bool {
    pattern
        .split('|')
        .zip(signature.split('|'))
        .all(|(part, value)| part == "*" || part == value)
}

#[derive(Clone)]
enum PageReply {
    Page(Value),
    Fault { code: String, message: String },
}

/// The scripted terminal reply of one control operation.
#[derive(Clone)]
enum ControlReply {
    Ok(Value),
    /// A permission frame followed by a completed `end_turn` answer.
    Permission,
    Error {
        code: String,
        message: String,
    },
}

/// One held reply: its pre-rendered frames and the test-side release
/// channel.
type HeldReply = (Vec<String>, Sender<Vec<String>>);

/// The scripted terminal reply of one `peers` request.
#[derive(Clone)]
enum PeersReply {
    Ok(Value),
    Error { code: String, message: String },
}

#[derive(Default)]
struct ScriptState {
    snapshot: Option<Value>,
    pages: Vec<(String, PageReply)>,
    control: Vec<(String, ControlReply)>,
    peers_reply: Option<PeersReply>,
    peer_send_reply: Option<ControlReply>,
    worker_control: bool,
    peer_messaging: bool,
    hold: bool,
    hold_control: bool,
    hold_peers: bool,
    hold_peer_send: bool,
    held: Vec<HeldReply>,
    held_peers: Vec<HeldReply>,
    held_peer_send: Vec<HeldReply>,
    requests: Vec<Value>,
    peer_requests: Vec<(Instant, Value)>,
    connections: Vec<UnixStream>,
}

#[derive(Default)]
struct Script {
    inner: Mutex<ScriptState>,
}

impl Script {
    fn lock(&self) -> std::sync::MutexGuard<'_, ScriptState> {
        self.inner.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn set_snapshot(&self, value: Value) {
        self.lock().snapshot = Some(value);
    }

    fn set_page(&self, signature: &str, value: Value) {
        self.lock()
            .pages
            .push((signature.to_owned(), PageReply::Page(value)));
    }

    fn set_fault(&self, signature: &str, code: &str, message: &str) {
        self.lock().pages.push((
            signature.to_owned(),
            PageReply::Fault {
                code: code.to_owned(),
                message: message.to_owned(),
            },
        ));
    }

    /// Swaps the scripted page of one signature for a fault, so a repeat
    /// of the same query fails instead of replaying the successful page.
    fn fail_page(&self, signature: &str, code: &str, message: &str) {
        let mut state = self.lock();
        if let Some(entry) = state
            .pages
            .iter_mut()
            .find(|(pattern, _)| pattern == signature)
        {
            *entry = (
                signature.to_owned(),
                PageReply::Fault {
                    code: code.to_owned(),
                    message: message.to_owned(),
                },
            );
        }
    }

    /// Swaps the scripted page of one signature for a well-formed frame
    /// whose payload breaks the feed envelope.
    fn corrupt_page(&self, signature: &str, value: Value) {
        let mut state = self.lock();
        if let Some(entry) = state
            .pages
            .iter_mut()
            .find(|(pattern, _)| pattern == signature)
        {
            *entry = (signature.to_owned(), PageReply::Page(value));
        }
    }

    /// Whether the fake hello advertises `workerControl`; the default stays
    /// the flagless daemon every pre-control test relies on.
    fn set_worker_control(&self, on: bool) {
        self.lock().worker_control = on;
    }

    fn set_peer_messaging(&self, on: bool) {
        self.lock().peer_messaging = on;
    }

    fn set_peers(&self, value: Value) {
        self.lock().peers_reply = Some(PeersReply::Ok(value));
    }

    fn fail_peers(&self, code: &str, message: &str) {
        self.lock().peers_reply = Some(PeersReply::Error {
            code: code.to_owned(),
            message: message.to_owned(),
        });
    }

    fn set_peer_send(&self, reply: ControlReply) {
        self.lock().peer_send_reply = Some(reply);
    }

    fn hold_peers(&self, hold: bool) {
        self.lock().hold_peers = hold;
    }

    fn release_peers(&self) {
        let mut state = self.lock();
        state.hold_peers = false;
        for (frames, sender) in state.held_peers.drain(..) {
            let _ = sender.send(frames);
        }
    }

    fn hold_peer_send(&self, hold: bool) {
        self.lock().hold_peer_send = hold;
    }

    fn release_peer_send(&self) {
        let mut state = self.lock();
        state.hold_peer_send = false;
        for (frames, sender) in state.held_peer_send.drain(..) {
            let _ = sender.send(frames);
        }
    }

    fn peer_requests(&self) -> Vec<(Instant, Value)> {
        self.lock().peer_requests.clone()
    }

    /// Scripts the terminal reply of one control op. An unscripted control
    /// op answers `ok`.
    fn set_control(&self, op: &str, reply: ControlReply) {
        self.lock().control.push((op.to_owned(), reply));
    }

    fn hold_pages(&self, hold: bool) {
        self.lock().hold = hold;
    }

    /// Holds the terminal reply of the next control op until `release`.
    fn hold_control(&self, hold: bool) {
        self.lock().hold_control = hold;
    }

    fn release(&self) {
        let mut state = self.lock();
        state.hold = false;
        for (frames, sender) in state.held.drain(..) {
            let _ = sender.send(frames);
        }
    }

    fn drop_connections(&self) {
        let mut state = self.lock();
        for connection in state.connections.drain(..) {
            let _ = connection.shutdown(Shutdown::Both);
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.lock().requests.clone()
    }

    fn register(&self, connection: UnixStream) {
        self.lock().connections.push(connection);
    }

    fn answer(&self, writer: &UnixStream, line: &[u8], held: &Sender<Vec<String>>) {
        let value: Value = match serde_json::from_slice(line) {
            Ok(value) => value,
            Err(_) => return,
        };
        let id = value.get("id").and_then(Value::as_u64).unwrap_or(0);
        match value.get("op").and_then(Value::as_str) {
            Some("hello") => {
                let (wc, pm) = {
                    let state = self.lock();
                    (state.worker_control, state.peer_messaging)
                };
                let mut ok = json!({"revision": 1, "build": "fake"});
                if wc {
                    ok["workerControl"] = json!(true);
                }
                if pm {
                    ok["peerMessaging"] = json!(true);
                }
                write_frame(writer, &format!("{{\"ok\":{ok}}}\n"));
            }
            Some("snapshot") => {
                self.lock().requests.push(value);
                let snapshot = self.lock().snapshot.clone().unwrap_or_else(|| json!({}));
                write_frame(writer, &ok_frame(id, &snapshot));
            }
            Some("history") => {
                let signature = history_signature(&value);
                let unfiltered = value.get("source").is_none();
                self.lock().requests.push(value);
                let reply = {
                    let state = self.lock();
                    state
                        .pages
                        .iter()
                        .find(|(pattern, _)| signature_matches(pattern, &signature))
                        .map(|(_, reply)| reply.clone())
                };
                match reply {
                    Some(PageReply::Fault { code, message }) => {
                        write_frame(writer, &error_frame(id, &code, &message));
                    }
                    Some(PageReply::Page(page)) => {
                        let mut state = self.lock();
                        if state.hold && unfiltered {
                            let frames = vec![ok_frame(id, &page)];
                            state.held.push((frames, held.clone()));
                            drop(state);
                        } else {
                            drop(state);
                            write_frame(writer, &ok_frame(id, &page));
                        }
                    }
                    None => write_frame(
                        writer,
                        &error_frame(id, "history_unavailable", "no scripted page"),
                    ),
                }
            }
            Some(op @ ("interrupt" | "kill" | "message")) => {
                self.lock().requests.push(value.clone());
                let scripted = self
                    .lock()
                    .control
                    .iter()
                    .find(|(name, _)| name == op)
                    .map(|(_, reply)| reply.clone());
                match scripted.unwrap_or(ControlReply::Ok(json!({}))) {
                    ControlReply::Ok(value) => {
                        let frame = ok_frame(id, &value);
                        let mut state = self.lock();
                        if state.hold_control {
                            state.hold_control = false;
                            state.held.push((vec![frame], held.clone()));
                            drop(state);
                        } else {
                            drop(state);
                            write_frame(writer, &frame);
                        }
                    }
                    ControlReply::Error { code, message } => {
                        write_frame(writer, &error_frame(id, &code, &message));
                    }
                    ControlReply::Permission => {
                        write_frame(writer, &permission_frame(id));
                        write_frame(
                            writer,
                            &ok_frame(id, &json!({"stopReason": "end_turn", "answer": "ok"})),
                        );
                    }
                }
            }
            Some("peers") => {
                let reply = {
                    let mut state = self.lock();
                    state.requests.push(value.clone());
                    state.peer_requests.push((Instant::now(), value));
                    state.peers_reply.clone()
                };
                match reply {
                    Some(PeersReply::Ok(peers)) => {
                        let frame = ok_frame(id, &peers);
                        let mut state = self.lock();
                        if state.hold_peers {
                            state.held_peers.push((vec![frame], held.clone()));
                        } else {
                            drop(state);
                            write_frame(writer, &frame);
                        }
                    }
                    Some(PeersReply::Error { code, message }) => {
                        let frame = error_frame(id, &code, &message);
                        let mut state = self.lock();
                        if state.hold_peers {
                            state.held_peers.push((vec![frame], held.clone()));
                        } else {
                            drop(state);
                            write_frame(writer, &frame);
                        }
                    }
                    None => write_frame(
                        writer,
                        &error_frame(id, "mesh_disabled", "OMP mesh backend is disabled"),
                    ),
                }
            }
            Some("peer-send") => {
                self.lock().requests.push(value.clone());
                let scripted = self.lock().peer_send_reply.clone();
                match scripted.unwrap_or(ControlReply::Ok(
                    json!({"outcome": "no_reply", "reason": "not_requested"}),
                )) {
                    ControlReply::Ok(res) => {
                        let frame = ok_frame(id, &res);
                        let mut state = self.lock();
                        if state.hold_peer_send {
                            state.held_peer_send.push((vec![frame], held.clone()));
                        } else {
                            drop(state);
                            write_frame(writer, &frame);
                        }
                    }
                    ControlReply::Error { code, message } => {
                        let frame = error_frame(id, &code, &message);
                        let mut state = self.lock();
                        if state.hold_peer_send {
                            state.held_peer_send.push((vec![frame], held.clone()));
                        } else {
                            drop(state);
                            write_frame(writer, &frame);
                        }
                    }
                    ControlReply::Permission => {
                        write_frame(
                            writer,
                            &error_frame(id, "invalid_request", "peers do not ask permissions"),
                        );
                    }
                }
            }
            Some("decision") => {
                self.lock().requests.push(value);
            }
            _ => write_frame(
                writer,
                &error_frame(
                    id,
                    "invalid_request",
                    "the fake answers snapshot and history",
                ),
            ),
        }
    }

    fn serve(script: &Arc<Script>, stream: UnixStream) {
        let reader = stream.try_clone().expect("the connection clones for reads");
        script.register(stream);
        let (held_tx, held_rx) = mpsc::channel::<Vec<String>>();
        let owned = Arc::clone(script);
        thread::spawn(move || {
            let writer = reader
                .try_clone()
                .expect("the connection clones for writes");
            let mut reader = BufReader::new(reader);
            let mut line = Vec::new();
            loop {
                while let Ok(frames) = held_rx.try_recv() {
                    for frame in frames {
                        write_frame(&writer, &frame);
                    }
                }
                line.clear();
                match reader.read_until(b'\n', &mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => owned.answer(&writer, &line, &held_tx),
                }
            }
        });
    }
}

struct Fake {
    stopped: Arc<AtomicBool>,
    listener: Mutex<Option<UnixListener>>,
    script: Arc<Script>,
}

impl Fake {
    /// Binds `<runtime>/acporter.sock` and answers every connection through
    /// the script. Dropping the value stops the listener and closes the
    /// accepted connections, which ends the per-connection threads.
    fn start(runtime: &Path) -> (Fake, Arc<Script>) {
        let path = runtime.join("acporter.sock");
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path).expect("the fake daemon binds the socket");
        listener
            .set_nonblocking(true)
            .expect("the listener turns non-blocking");
        let script = Arc::new(Script::default());
        let stopped = Arc::new(AtomicBool::new(false));
        let accept_script = Arc::clone(&script);
        let accept_stopped = Arc::clone(&stopped);
        let retained = listener
            .try_clone()
            .expect("the listener clones for the drop path");
        thread::spawn(move || {
            while !accept_stopped.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => Script::serve(&accept_script, stream),
                    Err(ref error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(30));
                    }
                    Err(_) => break,
                }
            }
        });
        let fake = Fake {
            stopped: Arc::clone(&stopped),
            listener: Mutex::new(Some(retained)),
            script: Arc::clone(&script),
        };
        (fake, script)
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.script.drop_connections();
        drop(
            self.listener
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take(),
        );
    }
}

struct Board {
    runtime: tempfile::TempDir,
    canon: String,
    fake: Option<Fake>,
    script: Option<Arc<Script>>,
    pty: Pty,
    screen: Screen,
}

/// The board command: a clean environment with the fake runtime, the
/// workspace as the working directory.
fn board_command(exe: &Path, runtime: &Path, ws: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(exe);
    command.args(args);
    command.env_clear();
    command.env("HOME", std::env::var_os("HOME").expect("HOME is set"));
    command.env("PATH", std::env::var_os("PATH").expect("PATH is set"));
    command.env("LANG", "C");
    command.env("XDG_RUNTIME_DIR", runtime);
    command.current_dir(ws);
    command
}

fn board_base(args: &[&str]) -> (tempfile::TempDir, PathBuf, Command) {
    let runtime = support::private_dir();
    let ws = runtime.path().join("ws");
    fs::create_dir_all(&ws).expect("the workspace directory is created");
    let canonical = fs::canonicalize(&ws).expect("the workspace path resolves");
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));
    let mut argv = vec!["board"];
    argv.extend_from_slice(args);
    let command = board_command(&exe, runtime.path(), &canonical, &argv);
    (runtime, canonical, command)
}

fn board_parts(
    args: &[&str],
    spawn: impl FnOnce(&mut Command) -> Pty,
) -> (tempfile::TempDir, PathBuf, Pty) {
    let (runtime, canonical, mut command) = board_base(args);
    let pty = spawn(&mut command);
    (runtime, canonical, pty)
}

fn start_offline(args: &[&str]) -> Board {
    let (runtime, canonical, pty) = board_parts(args, |command| Pty::spawn(command, 120, 40));
    Board {
        canon: canonical.to_string_lossy().into_owned(),
        runtime,
        fake: None,
        script: None,
        pty,
        screen: Screen::new(120, 40),
    }
}

fn start(args: &[&str], setup: impl FnOnce(&Script, &str)) -> Board {
    let (runtime, canonical, mut command) = board_base(args);
    let (fake, script) = Fake::start(runtime.path());
    setup(&script, &canonical.to_string_lossy());
    let pty = Pty::spawn(&mut command, 120, 40);
    Board {
        canon: canonical.to_string_lossy().into_owned(),
        runtime,
        fake: Some(fake),
        script: Some(script),
        pty,
        screen: Screen::new(120, 40),
    }
}

impl Board {
    fn start_fake(&mut self, setup: impl FnOnce(&Script, &str)) -> Arc<Script> {
        let runtime = self.runtime.path().to_path_buf();
        let (fake, script) = Fake::start(&runtime);
        setup(&script, &self.canon);
        self.fake = Some(fake);
        let handle = Arc::clone(&script);
        self.script = Some(script);
        handle
    }

    fn script(&self) -> Arc<Script> {
        self.script
            .as_ref()
            .expect("the fake script is running")
            .clone()
    }
}

fn wait_connected(board: &mut Board, seconds: u64) -> bool {
    wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(seconds),
        |text| text.contains("  connected  sample"),
    )
}

fn wait_ready(
    board: &mut Board,
    deadline: Duration,
    mut ready: impl FnMut(&Board) -> bool,
) -> bool {
    let end = Instant::now() + deadline;
    loop {
        board.screen.poll(&board.pty);
        if ready(board) {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn resize_to(board: &mut Board, cols: u16, rows: u16) {
    board.pty.resize(cols, rows);
    board.screen.resize(cols, rows);
}

/// Sends a key with a gap, so the next key lands in its own poll slice and
/// cannot merge into an Alt chord.
fn press(board: &Board, keys: &[u8]) {
    board.pty.send(keys);
    thread::sleep(Duration::from_millis(300));
}

fn quit(mut board: Board) {
    board.pty.send(b"q");
    let status = board
        .pty
        .wait(Duration::from_secs(5))
        .expect("the board quits on q");
    assert_restored(&board.pty, status);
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

fn traffic() -> Value {
    json!({
        "ipc": {"in": {"bytes": 507, "frames": 4}, "out": {"bytes": 538, "frames": 8}},
        "acp": {"in": {"bytes": 1542, "frames": 11}, "out": {"bytes": 611, "frames": 5}}
    })
}

fn snapshot(instance: &str, key: &str, label: &str) -> Value {
    let key = json!(key);
    let label = json!(label);
    json!({
        "v": 1,
        "instance": instance,
        "startedAt": "2026-11-27T09:00:00.000Z",
        "sampledAt": "2026-11-27T10:00:00.000Z",
        "sampleAgeMs": 1000,
        "scope": {"workspace": key.clone(), "label": label.clone()},
        "limits": {"maxSessions": 16},
        "slots": {"used": 3, "pendingStarts": 1},
        "workers": [
            {
                "id": 3,
                "source": "pi",
                "workspace": key.clone(),
                "label": label.clone(),
                "state": "busy",
                "agent": null,
                "turnAgeMs": 80000,
                "lastActivityMs": 5000,
                "lastOutcome": "end_turn",
                "resources": {
                    "memoryBytes": 1048576,
                    "cpuUsec": 1200000,
                    "cpuUtil": 0.12,
                    "ageMs": 2000,
                    "state": "ok"
                }
            },
            {
                "id": 7,
                "source": "codex",
                "workspace": key.clone(),
                "label": label.clone(),
                "state": "busy",
                "agent": null,
                "turnAgeMs": 95000,
                "permissionWaitMs": 80000,
                "lastActivityMs": 90000,
                "resources": {}
            },
            {
                "id": 9,
                "source": null,
                "workspace": null,
                "label": null,
                "state": "starting",
                "agent": null,
                "resources": {}
            }
        ],
        "traffic": traffic(),
        "turns": {"completed": 12, "outcomes": {}},
        "histograms": {},
        "rejections": {},
        "backpressure": {},
        "coverage": {},
        "history": {"state": "ok"},
        "exporter": {"mode": "noop"},
        "engines": [],
        "sources": ["agy", "dsh", "omp", "peer"]
    })
}

fn all_snapshot(instance: &str) -> Value {
    json!({
        "v": 1,
        "instance": instance,
        "startedAt": "2026-11-27T09:00:00.000Z",
        "sampledAt": "2026-11-27T10:00:00.000Z",
        "sampleAgeMs": 1000,
        "scope": {"workspace": null, "label": "*"},
        "limits": {"maxSessions": 16},
        "slots": {"used": 3, "pendingStarts": 1},
        "workers": [
            {
                "id": 5,
                "source": "pi",
                "workspace": "key-a",
                "label": "a/proj",
                "state": "busy",
                "turnAgeMs": 80000,
                "lastActivityMs": 5000,
                "lastOutcome": "end_turn",
                "resources": {
                    "memoryBytes": 1048576,
                    "cpuUsec": 1200000,
                    "cpuUtil": 0.12,
                    "ageMs": 2000,
                    "state": "ok"
                }
            },
            {
                "id": 6,
                "source": "codex",
                "workspace": "key-b",
                "label": "b/proj",
                "state": "idle",
                "lastActivityMs": 5000,
                "resources": {}
            }
        ],
        "traffic": traffic(),
        "turns": {"completed": 12, "outcomes": {}},
        "histograms": {},
        "rejections": {},
        "backpressure": {},
        "coverage": {},
        "history": {"state": "ok"},
        "exporter": {"mode": "noop"},
        "engines": [],
        "workspaces": [
            {"key": "key-a", "label": "a/proj"},
            {"key": "key-b", "label": "b/proj"}
        ],
        "sources": ["agy", "dsh", "omp", "peer"]
    })
}

/// Sixty minutes newest first: ten gap minutes, ten zero minutes, and data
/// with the given turn count.
fn trend_rows(turns: u64) -> Vec<Value> {
    (600..=659)
        .rev()
        .map(|minute| {
            let at = minute * 60;
            if minute < 610 {
                json!({"at": at, "state": "gap", "reason": "storage"})
            } else if minute < 620 {
                json!({"at": at, "state": "zero"})
            } else {
                json!({
                    "at": at,
                    "state": "data",
                    "turns": turns,
                    "traffic": {
                        "ipc": {"in": {"bytes": 30, "frames": 1}, "out": {"bytes": 60, "frames": 2}},
                        "acp": {"in": {"bytes": 90, "frames": 3}, "out": {"bytes": 120, "frames": 4}}
                    }
                })
            }
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn finding(
    at: u64,
    detector: &str,
    rule: &str,
    source: &str,
    key: &str,
    label: &str,
    evidence: Value,
) -> Value {
    json!({
        "at": at,
        "detector": detector,
        "rule": rule,
        "severity": "warning",
        "source": source,
        "workspace": key,
        "label": label,
        "evidence": evidence
    })
}

fn newest_page(key: &str, label: &str, rule: &str, cursor: Option<&str>) -> Value {
    json!({
        "v": 1,
        "workspace": {"key": key, "label": label},
        "from": 600,
        "to": 660,
        "rows": trend_rows(3),
        "findings": [
            finding(
                39000,
                "runtime",
                rule,
                "codex",
                key,
                label,
                json!({"elapsedMs": 80000, "limitMs": 300000, "worker": 7}),
            ),
            finding(
                38400,
                "retry",
                "possible_loop_execute",
                "pi",
                key,
                label,
                json!({"failures": 5, "windowMs": 40000, "worker": 3}),
            )
        ],
        "cursor": cursor
    })
}

fn variant_page(from: u64, turns: u64, findings: Vec<Value>) -> Value {
    json!({
        "v": 1,
        "workspace": null,
        "from": from,
        "to": from + 60,
        "rows": trend_rows(turns),
        "findings": findings,
        "cursor": null
    })
}

fn workspace_fixture(script: &Script, key: &str) {
    script.set_snapshot(snapshot("a1", key, "own/proj"));
    script.set_page(
        &format!("{key}|-|-|-|-|-|60"),
        newest_page(key, "own/proj", "permission_deadline", None),
    );
}

/// The workspace fixture with the additive fields of a current daemon:
/// full identity, measured counters and per-worker ACP traffic on the
/// busy worker 3.
fn modern_snapshot(instance: &str, key: &str, label: &str) -> Value {
    let mut value = snapshot(instance, key, label);
    value["workers"][0]["model"] = json!("GLM-4");
    value["workers"][0]["role"] = json!("reviewer");
    value["workers"][0]["provider"] = json!("zai");
    value["workers"][0]["effort"] = json!("high");
    value["workers"][0]["mode"] = json!("code");
    value["workers"][0]["readOnly"] = json!(false);
    value["workers"][0]["uptimeMs"] = json!(123000);
    value["workers"][0]["turns"] = json!(27);
    value["workers"][0]["lastTurnMs"] = json!(45000);
    value["workers"][0]["tools"] = json!({"read.completed": 3, "execute.failed": 1});
    value["workers"][0]["traffic"] = json!({
        "acp": {"in": {"bytes": 1542, "frames": 11}, "out": {"bytes": 611, "frames": 5}}
    });
    value
}

/// One worker per state plus busy ties, all unattributed so the table
/// stays flat: idle 3, starting 5, busy 7, waiting 9, and busy 11/13/15
/// with rising, later and missing last-activity stamps.
fn state_snapshot(instance: &str, key: &str, label: &str) -> Value {
    let mut value = snapshot(instance, key, label);
    value["workers"] = json!([
        {"id": 3, "source": "pi", "workspace": key, "label": label, "state": "idle",
         "lastActivityMs": 5000, "resources": {}},
        {"id": 5, "source": "pi", "workspace": key, "label": label, "state": "starting",
         "lastActivityMs": 6000, "resources": {}},
        {"id": 7, "source": "pi", "workspace": key, "label": label, "state": "busy",
         "turnAgeMs": 80000, "lastActivityMs": 7000, "resources": {}},
        {"id": 9, "source": "pi", "workspace": key, "label": label, "state": "busy",
         "permissionWaitMs": 80000, "lastActivityMs": 80000, "resources": {}},
        {"id": 11, "source": "codex", "workspace": key, "label": label, "state": "busy",
         "turnAgeMs": 80000, "lastActivityMs": 1000, "resources": {}},
        {"id": 13, "source": "codex", "workspace": key, "label": label, "state": "busy",
         "turnAgeMs": 80000, "lastActivityMs": 5000, "resources": {}},
        {"id": 15, "source": "codex", "workspace": key, "label": label, "state": "busy",
         "turnAgeMs": 80000, "resources": {}}
    ]);
    value["sources"] = json!(["codex", "pi"]);
    value
}

/// The table row line of one worker id, without border, marker, padding.
fn row_of(board: &Board, id: u64) -> Option<String> {
    let marker = format!("{id} ");
    board.screen.lines().into_iter().find(|line| {
        line.trim_start_matches(['\u{2502}', '>', ' '])
            .starts_with(&marker)
    })
}

fn assert_no_handle(board: &mut Board) {
    board.screen.poll(&board.pty);
    let text = board.screen.text();
    assert!(
        !has_hex64(&text),
        "no session handle reaches the screen: {text}"
    );
}

/// The permission frame the board declines on a message turn's behalf.
fn permission_frame(id: u64) -> String {
    format!(
        "{{\"id\":{id},\"permission\":{{\"action\":\"act-1\",\"toolCallId\":\"tool-1\",\
         \"title\":\"Run command?\",\"options\":[{{\"id\":\"opt-allow\",\"name\":\"Allow\",\
         \"kind\":\"allow_once\"}},{{\"id\":\"opt-reject\",\"name\":\"Reject\",\
         \"kind\":\"reject_once\"}}],\"expiresInMs\":30000}}}}\n"
    )
}

/// The first recorded request of one op, polled until the fake answers it.
fn request_of(script: &Script, op: &str) -> Value {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(request) = script
            .requests()
            .into_iter()
            .find(|request| request.get("op").and_then(Value::as_str) == Some(op))
        {
            return request;
        }
        assert!(
            Instant::now() < end,
            "the {op} request never reached the fake"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// The recorded control and decision frames, in arrival order.
fn control_ops(script: &Script) -> Vec<Value> {
    script
        .requests()
        .into_iter()
        .filter(|request| {
            matches!(
                request.get("op").and_then(Value::as_str),
                Some("interrupt" | "kill" | "message" | "decision")
            )
        })
        .collect()
}

/// The workspace fixture with two host controllers and one unattributed
/// worker, so the main table groups under three headers.
fn grouped_snapshot(instance: &str, key: &str, label: &str) -> Value {
    let mut value = snapshot(instance, key, label);
    value["workers"][0]["controller"] = json!("agy");
    value["workers"][1]["controller"] = json!("codex");
    value
}

/// P1: the board starts against a missing socket, shows the outage in raw
/// mode, connects once the fake appears, and scopes every request to the
/// launch workspace.
#[test]
fn board_offline_startup_reconnects_and_restores_the_terminal() {
    require_prerequisites();
    let mut board = start_offline(&[]);
    let offline = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| {
            text.contains("  disconnected")
                && text.contains("daemon: cannot connect to the daemon:")
        },
    );
    assert!(
        offline,
        "the offline board shows the outage: {}",
        board.screen.text()
    );
    let raw = board.pty.termios();
    assert_eq!(
        raw.c_lflag & (libc::ICANON | libc::ECHO),
        0,
        "the terminal stays raw while offline"
    );
    let script = board.start_fake(|script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "permission_deadline", None),
        );
    });
    let reconnected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && !text.contains("stale"),
    );
    assert!(reconnected, "the board reconnects: {}", board.screen.text());
    let canon = board.canon.clone();
    let conforming = wait_ready(&mut board, Duration::from_secs(12), |_| {
        let requests = script.requests();
        let has_history = requests
            .iter()
            .any(|request| request.get("op").and_then(Value::as_str) == Some("history"));
        has_history
            && requests
                .iter()
                .all(|request| match request.get("op").and_then(Value::as_str) {
                    Some("snapshot") => {
                        request.get("cwd").and_then(Value::as_str) == Some(canon.as_str())
                    }
                    Some("history") => {
                        request.get("cwd").and_then(Value::as_str) == Some(canon.as_str())
                            && request.get("limit").and_then(Value::as_u64) == Some(60)
                    }
                    _ => true,
                })
    });
    assert!(
        conforming,
        "every request names the workspace: {:?}",
        script.requests()
    );
    quit(board);
}

#[test]
fn board_rejects_a_non_utf8_cwd_unless_all_is_requested() {
    require_prerequisites();
    let runtime = support::private_dir();
    let bad = runtime.path().join(OsStr::from_bytes(b"ws-\xff"));
    fs::create_dir_all(&bad).expect("the non-UTF-8 workspace directory is created");
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"));

    let mut scoped = board_command(&exe, runtime.path(), &bad, &["board"]);
    let mut pty = Pty::spawn(&mut scoped, 120, 40);
    let status = pty
        .wait(Duration::from_secs(10))
        .expect("the scoped board exits");
    assert_eq!(status.code(), Some(1), "the scoped board rejects the cwd");
    let deadline = Instant::now() + Duration::from_secs(5);
    let output = loop {
        let text = String::from_utf8_lossy(&pty.output()).replace("\r\n", "\n");
        if text.contains("acporter: the working directory is not valid UTF-8") {
            break text;
        }
        assert!(Instant::now() < deadline, "the scoped board wrote {text:?}");
        thread::sleep(Duration::from_millis(10));
    };
    assert!(
        !output.contains("\u{1b}[?1049h"),
        "the scoped board rejects before entering the alternate screen: {output:?}"
    );

    let (fake, script) = Fake::start(runtime.path());
    script.set_snapshot(all_snapshot("a1"));
    script.set_page(
        "-|-|-|-|-|-|60",
        newest_page("key-a", "a/proj", "all_marker", None),
    );
    let mut command = board_command(&exe, runtime.path(), &bad, &["board", "--all"]);
    let pty = Pty::spawn(&mut command, 120, 40);
    let mut screen = Screen::new(120, 40);
    let rendered = wait_screen(&pty, &mut screen, Duration::from_secs(10), |text| {
        text.contains("all workspaces (2)")
            && text.contains("  connected  sample")
            && text.contains("all_marker")
    });
    assert!(
        rendered,
        "the --all board renders from a non-UTF-8 cwd: {}",
        screen.text()
    );
    let requests = script.requests();
    assert!(
        requests.iter().all(|request| request.get("cwd").is_none()),
        "--all sends no cwd: {requests:?}"
    );
    let board = Board {
        runtime,
        canon: String::new(),
        fake: Some(fake),
        script: Some(script),
        pty,
        screen,
    };
    quit(board);
}

/// P2: both scopes render the scripted observation deterministically, the
/// `--all` view sends no `cwd`, and the `w` and `s` selectors change the
/// request and the rendered page.
#[test]
fn board_default_and_all_scopes_render_deterministic_observations() {
    require_prerequisites();

    // Run 1: workspace scope. The right split inspector tracks the
    // selected worker without Enter; the table keeps the identity columns
    // and drops the timing and resource ones until the inspector hides.
    let mut board = start(&[], workspace_fixture);
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("acporter board  own/proj  connected  sample 1s")
                && text.contains(
                    "workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16",
                )
                && text.contains("IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f")
                && text.contains("Findings  last 60 min")
                && text.contains("10:50:00  warning  runtime  permission_deadline  codex")
                && text.contains("10:40:00  warning  retry  possible_loop_execute  pi")
                && text.contains(">7")
                && text.contains("codex")
                && text.contains("waiting")
                && text.contains("1m20s")
                && text.contains("ROLE")
                && text.contains("MODEL")
        },
    );
    assert!(
        ready,
        "the workspace board renders: {}",
        board.screen.text()
    );
    let text = board.screen.text();
    assert!(
        !text.contains(">3") && !text.contains(">9"),
        "only worker 7 is selected: {text}"
    );
    assert!(
        !text.contains("MEM") && !text.contains("OUTCOME"),
        "the split inspector narrows the table to identity columns: {text}"
    );
    let detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("Worker 7")
                && text.contains("permission wait 1m20s")
                && text.contains("last outcome -")
        },
    );
    assert!(
        detail,
        "the split inspector tracks the selected worker: {}",
        board.screen.text()
    );
    press(&board, b"p");
    let widened = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("1m35s")
                && text.contains("1m30s")
                && text.contains("MEM")
                && text.contains("OUTCOME")
                && !text.contains("Worker 7")
        },
    );
    assert!(
        widened,
        "hiding the inspector widens the table: {}",
        board.screen.text()
    );
    press(&board, b"p");
    let split = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 7") && !text.contains("MEM"),
    );
    assert!(split, "the inspector returns: {}", board.screen.text());
    board.pty.send(b"\t");
    let finding_detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("detector runtime")
                && text.contains("rule permission_deadline")
                && text.contains("evidence elapsedMs=80000")
                && text.contains("evidence limitMs=300000")
                && text.contains("evidence worker=7")
                && text.contains("10:50:00.000Z")
        },
    );
    assert!(
        finding_detail,
        "the finding detail renders: {}",
        board.screen.text()
    );
    let text = board.screen.text();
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
    board.pty.send(b"\t");
    let workers_focus = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 7"),
    );
    assert!(
        workers_focus,
        "tab returns the inspector to the worker: {}",
        board.screen.text()
    );
    board.pty.send(b"h");
    let history = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("History  own/proj  all sources  10:00..11:00 UTC  newest")
                && text.contains("\u{2588}")
                && text.contains("\u{2591}")
                && text.contains("unavailable \u{2591} (10 min)")
        },
    );
    assert!(history, "the history view renders: {}", board.screen.text());
    quit(board);

    // Run 2: daemon scope.
    let mut board = start(&["--all"], |script, _key| {
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            variant_page(
                600,
                3,
                vec![
                    finding(
                        39000,
                        "runtime",
                        "all_marker",
                        "peer",
                        "key-a",
                        "a/proj",
                        json!({"worker": 5}),
                    ),
                    finding(
                        38400,
                        "retry",
                        "all_marker",
                        "peer",
                        "key-b",
                        "b/proj",
                        json!({"worker": 6}),
                    ),
                ],
            ),
        );
        script.set_page(
            "-|key-a|-|-|-|-|60",
            variant_page(
                120,
                5,
                vec![finding(
                    39000,
                    "runtime",
                    "key_marker",
                    "peer",
                    "key-a",
                    "a/proj",
                    json!({"worker": 5}),
                )],
            ),
        );
        script.set_page(
            "-|key-a|agy|-|-|-|60",
            variant_page(
                240,
                7,
                vec![finding(
                    39000,
                    "runtime",
                    "agy_marker",
                    "agy",
                    "key-a",
                    "a/proj",
                    json!({"worker": 5}),
                )],
            ),
        );
    });
    let script = board.script();
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("all workspaces (2)")
                && text.contains("a/proj")
                && text.contains("b/proj")
                && text.contains(">5")
        },
    );
    assert!(
        ready,
        "the all-workspace board renders: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    let requests = script.requests();
    assert!(
        requests.iter().all(|request| request.get("cwd").is_none()),
        "the daemon scope sends no cwd: {:?}",
        requests
    );
    board.pty.send(b"\t");
    let finding_detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("workspace a/proj") && text.contains("detector runtime"),
    );
    assert!(
        finding_detail,
        "the finding names its workspace: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    press(&board, b"\x1b");
    board.pty.send(b"h");
    let history = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("History  all workspaces  all sources  10:00..11:00 UTC  newest")
                && text.contains("max turns 3")
        },
    );
    assert!(
        history,
        "the unfiltered page renders: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    board.pty.send(b"w");
    let workspace = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("History  a/proj  all sources  02:00..03:00 UTC  newest")
                && text.contains("max turns 5")
        },
    );
    assert!(
        workspace,
        "the workspace page renders: {}",
        board.screen.text()
    );
    let last = script
        .requests()
        .iter()
        .rev()
        .find(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .expect("a history request is recorded")
        .clone();
    assert_eq!(
        last.get("workspace").and_then(Value::as_str),
        Some("key-a"),
        "the selector names the workspace: {last}"
    );
    assert!(last.get("cwd").is_none(), "the selector omits cwd: {last}");
    board.pty.send(b"s");
    let source = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("History  a/proj  agy  04:00..05:00 UTC  newest")
                && text.contains("max turns 7")
        },
    );
    assert!(source, "the source page renders: {}", board.screen.text());
    let last = script
        .requests()
        .iter()
        .rev()
        .find(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .expect("a history request is recorded")
        .clone();
    assert_eq!(
        last.get("source").and_then(Value::as_str),
        Some("agy"),
        "the source selector names agy: {last}"
    );
    assert_eq!(
        last.get("workspace").and_then(Value::as_str),
        Some("key-a"),
        "the workspace filter survives the source change: {last}"
    );
    assert_no_handle(&mut board);
    press(&board, b"\x1b");
    let main_kept = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        text.contains("all_marker") && !text.contains("agy_marker") && text.contains(">5")
    });
    assert!(
        main_kept,
        "main keeps the launch-scope feed and its rows: {}",
        board.screen.text()
    );
    quit(board);
}

/// P3: a held reply of the old filter arrives after the filtered page and
/// never reaches the screen; main keeps its launch-scope feed, so the
/// History filter never changes the findings shown there.
#[test]
fn board_discards_a_late_history_page_after_a_filter_change() {
    require_prerequisites();
    let mut board = start(&["--all"], |script, _key| {
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            variant_page(
                600,
                3,
                vec![finding(
                    39000,
                    "runtime",
                    "all_marker",
                    "peer",
                    "key-a",
                    "a/proj",
                    json!({"worker": 5}),
                )],
            ),
        );
        script.set_page(
            "-|-|agy|-|-|-|60",
            variant_page(
                120,
                5,
                vec![finding(
                    39000,
                    "runtime",
                    "agy_marker",
                    "agy",
                    "key-a",
                    "a/proj",
                    json!({"worker": 5}),
                )],
            ),
        );
        script.hold_pages(true);
    });
    let script = board.script();
    assert!(
        wait_connected(&mut board, 10),
        "the board connects: {}",
        board.screen.text()
    );
    board.pty.send(b"h");
    let opened = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        text.contains("History  all workspaces  all sources")
            && !text.contains("10:00..11:00")
            && !text.contains("max turns")
    });
    assert!(
        opened,
        "the held reply keeps the chart empty: {}",
        board.screen.text()
    );
    board.pty.send(b"s");
    let switched = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        text.contains("History  all workspaces  agy  02:00..03:00 UTC  newest")
            && text.contains("max turns 5")
    });
    assert!(
        switched,
        "the filtered page renders before the late delivery: {}",
        board.screen.text()
    );
    script.release();
    thread::sleep(Duration::from_millis(1500));
    board.screen.poll(&board.pty);
    let text = board.screen.text();
    assert!(
        text.contains("History  all workspaces  agy  02:00..03:00 UTC  newest"),
        "the title keeps the filter after the late delivery: {text}"
    );
    assert!(
        text.contains("max turns 5"),
        "the late page does not replace the chart: {text}"
    );
    assert!(
        !text.contains("max turns 3") && !text.contains("10:00..11:00"),
        "the stale page stays invisible: {text}"
    );
    let last = script
        .requests()
        .iter()
        .rev()
        .find(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .expect("a history request is recorded")
        .clone();
    assert_eq!(
        last.get("source").and_then(Value::as_str),
        Some("agy"),
        "the filter reaches the request: {last}"
    );
    assert_eq!(
        last.get("limit").and_then(Value::as_u64),
        Some(60),
        "the filtered page asks for the newest hour: {last}"
    );
    assert!(
        last.get("cursor").is_none()
            && last.get("cwd").is_none()
            && last.get("workspace").is_none(),
        "the filtered request is unscoped: {last}"
    );
    board.pty.send(b"\x1b");
    let markers = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        text.contains("all_marker") && !text.contains("agy_marker")
    });
    assert!(
        markers,
        "main keeps the unfiltered launch-scope findings: {}",
        board.screen.text()
    );
    quit(board);
}

/// P4: an expired cursor faults into a note with the preceding interval and
/// an immediate fresh query.
#[test]
fn board_replaces_an_expired_cursor_page_with_a_fresh_query() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "new_marker", Some("tok1")),
        );
        script.set_fault(
            &format!("{key}|-|-|tok1|-|-|-"),
            "expired_cursor",
            "retention removed the page",
        );
    });
    let script = board.script();
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("  connected  sample")
                && text.contains("findings unavailable: findings feed: retention removed the page")
                && !text.contains("new_marker")
        },
    );
    assert!(
        ready,
        "the board connects and reports the feed fault: {}",
        board.screen.text()
    );
    let requests_before_history = script.requests();
    let before_history = requests_before_history.len();
    let main_histories: Vec<Value> = requests_before_history
        .into_iter()
        .filter(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .collect();
    assert!(
        main_histories
            .iter()
            .any(|request| request.get("cursor").and_then(Value::as_str) == Some("tok1")),
        "Main followed the cursor before History: {main_histories:?}"
    );
    board.pty.send(b"h");
    let newest = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("10:00..11:00 UTC  newest") && !text.contains("history loading"),
    );
    assert!(newest, "the newest page renders: {}", board.screen.text());
    board.pty.send(b"\x1b[5~");
    let note = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains(
                "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page",
            )
        },
    );
    assert!(note, "the expiry note renders: {}", board.screen.text());
    let histories: Vec<Value> = script
        .requests()
        .into_iter()
        .skip(before_history)
        .filter(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .collect();
    assert_eq!(
        histories
            .iter()
            .filter(|request| request.get("cursor").and_then(Value::as_str) == Some("tok1"))
            .count(),
        1,
        "History records its own cursor attempt: {histories:?}"
    );
    let older = histories
        .get(
            histories
                .len()
                .checked_sub(2)
                .expect("two history requests are recorded"),
        )
        .expect("the cursor request is recorded");
    let fresh = histories.last().expect("the fresh request is recorded");
    assert_eq!(
        older.get("cursor").and_then(Value::as_str),
        Some("tok1"),
        "the older page follows the cursor: {older}"
    );
    assert!(
        older.get("limit").is_none(),
        "the older page carries no limit: {older}"
    );
    assert!(
        fresh.get("cursor").is_none(),
        "the fresh query drops the cursor: {fresh}"
    );
    assert_eq!(
        fresh.get("limit").and_then(Value::as_u64),
        Some(60),
        "the fresh query asks for the newest hour: {fresh}"
    );
    let fresh_shown = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("10:00..11:00 UTC  newest"),
    );
    assert!(
        fresh_shown,
        "the newest page is shown again: {}",
        board.screen.text()
    );
    press(&board, b"\x1b");
    board.pty.send(b"h");
    let cleared = wait_ready(&mut board, Duration::from_secs(3), |board| {
        !board.screen.text().contains("History page 09:00..10:00")
    });
    assert!(
        cleared,
        "the note clears after leaving and reopening: {}",
        board.screen.text()
    );
    quit(board);
}

/// P5: unsafe reply text arrives sanitized, narrow widths keep the state and
/// wait columns, and the size hint shows its prefix and its full form.
#[test]
fn board_narrow_resize_keeps_state_and_wait_age_and_sanitizes_labels() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        let mut snapshot = snapshot("a1", key, "own/proj");
        snapshot["scope"]["label"] = json!("\u{1b}]0;pwn\u{7}own/proj");
        snapshot["workers"][1]["source"] = json!("co\u{1b}[2Jdex");
        script.set_snapshot(snapshot);
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "re\u{1b}[31msize", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("\u{fffd}]0;pwn\u{fffd}own/proj")
                && text.contains("co\u{fffd}[2Jdex")
                && text.contains("re\u{fffd}[31msize")
        },
    );
    assert!(
        ready,
        "the unsafe text arrives sanitized: {}",
        board.screen.text()
    );
    resize_to(&mut board, 50, 24);
    let narrow = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("STATE")
                && text.contains("WAIT")
                && text.contains("waiting")
                && text.contains("1m20s")
                && !text.contains("OUTCOME")
                && !text.contains("MEM")
                // The board must have repainted at the narrow size: only a
                // frame drawn at 50 columns closes the panel border there,
                // while a wide frame merely loses its right half.
                && text
                    .lines()
                    .any(|line| line.starts_with("\u{250c}Workers") && line.ends_with('\u{2510}'))
        },
    );
    assert!(
        narrow,
        "the narrow layout keeps state and wait age: {}",
        board.screen.text()
    );
    resize_to(&mut board, 120, 40);
    let wide = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("ROLE")
                && text.contains("MODEL")
                && !text.contains("MEM")
                && !text.contains("OUTCOME")
        },
    );
    assert!(
        wide,
        "the split inspector keeps the identity columns: {}",
        board.screen.text()
    );
    press(&board, b"p");
    let full = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("MEM") && text.contains("OUTCOME"),
    );
    assert!(
        full,
        "hiding the inspector returns the full layout: {}",
        board.screen.text()
    );
    press(&board, b"p");
    resize_to(&mut board, 40, 8);
    let hint = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("acporter board needs at least 46x10;"),
    );
    assert!(
        hint,
        "the hint prefix shows on a narrow screen: {}",
        board.screen.text()
    );
    resize_to(&mut board, 120, 9);
    let full_hint = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("acporter board needs at least 46x10; this terminal is 120x9"),
    );
    assert!(
        full_hint,
        "the whole hint fits when only the height fails: {}",
        board.screen.text()
    );
    resize_to(&mut board, 120, 40);
    let restored = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Workers") && !text.contains("needs at least"),
    );
    assert!(
        restored,
        "growing back from the size hint restores the board: {}",
        board.screen.text()
    );
    quit(board);
}

/// P6: `q`, Ctrl-C and a closed output terminal each restore the terminal;
/// the closed output terminal exits 1 with one board line, and only the
/// library cursor restore may join it.
#[test]
fn board_restores_the_terminal_on_quit_interrupt_and_terminal_failure() {
    require_prerequisites();
    {
        let mut board = start(&[], workspace_fixture);
        assert!(
            wait_connected(&mut board, 10),
            "the board connects: {}",
            board.screen.text()
        );
        quit(board);
    }
    {
        let mut board = start(&[], workspace_fixture);
        assert!(
            wait_connected(&mut board, 10),
            "the board connects: {}",
            board.screen.text()
        );
        board.pty.send(b"\x03");
        let status = board
            .pty
            .wait(Duration::from_secs(5))
            .expect("the board exits on Ctrl-C");
        assert_restored(&board.pty, status);
    }
    {
        // Split terminals: the input pair stays the controlling terminal
        // and carries keys and cursor replies, the output pair is the one
        // that fails, and the stderr pty keeps the diagnostics readable.
        let stderr_pty = Pty::spawn(&mut Command::new("cat"), 120, 40);
        let (runtime, canonical, pty) = board_parts(&[], |command| {
            Pty::spawn_split(command, 120, 40, &stderr_pty)
        });
        let mut board = Board {
            canon: canonical.to_string_lossy().into_owned(),
            runtime,
            fake: None,
            script: None,
            pty,
            screen: Screen::new(120, 40),
        };
        let script = board.start_fake(workspace_fixture);
        script.set_snapshot(snapshot("a1", &board.canon, "own/proj"));
        assert!(
            wait_connected(&mut board, 10),
            "the board connects: {}",
            board.screen.text()
        );
        let raw = board.pty.termios();
        assert_eq!(
            raw.c_lflag & (libc::ICANON | libc::ECHO),
            0,
            "the board holds the input terminal in raw mode"
        );
        board.pty.close_output_master();
        let status = board
            .pty
            .wait(Duration::from_secs(5))
            .expect("the board exits when the output terminal closes");
        assert_eq!(
            status.code(),
            Some(1),
            "the terminal failure exits with 1: {status}"
        );
        let stderr = String::from_utf8_lossy(&stderr_pty.output()).into_owned();
        let lines: Vec<&str> = stderr.lines().filter(|line| !line.is_empty()).collect();
        let owned: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|line| line.starts_with("acporter: "))
            .collect();
        assert_eq!(
            owned.len(),
            1,
            "the board owns exactly one stderr line: {stderr:?}"
        );
        assert!(
            owned[0].starts_with("acporter: cannot use the terminal: "),
            "the board names the terminal failure: {stderr:?}"
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.starts_with("Failed to show the cursor: "))
                .count(),
            1,
            "only the library cursor restore joins the board line: {stderr:?}"
        );
        assert_eq!(lines.len(), 2, "no other stderr output exists: {stderr:?}");
        let original = board.pty.original_termios();
        let restored = board.pty.termios();
        assert_termios_restored(&original, &restored);
        drop(board);
        drop(stderr_pty);
    }
}

#[test]
fn board_handles_resize_and_quit_during_stalled_handshake() {
    require_prerequisites();
    let (runtime, canonical, mut command) = board_base(&[]);
    let socket = runtime.path().join("acporter.sock");
    let listener = UnixListener::bind(&socket).expect("stalled socket binds");
    let (accepted_tx, accepted_rx) = mpsc::channel();
    let _server = thread::spawn(move || {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept() {
            let _ = accepted_tx.send(());
            held.push(stream);
        }
    });
    let pty = Pty::spawn(&mut command, 120, 40);
    let mut board = Board {
        canon: canonical.to_string_lossy().into_owned(),
        runtime,
        fake: None,
        script: None,
        pty,
        screen: Screen::new(120, 40),
    };
    accepted_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("board connects to stalled socket");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(1),
            |text| text.contains("connecting")
        ),
        "connecting state renders: {}",
        board.screen.text()
    );
    let resize_start = Instant::now();
    resize_to(&mut board, 45, 10);
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_millis(250),
            |text| text.contains("needs at least 46x10")
        ),
        "resize renders within 250ms: {}",
        board.screen.text()
    );
    assert!(resize_start.elapsed() <= Duration::from_millis(250));
    let quit_start = Instant::now();
    board.pty.send(b"q");
    let status = board
        .pty
        .wait(Duration::from_millis(250))
        .expect("board quits within 250ms while handshake stalls");
    assert!(quit_start.elapsed() <= Duration::from_millis(250));
    assert_restored(&board.pty, status);
}

#[test]
fn board_stalled_handshake_times_out_at_deadline_and_reconnects() {
    require_prerequisites();
    let (runtime, canonical, mut command) = board_base(&[]);
    let socket = runtime.path().join("acporter.sock");
    let listener = UnixListener::bind(&socket).expect("stalled socket binds");
    let (accepted_tx, accepted_rx) = mpsc::channel();
    let _server = thread::spawn(move || {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept() {
            let _ = accepted_tx.send(Instant::now());
            held.push(stream);
        }
    });
    let pty = Pty::spawn(&mut command, 120, 40);
    let mut board = Board {
        canon: canonical.to_string_lossy().into_owned(),
        runtime,
        fake: None,
        script: None,
        pty,
        screen: Screen::new(120, 40),
    };
    let first = accepted_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first connect arrives");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(4),
            |text| text.contains("disconnected") && text.contains("handshake")
        ),
        "handshake times out visibly: {}",
        board.screen.text()
    );
    let second = accepted_rx
        .recv_timeout(Duration::from_secs(4))
        .expect("board retries after deadline");
    assert!(
        second.duration_since(first) >= Duration::from_millis(1800),
        "attempt waits until CONNECT deadline before retry: {:?}",
        second.duration_since(first)
    );
    quit(board);
}

/// P7: a daemon restart drops the old selection, keeps stale rows through
/// the outage, and replaces them with the fresh snapshot.
#[test]
fn board_restart_clears_the_selection_and_replaces_old_rows() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        let mut early = snapshot("a1", key, "own/proj");
        early["workers"] = json!([
            {"id": 9, "source": "old-nine", "workspace": key, "state": "busy", "resources": {}}
        ]);
        script.set_snapshot(early);
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    let selected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains(">9") && text.contains("old-nine"),
    );
    assert!(
        selected,
        "the first run selects worker 9: {}",
        board.screen.text()
    );
    let mut late = snapshot("b2", &board.canon, "own/proj");
    late["workers"] = json!([
        {"id": 3, "source": "new-three", "workspace": board.canon, "state": "busy", "permissionWaitMs": 1000, "resources": {}},
        {"id": 9, "source": "new-nine", "workspace": board.canon, "state": "idle", "resources": {}}
    ]);
    script.set_snapshot(late);
    script.drop_connections();
    let stale = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("  disconnected")
                && text.contains("Workers (stale")
                && text.contains("old-nine")
        },
    );
    assert!(
        stale,
        "the outage keeps the stale rows: {}",
        board.screen.text()
    );
    let replaced = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("  connected  sample")
                && text.contains("new-three")
                && text.contains("new-nine")
                && text.contains(">3")
                && !text.contains("old-nine")
        },
    );
    assert!(
        replaced,
        "the fresh snapshot replaces the rows: {}",
        board.screen.text()
    );
    let line = board
        .screen
        .lines()
        .into_iter()
        .find(|line| line.contains("new-nine"))
        .expect("the new idle row is listed");
    assert!(
        !line.contains(">9"),
        "the stale selection marker is gone: {line}"
    );
    quit(board);
}

/// The control keys address the snapshot worker id: a confirmed kill sends
/// one worker-addressed frame scoped to the launch workspace, interrupt and
/// message follow, a declined confirmation and a cancelled editor send
/// nothing, and a single-controller table stays flat.
#[test]
fn board_control_keys_send_worker_addressed_frames() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_control(
            "message",
            ControlReply::Ok(json!({"stopReason": "end_turn", "answer": "ok"})),
        );
    });
    let script = board.script();
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">7"),
    );
    assert!(ready, "the board connects: {}", board.screen.text());
    assert!(
        !board.screen.text().contains("\u{25BE} unknown ("),
        "a single controller renders no header: {}",
        board.screen.text()
    );
    press(&board, b"z");
    assert!(
        wait_ready(&mut board, Duration::from_secs(3), |board| {
            !board.screen.text().contains("\u{25BE} unknown (")
        }),
        "the fold key stays a no-op on a flat table: {}",
        board.screen.text()
    );

    press(&board, b"k");
    let confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 7? y/N"),
    );
    assert!(
        confirm,
        "the kill confirmation shows: {}",
        board.screen.text()
    );
    press(&board, b"n");
    assert!(
        wait_ready(&mut board, Duration::from_secs(3), |board| {
            !board.screen.text().contains("Kill worker 7")
        }),
        "a declined confirmation clears: {}",
        board.screen.text()
    );
    assert!(
        control_ops(&script).is_empty(),
        "a declined kill sends nothing: {:?}",
        control_ops(&script)
    );

    press(&board, b"k");
    let confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 7? y/N"),
    );
    assert!(
        confirm,
        "the kill confirmation returns: {}",
        board.screen.text()
    );
    press(&board, b"y");
    let kill = request_of(&script, "kill");
    assert_eq!(
        kill["worker"],
        json!(7),
        "the kill names the worker id: {kill}"
    );
    assert_eq!(
        kill["cwd"],
        json!(board.canon.as_str()),
        "the kill is scoped to the launch workspace: {kill}"
    );
    let closed = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("closed"),
    );
    assert!(
        closed,
        "the kill notes its outcome: {}",
        board.screen.text()
    );

    press(&board, b"i");
    let interrupt = request_of(&script, "interrupt");
    assert_eq!(
        interrupt["worker"],
        json!(7),
        "the interrupt names the worker id: {interrupt}"
    );
    assert_eq!(
        interrupt["cwd"],
        json!(board.canon.as_str()),
        "the interrupt is scoped to the launch workspace: {interrupt}"
    );
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("interrupted") }
        ),
        "the interrupt notes its outcome: {}",
        board.screen.text()
    );

    // Priority sort moves the waiting worker 7 to the first row: the
    // editor binds to the id, not to the cursor position.
    press(&board, b"o");
    let reordered = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("sort priority")
                && text.contains(">7")
                && text
                    .find("codex")
                    .is_some_and(|at7| text.find(" pi").is_some_and(|at3| at7 < at3))
        },
    );
    assert!(
        reordered,
        "priority sort moves the waiting row first: {}",
        board.screen.text()
    );
    press(&board, b"m");
    let editor = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: _  worker 7"),
    );
    assert!(
        editor,
        "the message editor names its bound worker: {}",
        board.screen.text()
    );
    board.pty.send(b"notify");
    thread::sleep(Duration::from_millis(200));
    board.pty.send(b"x");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("message: notifyx_") }
        ),
        "the editor holds typed text: {}",
        board.screen.text()
    );
    press(&board, b"\x7f");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("message: notify_") }
        ),
        "backspace edits the prompt: {}",
        board.screen.text()
    );
    // A refresh that makes worker 3 wait moves the rows around the
    // editor's bound worker: the binding follows the id, not the cursor.
    let mut reorder = snapshot("a1", &board.canon, "own/proj");
    reorder["workers"][0]["permissionWaitMs"] = json!(4000);
    script.set_snapshot(reorder);
    let kept = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("message: notify_  worker 7") && text.contains("4s"),
    );
    assert!(
        kept,
        "the editor keeps its bound worker across the reorder: {}",
        board.screen.text()
    );
    // While the message op is in flight its reply is held, so a kill
    // attempt is refused without any frame, and the busy note names the
    // in-flight worker.
    script.hold_control(true);
    press(&board, b"\r");
    let message = request_of(&script, "message");
    assert_eq!(
        message["worker"],
        json!(7),
        "the message names the worker: {message}"
    );
    assert_eq!(
        message["prompt"],
        json!("notify"),
        "the message carries the typed prompt: {message}"
    );
    assert_eq!(
        message["cwd"],
        json!(board.canon.as_str()),
        "the message is scoped to the launch workspace: {message}"
    );
    press(&board, b"k");
    let confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 7? y/N"),
    );
    assert!(
        confirm,
        "the kill confirmation arms over the in-flight op: {}",
        board.screen.text()
    );
    press(&board, b"y");
    thread::sleep(Duration::from_millis(600));
    board.screen.poll(&board.pty);
    let ops: Vec<String> = control_ops(&script)
        .into_iter()
        .map(|request| request["op"].as_str().expect("the op").to_owned())
        .collect();
    assert_eq!(
        ops,
        ["kill", "interrupt", "message"],
        "the busy kill sends no frame: {ops:?}"
    );
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("w7 control busy"),
        ),
        "the busy refusal names the in-flight worker: {}",
        board.screen.text()
    );
    script.release();
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("turn: end_turn \u{2014} ok") }
        ),
        "the message notes its turn outcome: {}",
        board.screen.text()
    );
    assert!(
        wait_ready(&mut board, Duration::from_secs(3), |board| {
            !board.screen.text().contains("control busy")
        }),
        "the outcome replaces the busy note: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// A malformed snapshot success on a healthy link revokes control
/// freshness: the armed kill disappears without a frame, a later `y`
/// queues nothing, and the next valid sample re-arms the selection and
/// dispatches exactly one kill.
#[test]
fn board_malformed_snapshot_disarms_controls_until_a_valid_sample() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(lone_worker_snapshot("a1", key, "a-nine"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">9"),
        ),
        "the board connects: {}",
        board.screen.text()
    );
    press(&board, b"k");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Kill worker 9? y/N"),
        ),
        "the kill confirmation arms: {}",
        board.screen.text()
    );

    script.set_snapshot(json!({}));
    let malformed = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("snapshot malformed") && !text.contains("Kill worker"),
    );
    assert!(
        malformed,
        "the malformed sample drops the armed confirmation: {}",
        board.screen.text()
    );
    press(&board, b"y");
    thread::sleep(Duration::from_millis(600));
    board.screen.poll(&board.pty);
    let ops = control_ops(&script);
    assert!(
        ops.is_empty(),
        "the stale y sends nothing after the malformed sample: {ops:?}"
    );
    press(&board, b"k");
    board.screen.poll(&board.pty);
    assert!(
        !board.screen.text().contains("Kill worker"),
        "arming waits for a valid sample: {}",
        board.screen.text()
    );

    script.set_snapshot(lone_worker_snapshot("a1", &board.canon, "a-nine"));
    let recovered = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| !text.contains("snapshot malformed") && text.contains(">9"),
    );
    assert!(
        recovered,
        "a valid sample clears the fault: {}",
        board.screen.text()
    );
    press(&board, b"k");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Kill worker 9? y/N"),
        ),
        "the valid sample re-arms the kill: {}",
        board.screen.text()
    );
    press(&board, b"y");
    let kill = request_of(&script, "kill");
    assert_eq!(
        kill["worker"],
        json!(9),
        "the fresh kill names the worker: {kill}"
    );
    let ops = control_ops(&script);
    assert_eq!(ops.len(), 1, "exactly one kill frame is sent: {ops:?}");
    assert_no_handle(&mut board);
    quit(board);
}

/// A message turn's permission request is declined on the worker's behalf
/// and its outcome renders as a note; a control fault renders its own note.
#[test]
fn board_control_permission_declines_and_faults_render_notes() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_control("message", ControlReply::Permission);
        script.set_control(
            "interrupt",
            ControlReply::Error {
                code: "busy".to_owned(),
                message: "the worker turns".to_owned(),
            },
        );
    });
    let script = board.script();
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| { text.contains("  connected  sample") && text.contains(">7") }
        ),
        "the board connects: {}",
        board.screen.text()
    );
    press(&board, b"m");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("message: _") }
        ),
        "the message editor opens: {}",
        board.screen.text()
    );
    board.pty.send(b"go");
    thread::sleep(Duration::from_millis(150));
    press(&board, b"\r");
    let decision = request_of(&script, "decision");
    assert_eq!(
        decision["action"],
        json!("act-1"),
        "the decision names the pending action: {decision}"
    );
    assert_eq!(
        decision["decision"],
        json!({"option": "opt-reject"}),
        "the board declines with the reject option: {decision}"
    );
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| { text.contains("turn: end_turn \u{2014} ok") }
        ),
        "the turn outcome renders as a note: {}",
        board.screen.text()
    );
    press(&board, b"p");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| {
                text.contains(
                    "w7 permission declined (approve via CLI); turn: end_turn \u{2014} ok",
                )
            },
        ),
        "the hidden-inspector footer names the worker, the decline, and the outcome: {}",
        board.screen.text()
    );

    press(&board, b"i");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("control failed: the worker turns") }
        ),
        "the control fault renders a note: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// A same-link instance change retires the in-flight control op with its
/// note: the old instance's delayed reply renders nothing, and a fresh
/// control on the replacement worker sends once without `control busy`.
#[test]
fn board_instance_change_drops_the_in_flight_control_and_its_note() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        let mut early = snapshot("a1", key, "own/proj");
        early["workers"] = json!([
            {"id": 9, "source": "old-nine", "workspace": key, "state": "busy", "resources": {}}
        ]);
        script.set_snapshot(early);
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_control(
            "message",
            ControlReply::Ok(json!({"stopReason": "end_turn", "answer": "stale answer"})),
        );
    });
    let script = board.script();
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">9"),
        ),
        "the board selects worker 9: {}",
        board.screen.text()
    );

    script.hold_control(true);
    press(&board, b"m");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: _"),
        ),
        "the message editor opens: {}",
        board.screen.text()
    );
    board.pty.send(b"ping");
    thread::sleep(Duration::from_millis(150));
    press(&board, b"\r");
    let stale = request_of(&script, "message");
    assert_eq!(
        stale["worker"],
        json!(9),
        "the old instance's message names worker 9: {stale}"
    );

    let mut late = snapshot("b2", board.canon.as_str(), "own/proj");
    late["workers"] = json!([
        {"id": 9, "source": "new-nine", "workspace": board.canon.as_str(), "state": "busy", "resources": {}}
    ]);
    script.set_snapshot(late);
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("new-nine") && !text.contains("old-nine"),
        ),
        "the replacement snapshot renders: {}",
        board.screen.text()
    );

    script.release();
    thread::sleep(Duration::from_millis(1500));
    board.screen.poll(&board.pty);
    let text = board.screen.text();
    assert!(
        !text.contains("stale answer") && !text.contains("turn:"),
        "the retired op's delayed reply renders nothing: {text}"
    );

    press(&board, b"i");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("interrupted"),
        ),
        "the fresh control notes its outcome: {}",
        board.screen.text()
    );
    let ops: Vec<String> = control_ops(&script)
        .into_iter()
        .map(|request| request["op"].as_str().expect("the op").to_owned())
        .collect();
    assert_eq!(
        ops,
        ["message", "interrupt"],
        "the fresh control sends once: {ops:?}"
    );
    let fresh = control_ops(&script)
        .last()
        .expect("the fresh control is recorded")
        .clone();
    assert_eq!(
        fresh["worker"],
        json!(9),
        "the fresh control names the replacement worker: {fresh}"
    );
    assert!(
        !board.screen.text().contains("control busy"),
        "the fresh control never reports busy: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// Without `workerControl` in the hello the control keys stay inert: no
/// control frame reaches the daemon and no confirmation or editor opens.
#[test]
fn board_without_worker_control_sends_no_control_frames() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| { text.contains("  connected  sample") && text.contains(">7") }
        ),
        "the board connects: {}",
        board.screen.text()
    );
    press(&board, b"k");
    press(&board, b"i");
    press(&board, b"m");
    board.pty.send(b"notify");
    thread::sleep(Duration::from_millis(150));
    press(&board, b"\r");
    thread::sleep(Duration::from_millis(600));
    board.screen.poll(&board.pty);
    let text = board.screen.text();
    assert!(
        !text.contains("Kill worker") && !text.contains("message:"),
        "the inert keys open no confirmation or editor: {text}"
    );
    let ops: Vec<String> = script
        .requests()
        .into_iter()
        .filter_map(|request| request.get("op").and_then(Value::as_str).map(str::to_owned))
        .collect();
    assert!(
        ops.iter()
            .all(|op| !matches!(op.as_str(), "interrupt" | "kill" | "message" | "decision")),
        "no control frame reaches the fake: {ops:?}"
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// Workers under two controllers group under sorted headers with the
/// unattributed bucket last; folds hide member rows, survive a snapshot
/// refresh, and Enter on a header toggles the group.
#[test]
fn board_groups_workers_by_controller_and_folds_survive_refreshes() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(grouped_snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    let grouped = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("\u{25BE} agy (1)")
                && text.contains("\u{25BE} codex (1)")
                && text.contains("\u{25BE} unknown (1)")
                && text.contains(">7")
        },
    );
    assert!(
        grouped,
        "the grouped table renders: {}",
        board.screen.text()
    );
    assert!(
        !board.screen.text().contains("\u{25B8}"),
        "every group starts unfolded: {}",
        board.screen.text()
    );

    press(&board, b"z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| {
                text.contains("\u{25B8} codex (1)")
                    && text.contains("\u{25BE} agy (1)")
                    && !text.contains(">7")
            }
        ),
        "the fold hides the member row: {}",
        board.screen.text()
    );
    assert!(
        !board.screen.text().contains("Worker 7"),
        "the parked header renders a neutral inspector: {}",
        board.screen.text()
    );

    press(&board, b"Z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| {
                text.contains("\u{25B8} agy (1)")
                    && text.contains("\u{25B8} codex (1)")
                    && text.contains("\u{25B8} unknown (1)")
                    && !text.contains(">3")
            }
        ),
        "fold all hides every member row: {}",
        board.screen.text()
    );
    press(&board, b"Z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("\u{25BE} agy (1)") && text.contains(">7") }
        ),
        "fold all unfolds every group again: {}",
        board.screen.text()
    );

    press(&board, b"z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("\u{25B8} codex (1)") }
        ),
        "the codex group folds again: {}",
        board.screen.text()
    );
    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("\u{25BE} codex (1)") && text.contains(">7") }
        ),
        "enter on a header unfolds the group: {}",
        board.screen.text()
    );

    press(&board, b"z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("\u{25B8} codex (1)") }
        ),
        "the codex group folds for the refresh: {}",
        board.screen.text()
    );
    let mut refreshed = grouped_snapshot("a1", &board.canon, "own/proj");
    refreshed["workers"][2]["state"] = json!("idle");
    script.set_snapshot(refreshed);
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| {
                text.contains("\u{25B8} codex (1)")
                    && !text.contains(">7")
                    && text.contains("idle 1")
            }
        ),
        "the fold survives the snapshot refresh: {}",
        board.screen.text()
    );

    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("\u{25BE} codex (1)") && text.contains(">7") }
        ),
        "the refreshed fold unfolds: {}",
        board.screen.text()
    );
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("Worker 7") && text.contains("controller codex") }
        ),
        "the restored row drives the inspector: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The Main filters compose with controller folds: a folded header counts
/// only its filtered members, the parked header keeps the cursor across
/// filters that still match its worker, Enter restores the worker before
/// any filter excludes it, a fully filtered table names the empty cause
/// and clears the selection, and the groups return with full counts
/// before parking re-arms.
#[test]
fn board_filtered_folds_derive_header_counts_and_drop_empty_groups() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        let mut value = grouped_snapshot("a1", key, "own/proj");
        value["workers"][0]["permissionWaitMs"] = json!(80000);
        let idle = json!({
            "id": 5, "source": "pi", "workspace": key, "label": "own/proj",
            "controller": "agy", "state": "idle", "resources": {}
        });
        value["workers"]
            .as_array_mut()
            .expect("the fixture rows")
            .insert(1, idle);
        script.set_snapshot(value);
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "fold_filter_marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("\u{25BE} agy (2)") && text.contains(">3"),
    );
    assert!(ready, "the grouped table renders: {}", board.screen.text());

    press(&board, b"z");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| {
                text.contains("> \u{25B8} agy (2)")
                    && text.contains("\u{25BE} codex (1)")
                    && text.contains("\u{25BE} unknown (1)")
                    && !text.contains(">3")
                    && !text.contains(">5")
            }
        ),
        "the fold parks the selected worker's header: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let active = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("> \u{25B8} agy (1)")
                && text.contains("filters: state active")
                && !text.contains(">7")
        },
    );
    assert!(
        active,
        "the parked header counts its filtered members: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let waiting = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("> \u{25B8} agy (1)")
                && !text.contains(">7")
                && !text.contains("unknown (")
        },
    );
    assert!(
        waiting,
        "the park survives the filter and the empty group drops out: {}",
        board.screen.text()
    );

    board.pty.send(b"\r");
    let restored = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("\u{25BE} agy (1)") && text.contains(">3"),
    );
    assert!(
        restored,
        "enter restores the parked worker before an excluding filter: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let empty = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("no workers match the filters")
                && !text.contains("\u{25B8}")
                && !text.contains("\u{25BE}")
                && !text.contains(">3")
        },
    );
    assert!(
        empty,
        "a fully filtered table names the cause: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let idle = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">5") && !text.contains("\u{25B8}") && !text.contains("\u{25BE}"),
    );
    assert!(
        idle,
        "the surviving group renders flat and re-arms the cursor: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let round_trip = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("\u{25BE} agy (2)")
                && text.contains("\u{25BE} codex (1)")
                && text.contains("\u{25BE} unknown (1)")
                && text.contains(">5")
        },
    );
    assert!(
        round_trip,
        "the groups return with full counts and the kept selection: {}",
        board.screen.text()
    );

    press(&board, b"z");
    let reparked = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("> \u{25B8} agy (2)") && !text.contains(">5") && !text.contains(">7"),
    );
    assert!(
        reparked,
        "the round trip leaves parking ready again: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The exact minimum screens render the full frame: 46x10 plain and 52x10
/// with `--all`, each with the Workers table and the compact findings pane.
#[test]
fn board_renders_at_the_exact_minimum_screens() {
    require_prerequisites();
    {
        let mut board = start(&[], |script, key| {
            script.set_snapshot(snapshot("a1", key, "own/proj"));
            script.set_page(
                &format!("{key}|-|-|-|-|-|60"),
                newest_page(key, "own/proj", "min_marker", None),
            );
        });
        resize_to(&mut board, 46, 10);
        let plain = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| {
                text.contains("min_marker")
                    && text.contains(">7")
                    && !text.contains("needs at least")
            },
        );
        assert!(plain, "the 46x10 board renders: {}", board.screen.text());
        assert_no_handle(&mut board);
        quit(board);
    }
    {
        let mut board = start(&["--all"], |script, key| {
            script.set_snapshot(all_snapshot("a1"));
            script.set_page(
                "-|-|-|-|-|-|60",
                newest_page(key, "own/proj", "min_all_marker", None),
            );
        });
        resize_to(&mut board, 52, 10);
        let all = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| {
                text.contains("min_all_marker")
                    && text.contains("WORKSPACE")
                    && text.contains(">5")
                    && !text.contains("needs at least")
            },
        );
        assert!(
            all,
            "the 52x10 all-scope board renders: {}",
            board.screen.text()
        );
        assert_no_handle(&mut board);
        quit(board);
    }
}

/// Two workspace keys sharing one label stay distinct for the Main
/// workspace filter: `w` cycles keys, the table keeps only the chosen
/// key's rows, the footer names the key, and the rendered labels carry
/// the key suffix.
#[test]
fn board_workspace_filter_keeps_duplicate_labels_distinct_by_key() {
    require_prerequisites();
    let mut board = start(&["--all"], |script, key| {
        let mut value = all_snapshot("a1");
        value["workspaces"] = json!([
            { "key": "key-a", "label": "own/proj" },
            { "key": "key-b", "label": "own/proj" }
        ]);
        value["workers"][0]["label"] = json!("own/proj");
        value["workers"][1]["label"] = json!("own/proj");
        script.set_snapshot(value);
        script.set_page(
            "-|-|-|-|-|-|60",
            newest_page(key, "own/proj", "dup_marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("dup_marker")
                && text.contains("workspace own/proj#key-a")
                && text.contains("own/proj#key")
        },
    );
    assert!(
        ready,
        "the duplicate labels disambiguate: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let key_a = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        row_of(board, 5).is_some()
            && row_of(board, 6).is_none()
            && text.contains("ws key-a")
            && text.contains("workspace own/proj#key-a")
    });
    assert!(
        key_a,
        "the key filter picks the first label twin: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let key_b = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        row_of(board, 6).is_some() && row_of(board, 5).is_none() && text.contains("ws key-b")
    });
    assert!(
        key_b,
        "the next key flips the filter: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let all = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 5).is_some()
            && row_of(board, 6).is_some()
            && !board.screen.text().contains("ws key-")
    });
    assert!(
        all,
        "the cycle returns to every workspace: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// One busy worker 9 on the given instance, so the board preselects it.
fn lone_worker_snapshot(instance: &str, key: &str, source: &str) -> Value {
    let mut value = snapshot(instance, key, "own/proj");
    value["workers"] = json!([
        {"id": 9, "source": source, "workspace": key, "state": "busy", "resources": {}}
    ]);
    value
}

/// A kill confirmation armed on instance A's worker 9 dies with the
/// connection. Reconnecting to instance B's worker 9 must not let the
/// stale `y` send a frame, and a fresh selection confirms exactly one
/// kill.
#[test]
fn board_reconnect_rejects_a_stale_kill_and_confirms_only_a_fresh_selection() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(lone_worker_snapshot("a1", key, "a-nine"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    let selected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("  connected  sample") && text.contains(">9") && text.contains("a-nine")
        },
    );
    assert!(
        selected,
        "instance A selects worker 9: {}",
        board.screen.text()
    );
    press(&board, b"k");
    let confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 9? y/N"),
    );
    assert!(
        confirm,
        "the kill confirmation arms: {}",
        board.screen.text()
    );

    script.set_snapshot(lone_worker_snapshot("b2", &board.canon, "b-nine"));
    script.drop_connections();
    let reconnected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("b-nine") && !text.contains("Kill worker"),
    );
    assert!(
        reconnected,
        "instance B replaces the stale detail with its table: {}",
        board.screen.text()
    );

    press(&board, b"y");
    let discarded = wait_ready(&mut board, Duration::from_secs(3), |board| {
        !board.screen.text().contains("Kill worker")
    });
    assert!(
        discarded,
        "the stale confirmation is discarded: {}",
        board.screen.text()
    );
    let ops = control_ops(&script);
    assert!(
        ops.is_empty(),
        "the stale y sends no control frame: {ops:?}"
    );

    press(&board, b"k");
    let fresh_confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 9? y/N"),
    );
    assert!(
        fresh_confirm,
        "the fresh confirmation arms: {}",
        board.screen.text()
    );
    press(&board, b"y");
    let kill = request_of(&script, "kill");
    assert_eq!(
        kill["worker"],
        json!(9),
        "the fresh kill names the worker: {kill}"
    );
    assert_eq!(
        kill["cwd"],
        json!(board.canon.as_str()),
        "the fresh kill is scoped to the launch workspace: {kill}"
    );
    let ops = control_ops(&script);
    assert_eq!(
        ops.iter()
            .filter(|request| request["op"] == json!("kill"))
            .count(),
        1,
        "exactly one kill frame is sent: {ops:?}"
    );
    quit(board);
}

/// An editor buffer dies with the connection, so the stale `i` sends
/// nothing until a fresh selection, which then interrupts exactly once. A
/// same-link instance change discards an armed kill before its `y`, and
/// the fresh selection then sends exactly one kill.
#[test]
fn board_discards_stale_editor_and_instance_changed_controls() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(lone_worker_snapshot("a1", key, "a-nine"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">9"),
    );
    assert!(ready, "the board connects: {}", board.screen.text());
    press(&board, b"m");
    let editor = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: _"),
    );
    assert!(editor, "the editor opens: {}", board.screen.text());
    board.pty.send(b"stray");
    let typed = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: stray_"),
    );
    assert!(typed, "the buffer holds the text: {}", board.screen.text());

    script.set_snapshot(lone_worker_snapshot("b2", &board.canon, "b-nine"));
    script.drop_connections();
    let dropped = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("disconnected") && !text.contains("message: "),
    );
    assert!(
        dropped,
        "the buffer is discarded with the connection: {}",
        board.screen.text()
    );
    press(&board, b"i");
    board.screen.poll(&board.pty);
    let ops = control_ops(&script);
    assert!(
        ops.is_empty(),
        "the stale i sends nothing from the table: {ops:?}"
    );

    board.screen.poll(&board.pty);
    let ops = control_ops(&script);
    assert!(ops.is_empty(), "the stale buffer sends no message: {ops:?}");

    let reconnected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("b-nine") && text.contains("  connected  sample"),
    );
    assert!(
        reconnected,
        "the board reconnects with a fresh snapshot: {}",
        board.screen.text()
    );
    press(&board, b"i");
    let interrupt = request_of(&script, "interrupt");
    assert_eq!(
        interrupt["worker"],
        json!(9),
        "a fresh interrupt names the worker: {interrupt}"
    );
    assert_eq!(
        interrupt["cwd"],
        json!(board.canon.as_str()),
        "a fresh interrupt is scoped to the launch workspace: {interrupt}"
    );

    press(&board, b"k");
    let confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 9? y/N"),
    );
    assert!(
        confirm,
        "the kill confirmation arms: {}",
        board.screen.text()
    );
    script.set_snapshot(lone_worker_snapshot("c3", &board.canon, "c-nine"));
    let swapped = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| {
            text.contains("c-nine") && !text.contains("Kill worker") && !text.contains("message: ")
        },
    );
    assert!(
        swapped,
        "the instance change drops the armed kill and its detail: {}",
        board.screen.text()
    );
    press(&board, b"y");
    let settled = wait_ready(&mut board, Duration::from_secs(2), |board| {
        board.screen.text().contains("c-nine")
    });
    assert!(
        settled,
        "the board stays on instance C: {}",
        board.screen.text()
    );
    let ops = control_ops(&script);
    assert_eq!(
        ops.iter()
            .map(|request| request["op"].clone())
            .collect::<Vec<_>>(),
        vec![json!("interrupt")],
        "the stale y sends nothing after the instance change: {ops:?}"
    );

    press(&board, b"k");
    let fresh_confirm = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 9? y/N"),
    );
    assert!(
        fresh_confirm,
        "the fresh confirmation arms: {}",
        board.screen.text()
    );
    press(&board, b"y");
    let kill = request_of(&script, "kill");
    assert_eq!(
        kill["worker"],
        json!(9),
        "the fresh kill names the worker: {kill}"
    );
    let ops = control_ops(&script);
    assert_eq!(
        ops.len(),
        2,
        "one interrupt and one kill are sent in total: {ops:?}"
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The message editor takes the full word `question` — the printable `q`
/// and `s` belong to the editor — and submits it exactly once; Esc cancels
/// without a frame, Enter on an empty buffer sends nothing, and Ctrl-C
/// quits from inside the editor.
#[test]
fn board_message_editor_sends_question_once_and_esc_cancels() {
    require_prerequisites();
    let fixture = |script: &Script, key: &str| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    };
    {
        let mut board = start(&[], fixture);
        let ready = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(ready, "the board connects: {}", board.screen.text());
        press(&board, b"m");
        let editor = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: _"),
        );
        assert!(editor, "the editor opens: {}", board.screen.text());
        board.pty.send(b"\x03");
        let status = board
            .pty
            .wait(Duration::from_secs(5))
            .expect("the board exits on Ctrl-C from the editor");
        assert_restored(&board.pty, status);
    }
    {
        let mut board = start(&[], fixture);
        let script = board.script();
        let ready = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(ready, "the board connects: {}", board.screen.text());
        press(&board, b"m");
        let editor = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: _"),
        );
        assert!(editor, "the editor opens: {}", board.screen.text());
        board.pty.send(b"question");
        let typed = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: question_"),
        );
        assert!(
            typed,
            "the q reaches the editor and the word stays whole: {}",
            board.screen.text()
        );
        press(&board, b"\r");
        let message = request_of(&script, "message");
        assert_eq!(
            message["prompt"],
            json!("question"),
            "the full word is submitted: {message}"
        );
        assert_eq!(
            message["worker"],
            json!(7),
            "the message names the worker: {message}"
        );
        assert_eq!(
            message["cwd"],
            json!(board.canon.as_str()),
            "the message is scoped to the launch workspace: {message}"
        );
        assert_eq!(
            control_ops(&script).len(),
            1,
            "the word is sent exactly once: {:?}",
            control_ops(&script)
        );
        press(&board, b"m");
        let reopened = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: _"),
        );
        assert!(reopened, "the editor reopens: {}", board.screen.text());
        press(&board, b"\x1b");
        let cancelled = wait_ready(&mut board, Duration::from_secs(3), |board| {
            !board.screen.text().contains("message: ")
        });
        assert!(cancelled, "Esc closes the editor: {}", board.screen.text());
        assert_eq!(
            control_ops(&script).len(),
            1,
            "the cancel sends no frame: {:?}",
            control_ops(&script)
        );
        assert_no_handle(&mut board);
        quit(board);
    }
    {
        let mut board = start(&[], fixture);
        let script = board.script();
        let ready = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(ready, "the board connects: {}", board.screen.text());
        press(&board, b"m");
        let editor = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: _"),
        );
        assert!(editor, "the editor opens: {}", board.screen.text());
        press(&board, b"f");
        let literal = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("message: f_"),
        );
        assert!(
            literal,
            "the filter key types into the editor: {}",
            board.screen.text()
        );
        press(&board, b"\x7f");
        assert!(
            wait_screen(
                &board.pty,
                &mut board.screen,
                Duration::from_secs(3),
                |text| text.contains("message: _"),
            ),
            "backspace empties the buffer: {}",
            board.screen.text()
        );
        press(&board, b"\r");
        thread::sleep(Duration::from_millis(600));
        board.screen.poll(&board.pty);
        assert!(
            control_ops(&script).is_empty(),
            "an empty buffer sends nothing: {:?}",
            control_ops(&script)
        );
        press(&board, b"\x1b");
        let cancelled = wait_ready(&mut board, Duration::from_secs(3), |board| {
            !board.screen.text().contains("message: ")
        });
        assert!(cancelled, "Esc closes the editor: {}", board.screen.text());
        assert_no_handle(&mut board);
        quit(board);
    }
}

/// The busy worker of `modern_snapshot` without the waiting worker, so the
/// board preselects the measured worker 3.
fn eager_snapshot(instance: &str, key: &str, label: &str) -> Value {
    let mut value = modern_snapshot(instance, key, label);
    if let Some(worker) = value["workers"][1].as_object_mut() {
        worker.remove("permissionWaitMs");
    }
    value
}

/// A current daemon's worker renders the identity columns and measured
/// counters, while the legacy worker without additive fields renders
/// unavailable labels in the same inspector.
#[test]
fn board_renders_worker_identity_and_legacy_placeholders() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(modern_snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("  connected  sample")
                && text.contains(">7")
                && text.contains("ROLE")
                && text.contains("MODEL")
                && text.contains("reviewer")
                && text.contains("GLM-4")
        },
    );
    assert!(
        ready,
        "the identity columns render: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[A");
    let measured = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("Worker 3")
                && text.contains("zai")
                && text.contains("high")
                && text.contains("code")
                && text.contains("KiB")
                && text.contains("2m3s")
                && text.contains("45s")
                && text.contains("27")
        },
    );
    assert!(
        measured,
        "the measured worker renders identity, timing, traffic and tools: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[B");
    let legacy = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 7") && text.contains("n/a"),
    );
    assert!(
        legacy,
        "the legacy worker renders unavailable: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// `v` flips the split between right and bottom, `p` hides and restores it
/// against the table columns, PageUp and PageDown scroll an overflowing
/// inspector, a cursor move resets the scroll, and Enter opens a
/// full-content inspector when no split fits.
#[test]
fn board_inspector_layout_scroll_and_full_content_overlay() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(eager_snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">3"),
    );
    assert!(ready, "the board selects worker 3: {}", board.screen.text());
    assert!(
        !board.screen.text().contains("MEM"),
        "the right split hides the resource columns: {}",
        board.screen.text()
    );
    press(&board, b"v");
    let bottom = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("MEM") && text.contains("Worker 3"),
    );
    assert!(
        bottom,
        "the bottom split widens the table: {}",
        board.screen.text()
    );
    press(&board, b"v");
    let right = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("MEM") && text.contains("Worker 3"),
    );
    assert!(
        right,
        "the layout flips back to the right split: {}",
        board.screen.text()
    );
    press(&board, b"p");
    let hidden = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("Worker 3") && text.contains("MEM"),
    );
    assert!(
        hidden,
        "hiding the inspector keeps the wide table: {}",
        board.screen.text()
    );
    press(&board, b"p");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Worker 3"),
        ),
        "showing restores the inspector: {}",
        board.screen.text()
    );

    // A short terminal overflows the inspector; the page keys move the
    // detail and a cursor move resets the scroll to the identity.
    resize_to(&mut board, 120, 14);
    let overflow = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 3") && !text.contains("read.completed"),
    );
    assert!(
        overflow,
        "the deep tool counts stay below the fold: {}",
        board.screen.text()
    );
    for _ in 0..6 {
        press(&board, b"\x1b[6~");
        if wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(1),
            |text| text.contains("read.completed"),
        ) {
            break;
        }
    }
    assert!(
        board.screen.text().contains("read.completed"),
        "page down reaches the tool counts: {}",
        board.screen.text()
    );
    for _ in 0..6 {
        press(&board, b"\x1b[5~");
        if wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(1),
            |text| !text.contains("read.completed"),
        ) {
            break;
        }
    }
    assert!(
        !board.screen.text().contains("read.completed"),
        "page up returns to the identity: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[6~");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(2),
            |text| text.contains("read.completed"),
        ),
        "the inspector scrolls again: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[B");
    press(&board, b"\x1b[A");
    let reset = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("read.completed"),
    );
    assert!(
        reset,
        "the cursor move resets the scroll: {}",
        board.screen.text()
    );

    // Below the split threshold Enter opens the full-content inspector
    // and Esc closes it with the selection preserved.
    resize_to(&mut board, 70, 10);
    // The footer on the last line exists only on a frame drawn at the
    // new size: the truncated pre-resize frame keeps the table but not
    // the footer, so Enter never runs against stale geometry.
    let narrow = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let lines = board.screen.lines();
        lines.last().is_some_and(|line| line.contains("? help"))
            && lines.iter().any(|line| line.contains("STATE"))
            && !board.screen.text().contains("Worker 3")
    });
    assert!(
        narrow,
        "the narrow terminal hides the split: {}",
        board.screen.text()
    );
    board.pty.send(b"\r");
    let overlay = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 3") && !text.contains("read.completed"),
    );
    assert!(
        overlay,
        "enter opens the full-content inspector: {}",
        board.screen.text()
    );
    for _ in 0..6 {
        press(&board, b"\x1b[6~");
        if wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(1),
            |text| text.contains("read.completed") && !text.contains("GLM-4"),
        ) {
            break;
        }
    }
    let deep = board.screen.text();
    assert!(
        deep.contains("read.completed") && !deep.contains("GLM-4"),
        "the overlay scrolls past the identity: {deep}"
    );
    for _ in 0..6 {
        press(&board, b"\x1b[5~");
        if wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(1),
            |text| text.contains("GLM-4"),
        ) {
            break;
        }
    }
    assert!(
        board.screen.text().contains("GLM-4"),
        "page up returns to the identity: {}",
        board.screen.text()
    );
    press(&board, b"\x1b");
    let closed = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("Worker 3") && text.contains(">3"),
    );
    assert!(
        closed,
        "escape closes the overlay and keeps the selection: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// Main filters narrow the flat table conjunctively and `o` reorders it by
/// priority; the selection survives reorders and hides, the footer names
/// the active source filter, and a History detour keeps the sort.
#[test]
fn board_main_filters_and_sort_reorder_and_narrow_the_table() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(state_snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let index_of = |board: &Board, id: u64| {
        board.screen.lines().into_iter().position(|line| {
            line.trim_start_matches(['\u{2502}', '>', ' '])
                .starts_with(format!("{id} ").as_str())
        })
    };
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">9"),
    );
    assert!(
        ready,
        "the waiting worker is preselected: {}",
        board.screen.text()
    );
    let (three, five, fifteen) = (
        index_of(&board, 3),
        index_of(&board, 5),
        index_of(&board, 15),
    );
    assert!(
        three < five && five < fifteen,
        "rows ascend by id by default: {three:?} {five:?} {fifteen:?}"
    );

    press(&board, b"o");
    let ordered = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let (nine, eleven, thirteen, seven, idle, unmeasured) = (
            index_of(board, 9),
            index_of(board, 11),
            index_of(board, 13),
            index_of(board, 7),
            index_of(board, 3),
            index_of(board, 15),
        );
        nine < eleven
            && eleven < thirteen
            && thirteen < seven
            && seven < unmeasured
            && unmeasured < idle
    });
    assert!(
        ordered,
        "priority orders waiting, busy ties by activity, unmeasured last: {}",
        board.screen.text()
    );
    press(&board, b"o");
    let back = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let (three, nine, fifteen) = (index_of(board, 3), index_of(board, 9), index_of(board, 15));
        three < nine && nine < fifteen && board.screen.text().contains(">9")
    });
    assert!(
        back,
        "id order returns and the visible selection survives: {}",
        board.screen.text()
    );

    press(&board, b"f");
    let active = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 3).is_none()
            && row_of(board, 15).is_some()
            && row_of(board, 5).is_some()
            && row_of(board, 9).is_some()
    });
    assert!(
        active,
        "the active filter keeps waiting busy and starting rows: {}",
        board.screen.text()
    );
    press(&board, b"f");
    let waiting = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 9).is_some() && row_of(board, 5).is_none() && row_of(board, 7).is_none()
    });
    assert!(
        waiting,
        "the waiting filter keeps only the permission wait: {}",
        board.screen.text()
    );
    press(&board, b"f");
    let busy = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 7).is_some()
            && row_of(board, 11).is_some()
            && row_of(board, 9).is_none()
            && board.screen.text().contains(">7")
    });
    assert!(
        busy,
        "the busy filter excludes the waiting worker and reparks: {}",
        board.screen.text()
    );
    press(&board, b"f");
    let idle_only = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 3).is_some()
            && row_of(board, 5).is_none()
            && board.screen.text().contains(">3")
    });
    assert!(
        idle_only,
        "the idle filter keeps the idle worker: {}",
        board.screen.text()
    );
    press(&board, b"f");
    let all = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 3).is_some() && row_of(board, 15).is_some()
    });
    assert!(
        all,
        "the cycle returns to every state: {}",
        board.screen.text()
    );

    press(&board, b"s");
    let codex = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 11).is_some()
            && row_of(board, 3).is_none()
            && board.screen.text().contains(">11")
    });
    assert!(
        codex,
        "the source filter narrows to codex rows: {}",
        board.screen.text()
    );
    let footer = board
        .screen
        .lines()
        .into_iter()
        .find(|line| line.contains("filters"))
        .expect("the filter bar renders")
        .to_owned();
    assert!(
        footer.contains("codex"),
        "the footer names the active source filter: {footer}"
    );

    press(&board, b"f");
    let conjunctive = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 11).is_some() && row_of(board, 13).is_some() && row_of(board, 9).is_none()
    });
    assert!(
        conjunctive,
        "active combines with the source filter: {}",
        board.screen.text()
    );
    press(&board, b"f");
    let empty = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 11).is_none() && row_of(board, 3).is_none()
    });
    assert!(empty, "codex waiting is empty: {}", board.screen.text());
    assert!(
        !board.screen.text().contains(">11"),
        "the empty table clears the selection: {}",
        board.screen.text()
    );
    press(&board, b"s");
    let pi_waiting = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 9).is_some()
            && row_of(board, 7).is_none()
            && board.screen.text().contains(">9")
    });
    assert!(
        pi_waiting,
        "pi waiting keeps exactly worker 9: {}",
        board.screen.text()
    );
    press(&board, b"s");
    press(&board, b"f");
    press(&board, b"f");
    press(&board, b"f");
    let restored = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 3).is_some() && row_of(board, 15).is_some()
    });
    assert!(
        restored,
        "the cycles return to every row: {}",
        board.screen.text()
    );

    press(&board, b"o");
    let priority = wait_ready(&mut board, Duration::from_secs(3), |board| {
        index_of(board, 9) < index_of(board, 11)
            && index_of(board, 11) < index_of(board, 13)
            && board.screen.text().contains(">3")
    });
    assert!(
        priority,
        "the priority sort reorders with the selection kept: {}",
        board.screen.text()
    );
    board.pty.send(b"h");
    let history = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("History  own/proj  all sources"),
    );
    assert!(history, "the History view opens: {}", board.screen.text());
    press(&board, b"\x1b");
    let kept = wait_ready(&mut board, Duration::from_secs(3), |board| {
        index_of(board, 9) < index_of(board, 11)
            && index_of(board, 11) < index_of(board, 13)
            && board.screen.text().contains(">3")
    });
    assert!(
        kept,
        "the History detour keeps the priority sort and selection: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// Under `--all` the workspace filter narrows only the table; the header
/// count and the findings feed stay launch-scoped.
#[test]
fn board_workspace_filter_cycles_the_all_scope_table_only() {
    require_prerequisites();
    let mut board = start(&["--all"], |script, key| {
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            newest_page(key, "own/proj", "key_a_marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("all workspaces (2)")
                && text.contains("key_a_marker")
                && text.contains(">5")
        },
    );
    assert!(
        ready,
        "the all-workspace board renders: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let key_a = wait_ready(&mut board, Duration::from_secs(3), |board| {
        let text = board.screen.text();
        row_of(board, 5).is_some()
            && row_of(board, 6).is_none()
            && text.contains("all workspaces (2)")
            && text.contains("key_a_marker")
    });
    assert!(
        key_a,
        "the workspace filter narrows the table only: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let key_b = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 6).is_some() && row_of(board, 5).is_none()
    });
    assert!(
        key_b,
        "the next workspace key flips the filter: {}",
        board.screen.text()
    );
    press(&board, b"w");
    let all = wait_ready(&mut board, Duration::from_secs(3), |board| {
        row_of(board, 5).is_some() && row_of(board, 6).is_some()
    });
    assert!(
        all,
        "the cycle returns to every workspace: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The Main findings feed loads, fails, empties and goes stale on its own:
/// a held reply delays the markers, a fault labels the feed unavailable,
/// an empty result keeps Tab on the table, and a later fault keeps the
/// cached markers with a stale indicator.
#[test]
fn board_main_findings_feed_states_and_focus_skip() {
    require_prerequisites();
    // Loading: the held feed reply keeps the markers off the screen.
    {
        let mut board = start(&[], |script, key| {
            script.set_snapshot(snapshot("a1", key, "own/proj"));
            script.set_page(
                &format!("{key}|-|-|-|-|-|60"),
                newest_page(key, "own/proj", "held_marker", None),
            );
            script.hold_pages(true);
        });
        let script = board.script();
        let connected = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(connected, "the board connects: {}", board.screen.text());
        thread::sleep(Duration::from_millis(700));
        board.screen.poll(&board.pty);
        assert!(
            !board.screen.text().contains("held_marker"),
            "the held reply keeps the findings off the screen: {}",
            board.screen.text()
        );
        script.release();
        let rendered = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("held_marker"),
        );
        assert!(
            rendered,
            "the released feed renders the findings: {}",
            board.screen.text()
        );
        quit(board);
    }
    // Failed: the faulted feed labels the findings unavailable.
    {
        let mut board = start(&[], |script, key| {
            script.set_snapshot(snapshot("a1", key, "own/proj"));
            script.set_fault(
                &format!("{key}|-|-|-|-|-|60"),
                "history_unavailable",
                "the feed broke",
            );
        });
        let connected = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(connected, "the board connects: {}", board.screen.text());
        let failed = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| text.contains("unavailable") && !text.contains("10:50:00"),
        );
        assert!(
            failed,
            "the faulted feed labels findings unavailable: {}",
            board.screen.text()
        );
        quit(board);
    }
    // Empty: no markers render and Tab never lands on the collapsed pane.
    {
        let mut board = start(&[], |script, key| {
            script.set_snapshot(snapshot("a1", key, "own/proj"));
            script.set_page(&format!("{key}|-|-|-|-|-|60"), variant_page(600, 3, vec![]));
        });
        let connected = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("  connected  sample") && text.contains(">7"),
        );
        assert!(connected, "the board connects: {}", board.screen.text());
        board.pty.send(b"\t");
        thread::sleep(Duration::from_millis(300));
        board.pty.send(b"\x1b[A");
        let moved = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains(">3"),
        );
        assert!(
            moved,
            "tab skips the collapsed findings and up moves the row: {}",
            board.screen.text()
        );
        assert!(
            !board.screen.text().contains("10:50:00"),
            "the empty feed renders no markers: {}",
            board.screen.text()
        );
        quit(board);
    }
    // Stale: the cached markers survive a later feed fault.
    {
        let mut board = start(&[], |script, key| {
            script.set_snapshot(snapshot("a1", key, "own/proj"));
            script.set_page(
                &format!("{key}|-|-|-|-|-|60"),
                newest_page(key, "own/proj", "aged_marker", None),
            );
        });
        let rendered = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("aged_marker"),
        );
        assert!(rendered, "the feed renders: {}", board.screen.text());
        board.script().fail_page(
            &format!("{}|-|-|-|-|-|60", board.canon),
            "history_unavailable",
            "the feed broke",
        );
        let stale = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(15),
            |text| text.contains("aged_marker") && text.contains("stale"),
        );
        assert!(
            stale,
            "the cached findings carry a stale indicator: {}",
            board.screen.text()
        );
        quit(board);
    }
}

/// Findings attribute to workers only through `workerRef`: the inspector
/// lists exactly the findings whose reference names the inspected worker,
/// a finding with only `evidence.worker` stays unattributed, and the
/// finding inspector shows the reference when present.
#[test]
fn board_worker_ref_attribution_drives_the_inspector() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(eager_snapshot("a1", key, "own/proj"));
        let mut matched = finding(
            39000,
            "runtime",
            "loop_marker",
            "pi",
            key,
            "own/proj",
            json!({"failures": 5, "worker": 3}),
        );
        matched["workerRef"] = json!({"instance": "a1", "id": 3});
        let mut other = finding(
            38400,
            "retry",
            "old_marker",
            "pi",
            key,
            "own/proj",
            json!({"failures": 2}),
        );
        other["workerRef"] = json!({"instance": "a1", "id": 99});
        let forged = finding(
            37800,
            "runtime",
            "forged_marker",
            "pi",
            key,
            "own/proj",
            json!({"worker": 3}),
        );
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            variant_page(600, 3, vec![matched, other, forged]),
        );
    });
    let count = |board: &Board, needle: &str| {
        board
            .screen
            .lines()
            .into_iter()
            .filter(|line| line.contains(needle))
            .count()
    };
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| {
            text.contains("  connected  sample")
                && text.contains("loop_marker")
                && text.contains("old_marker")
                && text.contains("forged_marker")
        },
    );
    assert!(
        ready,
        "the feed renders the three findings: {}",
        board.screen.text()
    );
    assert!(
        count(&board, "loop_marker") >= 2,
        "the workerRef match lands in the inspector too: {}",
        board.screen.text()
    );
    assert_eq!(
        count(&board, "old_marker"),
        1,
        "another worker's reference stays out of the inspector: {}",
        board.screen.text()
    );
    assert_eq!(
        count(&board, "forged_marker"),
        1,
        "evidence worker alone never attributes: {}",
        board.screen.text()
    );
    board.pty.send(b"\t");
    let referenced = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("workerRef"),
    );
    assert!(
        referenced,
        "the finding inspector shows the reference: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[B");
    let other_ref = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("99"),
    );
    assert!(
        other_ref,
        "the reference names the other worker id: {}",
        board.screen.text()
    );
    press(&board, b"\x1b[B");
    let unattributed = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("forged_marker") && !text.contains("workerRef"),
    );
    assert!(
        unattributed,
        "the unattributed finding shows no reference: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The findings selection scrolls inside the pane: moving the cursor past
/// the visible rows brings the selected finding into view and retires the
/// rows above it.
#[test]
fn board_findings_selection_scrolls_past_the_viewport() {
    require_prerequisites();
    let findings: Vec<Value> = (0..6)
        .map(|index| {
            finding(
                39000 - index * 60,
                "runtime",
                &format!("scroll_marker_{index}"),
                "codex",
                "k",
                "own/proj",
                json!({ "failures": index }),
            )
        })
        .collect();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            variant_page(600, 3, findings),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains("scroll_marker_0"),
    );
    assert!(
        ready,
        "the feed renders the newest findings: {}",
        board.screen.text()
    );
    assert!(
        board.screen.text().contains("scroll_marker_2"),
        "the pane shows the newest rows first: {}",
        board.screen.text()
    );
    press(&board, b"\t");
    for _ in 0..5 {
        press(&board, b"\x1b[B");
    }
    let scrolled = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("scroll_marker_5") && !text.contains("scroll_marker_0"),
    );
    assert!(
        scrolled,
        "the selection scrolls the pane: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// At the 46x10 minimum the findings render as a one-line compact pane
/// that keeps the selected row visible and stays reachable with Tab.
#[test]
fn board_compact_findings_stay_visible_and_focusable_when_narrow() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            variant_page(
                600,
                3,
                vec![
                    finding(
                        39000,
                        "runtime",
                        "narrow_a",
                        "codex",
                        key,
                        "own/proj",
                        json!({ "failures": 1 }),
                    ),
                    finding(
                        38400,
                        "retry",
                        "narrow_b",
                        "pi",
                        key,
                        "own/proj",
                        json!({ "failures": 2 }),
                    ),
                ],
            ),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains("narrow_a"),
    );
    assert!(ready, "the feed renders: {}", board.screen.text());
    resize_to(&mut board, 46, 10);
    let compact = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("narrow_a")
                && text.contains(">7")
                && !text.contains("Findings  last 60 min")
        },
    );
    assert!(
        compact,
        "the compact pane keeps the selection visible: {}",
        board.screen.text()
    );
    press(&board, b"\t");
    press(&board, b"\x1b[B");
    let moved = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("narrow_b") && !text.contains("narrow_a"),
    );
    assert!(
        moved,
        "tab reaches the compact pane and the selection moves: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// A malformed feed reply fails like any other fault: the cached rows stay
/// visible with the stale marker and the error names the feed.
#[test]
fn board_a_malformed_cached_refresh_marks_the_feed_stale() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "cache_marker", None),
        );
    });
    let ready = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("cache_marker") && text.contains(">7"),
    );
    assert!(ready, "the feed renders: {}", board.screen.text());
    board.script().corrupt_page(
        &format!("{}|-|-|-|-|-|60", board.canon),
        json!({
            "v": 1,
            "workspace": null,
            "from": 600,
            "to": 660,
            "rows": [],
            "findings": "none",
            "cursor": null
        }),
    );
    let stale = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(15),
        |text| {
            text.contains("cache_marker")
                && text.contains("stale")
                && text.contains("findings feed: malformed reply")
        },
    );
    assert!(
        stale,
        "the malformed refresh keeps the cache with a stale marker: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    quit(board);
}

/// The launch-scope feed follows its own cursor: a window split across
/// pages keeps requesting until the final page and renders findings from
/// every page.
#[test]
fn board_feed_continuation_follows_the_frozen_window_cursor() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "page_a_marker", Some("feed-tok")),
        );
        script.set_page(
            &format!("{key}|-|-|feed-tok|-|-|-"),
            variant_page(
                540,
                3,
                vec![finding(
                    38400,
                    "retry",
                    "page_b_marker",
                    "pi",
                    key,
                    "own/proj",
                    json!({ "failures": 2 }),
                )],
            ),
        );
    });
    let both = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("page_a_marker") && text.contains("page_b_marker"),
    );
    assert!(
        both,
        "the continuation page reaches the screen: {}",
        board.screen.text()
    );
    let continued = board
        .script()
        .requests()
        .into_iter()
        .filter(|request| {
            request.get("op").and_then(Value::as_str) == Some("history")
                && request.get("cursor").and_then(Value::as_str) == Some("feed-tok")
        })
        .count();
    assert!(
        continued >= 1,
        "the feed sent the continuation request: {:?}",
        board.script().requests()
    );
    assert_no_handle(&mut board);
    quit(board);
}

fn sgr_sequences(bytes: &[u8]) -> Vec<Vec<u16>> {
    let mut seqs = Vec::new();
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == 0x1b && bytes[i + 1] == b'[' {
            i += 2;
            let start = i;
            while i < bytes.len() && !(0x40..=0x7e).contains(&bytes[i]) {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'm' {
                let params = std::str::from_utf8(&bytes[start..i]).unwrap_or("");
                if params.is_empty() {
                    seqs.push(vec![0]);
                } else {
                    let parsed: Vec<u16> = params
                        .split(';')
                        .filter_map(|part| part.parse::<u16>().ok())
                        .collect();
                    if !parsed.is_empty() {
                        seqs.push(parsed);
                    }
                }
            }
            i += 1;
        } else {
            i += 1;
        }
    }
    seqs
}

fn sgr_color_flags(bytes: &[u8]) -> (bool, bool, Vec<Vec<u16>>) {
    let seqs = sgr_sequences(bytes);
    let mut has_fg_bg = false;
    let mut has_non_palette = false;
    for params in &seqs {
        let mut idx = 0;
        while idx < params.len() {
            match params[idx] {
                30..=37 | 40..=47 | 90..=97 | 100..=107 => {
                    has_fg_bg = true;
                    idx += 1;
                }
                38 | 48 => {
                    has_fg_bg = true;
                    match params.get(idx + 1).copied() {
                        Some(5) => {
                            if params.get(idx + 2).copied().is_none_or(|n| n >= 16) {
                                has_non_palette = true;
                            }
                            idx += 3;
                        }
                        Some(2) => {
                            has_non_palette = true;
                            idx += 5;
                        }
                        _ => {
                            has_non_palette = true;
                            idx += 1;
                        }
                    }
                }
                58 => match params.get(idx + 1).copied() {
                    Some(5) => {
                        if params.get(idx + 2).copied().is_none_or(|n| n >= 16) {
                            has_non_palette = true;
                        }
                        idx += 3;
                    }
                    Some(2) => {
                        has_non_palette = true;
                        idx += 5;
                    }
                    _ => {
                        has_non_palette = true;
                        idx += 1;
                    }
                },
                _ => idx += 1,
            }
        }
    }
    (has_fg_bg, has_non_palette, seqs)
}

#[test]
fn board_help_view_and_contextual_footer_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">7")
    ));
    let wide_footer = board.screen.lines().pop().unwrap_or_default();
    assert!(
        wide_footer.contains("i interrupt")
            && wide_footer.contains("m msg")
            && wide_footer.contains("k kill")
            && wide_footer.ends_with("? help"),
        "{wide_footer}"
    );

    // Findings focus omits worker action keys.
    press(&board, b"\t");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.lines().last().is_some_and(|line| {
            !line.contains("i interrupt") && line.contains("g worker") && line.ends_with("? help")
        })
    ));
    press(&board, b"\t");

    // ? during kill confirmation cancels without opening help.
    press(&board, b"k");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 7? y/N")
    ));
    press(&board, b"?");
    assert!(wait_ready(&mut board, Duration::from_secs(3), |b| {
        let text = b.screen.text();
        !text.contains("Kill worker 7") && !text.contains("Key Help")
    }));

    // At 46x10, ? opens scrollable help and blocks action keys.
    resize_to(&mut board, 46, 10);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.lines().last().is_some_and(|l| l.ends_with("? help"))
    ));
    press(&board, b"?");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Key Help")
    ));
    press(&board, b"k");
    press(&board, b"i");
    press(&board, b"m");
    assert!(control_ops(&script).is_empty(), "help blocks control ops");
    for _ in 0..25 {
        board.pty.send(b"\x1b[6~");
        thread::sleep(Duration::from_millis(40));
    }
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("previous filter and selection")
        ),
        "bottom help entry reachable at 46x10: {}",
        board.screen.text()
    );
    press(&board, b"?");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">7") && !text.contains("Key Help")
    ));
    assert!(control_ops(&script).is_empty());
    quit(board);

    // Also verify 52x10 (--all).
    let mut all_board = start(&["--all"], |script, _| {
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            newest_page("key-a", "a/proj", "marker", None),
        );
    });
    assert!(wait_connected(&mut all_board, 10));
    resize_to(&mut all_board, 52, 10);
    assert!(wait_screen(
        &all_board.pty,
        &mut all_board.screen,
        Duration::from_secs(3),
        |text| text.lines().last().is_some_and(|l| l.ends_with("? help"))
    ));
    press(&all_board, b"?");
    assert!(wait_screen(
        &all_board.pty,
        &mut all_board.screen,
        Duration::from_secs(3),
        |text| text.contains("Key Help")
    ));
    press(&all_board, b"\x1b");
    assert!(wait_ready(&mut all_board, Duration::from_secs(3), |b| {
        !b.screen.text().contains("Key Help")
    }));
    quit(all_board);
}

#[test]
fn board_live_text_filter_shortcuts_esc_restore_and_clear_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let script = board.script();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">7")
    ));

    // Type shortcut characters inside / filter and cancel zero-match edit with Esc.
    press(&board, b"/");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("filter: ") && text.contains("3/3")
    ));
    board.pty.send(b"kq/?");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("filter: kq/?") && text.contains("0/3") && !text.contains("Key Help")
    ));
    assert!(control_ops(&script).is_empty(), "filter swallows k");
    press(&board, b"\x1b");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("filter: ") && text.contains(">7") && text.contains("pi")
    ));

    // Priority sort + kept filter + c clear preserves sort.
    press(&board, b"o");
    press(&board, b"/");
    board.pty.send(b"pi");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("1/3") && text.contains("pi")
    ));
    press(&board, b"\r");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Workers (1/3)") && text.contains("sort priority")
    ));
    press(&board, b"c");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| !text.contains("Workers (1/3)")
            && text.contains("sort priority")
            && text.contains("codex")
    ));
    assert!(control_ops(&script).is_empty());
    quit(board);
}

#[test]
fn board_direct_navigation_and_scroll_indicators_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        let mut snap = snapshot("a1", key, "own/proj");
        snap["workers"] = json!([
            {"id": 1, "source": "pi", "controller": "agy", "workspace": key, "label": "own/proj", "state": "busy", "permissionWaitMs": 1000, "resources": {}},
            {"id": 2, "source": "pi", "controller": "agy", "workspace": key, "label": "own/proj", "state": "busy", "resources": {}},
            {"id": 3, "source": "codex", "controller": "codex", "workspace": key, "label": "own/proj", "state": "busy", "permissionWaitMs": 2000, "resources": {}},
            {"id": 4, "source": "codex", "controller": "codex", "workspace": key, "label": "own/proj", "state": "idle", "resources": {}}
        ]);
        script.set_snapshot(snap);
        let mut page = newest_page(key, "own/proj", "marker", None);
        page["findings"] = json!([
            {
                "at": 39000, "detector": "runtime", "rule": "live_ref",
                "severity": "warning", "source": "pi", "workspace": key, "label": "own/proj",
                "evidence": {}, "workerRef": { "instance": "a1", "id": 2 }
            },
            {
                "at": 38900, "detector": "runtime", "rule": "foreign_ref",
                "severity": "warning", "source": "codex", "workspace": key, "label": "own/proj",
                "evidence": {}, "workerRef": { "instance": "old", "id": 3 }
            },
            {
                "at": 38800, "detector": "runtime", "rule": "closed_ref",
                "severity": "warning", "source": "codex", "workspace": key, "label": "own/proj",
                "evidence": {}, "workerRef": { "instance": "a1", "id": 99 }
            }
        ]);
        script.set_page(&format!("{key}|-|-|-|-|-|60"), page);
    });
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("waiting 2") && text.contains("live_ref") && text.contains(">1")
    ));

    // n wraps between waiting workers 1 and 3.
    press(&board, b"n");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">3")
    ));
    press(&board, b"n");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">1")
    ));

    // Home/End.
    press(&board, b"\x1b[F");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">4")
    ));
    press(&board, b"\x1b[H");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("> \u{25BE} agy")
    ));

    // g jumps to live worker 2.
    press(&board, b"\t");
    press(&board, b"g");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">2")
    ));

    // g refuses foreign instance with reused live ID 3.
    press(&board, b"\t");
    press(&board, b"\x1b[B");
    press(&board, b"g");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("another daemon instance")
    ));

    // g reports closed worker 99.
    press(&board, b"\x1b[F");
    press(&board, b"g");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("no longer live")
    ));

    // Folded worker & filter feedback.
    press(&board, b"\x1b[H");
    press(&board, b"\t");
    press(&board, b"\x1b[H");
    press(&board, b"z");
    press(&board, b"\t");
    press(&board, b"g");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("folded group")
    ));
    press(&board, b"\t");
    press(&board, b"Z");
    press(&board, b"Z");
    press(&board, b"/");
    board.pty.send(b"nomatch");
    press(&board, b"\r");
    press(&board, b"n");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("no visible worker waits")
    ));
    press(&board, b"c");

    // Minimum size keeps STATE and WAIT alongside scroll position.
    resize_to(&mut board, 46, 10);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("STATE") && text.contains("WAIT") && text.contains("/6")
    ));
    quit(board);
}

#[test]
fn board_bracketed_paste_and_multiline_pending_control_safety_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_control(
            "message",
            ControlReply::Ok(json!({"stopReason": "end_turn", "answer": "ok"})),
        );
    });
    let script = board.script();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("  connected  sample") && text.contains(">7")
    ));

    // Paste outside editor is ignored.
    board.pty.send(b"\x1b[200~qkimh\x1b[201~");
    thread::sleep(Duration::from_millis(400));
    assert!(control_ops(&script).is_empty());

    // Paste containing y during kill confirmation sends no kill.
    press(&board, b"k");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Kill worker 7? y/N")
    ));
    board.pty.send(b"\x1b[200~y\r\x1b[201~");
    thread::sleep(Duration::from_millis(400));
    assert!(
        control_ops(&script).is_empty(),
        "paste y cannot confirm kill"
    );
    press(&board, b"n");

    // Multiline paste with hostile chars stays unsent until Enter, survives reorder.
    press(&board, b"m");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: _  worker 7")
    ));
    board
        .pty
        .send("\x1b[200~alpha\x00\x07\u{202e}\r\nbeta\tgamma\x1b[201~".as_bytes());
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("2L 16B") && text.contains("worker 7")
    ));
    assert!(control_ops(&script).is_empty(), "paste never submits");
    board.pty.send(b"\x1b[D\x1b[DX");
    let mut reorder = snapshot("a1", &board.canon, "own/proj");
    reorder["workers"][0]["permissionWaitMs"] = json!(500);
    script.set_snapshot(reorder);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(4),
        |text| text.contains("2L 17B") && text.contains("worker 7") && text.contains("500ms")
    ));
    press(&board, b"\r");
    let msg = request_of(&script, "message");
    assert_eq!(msg["worker"], json!(7));
    assert_eq!(msg["prompt"], json!("alpha\nbeta\tgamXma"));
    assert_eq!(control_ops(&script).len(), 1);

    // Target loss dismisses open multiline editor.
    press(&board, b"m");
    board.pty.send(b"\x1b[200~one\ntwo\x1b[201~");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("2L 7B")
    ));
    let mut lost = snapshot("a1", &board.canon, "own/proj");
    lost["workers"] = json!([lost["workers"][0]]);
    script.set_snapshot(lost);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(4),
        |text| !text.contains("message: ")
    ));
    press(&board, b"\r");
    assert_eq!(control_ops(&script).len(), 1);

    // Disconnect drops multiline editor; reconnect sends nothing.
    press(&board, b"m");
    board.pty.send(b"\x1b[200~stale\ntext\x1b[201~");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("2L 10B")
    ));
    script.drop_connections();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("disconnected") && !text.contains("message: ")
    ));
    assert!(wait_connected(&mut board, 10));
    press(&board, b"\r");
    assert_eq!(control_ops(&script).len(), 1);

    // Instance change drops multiline editor without sending stale text.
    press(&board, b"m");
    board.pty.send(b"\x1b[200~old\ninst\x1b[201~");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("2L 8B")
    ));
    script.set_snapshot(snapshot("b2", &board.canon, "own/proj"));
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(4),
        |text| !text.contains("message: ")
    ));
    press(&board, b"\r");
    assert_eq!(control_ops(&script).len(), 1);
    quit(board);
}

#[test]
fn board_no_color_env_and_history_peak_latest_pty() {
    require_prerequisites();
    let check_case = |no_color: Option<&str>, expect_color: bool| {
        let (runtime, canonical, mut command) = board_base(&[]);
        if let Some(val) = no_color {
            command.env("NO_COLOR", val);
        }
        let (fake, script) = Fake::start(runtime.path());
        script.set_snapshot(snapshot("a1", &canonical.to_string_lossy(), "own/proj"));
        let mut page = newest_page(&canonical.to_string_lossy(), "own/proj", "marker", None);
        // Make newest row a gap so latest renders as unavailable (n/a).
        if let Some(rows) = page["rows"].as_array_mut() {
            rows[0] = json!({"at": 659 * 60, "state": "gap", "reason": "storage"});
        }
        script.set_page(
            &format!("{}|-|-|-|-|-|60", canonical.to_string_lossy()),
            page,
        );
        let pty = Pty::spawn(&mut command, 120, 40);
        let mut board = Board {
            canon: canonical.to_string_lossy().into_owned(),
            runtime,
            fake: Some(fake),
            script: Some(script),
            pty,
            screen: Screen::new(120, 40),
        };
        assert!(wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(10),
            |text| text.contains("Workers  waiting 1") && text.contains(">7")
        ));
        let (has_fg_bg, has_non_palette, seqs) = sgr_color_flags(&board.pty.output());
        assert!(
            !has_non_palette,
            "NO_COLOR={no_color:?} must use terminal palette colors only: {seqs:?}"
        );
        assert_eq!(
            has_fg_bg, expect_color,
            "NO_COLOR={no_color:?} color mismatch: {seqs:?}"
        );

        // History peak/latest at 120x40 vs narrow 46x10.
        press(&board, b"h");
        assert!(wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(5),
            |text| text.contains("peak 3/m  last n/a") && text.contains("peak 120B  last n/a")
        ));
        resize_to(&mut board, 46, 10);
        assert!(wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("10:00..11:00")
                && !text.contains("peak ")
                && text.contains("turns")
                && text.lines().last().is_some_and(|l| l.ends_with("? help"))
        ));
        quit(board);
    };
    check_case(Some("1"), false);
    check_case(Some(""), true);
    check_case(None, true);
}

#[test]
fn board_peers_view_scope_navigation_min_sizes_and_older_daemon_pty() {
    require_prerequisites();

    // Older daemon without peerMessaging omits key and ignores 'a'.
    let mut legacy = start(&[], |script, key| {
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
    });
    let legacy_script = legacy.script();
    assert!(wait_connected(&mut legacy, 10));
    assert!(!legacy.screen.text().contains("a peers"));
    press(&legacy, b"a");
    thread::sleep(Duration::from_millis(300));
    assert!(legacy_script.peer_requests().is_empty());
    assert!(!legacy.screen.text().contains("Attached peers"));
    quit(legacy);

    // Scoped board: empty list, initial error, reorder, duplicate titles, unaddressable peer,
    // 46x10 minimum size, k/i ignored, Esc restores Main filters/selection/focus.
    let mut board = start(&[], |script, key| {
        script.set_peer_messaging(true);
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_peers(json!({"peers": []}));
    });
    let script = board.script();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("a peers") && text.contains(">7")
    ));
    press(&board, b"o");
    press(&board, b"\t");
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("Attached peers") && text.contains("no attached peers in scope")
    ));
    assert_eq!(
        script.peer_requests()[0]
            .1
            .get("cwd")
            .and_then(Value::as_str),
        Some(board.canon.as_str())
    );
    press(&board, b"m");
    thread::sleep(Duration::from_millis(200));
    assert!(!board.screen.text().contains("message: "));

    // Initial failure before rows arrive.
    press(&board, b"\x1b");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("sort priority") && text.contains("Workers")
    ));
    script.fail_peers("mesh_unavailable", "omp offline");
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("mesh_unavailable: omp offline")
    ));

    // Populate duplicate titles + unaddressable peer and verify reorder tracking + 46x10.
    script.set_peers(json!({
        "peers": [
            {"peer": "p-1111222233334444", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "dup-peer", "lastActivity": 1_760_000_000_000u64, "subagents": 1},
            {"peer": "p-5555666677778888", "status": "working", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "dup-peer", "lastActivity": 1_760_000_005_000u64, "subagents": 2},
            {"status": "waiting", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "no-sid", "subagents": 0}
        ]
    }));
    press(&board, b"\x1b");
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("#11112222")
            && text.contains("#55556666")
            && text.contains("[no ref]")
    ));
    press(&board, b"\x1b[B");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains(">working")
    ));
    script.set_peers(json!({
        "peers": [
            {"peer": "p-5555666677778888", "status": "working", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "dup-peer", "lastActivity": 1_760_000_005_000u64, "subagents": 2},
            {"peer": "p-1111222233334444", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "dup-peer", "lastActivity": 1_760_000_000_000u64, "subagents": 1},
            {"status": "waiting", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "no-sid", "subagents": 0}
        ]
    }));
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(7),
        |text| text
            .lines()
            .any(|l| l.contains(">working") && l.contains("#55556666"))
    ));
    press(&board, b"k");
    press(&board, b"i");
    thread::sleep(Duration::from_millis(250));
    assert!(
        control_ops(&script).is_empty(),
        "k/i send nothing in peers view"
    );

    // 46x10 keeps status, distinct label, and message prompt visible.
    resize_to(&mut board, 46, 10);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("working") && text.contains("#55556666") && text.contains("m msg")
    ));
    press(&board, b"m");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: ") && text.contains("peer ")
    ));
    press(&board, b"\x1b");
    press(&board, b"\x1b[F");
    press(&board, b"m");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("peer has no reference") && !text.contains("message: ")
    ));
    press(&board, b"\x1b");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Workers") && text.contains("sort priority")
    ));
    quit(board);

    // --all board omits cwd and shows peers from both workspaces at 52x10.
    let mut all_board = start(&["--all"], |script, _| {
        script.set_peer_messaging(true);
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            newest_page("key-a", "a/proj", "marker", None),
        );
        script.set_peers(json!({
            "peers": [
                {"peer": "p-aaaa111122223333", "status": "working", "workspaceKey": "key-a", "workspaceLabel": "a/proj", "title": "alpha-peer", "subagents": 1},
                {"peer": "p-bbbb444455556666", "status": "idle", "workspaceKey": "key-b", "workspaceLabel": "b/proj", "title": "beta-peer", "subagents": 0}
            ]
        }));
    });
    let all_script = all_board.script();
    assert!(wait_connected(&mut all_board, 10));
    press(&all_board, b"a");
    assert!(wait_screen(
        &all_board.pty,
        &mut all_board.screen,
        Duration::from_secs(5),
        |text| text.contains("alpha-peer") && text.contains("beta-peer")
    ));
    assert!(all_script.peer_requests()[0].1.get("cwd").is_none());
    resize_to(&mut all_board, 52, 10);
    assert!(wait_screen(
        &all_board.pty,
        &mut all_board.screen,
        Duration::from_secs(3),
        |text| text.contains("working") && text.contains("alpha-peer") && text.contains("m msg")
    ));
    quit(all_board);
}

#[test]
fn board_peers_visible_refresh_late_response_and_mesh_failure_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_peer_messaging(true);
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_peers(json!({
            "peers": [
                {"peer": "p-1111222233334444", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "live-peer", "subagents": 0}
            ]
        }));
    });
    let script = board.script();
    assert!(wait_connected(&mut board, 10));
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("live-peer")
    ));
    assert!(
        wait_ready(&mut board, Duration::from_secs(8), |_| {
            script.peer_requests().len() >= 2
        }),
        "visible view polls peers every 5s"
    );
    let reqs = script.peer_requests();
    let gap = reqs[1].0.duration_since(reqs[0].0);
    assert!(
        gap >= Duration::from_millis(4500) && gap <= Duration::from_secs(8),
        "unexpected poll interval: {gap:?}"
    );

    // Hold a peer list reply, leave and reopen, verify late reply is ignored.
    script.hold_peers(true);
    press(&board, b"\x1b");
    let count_after_close = script.peer_requests().len();
    thread::sleep(Duration::from_millis(5500));
    assert_eq!(
        script.peer_requests().len(),
        count_after_close,
        "no polls while view is closed"
    );

    script.set_peers(json!({
        "peers": [
            {"peer": "p-stale", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "stale-late", "subagents": 0}
        ]
    }));
    press(&board, b"a");
    assert!(wait_ready(&mut board, Duration::from_secs(3), |_| {
        script.peer_requests().len() > count_after_close
    }));
    press(&board, b"\x1b");
    script.set_peers(json!({
        "peers": [
            {"peer": "p-fresh", "status": "working", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "fresh-peer", "subagents": 1}
        ]
    }));
    script.hold_peers(false);
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("fresh-peer")
    ));
    script.release_peers();
    thread::sleep(Duration::from_millis(400));
    assert!(
        board.screen.text().contains("fresh-peer") && !board.screen.text().contains("stale-late"),
        "late peer reply ignored: {}",
        board.screen.text()
    );

    // Mesh failure marks rows stale while worker updates/controls keep working.
    script.fail_peers("mesh_unavailable", "omp vanished");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(7),
        |text| text.contains("stale")
            && text.contains("fresh-peer")
            && text.contains("mesh_unavailable: omp vanished")
    ));
    press(&board, b"\x1b");
    press(&board, b"i");
    let intr = request_of(&script, "interrupt");
    assert_eq!(intr["worker"], json!(7));
    quit(board);
}

#[test]
fn board_peers_message_binding_independent_slot_and_outcomes_pty() {
    require_prerequisites();
    let mut board = start(&[], |script, key| {
        script.set_peer_messaging(true);
        script.set_worker_control(true);
        script.set_snapshot(snapshot("a1", key, "own/proj"));
        script.set_page(
            &format!("{key}|-|-|-|-|-|60"),
            newest_page(key, "own/proj", "marker", None),
        );
        script.set_peers(json!({
            "peers": [
                {"peer": "p-one", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "peer-one", "subagents": 0},
                {"peer": "p-two", "status": "working", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "peer-two", "subagents": 1}
            ]
        }));
        script.hold_peer_send(true);
        script.set_peer_send(ControlReply::Ok(json!({
            "outcome": "replied",
            "reply": (0..25).map(|i| format!("rline-{i:02}\u{1b}")).collect::<Vec<_>>().join("\n"),
            "truncated": true
        })));
    });
    let script = board.script();
    assert!(wait_connected(&mut board, 10));
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("peer-one") && text.contains("peer-two")
    ));

    // Reorder keeps editor bound to peer-one.
    press(&board, b"m");
    board.pty.send(b"hello-one");
    script.set_peers(json!({
        "peers": [
            {"peer": "p-two", "status": "working", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "peer-two", "subagents": 1},
            {"peer": "p-one", "status": "idle", "workspaceKey": "ws-a", "workspaceLabel": "own/proj", "title": "peer-one", "subagents": 0}
        ]
    }));
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(7),
        |text| text.contains("hello-one") && text.contains("peer peer-one")
    ));
    press(&board, b"\r");
    let sent = request_of(&script, "peer-send");
    assert_eq!(sent["peer"], json!("p-one"));
    assert_eq!(sent["prompt"], json!("hello-one"));

    // Second peer message is refused locally while first waits.
    press(&board, b"m");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("peer message already pending") && !text.contains("message: ")
    ));

    // Worker kill sends immediately while peer reply waits.
    press(&board, b"\x1b");
    press(&board, b"k");
    press(&board, b"y");
    let kill = request_of(&script, "kill");
    assert_eq!(kill["worker"], json!(7));

    // Release reply while on Main, reopen peers, verify truncated multiline sanitized reply.
    script.release_peer_send();
    thread::sleep(Duration::from_millis(300));
    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("outcome replied (truncated)")
            && text.contains("rline-00\u{fffd}")
            && !text.contains('\x1b')
    ));
    let send_count = script
        .requests()
        .iter()
        .filter(|r| r.get("op").and_then(Value::as_str) == Some("peer-send"))
        .count();
    assert_eq!(send_count, 1, "reopening never resends");

    // Scroll reply with PageDown.
    press(&board, b"\x1b[6~");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("rline-08") || text.contains("rline-10")
    ));

    // Disconnect while second peer-send waits warns uncertain delivery and clears reply.
    script.hold_peer_send(true);
    press(&board, b"m");
    board.pty.send(b"second");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("second")
    ));
    press(&board, b"\r");
    assert!(wait_ready(&mut board, Duration::from_secs(3), |_| {
        script
            .requests()
            .iter()
            .filter(|r| r.get("op").and_then(Value::as_str) == Some("peer-send"))
            .count()
            == 2
    }));
    script.drop_connections();
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(4),
        |text| text.contains("unconfirmed") && !text.contains("rline-00")
    ));
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("Attached peers") && text.contains("  connected")
    ));
    press(&board, b"\r");
    thread::sleep(Duration::from_millis(300));
    let send_count_after = script
        .requests()
        .iter()
        .filter(|r| r.get("op").and_then(Value::as_str) == Some("peer-send"))
        .count();
    assert_eq!(send_count_after, 2, "reconnect never resends");
    quit(board);
}

#[test]
fn board_peers_frame_capture_review_pty() {
    require_prerequisites();
    let mut board = start(&["--all"], |script, _| {
        script.set_peer_messaging(true);
        script.set_worker_control(true);
        script.set_snapshot(all_snapshot("a1"));
        script.set_page(
            "-|-|-|-|-|-|60",
            newest_page("key-a", "a/proj", "marker", None),
        );
        script.set_peers(json!({
            "peers": [
                {
                    "peer": "p-1111222233334444",
                    "status": "working",
                    "workspaceKey": "key-a",
                    "workspaceLabel": "a/proj",
                    "title": "review-session",
                    "lastActivity": 1_760_000_000_000u64,
                    "subagents": 2
                },
                {
                    "peer": "p-5555666677778888",
                    "status": "idle",
                    "workspaceKey": "key-b",
                    "workspaceLabel": "b/proj",
                    "title": "review-session",
                    "lastActivity": 1_759_999_900_000u64,
                    "subagents": 0
                }
            ]
        }));
    });
    resize_to(&mut board, 140, 40);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("workers 2")
            && text.contains("a peers")
            && text.lines().any(|l| l.chars().count() == 140)
    ));
    let main_140 = board.screen.text();
    assert!(
        !main_140.contains("review-session"),
        "peers stay out of Main"
    );
    println!("=== FRAME MAIN 140x40 ===\n{main_140}");

    press(&board, b"a");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(5),
        |text| text.contains("#11112222") && text.contains("#55556666")
    ));
    let peers_140 = board.screen.text();
    assert!(peers_140.contains("Attached peers"));
    assert!(peers_140.contains("working"));
    assert!(peers_140.contains("m msg"));
    assert!(!peers_140.contains("k kill"));
    assert!(!peers_140.contains("i interrupt"));
    println!("=== FRAME PEERS 140x40 ===\n{peers_140}");

    resize_to(&mut board, 52, 10);
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("working") && text.contains("#11112222") && text.contains("m msg")
    ));
    let peers_52 = board.screen.text();
    println!("=== FRAME PEERS 52x10 ===\n{peers_52}");

    press(&board, b"m");
    assert!(wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: ") && text.contains("peer ")
    ));
    let prompt_52 = board.screen.text();
    println!("=== FRAME PEERS PROMPT 52x10 ===\n{prompt_52}");
    press(&board, b"\x1b");
    quit(board);
}
