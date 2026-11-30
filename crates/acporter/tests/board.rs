//! Board scenarios on a pseudo-terminal against a scripted daemon peer:
//! request scope, deterministic rendering, late and expired pages, narrow
//! layouts, unsafe labels, offline startup, restart while selected, and
//! terminal restoration. No user manager.

use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::Shutdown;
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

#[derive(Default)]
struct ScriptState {
    snapshot: Option<Value>,
    pages: Vec<(String, PageReply)>,
    control: Vec<(String, ControlReply)>,
    worker_control: bool,
    hold: bool,
    hold_control: bool,
    held: Vec<HeldReply>,
    requests: Vec<Value>,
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

    /// Whether the fake hello advertises `workerControl`; the default stays
    /// the flagless daemon every pre-control test relies on.
    fn set_worker_control(&self, on: bool) {
        self.lock().worker_control = on;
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
                if self.lock().worker_control {
                    write_frame(
                        writer,
                        "{\"ok\":{\"revision\":1,\"build\":\"fake\",\"workerControl\":true}}\n",
                    );
                } else {
                    write_frame(writer, "{\"ok\":{\"revision\":1,\"build\":\"fake\"}}\n");
                }
            }
            Some("snapshot") => {
                self.lock().requests.push(value);
                let snapshot = self.lock().snapshot.clone().unwrap_or_else(|| json!({}));
                write_frame(writer, &ok_frame(id, &snapshot));
            }
            Some("history") => {
                let signature = history_signature(&value);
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
                        if state.hold {
                            state.hold = false;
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

/// P2: both scopes render the scripted observation deterministically, the
/// `--all` view sends no `cwd`, and the `w` and `s` selectors change the
/// request and the rendered page.
#[test]
fn board_default_and_all_scopes_render_deterministic_observations() {
    require_prerequisites();

    // Run 1: workspace scope.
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
                && text.contains("IPC in 507B/4f  out 538B/8f    ACP in 1542B/11f  out 611B/5f")
                && text.contains("10:50:00  warning  runtime  permission_deadline  codex")
                && text.contains("10:40:00  warning  retry  possible_loop_execute  pi")
                && text.contains(">7")
                && text.contains("codex")
                && text.contains("waiting")
                && text.contains("1m20s")
                && text.contains("1m35s")
                && text.contains("1m30s")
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
    board.pty.send(b"\r");
    let detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("Worker 7")
                && text.contains("permission wait 1m20s")
                && text.contains("last outcome -")
                && text.contains("IPC in 507B/4f  out 538B/8f")
                && text.contains("ACP in 1542B/11f  out 611B/5f")
        },
    );
    assert!(detail, "the worker detail renders: {}", board.screen.text());
    board.pty.send(b"\x1b");
    let back = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Findings  last 60 min"),
    );
    assert!(back, "escape returns to main: {}", board.screen.text());
    board.pty.send(b"\t");
    board.pty.send(b"\r");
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
    press(&board, b"\x1b");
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
    board.pty.send(b"\r");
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
    quit(board);
}

/// P3: a held reply of the old filter arrives after the filtered page and
/// never reaches the screen; the filtered findings show in main.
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
        text.contains("agy_marker") && !text.contains("all_marker")
    });
    assert!(
        markers,
        "the filtered findings show in main: {}",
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
        |text| text.contains("  connected  sample") && text.contains("new_marker"),
    );
    assert!(ready, "the board connects: {}", board.screen.text());
    board.pty.send(b"h");
    let newest = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("10:00..11:00 UTC  newest"),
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
        .filter(|request| request.get("op").and_then(Value::as_str) == Some("history"))
        .collect();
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
        |text| text.contains("MEM") && text.contains("OUTCOME"),
    );
    assert!(wide, "the full layout returns: {}", board.screen.text());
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

    board.pty.send(b"\r");
    let detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("Worker 7")
                && text.contains("k kill  i interrupt  m message  Esc back  q quit")
        },
    );
    assert!(
        detail,
        "the control detail renders: {}",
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

    press(&board, b"m");
    let editor = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("message: _"),
    );
    assert!(editor, "the message editor opens: {}", board.screen.text());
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
    let ops: Vec<String> = control_ops(&script)
        .into_iter()
        .map(|request| request["op"].as_str().expect("the op").to_owned())
        .collect();
    assert_eq!(
        ops,
        ["kill", "interrupt", "message"],
        "exactly one frame per accepted control: {ops:?}"
    );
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
    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("Worker 7") }
        ),
        "the detail opens: {}",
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
    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Worker 9"),
        ),
        "the detail opens: {}",
        board.screen.text()
    );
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

    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Worker 9"),
        ),
        "the replacement detail opens: {}",
        board.screen.text()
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
/// control frame reaches the daemon and the detail names the upgrade.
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
    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| {
                text.contains("Worker 7")
                    && text.contains("control unavailable: upgrade the daemon")
            }
        ),
        "the detail names the missing control: {}",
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
    board.pty.send(b"\r");
    assert!(
        wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| { text.contains("Worker 7") && text.contains("controller codex") }
        ),
        "the detail names the controller: {}",
        board.screen.text()
    );
    assert_no_handle(&mut board);
    press(&board, b"\x1b");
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

/// 4.4: a kill confirmation armed on instance A's worker 9 dies with the
/// connection, which also closes the stale detail. Reconnecting to instance
/// B's worker 9 must not let the stale `y` send a frame, and a fresh
/// selection confirms exactly one kill.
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
    board.pty.send(b"\r");
    let detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| {
            text.contains("Worker 9")
                && text.contains("k kill  i interrupt  m message  Esc back  q quit")
        },
    );
    assert!(detail, "the detail opens: {}", board.screen.text());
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
        |text| text.contains("b-nine") && !text.contains("k kill"),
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

    press(&board, b"\x1b");
    board.pty.send(b"\r");
    let fresh_detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 9") && text.contains("k kill"),
    );
    assert!(
        fresh_detail,
        "the fresh selection opens the detail: {}",
        board.screen.text()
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

/// 4.4: an editor buffer and the stale detail die with the connection, so
/// the stale `i` and the stale Enter send nothing until a fresh selection,
/// which then interrupts exactly once. A same-link instance change discards
/// an armed kill before its `y`, and the fresh selection then sends exactly
/// one kill.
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
    board.pty.send(b"\r");
    let detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 9"),
    );
    assert!(detail, "the detail opens: {}", board.screen.text());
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
    let reconnected = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(10),
        |text| text.contains("b-nine") && !text.contains("message: "),
    );
    assert!(
        reconnected,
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

    board.pty.send(b"\r");
    let fresh_detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 9") && text.contains("k kill"),
    );
    assert!(
        fresh_detail,
        "a fresh selection opens the detail: {}",
        board.screen.text()
    );
    board.screen.poll(&board.pty);
    let ops = control_ops(&script);
    assert!(ops.is_empty(), "the stale buffer sends no message: {ops:?}");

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
        |text| text.contains("c-nine") && !text.contains("Kill worker") && !text.contains("k kill"),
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

    press(&board, b"\x1b");
    board.pty.send(b"\r");
    let fresh_detail = wait_screen(
        &board.pty,
        &mut board.screen,
        Duration::from_secs(3),
        |text| text.contains("Worker 9") && text.contains("k kill"),
    );
    assert!(
        fresh_detail,
        "the fresh selection opens the detail: {}",
        board.screen.text()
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

/// 4.5: the message editor takes the full word `question` — the printable
/// `q` belongs to the editor — and submits it exactly once; Esc cancels
/// without a frame; Ctrl-C quits from inside the editor.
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
        board.pty.send(b"\r");
        let detail = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Worker 7"),
        );
        assert!(detail, "the detail opens: {}", board.screen.text());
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
        board.pty.send(b"\r");
        let detail = wait_screen(
            &board.pty,
            &mut board.screen,
            Duration::from_secs(3),
            |text| text.contains("Worker 7"),
        );
        assert!(detail, "the detail opens: {}", board.screen.text());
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
}
