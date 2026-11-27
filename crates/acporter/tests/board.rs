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

type HeldPage = (u64, Value, Sender<(u64, Value)>);

#[derive(Default)]
struct ScriptState {
    snapshot: Option<Value>,
    pages: Vec<(String, PageReply)>,
    hold: bool,
    held: Vec<HeldPage>,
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

    fn hold_pages(&self, hold: bool) {
        self.lock().hold = hold;
    }

    fn release(&self) {
        let mut state = self.lock();
        for (id, value, sender) in state.held.drain(..) {
            let _ = sender.send((id, value));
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

    fn answer(&self, writer: &UnixStream, line: &[u8], held: &Sender<(u64, Value)>) {
        let value: Value = match serde_json::from_slice(line) {
            Ok(value) => value,
            Err(_) => return,
        };
        let id = value.get("id").and_then(Value::as_u64).unwrap_or(0);
        match value.get("op").and_then(Value::as_str) {
            Some("hello") => write_frame(writer, "{\"ok\":{\"revision\":1,\"build\":\"fake\"}}\n"),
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
                            state.held.push((id, page.clone(), held.clone()));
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
        let (held_tx, held_rx) = mpsc::channel::<(u64, Value)>();
        let owned = Arc::clone(script);
        thread::spawn(move || {
            let writer = reader
                .try_clone()
                .expect("the connection clones for writes");
            let mut reader = BufReader::new(reader);
            let mut line = Vec::new();
            loop {
                while let Ok((id, value)) = held_rx.try_recv() {
                    write_frame(&writer, &ok_frame(id, &value));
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
