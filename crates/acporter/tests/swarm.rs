//! Swarm scenarios: the NDJSON viewer against a live daemon and the
//! conversation setup over a scratch app-data directory. The daemon
//! scenarios need a user manager and run `#[ignore]d` behind the
//! disposable manager wrapper.

mod support;

use std::ffi::CString;
use std::fs;
use std::io::{self, BufRead, BufReader, Read as _, Write as _};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::FileTypeExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use support::{
    Client, Daemon, Reply, close, has_hex64, private_dir, send, spawn, spawn_agent, status_of,
    wait_until,
};

const CALL: Duration = Duration::from_secs(20);
const AWAIT: Duration = Duration::from_secs(30);
const ID: &str = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";

/// The daemon-scope swarm id, computed the way the binary computes it:
/// two FNV-1a 64 hashes over the seed, the second over the reversed byte
/// order.
fn daemon_swarm_id() -> String {
    let seed = b"acporter-daemon";
    let forward = fnv1a(seed);
    let mut reversed = seed.to_vec();
    reversed.reverse();
    format!("{forward:016x}{:016x}", fnv1a(&reversed))
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 14_695_981_039_346_656_037;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

fn handle_of(spawned: Value) -> String {
    spawned["handle"]
        .as_str()
        .expect("the spawn returns a handle")
        .to_string()
}

fn usage_line(synopsis: &str, command: &str) -> String {
    format!("acporter: invalid arguments. Usage: {synopsis}. See 'acporter {command} --help'.\n")
}

fn assert_usage(args: &[&str], expected: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(args)
        .env_clear()
        .output()
        .expect("the binary runs");
    assert_eq!(output.status.code(), Some(2), "args {args:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        expected,
        "args {args:?}"
    );
    assert!(output.stdout.is_empty(), "args {args:?} wrote stdout");
}

fn run_setup(app: &Path, id: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args([
            "swarm-setup",
            "--conversation",
            id,
            "--app-data-dir",
            &app.to_string_lossy(),
        ])
        .env_clear()
        .output()
        .expect("the binary runs")
}

fn pipe_stdout(child: &mut Child) -> Receiver<String> {
    let stdout = child.stdout.take().expect("stdout is piped");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            match line {
                Ok(line) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    rx
}

fn spawn_watch(daemon: &Daemon, id: &str) -> (Child, Receiver<String>) {
    let mut child = daemon
        .command(&["swarm", "--json", "--watch", id])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the watcher starts");
    let rx = pipe_stdout(&mut child);
    (child, rx)
}

/// Watches the same id against a socket the test scripts itself, so the
/// reconnect and resync behavior runs without a live daemon.
fn spawn_bare_watch(runtime: &Path, id: &str) -> (Child, Receiver<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg("swarm")
        .args(["--json", "--watch", id])
        .env("XDG_RUNTIME_DIR", runtime)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the watcher starts");
    let rx = pipe_stdout(&mut child);
    (child, rx)
}

/// The scripted-socket watcher with the reader side of stdout left in the
/// test's hands, so the test controls exactly when that side closes.
fn spawn_bare_watch_holding_stdout(runtime: &Path, id: &str) -> (Child, BufReader<ChildStdout>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg("swarm")
        .args(["--json", "--watch", id])
        .env("XDG_RUNTIME_DIR", runtime)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the watcher starts");
    let stdout = child.stdout.take().expect("stdout is piped");
    (child, BufReader::new(stdout))
}

/// One line or `None` past the deadline: the child's stdout descriptor is
/// polled nonblocking, so a silent watcher cannot hang the scenario.
fn read_line_bounded(reader: &mut BufReader<ChildStdout>, deadline: Duration) -> Option<String> {
    let fd = reader.get_ref().as_raw_fd();
    // SAFETY: `fd` is the reader's own descriptor and stays valid for the
    // whole call.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(flags >= 0, "the stdout flags are readable");
    // SAFETY: the same descriptor, with the flags just read.
    assert!(
        unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == 0,
        "the stdout descriptor turns nonblocking"
    );
    let end = Instant::now() + deadline;
    let mut bytes = Vec::new();
    loop {
        match reader.read_until(b'\n', &mut bytes) {
            Ok(0) => return None,
            Ok(_) => {
                let line = String::from_utf8(bytes).expect("the watcher writes UTF-8");
                return Some(line);
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::Interrupted =>
            {
                assert!(
                    Instant::now() < end,
                    "the watcher wrote no document in time"
                );
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("the watcher stdout cannot be read: {error}"),
        }
    }
}

/// Reads the scripted socket to EOF, proving the watcher released its
/// observation; false when the connection outlives the deadline.
fn read_to_eof(conn: &mut Conn, deadline: Duration) -> bool {
    let end = Instant::now() + deadline;
    loop {
        conn.reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(1)))
            .expect("the read timeout is set");
        let mut line = String::new();
        match conn.reader.read_line(&mut line) {
            Ok(0) => return true,
            Ok(_) => {}
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                if Instant::now() >= end {
                    return false;
                }
            }
            Err(error) => panic!("the scripted server cannot read: {error}"),
        }
    }
}

fn next_doc(
    rx: &Receiver<String>,
    deadline: Duration,
    mut pred: impl FnMut(&Value) -> bool,
) -> Value {
    let end = Instant::now() + deadline;
    loop {
        let left = end.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "no matching document arrived in time");
        match rx.recv_timeout(left.min(Duration::from_secs(1))) {
            Ok(line) => {
                let doc: Value = serde_json::from_str(&line).expect("every line is a document");
                if pred(&doc) {
                    return doc;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => panic!("the watcher closed its output"),
        }
    }
}

fn wait_exit(mut child: Child, deadline: Duration) -> i32 {
    let end = Instant::now() + deadline;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return status
                    .code()
                    .expect("the watcher exits on its own, not by signal");
            }
            Ok(None) => {
                if Instant::now() >= end {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("the watcher ignored stdin EOF");
                }
                thread::sleep(Duration::from_millis(50));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the watcher polls: {error}");
            }
        }
    }
}

/// Waits for the watcher to exit while consuming its stdout, so the pipe
/// stays drained until the process is gone.
fn wait_exit_draining(child: &mut Child, rx: &Receiver<String>, deadline: Duration) -> i32 {
    let end = Instant::now() + deadline;
    loop {
        while rx.try_recv().is_ok() {}
        match child.try_wait() {
            Ok(Some(status)) => {
                return status
                    .code()
                    .expect("the watcher exits on its own, not by signal");
            }
            Ok(None) => {
                if Instant::now() >= end {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("the watcher ignored stdin EOF");
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the watcher polls: {error}");
            }
        }
    }
}

/// A watched child that is killed and reaped if a failed assertion
/// unwinds the scenario first.
struct Watcher(Option<Child>);

impl Watcher {
    fn new(child: Child) -> Watcher {
        Watcher(Some(child))
    }

    fn child(&mut self) -> &mut Child {
        self.0.as_mut().expect("the watcher is live")
    }

    fn close_stdin(&mut self) {
        drop(self.child().stdin.take());
    }

    fn wait_exit(&mut self, deadline: Duration) -> i32 {
        wait_exit(self.0.take().expect("the watcher is live"), deadline)
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Shrinks the watcher's stdout pipe to one page and returns the size the
/// kernel set.
fn shrink_stdout_pipe(stdout: &BufReader<ChildStdout>) -> usize {
    let fd = stdout.get_ref().as_raw_fd();
    let requested: libc::c_int = 4096;
    // SAFETY: the descriptor is the reader's own; F_SETPIPE_SZ only resizes it.
    let size = unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, requested) };
    assert!(
        size > 0,
        "F_SETPIPE_SZ failed: {}",
        io::Error::last_os_error()
    );
    size as usize
}

/// The unread bytes currently held by the watcher's stdout pipe.
fn stdout_pipe_bytes(stdout: &BufReader<ChildStdout>) -> usize {
    let mut bytes: libc::c_int = 0;
    // SAFETY: the descriptor is the reader's own and `bytes` is writable.
    let status = unsafe { libc::ioctl(stdout.get_ref().as_raw_fd(), libc::FIONREAD, &mut bytes) };
    assert_eq!(status, 0, "FIONREAD failed: {}", io::Error::last_os_error());
    bytes.max(0) as usize
}

fn next_chained(
    rx: &Receiver<String>,
    deadline: Duration,
    last_head: &mut u64,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    next_doc(rx, deadline, |doc| {
        assert_eq!(
            doc["since"],
            json!(*last_head),
            "the delta chain breaks: {doc}"
        );
        *last_head = doc["head"].as_u64().unwrap_or(*last_head);
        pred(doc)
    })
}

fn wait_state(client: &mut Client, ws: &Path, handle: &str, state: &str) {
    assert!(
        wait_until(CALL, || matches!(
            &client.call(status_of(ws, handle), Duration::from_secs(2)),
            Reply::Ok(value) if value["sessions"][0]["state"] == json!(state)
        )),
        "the session never became {state}"
    );
}

fn watch_exit_and_stop(child: Child) {
    let code = wait_exit(child, Duration::from_secs(10));
    assert_eq!(code, 0, "stdin EOF exits cleanly");
}

/// The spawn frame carrying a `--role` selection over the socket.
fn role_spawn(ws: &Path, role: &str) -> Value {
    let mut frame = spawn(ws, "peer", "notify");
    frame["role"] = json!(role);
    frame
}

/// One roster snapshot of the daemon scope: the viewer's stdout, asserted
/// to have exited cleanly.
fn roster_stdout(daemon: &Daemon, id: &str) -> String {
    let output = daemon
        .command(&["swarm", "--json", "--roster-only", id])
        .output()
        .expect("the viewer runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Parses the one roster line into its document.
fn roster_doc(stdout: &str) -> Value {
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "{stdout}");
    serde_json::from_str(lines[0]).expect("the roster parses")
}

#[test]
fn swarm_usage_errors_point_at_the_synopses() {
    let swarm = "acporter swarm [--watch | --roster-only] [--db <PATH>] <ID>...";
    let setup = "acporter swarm-setup --conversation <ID> [--app-data-dir <PATH>]";
    for args in [
        vec!["swarm"],
        vec!["swarm", "--json"],
        vec!["swarm", "--bogus"],
        vec!["swarm", "--watch", "a", "b"],
        vec!["swarm", "--watch", "--roster-only", "x"],
        vec!["swarm", "--db"],
    ] {
        assert_usage(&args, &usage_line(swarm, "swarm"));
    }
    for args in [
        vec!["swarm-setup"],
        vec!["swarm-setup", "--conversation"],
        vec!["swarm-setup", "--conversation", "a", "--conversation", "b"],
        vec!["swarm-setup", "--bogus", "x"],
    ] {
        assert_usage(&args, &usage_line(setup, "swarm-setup"));
    }
}

#[test]
fn an_invalid_conversation_id_is_a_usage_error() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["swarm-setup", "--conversation", "short"])
        .env_clear()
        .output()
        .expect("the binary runs");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: invalid conversation id 'short'. Usage: "),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1);
}

#[test]
fn setup_anchors_a_conversation_idempotently() {
    let app = private_dir();
    fs::create_dir_all(app.path().join("brain").join(ID)).expect("the conversation dir is made");
    let first = run_setup(app.path(), ID);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let id = daemon_swarm_id();
    let stdout = String::from_utf8_lossy(&first.stdout);
    assert!(stdout.contains(&format!("swarm id: {id}")), "{stdout}");
    assert!(
        stdout.contains(&format!("acporter swarm --json --roster-only {id}")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("acporter swarm --json --watch {id}")),
        "{stdout}"
    );
    assert!(stdout.contains("anchor: written"), "{stdout}");
    assert!(stdout.contains("board: written"), "{stdout}");
    assert!(
        stdout.contains("native board: agy 1.5.20 rejects this backend"),
        "{stdout}"
    );
    assert!(
        !stdout.contains("Alt+S"),
        "setup promises no hotkey success: {stdout}"
    );

    let anchor = app
        .path()
        .join(format!("brain/{ID}/.system_generated/swarm/swarm.json"));
    let anchor_text = fs::read_to_string(&anchor).expect("the anchor exists");
    let anchor_value: Value = serde_json::from_str(&anchor_text).expect("the anchor parses");
    assert_eq!(anchor_value["version"], json!(1));
    assert_eq!(anchor_value["backend"], json!("acporter"));
    assert_eq!(anchor_value["swarm_id"], json!(id));

    let board_path = app
        .path()
        .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json");
    let board_text = fs::read_to_string(&board_path).expect("the board definition exists");
    let board: Value = serde_json::from_str(&board_text).expect("the definition parses");
    assert_eq!(board["backend"], json!("acporter"));
    assert_eq!(board["label"], json!("acporter"));
    assert_eq!(board["cli_env"], json!("ACPORTER_SWARM_CLI"));
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"))
        .canonicalize()
        .expect("the binary path resolves");
    let listed = board["cli"]
        .as_array()
        .expect("cli is a list")
        .iter()
        .any(|entry| {
            Path::new(entry.as_str().expect("cli entries are strings"))
                .canonicalize()
                .is_ok_and(|path| path == exe)
        });
    assert!(listed, "the board names the binary: {board}");

    let second = run_setup(app.path(), ID);
    assert_eq!(
        second.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    let stdout = String::from_utf8_lossy(&second.stdout);
    assert!(stdout.contains("anchor: unchanged"), "{stdout}");
    assert!(stdout.contains("board: unchanged"), "{stdout}");
    assert_eq!(fs::read_to_string(&anchor).unwrap(), anchor_text);
    assert_eq!(fs::read_to_string(&board_path).unwrap(), board_text);
}

#[test]
fn setup_refuses_a_non_utf8_executable_path() {
    let exec_dir = private_dir();
    let exe = exec_dir
        .path()
        .join(std::ffi::OsString::from_vec(b"acporter-\xff".to_vec()));
    fs::copy(env!("CARGO_BIN_EXE_acporter"), &exe).expect("the binary copy is made");
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).expect("the copy is executable");

    let app = private_dir();
    fs::create_dir_all(app.path().join("brain").join(ID)).expect("the conversation dir is made");
    let output = Command::new(&exe)
        .args(["swarm-setup", "--conversation", ID])
        .arg("--app-data-dir")
        .arg(app.path())
        .env_clear()
        .output()
        .expect("the copied binary runs");
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot resolve the binary path: ")
            && stderr.contains(" is not valid UTF-8"),
        "{stderr}"
    );
    assert!(
        !app.path()
            .join(format!("brain/{ID}/.system_generated/swarm/swarm.json"))
            .exists(),
        "a refused setup writes no anchor"
    );
    assert!(
        !app.path()
            .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json")
            .exists(),
        "a refused setup writes no board"
    );
}

#[test]
fn setup_refuses_conflicts_and_missing_conversations() {
    let app = private_dir();
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("conversation not found"), "{stderr}");
    assert_eq!(stderr.lines().count(), 1);

    let brain = app.path().join("brain").join(ID);
    let swarm_dir = brain.join(".system_generated").join("swarm");
    let anchor = swarm_dir.join("swarm.json");
    let board = app
        .path()
        .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json");

    fs::create_dir_all(&swarm_dir).expect("the swarm dir is made");
    let foreign_anchor = r#"{"backend":"spanner","swarm_id":"zz"}"#;
    fs::write(&anchor, foreign_anchor).expect("the anchor is written");
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("foreign swarm anchor"), "{stderr}");
    assert_eq!(fs::read_to_string(&anchor).unwrap(), foreign_anchor);
    assert!(!board.exists(), "a refused anchor writes no board");
    assert!(
        !app.path().join("builtin").exists(),
        "a refused anchor creates no sidecar directory"
    );

    fs::remove_file(&anchor).expect("the anchor is removed");
    fs::write(swarm_dir.join("members.json"), "[]").expect("members.json is written");
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("local swarm"), "{stderr}");
    assert!(!anchor.exists(), "a refused local swarm writes no anchor");
    assert!(
        !app.path().join("builtin").exists(),
        "a refused local swarm creates no sidecar directory"
    );

    fs::remove_file(swarm_dir.join("members.json")).expect("members.json is removed");
    let first = run_setup(app.path(), ID);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let board_text = fs::read_to_string(&board).expect("the board exists");
    let foreign_board = r#"{"backend":"other","label":"x","cli":["nope"]}"#;
    fs::write(&board, foreign_board).expect("the board is replaced");
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("foreign board definition"), "{stderr}");
    assert_eq!(fs::read_to_string(&board).unwrap(), foreign_board);
    assert!(
        fs::read_to_string(&board).unwrap() != board_text,
        "the foreign board was actually placed"
    );
}

#[test]
fn setup_refuses_unsafe_and_oversized_setup_files() {
    let app = private_dir();
    fs::create_dir_all(app.path().join("brain").join(ID)).expect("the conversation dir is made");
    let swarm_dir = app
        .path()
        .join(format!("brain/{ID}/.system_generated/swarm"));
    fs::create_dir_all(&swarm_dir).expect("the swarm dir is made");
    let anchor = swarm_dir.join("swarm.json");
    let board = app
        .path()
        .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json");

    // A dangling anchor symlink is refused without a write through it.
    let missing = swarm_dir.join("missing");
    std::os::unix::fs::symlink(&missing, &anchor).expect("the symlink is made");
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("is not a regular file"), "{stderr}");
    assert!(
        fs::symlink_metadata(&anchor).is_ok(),
        "the anchor symlink stays"
    );
    assert!(!missing.exists(), "nothing is written through the symlink");
    assert!(!board.exists(), "a refused anchor writes no board");

    // A FIFO anchor is refused without reading it.
    fs::remove_file(&anchor).expect("the symlink is removed");
    let fifo_path =
        CString::new(anchor.as_os_str().as_encoded_bytes()).expect("the path has no NUL");
    // SAFETY: `fifo_path` is a NUL-terminated string that outlives the call.
    assert_eq!(unsafe { libc::mkfifo(fifo_path.as_ptr(), 0o600) }, 0);
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("is not a regular file"), "{stderr}");
    assert!(
        fs::symlink_metadata(&anchor).is_ok_and(|metadata| metadata.file_type().is_fifo()),
        "the anchor FIFO stays untouched"
    );
    assert!(!board.exists(), "a refused anchor writes no board");

    // A first successful run creates both files user-private.
    fs::remove_file(&anchor).expect("the FIFO is removed");
    let first = run_setup(app.path(), ID);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    for path in [&anchor, &board] {
        let mode = fs::metadata(path)
            .expect("the file exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{} is user-private", path.display());
    }

    // An oversized board definition is refused without a rewrite.
    let oversized = format!("{}{{}}", " ".repeat(64 * 1024 - 1));
    fs::write(&board, format!("{oversized} ")).expect("the oversized file is written");
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("file exceeds 64 KiB"), "{stderr}");
    assert_eq!(
        fs::read_to_string(&board).unwrap(),
        format!("{oversized} "),
        "the oversized file stays untouched"
    );

    // A board FIFO is refused without reading it.
    fs::remove_file(&board).expect("the oversized file is removed");
    let board_fifo =
        CString::new(board.as_os_str().as_encoded_bytes()).expect("the path has no NUL");
    // SAFETY: `board_fifo` is a NUL-terminated string that outlives the call.
    assert_eq!(unsafe { libc::mkfifo(board_fifo.as_ptr(), 0o600) }, 0);
    let out = run_setup(app.path(), ID);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("is not a regular file"), "{stderr}");
    assert!(
        fs::symlink_metadata(&board).is_ok_and(|metadata| metadata.file_type().is_fifo()),
        "the board FIFO stays untouched"
    );
}

#[test]
fn setup_updates_only_the_cli_of_an_owned_board() {
    let app = private_dir();
    fs::create_dir_all(app.path().join("brain").join(ID)).expect("the conversation dir is made");
    let anchor = app
        .path()
        .join(format!("brain/{ID}/.system_generated/swarm/swarm.json"));
    let board = app
        .path()
        .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json");
    let first = run_setup(app.path(), ID);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let anchor_text = fs::read_to_string(&anchor).expect("the anchor exists");
    let board_text = fs::read_to_string(&board).expect("the board exists");

    // Simulate a binary move: the owned definition names another cli.
    let mut moved: Value = serde_json::from_str(&board_text).expect("the board parses");
    moved["cli"] = json!(["/usr/local/bin/acporter-old"]);
    let moved_text = format!(
        "{}\n",
        serde_json::to_string_pretty(&moved).expect("the board serializes")
    );
    fs::write(&board, &moved_text).expect("the moved board is written");

    let second = run_setup(app.path(), ID);
    assert_eq!(
        second.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    let stdout = String::from_utf8_lossy(&second.stdout);
    assert!(stdout.contains("board: updated"), "{stdout}");
    assert!(stdout.contains("restart agy"), "{stdout}");
    assert_eq!(
        fs::read_to_string(&anchor).expect("the anchor exists"),
        anchor_text,
        "the anchor stays untouched"
    );
    let updated_text = fs::read_to_string(&board).expect("the board exists");
    let updated: Value = serde_json::from_str(&updated_text).expect("the board parses");
    assert_eq!(updated["backend"], json!("acporter"));
    assert_eq!(updated["label"], moved["label"], "the label is preserved");
    assert_eq!(updated["cli_env"], json!("ACPORTER_SWARM_CLI"));
    let exe = PathBuf::from(env!("CARGO_BIN_EXE_acporter"))
        .canonicalize()
        .expect("the binary path resolves");
    let cli = updated["cli"].as_array().expect("cli is a list");
    assert_eq!(cli.len(), 1, "the board names exactly one cli: {updated}");
    assert!(
        Path::new(cli[0].as_str().expect("cli entries are strings"))
            .canonicalize()
            .is_ok_and(|path| path == exe),
        "the board names this binary again: {updated}"
    );

    let third = run_setup(app.path(), ID);
    assert_eq!(
        third.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&third.stderr)
    );
    let stdout = String::from_utf8_lossy(&third.stdout);
    assert!(stdout.contains("board: unchanged"), "{stdout}");
    assert_eq!(
        fs::read_to_string(&board).unwrap(),
        updated_text,
        "the upgraded board stays untouched"
    );
}

/// One scripted watcher connection: the hello handshake plus the frames
/// the test queues for it.
struct Conn {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
}

impl Conn {
    fn accept(listener: &UnixListener) -> Conn {
        let (stream, _) = listener
            .accept()
            .expect("the watcher connects to the scripted socket");
        Conn {
            reader: BufReader::new(
                stream
                    .try_clone()
                    .expect("the scripted socket clones for reading"),
            ),
            writer: stream,
        }
    }

    fn write(&mut self, frame: &str) {
        self.writer
            .write_all(frame.as_bytes())
            .expect("the scripted server writes");
    }

    /// One frame or `None` on a quiet socket; a watcher EOF breaks the
    /// scenario and fails here.
    fn read(&mut self) -> Option<Value> {
        self.reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(1)))
            .expect("the read timeout is set");
        let mut line = String::new();
        match self.reader.read_line(&mut line) {
            Ok(0) => panic!("the watcher closed the connection early"),
            Ok(_) => Some(serde_json::from_str(&line).expect("every watcher frame parses")),
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                None
            }
            Err(error) => panic!("the scripted server cannot read: {error}"),
        }
    }

    /// The id of the next request with this op, waiting out the watcher's
    /// tick pace.
    fn request_id(&mut self, op: &str) -> u64 {
        let end = Instant::now() + CALL;
        loop {
            assert!(Instant::now() < end, "no {op} request arrived in time");
            if let Some(frame) = self.read()
                && frame["op"] == json!(op)
            {
                return frame["id"].as_u64().expect("a numeric op id");
            }
        }
    }

    fn handshake(&mut self) {
        let hello = self.read().expect("the watcher says hello");
        assert_eq!(hello["op"], json!("hello"), "{hello}");
        assert_eq!(hello["versions"][0], json!(1), "{hello}");
        self.write(&format!(
            "{}\n",
            json!({"ok": {"revision": 1, "build": "scripted"}})
        ));
    }
}

/// Bounded accept for the scripted socket: a missing connection fails the
/// scenario instead of blocking the test.
fn accept_within(listener: &UnixListener, deadline: Duration) -> Conn {
    listener
        .set_nonblocking(true)
        .expect("the scripted socket turns nonblocking");
    let end = Instant::now() + deadline;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_nonblocking(false)
                    .expect("the accepted socket turns blocking");
                return Conn {
                    reader: BufReader::new(
                        stream
                            .try_clone()
                            .expect("the scripted socket clones for reading"),
                    ),
                    writer: stream,
                };
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < end, "the watcher did not connect in time");
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("the scripted socket cannot accept: {error}"),
        }
    }
}

fn error_frame(id: u64, code: &str, message: &str) -> String {
    format!(
        "{}\n",
        json!({ "id": id, "error": { "code": code, "message": message } })
    )
}

fn observation_frame(id: u64, kind: &str, measure: Value) -> String {
    format!(
        "{}\n",
        json!({
            "id": id,
            "observation": {
                "kind": kind,
                "worker": Value::Null,
                "source": Value::Null,
                "workspace": Value::Null,
                "measure": measure,
                "outcome": Value::Null,
                "tool": Value::Null,
            },
        })
    )
}

#[test]
fn an_observation_gap_requires_a_new_snapshot_before_the_full_document() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &daemon_swarm_id());
    let mut conn = Conn::accept(&listener);
    conn.handshake();
    let observe_id = conn.request_id("observe");
    let snapshot = |id, worker| {
        format!(
            "{}\n",
            json!({ "id": id, "ok": {
                "v": 1, "instance": "scripted",
                "workers": [{ "id": worker, "source": "peer", "state": "idle" }],
                "workspaces": [],
            }})
        )
    };
    let initial_id = conn.request_id("snapshot");
    conn.write(&snapshot(initial_id, 1));
    let initial = next_doc(&rx, CALL, |_| true);
    assert_eq!(initial["since"], json!(0), "{initial}");
    assert!(initial["members"].get("peer-1").is_some(), "{initial}");

    conn.write(&observation_frame(
        observe_id,
        "worker_started",
        json!({ "worker": 1, "source": "peer" }),
    ));
    let before_gap = next_doc(&rx, CALL, |_| true);
    assert_eq!(before_gap["head"], json!(1), "{before_gap}");
    let stale_id = conn.request_id("snapshot");
    let gap = observation_frame(observe_id, "gap", json!({"lost": 2}));
    conn.write(&gap);
    let superseded_id = conn.request_id("snapshot");
    conn.write(&gap);
    let refreshed_id = conn.request_id("snapshot");
    assert_ne!(stale_id, refreshed_id);
    assert_ne!(superseded_id, refreshed_id);
    conn.write(&snapshot(stale_id, 2));
    conn.write(&snapshot(superseded_id, 4));
    conn.write(&snapshot(refreshed_id, 3));
    let full = next_doc(&rx, CALL, |_| true);
    assert_eq!(full["since"], json!(0), "{full}");
    let members = full["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{full}");
    assert!(members.contains_key("peer-3"), "{full}");
    let messages = full["messages"].as_array().expect("messages is a list");
    assert_eq!(messages.len(), 3, "{full}");
    assert_eq!(messages[0]["text"], json!("starting in -"), "{full}");
    for (index, message) in messages[1..].iter().enumerate() {
        assert_eq!(message["seq"], json!(index + 2), "{full}");
        assert_eq!(
            message["text"],
            json!("observation gap: 2 events"),
            "{full}"
        );
    }

    drop(child.stdin.take());
    watch_exit_and_stop(child);
}

#[test]
fn watch_coalesces_sustained_burst_discards_stale_snapshot_and_exits_on_eof() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &daemon_swarm_id());
    let mut conn = Conn::accept(&listener);
    conn.handshake();
    let observe_id = conn.request_id("observe");
    let snapshot = |id, worker| {
        format!(
            "{}\n",
            json!({ "id": id, "ok": {
                "v": 1, "instance": "burst",
                "workers": [{ "id": worker, "source": "peer", "state": "idle" }],
                "workspaces": [],
            }})
        )
    };
    let initial_id = conn.request_id("snapshot");
    conn.write(&snapshot(initial_id, 1));
    let initial = next_doc(&rx, CALL, |_| true);
    assert_eq!(initial["since"], json!(0), "{initial}");

    // Emit 15 lifecycle observations inside ~30ms; debounce collapses them.
    for worker in 1..=15 {
        conn.write(&observation_frame(
            observe_id,
            if worker % 2 == 0 {
                "turn_started"
            } else {
                "worker_started"
            },
            json!({ "worker": worker, "source": "peer" }),
        ));
        thread::sleep(Duration::from_millis(2));
    }
    let burst_snap_id = conn.request_id("snapshot");
    // While the debounced snapshot is in flight, emit an observation gap.
    conn.write(&observation_frame(observe_id, "gap", json!({ "lost": 3 })));
    let post_gap_id = conn.request_id("snapshot");
    assert_ne!(burst_snap_id, post_gap_id);

    // Reply with stale snapshot first, then post-gap snapshot.
    conn.write(&snapshot(burst_snap_id, 2));
    conn.write(&snapshot(post_gap_id, 9));
    let full = next_doc(&rx, CALL, |doc| {
        doc["members"].get("peer-9").is_some() || doc["members"].get("peer-2").is_some()
    });
    assert_eq!(full["since"], json!(0), "{full}");
    let members = full["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{full}");
    assert!(members.contains_key("peer-9"), "{full}");
    assert!(
        !members.contains_key("peer-2"),
        "stale pre-gap snapshot must be discarded: {full}"
    );

    // Ensure no burst storm of extra snapshot requests arrived.
    let mut extra_snapshots = 0usize;
    let drain_end = Instant::now() + Duration::from_millis(200);
    conn.reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(50)))
        .expect("set short read timeout");
    while Instant::now() < drain_end {
        let mut line = String::new();
        match conn.reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                let frame: Value = serde_json::from_str(&line).expect("frame parses");
                if frame["op"] == json!("snapshot") {
                    extra_snapshots += 1;
                }
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut => {}
            Err(error) => panic!("unexpected read error: {error}"),
        }
    }
    assert!(
        extra_snapshots <= 1,
        "15 burst observations must coalesce, got {extra_snapshots} extra snapshots"
    );

    // Start a burst longer than the 256-event queue and close stdin while
    // the producer is still writing, not after the burst settles.
    let mut writer = conn
        .writer
        .try_clone()
        .expect("the scripted socket writer clones");
    writer
        .set_write_timeout(Some(Duration::from_secs(1)))
        .expect("the producer write timeout is set");
    let (started_tx, started_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();
    let producer = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut worker = 0usize;
        loop {
            if stop_rx.try_recv().is_ok() || Instant::now() >= deadline {
                break;
            }
            worker += 1;
            let kind = if worker.is_multiple_of(2) {
                "turn_started"
            } else {
                "worker_started"
            };
            let frame = observation_frame(
                observe_id,
                kind,
                json!({ "worker": worker, "source": "peer" }),
            );
            if writer.write_all(frame.as_bytes()).is_err() {
                break;
            }
            if worker == 512 {
                let _ = started_tx.send(());
            }
        }
        let _ = done_tx.send(());
    });

    assert!(
        started_rx.recv_timeout(AWAIT).is_ok(),
        "the burst producer stopped before exceeding 256 observations"
    );
    let eof_start = Instant::now();
    drop(child.stdin.take());
    let status = wait_exit_draining(&mut child, &rx, Duration::from_secs(5));
    assert_eq!(status, 0, "watch exited cleanly on stdin EOF");
    assert!(
        eof_start.elapsed() < Duration::from_secs(1),
        "stdin EOF during a burst took {:?}",
        eof_start.elapsed()
    );
    let _ = stop_tx.send(());
    assert!(
        done_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
        "the burst producer did not stop"
    );
    producer.join().expect("the burst producer joins");
}

#[test]
fn a_stalled_refresh_after_a_gap_reconnects_before_emitting() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock")).unwrap();
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &daemon_swarm_id());
    let mut first = Conn::accept(&listener);
    first.handshake();
    let observe = first.request_id("observe");
    let snapshot = first.request_id("snapshot");
    first.write(&format!(
        "{}\n",
        json!({"id": snapshot, "ok": {
            "v": 1, "instance": "first", "workers": [], "workspaces": [],
        }})
    ));
    let initial = next_doc(&rx, CALL, |_| true);
    assert_eq!(initial["since"], 0);
    first.write(&observation_frame(observe, "gap", json!({"lost": 2})));
    let _ = first.request_id("snapshot");
    first.write(&observation_frame(observe, "capacity", json!({})));
    assert!(read_to_eof(&mut first, Duration::from_secs(8)));

    let mut second = Conn::accept(&listener);
    second.handshake();
    let _ = second.request_id("observe");
    let refreshed = second.request_id("snapshot");
    second.write(&format!(
        "{}\n",
        json!({"id": refreshed, "ok": {
            "v": 1, "instance": "first", "workspaces": [],
            "workers": [{"id": 3, "source": "peer", "state": "idle"}],
        }})
    ));
    let full = next_doc(&rx, CALL, |_| true);
    assert_eq!(full["since"], 0, "{full}");
    assert!(full["members"].get("peer-3").is_some(), "{full}");
    assert_eq!(full["messages"][0]["text"], "observation gap: 2 events");
    assert_eq!(full["messages"][1]["text"], "spawn refused: capacity");
    drop(child.stdin.take());
    watch_exit_and_stop(child);
}

/// A terminal snapshot error must drop the connection: the watcher
/// reconnects, reopens the observation, replays a full `since: 0`
/// document, and only then follows with deltas.
#[test]
fn a_snapshot_error_reconnects_and_replays_a_full_document() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &id);
    let (observe_tx, observe_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let mut first = Conn::accept(&listener);
        first.handshake();
        let _ = first.request_id("observe");
        let snapshot_id = first.request_id("snapshot");
        first.write(&error_frame(
            snapshot_id,
            "snapshot_failed",
            "the collector refused",
        ));
        drop(first);

        let mut second = Conn::accept(&listener);
        second.handshake();
        let observe_id = second.request_id("observe");
        let snapshot_id = second.request_id("snapshot");
        second.write(&format!(
            "{}\n",
            json!({ "id": snapshot_id, "ok": {
                "v": 1, "instance": "scripted", "workers": [], "workspaces": [],
            }})
        ));
        if observe_rx.recv_timeout(AWAIT).is_ok() {
            second.write(&observation_frame(observe_id, "capacity", json!({})));
        }
        let _ = done_rx.recv_timeout(AWAIT);
    });

    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["swarm_id"], json!(id), "{first}");
    assert_eq!(
        first["since"],
        json!(0),
        "the stream opens with a full document, not a delta: {first}"
    );
    assert_eq!(first["head"], json!(0), "{first}");
    assert_eq!(first["members"], json!({}), "{first}");

    assert!(observe_tx.send(()).is_ok(), "the scripted server is gone");
    let delta = next_doc(&rx, AWAIT, |doc| doc["head"] != json!(0));
    assert_eq!(
        delta["since"],
        json!(0),
        "the delta chains the full document: {delta}"
    );
    assert_eq!(delta["head"], json!(1), "{delta}");
    let messages = delta["messages"].as_array().expect("messages is a list");
    assert_eq!(messages.len(), 1, "{delta}");
    assert_eq!(messages[0]["agent"], json!("acporter"), "{delta}");
    assert_eq!(
        messages[0]["text"],
        json!("spawn refused: capacity"),
        "{delta}"
    );

    drop(child.stdin.take());
    watch_exit_and_stop(child);
    let _ = done_tx.send(());
    server.join().expect("the scripted server joins");
}

/// A refused observation subscription must close the connection, wait the
/// reconnect delay, reopen the observation, and emit a full document.
#[test]
fn a_rejected_observe_reconnects_after_the_retry_delay() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &id);
    let mut first = accept_within(&listener, CALL);
    first.handshake();
    let observe_id = first.request_id("observe");
    let _ = first.request_id("snapshot");
    let refused_at = Instant::now();
    first.write(&error_frame(observe_id, "unsupported", "observe refused"));
    assert!(
        read_to_eof(&mut first, CALL),
        "the watcher kept the refused subscription open"
    );
    drop(first);

    let mut second = accept_within(&listener, AWAIT);
    let delay = refused_at.elapsed();
    assert!(
        delay >= Duration::from_millis(800),
        "the watcher reconnected after only {delay:?}; the retry delay is 1s"
    );
    assert!(
        delay < Duration::from_secs(10),
        "the watcher took {delay:?} to reconnect"
    );
    second.handshake();
    let _ = second.request_id("observe");
    let snapshot_id = second.request_id("snapshot");
    second.write(&format!(
        "{}\n",
        json!({ "id": snapshot_id, "ok": {
            "v": 1, "instance": "scripted", "workers": [], "workspaces": [],
        }})
    ));
    let doc = next_doc(&rx, CALL, |_| true);
    assert_eq!(doc["version"], json!(1), "{doc}");
    assert_eq!(doc["swarm_id"], json!(id), "{doc}");
    assert_eq!(doc["since"], json!(0), "{doc}");
    assert_eq!(doc["head"], json!(0), "{doc}");
    assert_eq!(doc["members"], json!({}), "{doc}");
    assert_eq!(doc["messages"], json!([]), "{doc}");

    drop(child.stdin.take());
    watch_exit_and_stop(child);
    assert!(
        read_to_eof(&mut second, Duration::from_secs(5)),
        "the watcher released the reconnected socket"
    );
}

/// A broken stdout must end the watcher and release its observation: with
/// the reader side of the pipe closed and no observation sent, the process
/// exits and the scripted socket reads EOF before the 30s reconcile.
#[test]
fn a_broken_stdout_ends_the_watcher_and_releases_the_socket() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (child, mut stdout) = spawn_bare_watch_holding_stdout(runtime.path(), &id);
    let (closed_tx, closed_rx) = mpsc::channel();
    let before_reconcile = Duration::from_secs(5);
    let server = thread::spawn(move || {
        let mut conn = accept_within(&listener, AWAIT);
        conn.handshake();
        let _ = conn.request_id("observe");
        let snapshot_id = conn.request_id("snapshot");
        conn.write(&format!(
            "{}\n",
            json!({ "id": snapshot_id, "ok": {
                "v": 1, "instance": "scripted", "workers": [], "workspaces": [],
            }})
        ));
        assert!(
            closed_rx.recv_timeout(AWAIT).is_ok(),
            "the reader side never closed"
        );
        assert!(
            read_to_eof(&mut conn, before_reconcile),
            "the watcher held the observation open past a broken stdout"
        );
    });

    let line =
        read_line_bounded(&mut stdout, AWAIT).expect("the watcher emits the opening document");
    let doc: Value = serde_json::from_str(line.trim_end()).expect("the document parses");
    assert_eq!(doc["since"], json!(0), "{doc}");

    drop(stdout);
    assert!(closed_tx.send(()).is_ok(), "the scripted server is gone");
    let code = wait_exit(child, before_reconcile);
    assert_eq!(code, 0, "a broken stdout exits cleanly");
    server.join().expect("the scripted server joins");
}

/// stdin EOF must release the watcher: the process exits cleanly and the
/// scripted socket reads EOF, so no orphan observation survives.
#[test]
fn stdin_eof_releases_the_watcher_socket() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_bare_watch(runtime.path(), &id);
    let (eof_tx, eof_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let mut conn = Conn::accept(&listener);
        conn.handshake();
        let _ = conn.request_id("observe");
        let snapshot_id = conn.request_id("snapshot");
        conn.write(&format!(
            "{}\n",
            json!({ "id": snapshot_id, "ok": {
                "v": 1, "instance": "scripted", "workers": [], "workspaces": [],
            }})
        ));
        assert!(
            eof_rx.recv_timeout(AWAIT).is_ok(),
            "the watcher never exited"
        );
        assert!(
            read_to_eof(&mut conn, AWAIT),
            "the watcher held the observation open past stdin EOF"
        );
    });

    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["since"], json!(0));
    drop(rx);
    drop(child.stdin.take());
    watch_exit_and_stop(child);
    assert!(eof_tx.send(()).is_ok(), "the scripted server is gone");
    server.join().expect("the scripted server joins");
}

/// A full stdout pipe must backpressure the watch without holding stdin
/// EOF: the unread pipe keeps the watcher open until EOF, then the
/// watcher exits while the reader side stays open and undrained.
#[test]
fn a_full_stdout_pipe_backpressures_watch_and_still_exits_on_stdin_eof() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (child, stdout) = spawn_bare_watch_holding_stdout(runtime.path(), &id);
    let mut watcher = Watcher::new(child);
    let pipe_size = shrink_stdout_pipe(&stdout);
    let member_len = pipe_size + 4096;
    assert!(
        member_len < 512 * 1024,
        "the snapshot fixture must stay under the 1 MiB frame cap"
    );
    let source = "s".repeat(member_len);
    let mut conn = accept_within(&listener, CALL);
    conn.handshake();
    let _ = conn.request_id("observe");
    let snapshot_id = conn.request_id("snapshot");
    conn.write(&format!(
        "{}\n",
        json!({ "id": snapshot_id, "ok": {
            "v": 1, "instance": "full",
            "workers": [{ "id": 1, "source": source, "state": "idle" }],
            "workspaces": [],
        }})
    ));
    let end = Instant::now() + AWAIT;
    loop {
        if stdout_pipe_bytes(&stdout) >= pipe_size {
            break;
        }
        assert!(Instant::now() < end, "the stdout pipe never filled");
        thread::sleep(Duration::from_millis(5));
    }
    assert!(
        watcher
            .child()
            .try_wait()
            .expect("the watcher polls")
            .is_none(),
        "a full stdout pipe ended the watcher before stdin EOF"
    );
    watcher.close_stdin();
    let code = watcher.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stdin EOF exits cleanly with a full stdout pipe");

    let mut bytes = Vec::new();
    stdout
        .into_inner()
        .read_to_end(&mut bytes)
        .expect("the watcher stdout drains after exit");
    assert_eq!(
        bytes.len(),
        pipe_size,
        "the undrained pipe kept every written byte"
    );
}

/// Draining the blocked opening document lets the watch resume while stdin
/// stays open: the next complete document chains from the opening head and
/// carries the observation message.
#[test]
fn a_blocked_initial_document_resumes_watch_output_when_read() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (child, mut stdout) = spawn_bare_watch_holding_stdout(runtime.path(), &id);
    let mut watcher = Watcher::new(child);
    let pipe_size = shrink_stdout_pipe(&stdout);
    let member_len = pipe_size + 4096;
    assert!(
        member_len < 512 * 1024,
        "the snapshot fixture must stay under the 1 MiB frame cap"
    );
    let source = "s".repeat(member_len);
    let mut conn = accept_within(&listener, CALL);
    conn.handshake();
    let observe_id = conn.request_id("observe");
    let snapshot_id = conn.request_id("snapshot");
    conn.write(&format!(
        "{}\n",
        json!({ "id": snapshot_id, "ok": {
            "v": 1, "instance": "full",
            "workers": [{ "id": 1, "source": source, "state": "idle" }],
            "workspaces": [],
        }})
    ));
    let end = Instant::now() + AWAIT;
    loop {
        if stdout_pipe_bytes(&stdout) >= pipe_size {
            break;
        }
        assert!(Instant::now() < end, "the stdout pipe never filled");
        thread::sleep(Duration::from_millis(5));
    }
    let initial_line =
        read_line_bounded(&mut stdout, AWAIT).expect("the blocked document drains completely");
    assert!(
        initial_line.ends_with('\n'),
        "the initial record ends with LF"
    );
    let initial: Value =
        serde_json::from_str(initial_line.trim_end()).expect("the document parses");
    assert_eq!(initial["since"], json!(0), "{initial}");
    assert!(initial["members"].get(format!("{source}-1")).is_some());
    let head = initial["head"].as_u64().expect("the head is a number");

    conn.write(&observation_frame(observe_id, "capacity", json!({})));
    let delta_line =
        read_line_bounded(&mut stdout, AWAIT).expect("the resumed watcher emits a delta");
    assert!(delta_line.ends_with('\n'), "the delta ends with LF");
    let delta: Value = serde_json::from_str(delta_line.trim_end()).expect("the delta parses");
    assert_eq!(delta["since"], json!(head), "{delta}");
    assert!(delta["head"].as_u64().is_some_and(|next| next > head));
    assert!(
        delta["messages"]
            .as_array()
            .expect("messages is a list")
            .iter()
            .any(|message| message["text"] == json!("spawn refused: capacity")),
        "{delta}"
    );

    watcher.close_stdin();
    let code = watcher.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stdin EOF exits cleanly after the pipe resumes");
}

/// A hello reply withheld while stdin closes must end the watch before
/// the connect deadline, releasing the scripted connection.
#[test]
fn a_stalled_hello_exits_on_stdin_eof_before_the_connect_deadline() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock"))
        .expect("the scripted socket binds");
    let id = daemon_swarm_id();
    let (child, _stdout) = spawn_bare_watch_holding_stdout(runtime.path(), &id);
    let mut watcher = Watcher::new(child);
    let mut conn = accept_within(&listener, CALL);
    let hello = conn.read().expect("the watcher says hello");
    assert_eq!(hello["op"], json!("hello"), "{hello}");
    assert_eq!(hello["versions"][0], json!(1), "{hello}");
    watcher.close_stdin();
    let status = watcher.wait_exit(Duration::from_secs(1));
    assert_eq!(status, 0, "stdin EOF exits cleanly during the handshake");
    assert!(
        read_to_eof(&mut conn, Duration::from_secs(5)),
        "the watcher released the stalled handshake connection"
    );
}

#[test]
fn the_roster_refuses_an_unreachable_daemon_in_one_line() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["swarm", "--json", "--roster-only", &daemon_swarm_id()])
        .env_clear()
        .env("XDG_RUNTIME_DIR", "/nonexistent")
        .output()
        .expect("the binary runs");
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("acporter: "), "stderr: {stderr}");
    assert_eq!(stderr.lines().count(), 1);
    assert!(output.stdout.is_empty());
}

/// The roster of the daemon scope lists the live worker as one member of
/// the one local daemon, keeps its controller as data, and carries no
/// handle.
#[ignore]
#[test]
fn the_roster_lists_the_live_member() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let handle = handle_of(ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL)));
    // The send call blocks until its turn ends, so it runs on its own
    // thread while the roster reads the busy worker.
    let sender = {
        let ws = ws.path().to_path_buf();
        let handle = handle.clone();
        let mut client = daemon.client();
        thread::spawn(move || client.call(send(&ws, &handle, "slow 5000"), CALL))
    };
    wait_state(&mut client, ws.path(), &handle, "busy");

    let id = daemon_swarm_id();
    let output = daemon
        .command(&["swarm", "--json", "--roster-only", &id])
        .output()
        .expect("the viewer runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "{stdout}");
    assert!(
        !has_hex64(&stdout),
        "no handle reaches the roster: {stdout}"
    );
    let doc: Value = serde_json::from_str(lines[0]).expect("the roster parses");
    assert_eq!(doc["swarm_id"], json!(id));
    let members = doc["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{members:?}");
    let (name, member) = members.iter().next().expect("one member");
    assert!(name.starts_with("peer-"), "member name {name}");
    assert_eq!(member["phase"], json!("BUSY"), "{member}");
    assert_eq!(member["role"], json!("worker"));
    assert_eq!(member["model"], json!(""), "{member}");
    assert_eq!(member["killed"], json!(false));
    assert_eq!(member["wake_mode"], json!("working"), "{member}");
    assert_eq!(
        member["owner_label"],
        json!("acporter"),
        "one member of the one local daemon: {member}"
    );
    assert!(
        member["controller"].is_null() || member["controller"].is_string(),
        "the controller stays data: {member}"
    );
    assert!(
        member["updated_at"]
            .as_str()
            .is_some_and(|at| at.ends_with('Z')),
        "{member}"
    );

    let unresolved = daemon
        .command(&[
            "swarm",
            "--json",
            "--roster-only",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ])
        .output()
        .expect("the viewer runs");
    assert_eq!(unresolved.status.code(), Some(0));
    assert!(
        unresolved.stdout.is_empty(),
        "an unresolved id prints nothing"
    );

    let _ = sender.join().expect("the sender joins");
    client.call(close(ws.path(), &handle), CALL);
}

/// The catalog agent never reaches the roster or the message poster: the
/// member keeps its key set and the posts name the member itself.
#[ignore]
#[test]
fn roster_and_poster_ignore_the_catalog_agent() {
    let ws = private_dir();
    let dir = private_dir();
    let toml = "
[[agent]]
name = \"z-review-general\"
description = \"Reviews a change.\"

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
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_watch(&daemon, &id);
    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["swarm_id"], json!(id));
    assert_eq!(first["members"], json!({}));
    let mut last_head = first["head"].as_u64().expect("a numeric head");

    let mut client = daemon.client();
    let spawned = ok_of(client.call(
        spawn_agent(ws.path(), "z-review-general", None, "notify"),
        CALL,
    ));
    let handle = handle_of(spawned);
    let sender = {
        let ws = ws.path().to_path_buf();
        let handle = handle.clone();
        let mut client = daemon.client();
        thread::spawn(move || client.call(send(&ws, &handle, "slow 5000"), CALL))
    };
    wait_state(&mut client, ws.path(), &handle, "busy");

    let doc = roster_doc(&roster_stdout(&daemon, &id));
    let members = doc["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{members:?}");
    let (name, member) = members.iter().next().expect("one member");
    assert!(name.starts_with("peer-"), "member name {name}");
    let mut keys: Vec<&str> = member
        .as_object()
        .expect("the member is an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "controller",
            "conversation_id",
            "killed",
            "model",
            "owner_kind",
            "owner_label",
            "phase",
            "role",
            "updated_at",
            "wake_mode"
        ],
        "the member keeps its key set without the catalog agent: {member}"
    );
    assert_eq!(member["phase"], json!("BUSY"), "{member}");
    assert_eq!(member["role"], json!("worker"));
    assert_eq!(member["model"], json!(""), "{member}");
    assert_eq!(member["killed"], json!(false));
    assert_eq!(member["wake_mode"], json!("working"), "{member}");
    assert_eq!(member["owner_label"], json!("acporter"), "{member}");

    let _ = sender.join().expect("the sender joins");
    let doc = next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["messages"].as_array().is_some_and(|messages| {
            messages.iter().any(|message| {
                message["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("[done]"))
            })
        })
    });
    let messages = doc["messages"].as_array().expect("messages is a list");
    assert!(
        messages
            .iter()
            .any(|message| message["agent"] == json!(name)),
        "the turn post names the member: {messages:?}"
    );
    assert!(
        messages
            .iter()
            .all(|message| message["agent"] != json!("z-review-general")),
        "no post carries the catalog agent: {messages:?}"
    );

    client.call(close(ws.path(), &handle), CALL);
    next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["members"]
            .as_object()
            .is_some_and(|members| members.is_empty())
    });

    drop(child.stdin.take());
    watch_exit_and_stop(child);
}

/// The roster publishes only the approved display label: a confirmed
/// `Gemini 3.8 Flash` selection shows under its approved name, while a
/// source-confirmed unapproved path stays empty and its name never
/// reaches the roster.
#[ignore]
#[test]
fn the_roster_publishes_the_approved_model_and_hides_the_unapproved() {
    let id = daemon_swarm_id();

    let approved = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash")],
        &[],
    );
    let ws = private_dir();
    let mut client = approved.client();
    let handle = handle_of(ok_of(
        client.call(role_spawn(ws.path(), "Gemini 3.8 Flash"), CALL),
    ));
    wait_state(&mut client, ws.path(), &handle, "idle");

    let stdout = roster_stdout(&approved, &id);
    let doc = roster_doc(&stdout);
    assert_eq!(doc["swarm_id"], json!(id));
    assert!(
        !has_hex64(&stdout),
        "no handle reaches the roster: {stdout}"
    );
    let members = doc["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{members:?}");
    let member = members.values().next().expect("one member");
    assert_eq!(member["model"], json!("Gemini 3.8 Flash"), "{member}");
    assert!(
        member["controller"].is_null() || member["controller"].is_string(),
        "the controller stays data: {member}"
    );
    client.call(close(ws.path(), &handle), CALL);

    let secret = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "secret/model=secret/model")],
        &[],
    );
    let ws = private_dir();
    let mut client = secret.client();
    let handle = handle_of(ok_of(
        client.call(role_spawn(ws.path(), "secret/model"), CALL),
    ));
    wait_state(&mut client, ws.path(), &handle, "idle");

    let stdout = roster_stdout(&secret, &id);
    let doc = roster_doc(&stdout);
    assert!(
        !has_hex64(&stdout),
        "no handle reaches the roster: {stdout}"
    );
    let members = doc["members"].as_object().expect("members is an object");
    assert_eq!(members.len(), 1, "{members:?}");
    let member = members.values().next().expect("one member");
    assert_eq!(member["model"], json!(""), "{member}");
    assert!(
        !stdout.contains("secret/model"),
        "the unapproved path never reaches the roster: {stdout}"
    );
    client.call(close(ws.path(), &handle), CALL);
}

/// The watch stream opens with a full document, follows the lifecycle as
/// deltas whose `since` chains the previous `head`, and exits on stdin
/// EOF.
#[ignore]
#[test]
fn the_watch_stream_opens_full_and_follows_the_lifecycle() {
    let daemon = Daemon::start(&[], &[], &[]);
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_watch(&daemon, &id);

    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["swarm_id"], json!(id));
    assert_eq!(first["since"], json!(0));
    assert_eq!(first["members"], json!({}));
    assert!(first["head"].is_u64(), "{}", first["head"]);
    assert!(!has_hex64(&first.to_string()));

    let ws = private_dir();
    let mut client = daemon.client();
    let handle = handle_of(ok_of(
        client.call(spawn(ws.path(), "peer", "slow 300"), CALL),
    ));
    let mut last_head = first["head"].as_u64().expect("a numeric head");

    let doc = next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["members"]
            .as_object()
            .is_some_and(|members| !members.is_empty())
    });
    let name = doc["members"]
        .as_object()
        .expect("members is an object")
        .keys()
        .next()
        .expect("one member")
        .clone();
    assert!(name.starts_with("peer-"), "member name {name}");
    assert!(!has_hex64(&doc.to_string()));

    wait_state(&mut client, ws.path(), &handle, "idle");
    client.call(send(ws.path(), &handle, "notify"), CALL);
    let doc = next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["messages"].as_array().is_some_and(|messages| {
            messages.iter().any(|message| {
                message["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("[done]"))
            })
        })
    });
    let messages = doc["messages"].as_array().expect("messages is a list");
    assert!(
        messages
            .iter()
            .any(|message| message["agent"] == json!(name)),
        "the turn post names the member: {messages:?}"
    );

    client.call(close(ws.path(), &handle), CALL);
    next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["members"]
            .as_object()
            .is_some_and(|members| members.is_empty())
    });

    drop(child.stdin.take());
    watch_exit_and_stop(child);
}

/// One input byte with stdin held open must not end the watch: the
/// watcher stays live, emits the new worker's delta, and only stdin EOF
/// releases it.
#[ignore]
#[test]
fn one_stdin_byte_keeps_the_watch_live_for_a_new_worker() {
    let daemon = Daemon::start(&[], &[], &[]);
    let id = daemon_swarm_id();
    let (mut child, rx) = spawn_watch(&daemon, &id);

    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["since"], json!(0));

    child
        .stdin
        .as_mut()
        .expect("stdin is piped")
        .write_all(b"x")
        .expect("the input byte is written");

    let ws = private_dir();
    let mut client = daemon.client();
    let handle = handle_of(ok_of(
        client.call(spawn(ws.path(), "peer", "slow 300"), CALL),
    ));
    let mut last_head = first["head"].as_u64().expect("a numeric head");
    next_chained(&rx, AWAIT, &mut last_head, |doc| {
        doc["members"]
            .as_object()
            .is_some_and(|members| !members.is_empty())
    });

    drop(child.stdin.take());
    watch_exit_and_stop(child);
    client.call(close(ws.path(), &handle), CALL);
}

/// An id that names no scope still streams: an empty swarm that stays
/// live for a later workspace.
#[ignore]
#[test]
fn an_unknown_id_watches_an_empty_swarm() {
    let daemon = Daemon::start(&[], &[], &[]);
    let (mut child, rx) = spawn_watch(&daemon, "ffffffff-ffff-ffff-ffff-ffffffffffff");
    let first = next_doc(&rx, AWAIT, |_| true);
    assert_eq!(first["since"], json!(0));
    assert_eq!(first["members"], json!({}));
    drop(child.stdin.take());
    watch_exit_and_stop(child);
}
