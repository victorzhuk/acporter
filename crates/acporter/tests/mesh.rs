//! Tests for the opt-in `omp-mesh` backend across CLI, MCP bridge,
//! configuration, privacy, protocol bounds, and daemon lifecycle.

mod support;

use std::ffi::OsStr;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use acporter_client::ipc;
use serde_json::{Value, json};
use support::omp_mesh::{Behavior, DEFAULT_TOKEN, FakeOmpDaemon, FakePeer, ReceiptMode};
use support::{
    Client, Daemon, Reply, cgroup_dir, close, hello, private_dir, send, spawn, status, unit_name,
    wait_until,
};

const CALL: Duration = Duration::from_secs(20);
const UNCONFIRMED_WARNING: &str = "Delivery is unconfirmed: the peer may have received this message; repeating it could duplicate work.";

fn exe() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_acporter"))
}

fn run_offline(args: &[&str]) -> Output {
    Command::new(exe()).args(args).env_clear().output().unwrap()
}

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(v) => v,
        other => panic!("expected ok reply, got {other:?}"),
    }
}

fn err_code(reply: Reply) -> String {
    match reply {
        Reply::Err { code, .. } => code,
        other => panic!("expected error reply, got {other:?}"),
    }
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn tool_names(value: &Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_owned())
        .collect()
}

fn peer_titles(peers: &Value) -> Vec<&str> {
    let mut titles: Vec<&str> = peers
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["title"].as_str().unwrap())
        .collect();
    titles.sort_unstable();
    titles
}

struct LiveMcp {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: std::sync::mpsc::Receiver<Value>,
    reader: Option<thread::JoinHandle<()>>,
}

impl LiveMcp {
    fn start(runtime: &Path, cwd: &Path, extra_args: &[&str]) -> Self {
        let mut cmd = Command::new(exe());
        cmd.arg("stdio-bridge")
            .args(extra_args)
            .current_dir(cwd)
            .env_clear()
            .env("XDG_RUNTIME_DIR", runtime)
            .env("PATH", std::env::var_os("PATH").unwrap_or_default());
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = std::sync::mpsc::channel();
        let reader = thread::spawn(move || {
            let mut buf = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match buf.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) if !line.trim().is_empty() => {
                        let val: Value =
                            serde_json::from_str(line.trim()).expect("valid json-rpc line");
                        if tx.send(val).is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                }
            }
        });
        Self {
            child,
            stdin: Some(stdin),
            lines,
            reader: Some(reader),
        }
    }

    fn open(runtime: &Path, cwd: &Path, fleet: &str) -> Self {
        let mut bridge = Self::start(runtime, cwd, &["--fleet", fleet]);
        let init = bridge.request(
            1,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}),
        );
        assert!(init.get("result").is_some(), "{init}");
        bridge.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        bridge
    }

    fn send(&mut self, value: &Value) {
        let stdin = self.stdin.as_mut().expect("bridge input stays open");
        writeln!(stdin, "{value}").unwrap();
        stdin.flush().unwrap();
    }

    fn reply(&self, id: u64) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                panic!("stdio-bridge did not answer id={id}");
            };
            let value = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("stdio-bridge did not answer id={id}"));
            if value["id"] == id {
                return value;
            }
        }
    }

    fn request(&mut self, id: u64, value: Value) -> Value {
        self.send(&value);
        self.reply(id)
    }

    fn list_tools(&mut self, id: u64) -> Value {
        self.request(
            id,
            json!({"jsonrpc":"2.0","id":id,"method":"tools/list","params":{}}),
        )
    }

    fn call_tool(&mut self, id: u64, name: &str, arguments: Value) -> Value {
        self.request(
            id,
            json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":arguments}}),
        )
    }

    fn finish(mut self) {
        drop(self.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            match self.child.try_wait().unwrap() {
                Some(status) => break status,
                None if Instant::now() >= deadline => {
                    let _ = self.child.kill();
                    panic!("stdio-bridge did not exit after stdin closed");
                }
                None => thread::sleep(Duration::from_millis(10)),
            }
        };
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        assert!(status.success(), "stdio-bridge exited with {status}");
    }
}

#[test]
fn mesh_cli_help_and_grammar_offline() {
    for args in [
        vec!["peers", "--help"],
        vec!["peer-send", "--help"],
        vec!["help", "peers"],
        vec!["help", "peer-send"],
    ] {
        let out = run_offline(&args);
        assert_eq!(out.status.code(), Some(0), "args {args:?}");
        assert!(!out.stdout.is_empty(), "args {args:?}");
        assert!(out.stderr.is_empty(), "args {args:?}");
    }

    for bad in [
        vec!["peers", "extra"],
        vec!["peers", "--all", "--all"],
        vec!["peers", "--bogus"],
        vec!["peer-send"],
        vec!["peer-send", "p-1"],
        vec!["peer-send", "p-1", "hi", "extra"],
        vec!["peer-send", "", "hi"],
        vec!["peer-send", "p-1", ""],
        vec!["peer-send", "--all", "--all", "p-1", "hi"],
        vec!["peer-send", "--wait", "-1", "p-1", "hi"],
        vec!["peer-send", "--wait", "1801", "p-1", "hi"],
        vec!["peer-send", "--wait", "abc", "p-1", "hi"],
        vec!["peer-send", "--wait", "10", "--wait", "20", "p-1", "hi"],
        vec!["peer-send", "--bogus", "p-1", "hi"],
    ] {
        let out = run_offline(&bad);
        assert_eq!(
            out.status.code(),
            Some(2),
            "bad args {bad:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty());
    }

    // --json prefix is accepted on both commands (fails at runtime without runtime dir).
    for args in [
        vec!["--json", "peers"],
        vec!["--json", "peer-send", "p-1", "hi"],
    ] {
        let out = run_offline(&args);
        assert_eq!(out.status.code(), Some(1), "args {args:?}");
        assert!(out.stdout.is_empty());
    }
}

#[test]
fn non_utf8_mesh_workspace_cli_and_board_reject_locally() {
    let root = private_dir();
    let bad = root.path().join(OsStr::from_bytes(b"workspace-\xff"));
    fs::create_dir(&bad).unwrap();
    set_mode(&bad, 0o700);

    let run = |args: &[&str]| {
        Command::new(exe())
            .args(args)
            .current_dir(&bad)
            .env_clear()
            .output()
            .unwrap()
    };
    for args in [
        vec!["peers"],
        vec!["--json", "peers"],
        vec!["peer-send", "p-1", "hi"],
        vec!["--json", "peer-send", "p-1", "hi"],
    ] {
        let out = run(&args);
        assert_eq!(out.status.code(), Some(1), "args {args:?}");
        assert!(out.stdout.is_empty(), "args {args:?} wrote stdout");
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            "acporter: invalid_workspace: the working directory is not valid UTF-8\n",
            "args {args:?}"
        );
    }
    for args in [
        vec!["peers", "--all"],
        vec!["peer-send", "--all", "p-1", "hi"],
    ] {
        let out = run(&args);
        assert_eq!(out.status.code(), Some(1), "args {args:?}");
        assert!(out.stdout.is_empty(), "args {args:?} wrote stdout");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("XDG_RUNTIME_DIR is not set"),
            "args {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let mut command = Command::new(exe());
    command.args(["board"]).current_dir(&bad).env_clear();
    let mut pty = support::Pty::spawn(&mut command, 120, 40);
    let status = pty.wait(Duration::from_secs(10)).expect("board exits");
    assert_eq!(status.code(), Some(1));
    let deadline = Instant::now() + Duration::from_secs(10);
    let output = loop {
        let rendered = String::from_utf8_lossy(&pty.output()).replace("\r\n", "\n");
        if rendered.contains("the working directory is not valid UTF-8") {
            break rendered;
        }
        assert!(Instant::now() < deadline, "board wrote {rendered:?}");
        thread::sleep(Duration::from_millis(10));
    };
    assert!(
        output.contains("acporter: the working directory is not valid UTF-8"),
        "board wrote {output:?}"
    );

    let mut command = Command::new(exe());
    command
        .args(["board", "--all"])
        .current_dir(&bad)
        .env_clear();
    let mut pty = support::Pty::spawn(&mut command, 120, 40);
    let status = pty.wait(Duration::from_secs(10)).expect("board exits");
    assert_eq!(status.code(), Some(1));
    let deadline = Instant::now() + Duration::from_secs(10);
    let output = loop {
        let rendered = String::from_utf8_lossy(&pty.output()).replace("\r\n", "\n");
        if rendered.contains("XDG_RUNTIME_DIR is not set") {
            break rendered;
        }
        assert!(Instant::now() < deadline, "board wrote {rendered:?}");
        thread::sleep(Duration::from_millis(10));
    };
    assert!(
        !output.contains("not valid UTF-8"),
        "board --all must ignore the scoped workspace: {output:?}"
    );
}

#[test]
fn removed_mesh_workspace_cli_rejects_locally() {
    let root = private_dir();
    let run = |name: &str, args: &[&str]| -> Output {
        let cwd = root.path().join(name);
        fs::create_dir(&cwd).unwrap();
        set_mode(&cwd, 0o700);
        Command::new("sh")
            .args(["-c", "rmdir -- \"$1\" || exit 97; shift; exec \"$@\"", "sh"])
            .arg(&cwd)
            .arg(exe())
            .args(args)
            .current_dir(&cwd)
            .env_clear()
            .output()
            .unwrap()
    };
    for (name, args) in [
        ("peers", vec!["peers"]),
        ("peer-send", vec!["peer-send", "p-1", "hi"]),
    ] {
        let out = run(name, &args);
        assert_eq!(
            out.status.code(),
            Some(1),
            "{name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{name} wrote stdout");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.starts_with("acporter: invalid_workspace: cannot read the working directory: "),
            "{name}: {stderr:?}"
        );
        assert!(stderr.ends_with('\n'), "{name}: {stderr:?}");
    }
    for (name, args) in [
        ("peers-all", vec!["peers", "--all"]),
        ("peer-send-all", vec!["peer-send", "--all", "p-1", "hi"]),
    ] {
        let out = run(name, &args);
        assert_eq!(
            out.status.code(),
            Some(1),
            "{name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{name} wrote stdout");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("XDG_RUNTIME_DIR is not set"),
            "{name}: {stderr:?}"
        );
        assert!(!stderr.contains("invalid_workspace"), "{name}: {stderr:?}");
        assert!(
            !stderr.contains("cannot read the working directory"),
            "{name}: {stderr:?}"
        );
    }
}

#[test]
fn config_check_validates_backends_omp_mesh() {
    let dir = private_dir();
    let cfg = dir.path().join("config.toml");
    let drop_d = dir.path().join("conf.d");
    fs::create_dir(&drop_d).unwrap();
    set_mode(&drop_d, 0o700);
    fs::write(
        &cfg,
        "[backends.omp-mesh]\nenabled = false\ndir = \"/tmp/omp-a\"\n",
    )
    .unwrap();
    set_mode(&cfg, 0o600);
    fs::write(
        drop_d.join("10-on.toml"),
        "[backends.omp-mesh]\nenabled = true\n",
    )
    .unwrap();
    set_mode(&drop_d.join("10-on.toml"), 0o600);

    let ok = Command::new(exe())
        .args(["--json", "config", "check", "--file"])
        .arg(&cfg)
        .args(["--drop-in-dir"])
        .arg(&drop_d)
        .output()
        .unwrap();
    assert_eq!(
        ok.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let val: Value = serde_json::from_slice(&ok.stdout).unwrap();
    assert_eq!(val["ok"], true);

    for bad in [
        "[backends.other]\nenabled = true\n",
        "[backends.omp-mesh]\nunknown = true\n",
        "[backends.omp-mesh]\nenabled = \"true\"\n",
        "[backends.omp-mesh]\ndir = \"relative\"\n",
    ] {
        let bad_dir = private_dir();
        let bad_cfg = bad_dir.path().join("config.toml");
        fs::write(&bad_cfg, bad).unwrap();
        set_mode(&bad_cfg, 0o600);
        let out = Command::new(exe())
            .args(["--json", "config", "check", "--file"])
            .arg(&bad_cfg)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "bad config {bad:?}");
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["ok"], false);
    }
}

struct ScriptedDaemon {
    _dir: tempfile::TempDir,
    socket: std::path::PathBuf,
    requests: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl ScriptedDaemon {
    fn start(
        peer_messaging: bool,
        agents_ok: bool,
        handler: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        Self::start_with_fleet_mesh(peer_messaging, agents_ok, true, handler)
    }

    fn start_legacy(
        peer_messaging: bool,
        agents_ok: bool,
        handler: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        Self::start_with_fleet_mesh(peer_messaging, agents_ok, false, handler)
    }

    fn start_with_fleet_mesh(
        peer_messaging: bool,
        agents_ok: bool,
        fleet_mesh: bool,
        handler: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        let dir = private_dir();
        let socket = dir.path().join("acporter.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        set_mode(&socket, 0o600);
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let reqs_c = Arc::clone(&requests);
        let stop_c = Arc::clone(&stop);
        let handler = Arc::new(handler);

        let thread = thread::spawn(move || {
            while !stop_c.load(Ordering::Acquire) {
                let Ok((stream, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                let reqs = Arc::clone(&reqs_c);
                let h = Arc::clone(&handler);
                thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let mut writer = stream.try_clone().unwrap();
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let hello = ipc::hello_reply_fleet_mesh(
                        ipc::REVISION,
                        true,
                        true,
                        true,
                        true,
                        true,
                        true,
                        peer_messaging,
                        fleet_mesh,
                    );
                    let _ = writer.write_all(hello.as_bytes());
                    let _ = writer.flush();
                    loop {
                        line.clear();
                        match reader.read_line(&mut line) {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                            break;
                        };
                        reqs.lock().unwrap().push(req.clone());
                        let op = req["op"].as_str().unwrap_or("");
                        let id = req["id"].as_u64().unwrap_or(0);
                        let reply = if op == "agents" {
                            if agents_ok {
                                let mut catalog = json!({"agents": [], "sources": ["dsh"]});
                                if fleet_mesh {
                                    catalog["peerMessaging"] = Value::Bool(peer_messaging);
                                }
                                ipc::ok(id, catalog)
                            } else {
                                ipc::error(Some(id), "busy", "catalog failed")
                            }
                        } else if op == "cancel" {
                            continue;
                        } else if matches!(op, "send" | "close") {
                            ipc::error(Some(id), "unknown_handle", "unknown session handle")
                        } else {
                            let val = h(&req);
                            format!("{val}\n")
                        };
                        if writer.write_all(reply.as_bytes()).is_err() {
                            break;
                        }
                        let _ = writer.flush();
                    }
                });
            }
        });
        Self {
            _dir: dir,
            socket,
            requests,
            stop,
            thread: Some(thread),
        }
    }

    fn runtime(&self) -> &Path {
        self.socket.parent().unwrap()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(exe());
        cmd.args(args)
            .env_clear()
            .env("XDG_RUNTIME_DIR", self.runtime())
            .env("PATH", std::env::var_os("PATH").unwrap_or_default());
        cmd
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for ScriptedDaemon {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn mcp_exchange(runtime: &Path, cwd: &Path, extra_args: &[&str], lines: &[Value]) -> Vec<Value> {
    let mut cmd = Command::new(exe());
    cmd.arg("stdio-bridge")
        .args(extra_args)
        .current_dir(cwd)
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default());
    mcp_drive(cmd, lines)
}

fn mcp_exchange_in_removed(runtime: &Path, cwd: &Path, lines: &[Value]) -> Vec<Value> {
    let mut cmd = Command::new("sh");
    cmd.args(["-c", "rmdir -- \"$1\" || exit 97; shift; exec \"$@\"", "sh"])
        .arg(cwd)
        .arg(exe())
        .arg("stdio-bridge")
        .current_dir(cwd)
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default());
    mcp_drive(cmd, lines)
}

fn mcp_drive(mut cmd: Command, lines: &[Value]) -> Vec<Value> {
    let expected = lines.iter().filter(|l| l.get("id").is_some()).count();
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        let mut buf = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match buf.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if !line.trim().is_empty() {
                        let val: Value =
                            serde_json::from_str(line.trim()).expect("valid json-rpc line");
                        if tx.send(val).is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });
    for line in lines {
        writeln!(stdin, "{line}").unwrap();
    }
    stdin.flush().unwrap();
    let mut responses = Vec::with_capacity(expected);
    let deadline = Instant::now() + Duration::from_secs(10);
    while responses.len() < expected {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        match rx.recv_timeout(left) {
            Ok(val) => responses.push(val),
            Err(_) => break,
        }
    }
    drop(stdin);
    let _ = reader.join();
    let mut stderr = String::new();
    if let Some(mut err) = child.stderr.take() {
        let _ = err.read_to_string(&mut stderr);
    }
    let status = child.wait().unwrap();
    assert!(status.success(), "stderr: {stderr}");
    responses
}

fn modern_meta() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    })
}

fn legacy_session(extra: Vec<Value>) -> Vec<Value> {
    let mut msgs = vec![
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
    ];
    msgs.extend(extra);
    msgs
}

#[test]
fn cli_peers_and_peer_send_exit_codes_and_streams() {
    let ws = private_dir();
    let daemon = ScriptedDaemon::start(true, true, |req| {
        let id = req["id"].as_u64().unwrap();
        match req["op"].as_str().unwrap() {
            "peers" => {
                if req["cwd"]
                    .as_str()
                    .is_some_and(|c| c.ends_with("populated"))
                {
                    json!({"id": id, "ok": {"peers": [{"peer": "p-abc", "workspaceLabel": "ws-a", "status": "idle", "subagents": 2, "title": "demo"}]}})
                } else {
                    json!({"id": id, "ok": {"peers": []}})
                }
            }
            "peer-send" => match req["prompt"].as_str().unwrap() {
                "reply" => {
                    json!({"id": id, "ok": {"outcome": "replied", "reply": "ok-text", "truncated": false}})
                }
                "noreply" => {
                    json!({"id": id, "ok": {"outcome": "no_reply", "reason": "not_requested"}})
                }
                "reject" => {
                    json!({"id": id, "ok": {"outcome": "rejected", "reason": "refused", "detail": "Refused: cap"}})
                }
                "unconf" => {
                    json!({"id": id, "ok": {"outcome": "unconfirmed", "reason": "deadline", "warning": UNCONFIRMED_WARNING}})
                }
                _ => {
                    json!({"id": id, "error": {"code": "unknown_peer", "message": "no live peer"}})
                }
            },
            _ => json!({"id": id, "ok": {}}),
        }
    });

    let peers_out = Command::new(exe())
        .args(["--json", "peers"])
        .current_dir(ws.path())
        .env_clear()
        .env("XDG_RUNTIME_DIR", daemon.runtime())
        .output()
        .unwrap();
    assert_eq!(peers_out.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&peers_out.stdout).unwrap(),
        json!({"peers": []})
    );
    assert!(peers_out.stderr.is_empty());

    let peers_all = Command::new(exe())
        .args(["--json", "peers", "--all"])
        .current_dir(ws.path())
        .env_clear()
        .env("XDG_RUNTIME_DIR", daemon.runtime())
        .output()
        .unwrap();
    assert_eq!(peers_all.status.code(), Some(0));
    let reqs = daemon.requests();
    assert!(reqs[0].get("cwd").is_some(), "scoped peers sends cwd");
    assert!(reqs[1].get("cwd").is_none(), "--all omits cwd");

    // Human table output (requires a terminal; piped stdout auto-selects JSON).
    fn run_pty(runtime: &Path, cwd: &Path, args: &[&str]) -> (Option<i32>, String, String) {
        let err_dir = private_dir();
        let err_path = err_dir.path().join("stderr");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "err=\"$1\"; shift; exec \"$@\" 2>\"$err\"", "sh"])
            .arg(&err_path)
            .arg(exe())
            .args(args)
            .current_dir(cwd)
            .env_clear()
            .env("XDG_RUNTIME_DIR", runtime);
        let mut out_pty = support::Pty::spawn(&mut cmd, 120, 40);
        let status = out_pty.wait(Duration::from_secs(10)).expect("cli finishes");
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && out_pty.output().is_empty() && !err_path.exists() {
            thread::sleep(Duration::from_millis(10));
        }
        let stdout = String::from_utf8_lossy(&out_pty.output()).replace("\r\n", "\n");
        let stderr = fs::read_to_string(&err_path).unwrap_or_default();
        (status.code(), stdout, stderr)
    }

    let (code, stdout, stderr) = run_pty(daemon.runtime(), ws.path(), &["peers"]);
    assert_eq!(code, Some(0));
    assert_eq!(stdout.trim(), "No peers in this workspace.");
    assert!(stderr.is_empty());

    let (code, stdout, stderr) = run_pty(daemon.runtime(), ws.path(), &["peers", "--all"]);
    assert_eq!(code, Some(0));
    assert_eq!(stdout.trim(), "No live peers.");
    assert!(stderr.is_empty());

    let pop = ws.path().join("populated");
    fs::create_dir(&pop).unwrap();
    let (code, table, stderr) = run_pty(daemon.runtime(), &pop, &["peers"]);
    assert_eq!(code, Some(0));
    for needle in [
        "PEER",
        "WORKSPACE",
        "STATUS",
        "SUBAGENTS",
        "TITLE",
        "p-abc",
        "ws-a",
        "idle",
        "2",
        "demo",
    ] {
        assert!(table.contains(needle), "missing {needle} in:\n{table}");
    }
    assert!(stderr.is_empty());

    for (prompt, expected_code, expected_outcome) in [
        ("reply", 0, "replied"),
        ("noreply", 0, "no_reply"),
        ("reject", 1, "rejected"),
        ("unconf", 1, "unconfirmed"),
    ] {
        let out = Command::new(exe())
            .args(["--json", "peer-send", "--wait", "5", "p-1", prompt])
            .current_dir(ws.path())
            .env_clear()
            .env("XDG_RUNTIME_DIR", daemon.runtime())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(expected_code), "prompt={prompt}");
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["outcome"], expected_outcome);
        assert!(
            out.stderr.is_empty(),
            "json mode keeps stderr empty for {prompt}"
        );
    }

    // Human output streams and exit codes for all four outcomes.
    let (code, stdout, stderr) = run_pty(
        daemon.runtime(),
        ws.path(),
        &["peer-send", "--wait", "5", "p-1", "reply"],
    );
    assert_eq!(code, Some(0));
    assert!(stdout.contains("Outcome: replied"), "{stdout:?}");
    assert!(stdout.contains("ok-text"), "{stdout:?}");
    assert!(stderr.is_empty(), "{stderr:?}");

    let (code, stdout, stderr) = run_pty(
        daemon.runtime(),
        ws.path(),
        &["peer-send", "--wait", "0", "p-1", "noreply"],
    );
    assert_eq!(code, Some(0));
    assert_eq!(stdout.trim(), "Outcome: no_reply (not_requested)");
    assert!(stderr.is_empty(), "{stderr:?}");

    let (code, stdout, stderr) =
        run_pty(daemon.runtime(), ws.path(), &["peer-send", "p-1", "reject"]);
    assert_eq!(code, Some(1));
    assert!(stdout.is_empty(), "{stdout:?}");
    assert!(
        stderr.contains("peer-send rejected (refused)"),
        "{stderr:?}"
    );

    let (code, stdout, stderr) =
        run_pty(daemon.runtime(), ws.path(), &["peer-send", "p-1", "unconf"]);
    assert_eq!(code, Some(1));
    assert!(stdout.is_empty(), "{stdout:?}");
    assert!(stderr.contains(UNCONFIRMED_WARNING), "{stderr:?}");

    let preflight = Command::new(exe())
        .args(["--json", "peer-send", "p-1", "missing"])
        .current_dir(ws.path())
        .env_clear()
        .env("XDG_RUNTIME_DIR", daemon.runtime())
        .output()
        .unwrap();
    assert_eq!(preflight.status.code(), Some(1));
    assert!(
        preflight.stdout.is_empty(),
        "preflight emits no outcome json"
    );
    assert!(String::from_utf8_lossy(&preflight.stderr).contains("no live peer"));
}

#[test]
fn mcp_tool_matrix_revisions_validation_and_base_byte_identity() {
    let ws = private_dir();
    let d_on = ScriptedDaemon::start(true, true, |req| {
        let id = req["id"].as_u64().unwrap();
        match req["op"].as_str().unwrap() {
            "peers" => {
                json!({"id": id, "ok": {"peers": [{"peer": "p-1", "status": "idle", "workspaceKey": "k", "workspaceLabel": "ws", "title": "t", "lastActivity": 1, "subagents": 0}]}})
            }
            "peer-send" => match req["prompt"].as_str().unwrap() {
                "unconf" => {
                    json!({"id": id, "ok": {"outcome": "unconfirmed", "reason": "deadline", "warning": UNCONFIRMED_WARNING}})
                }
                "reject" => {
                    json!({"id": id, "ok": {"outcome": "rejected", "reason": "refused", "detail": "Refused: cap"}})
                }
                _ => {
                    json!({"id": id, "ok": {"outcome": "replied", "reply": "pong", "truncated": false}})
                }
            },
            _ => json!({"id": id, "ok": {}}),
        }
    });
    let d_off = ScriptedDaemon::start(false, true, |req| json!({"id": req["id"], "ok": {}}));
    let d_fallback = ScriptedDaemon::start(true, false, |req| json!({"id": req["id"], "ok": {}}));

    let names = |tools: &Value| -> Vec<String> {
        tools
            .as_array()
            .unwrap_or_else(|| panic!("expected tools array, got {tools:?}"))
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect()
    };

    // Legacy 2025-11-25 with peerMessaging + catalog ok lists all 7 tools.
    let res_on = mcp_exchange(
        d_on.runtime(),
        ws.path(),
        &[],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        ]),
    );
    let tools_on = res_on
        .iter()
        .find(|r| r["id"] == 2)
        .and_then(|r| r.pointer("/result/tools"))
        .unwrap_or_else(|| panic!("expected id=2 tools/list in {res_on:?}"));
    assert_eq!(
        names(tools_on),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents",
            "mesh_peers",
            "mesh_send"
        ]
    );
    let mesh_send_desc = tools_on[6]["description"].as_str().unwrap();
    assert!(mesh_send_desc.contains("not owned by acporter"));
    assert!(mesh_send_desc.contains(UNCONFIRMED_WARNING));

    // Legacy with peerMessaging=false omits mesh tools; first 5 tool defs are byte-identical.
    let res_off = mcp_exchange(
        d_off.runtime(),
        ws.path(),
        &[],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        ]),
    );
    fn find_id(res: &[Value], id: u64) -> &Value {
        res.iter()
            .find(|r| r["id"] == id)
            .unwrap_or_else(|| panic!("expected id={id} in {res:?}"))
    }
    let tools_off = &find_id(&res_off, 2)["result"]["tools"];
    assert_eq!(
        names(tools_off),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    assert_eq!(
        serde_json::to_string(&tools_on.as_array().unwrap()[..5]).unwrap(),
        serde_json::to_string(&tools_off.as_array().unwrap()[..5]).unwrap(),
        "base tool definitions must remain byte-identical"
    );

    // Catalog fallback returns ONLY the 4 base tools even when peerMessaging=true.
    let res_fb = mcp_exchange(
        d_fallback.runtime(),
        ws.path(),
        &[],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        ]),
    );
    assert_eq!(
        names(&find_id(&res_fb, 2)["result"]["tools"]),
        vec!["acp_spawn", "acp_send", "acp_close", "acp_status"]
    );

    // Named fleet without mesh tools forwards direct calls and shows the daemon refusal.
    let d_fleet = ScriptedDaemon::start(true, true, |req| {
        let id = req["id"].as_u64().unwrap();
        match req["op"].as_str().unwrap() {
            "peers" | "peer-send" => json!({
                "id": id,
                "error": {
                    "code": "mesh_forbidden",
                    "message": "mesh tools are unavailable on this fleet"
                }
            }),
            _ => json!({"id": id, "ok": {}}),
        }
    });
    let res_fleet = mcp_exchange(
        d_fleet.runtime(),
        ws.path(),
        &["--fleet", "review"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_peers","arguments":{}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mesh_send","arguments":{"peer":"p-1","prompt":"hi"}}}),
        ]),
    );
    assert_eq!(
        names(&find_id(&res_fleet, 2)["result"]["tools"]),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    assert_eq!(
        find_id(&res_fleet, 3)["result"]["structuredContent"]["code"],
        "mesh_forbidden"
    );
    assert_eq!(
        find_id(&res_fleet, 4)["result"]["structuredContent"]["code"],
        "mesh_forbidden"
    );
    let fleet_requests = d_fleet.requests();
    let mut ops: Vec<&str> = fleet_requests
        .iter()
        .filter_map(|r| r["op"].as_str())
        .collect();
    ops.sort_unstable();
    assert_eq!(ops, vec!["agents", "peer-send", "peers"]);
    assert!(
        fleet_requests.iter().all(|r| r["fleet"] == json!("review")),
        "every fleet bridge request carries the launch fleet: {fleet_requests:?}"
    );

    // Offline daemon returns ONLY the 4 base tools.
    let offline_rt = private_dir();
    let res_offline = mcp_exchange(
        offline_rt.path(),
        ws.path(),
        &[],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        ]),
    );
    assert_eq!(
        names(&find_id(&res_offline, 2)["result"]["tools"]),
        vec!["acp_spawn", "acp_send", "acp_close", "acp_status"]
    );

    // Modern 2026-07-28 revision: scope override rejections, requestState refusal,
    // unknown_handle for acp_send/acp_close with mesh ref, and isError=true on rejected/unconfirmed.
    let res_mod = mcp_exchange(
        d_on.runtime(),
        ws.path(),
        &[],
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta": modern_meta()}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_peers","arguments":{}}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_peers","arguments":{"cwd":"/other"}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"hi","all":true}}}),
            json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"ok"}}}),
            json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"reject"}}}),
            json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"unconf"}}}),
            json!({"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_peers","arguments":{"workspace":"/other"}}}),
            json!({"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"hi","workspace":"/other"}}}),
            json!({"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_peers","requestState":"abc","arguments":{}}}),
            json!({"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","requestState":"abc","arguments":{"peer":"p-1","prompt":"hi"}}}),
            json!({"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"_meta": modern_meta(),"name":"acp_send","arguments":{"handle":"p-1","prompt":"hi"}}}),
            json!({"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"_meta": modern_meta(),"name":"acp_close","arguments":{"handle":"p-1"}}}),
        ],
    );
    let by_id = |id: u64| res_mod.iter().find(|r| r["id"] == id).unwrap();
    assert_eq!(names(&by_id(1)["result"]["tools"]).len(), 7);
    assert_eq!(by_id(2)["result"]["isError"], false);
    assert_eq!(by_id(3)["result"]["isError"], true);
    assert_eq!(by_id(4)["result"]["isError"], true);
    assert_eq!(by_id(5)["result"]["isError"], false);
    assert_eq!(
        by_id(5)["result"]["structuredContent"]["outcome"],
        "replied"
    );
    assert_eq!(by_id(6)["result"]["isError"], true);
    assert_eq!(
        by_id(6)["result"]["structuredContent"]["outcome"],
        "rejected"
    );
    assert_eq!(by_id(7)["result"]["isError"], true);
    assert_eq!(
        by_id(7)["result"]["structuredContent"]["outcome"],
        "unconfirmed"
    );
    assert_eq!(
        by_id(7)["result"]["structuredContent"]["warning"],
        UNCONFIRMED_WARNING
    );
    assert_eq!(by_id(8)["result"]["isError"], true);
    assert_eq!(by_id(9)["result"]["isError"], true);
    assert_eq!(by_id(10)["error"]["code"], -32602);
    assert_eq!(by_id(11)["error"]["code"], -32602);
    assert_eq!(by_id(12)["result"]["isError"], true);
    assert_eq!(
        by_id(12)["result"]["structuredContent"]["code"],
        "unknown_handle"
    );
    assert_eq!(by_id(13)["result"]["isError"], true);
    assert_eq!(
        by_id(13)["result"]["structuredContent"]["code"],
        "unknown_handle"
    );

    // Missing workspace refuses mesh_peers and mesh_send locally without contacting daemon.
    let d_missing = ScriptedDaemon::start(true, true, |req| json!({"id": req["id"], "ok": {}}));
    let doomed = private_dir();
    let doomed_path = doomed.path().join("gone");
    fs::create_dir(&doomed_path).unwrap();
    let res_missing = mcp_exchange_in_removed(
        d_missing.runtime(),
        &doomed_path,
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_peers","arguments":{}}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"_meta": modern_meta(),"name":"mesh_send","arguments":{"peer":"p-1","prompt":"hi"}}}),
        ],
    );
    assert_eq!(
        res_missing[0]["result"]["structuredContent"]["code"],
        "invalid_workspace"
    );
    assert_eq!(
        res_missing[1]["result"]["structuredContent"]["code"],
        "invalid_workspace"
    );
    assert!(
        d_missing.requests().is_empty(),
        "missing workspace must not contact daemon"
    );
}

fn launch_with_mesh(dir: &Path, extra_toml: &str) -> Daemon {
    let mut d = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir), extra_toml);
    d.await_ready();
    d
}

fn reload_config(daemon: &Daemon, extra_toml: &str) -> Reply {
    let cfg = daemon.runtime.join("xdg/acporter/config.toml");
    let peer_bin = exe().with_file_name("acp_peer");
    fs::write(
        &cfg,
        format!(
            "[sources.peer]\ncommand = \"{}\"\nargs = [\"--peer\"]\n{extra_toml}\n",
            peer_bin.display()
        ),
    )
    .unwrap();
    set_mode(&cfg, 0o600);
    daemon.client().call(json!({"id": 0, "op": "reload"}), CALL)
}

#[test]
#[ignore]
fn mesh_disabled_default_offline_and_reload_rejection() {
    let rt = private_dir();
    let d_default = launch_with_mesh(rt.path(), "");
    let mut raw = Client::raw(&d_default.socket).unwrap();
    raw.send_raw(b"{\"op\":\"hello\",\"versions\":[1]}\n");
    let line = raw.read_line(CALL).unwrap();
    let hello: Value = serde_json::from_str(&line).unwrap();
    assert!(hello["ok"].get("peerMessaging").is_none());
    assert_eq!(
        err_code(d_default.client().call(json!({"id":0,"op":"peers"}), CALL)),
        "mesh_disabled"
    );
    drop(d_default);

    let rt2 = private_dir();
    let missing_dir = rt2.path().join("no-omp");
    let d = launch_with_mesh(
        rt2.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            missing_dir
        ),
    );
    let mut raw2 = Client::raw(&d.socket).unwrap();
    raw2.send_raw(b"{\"op\":\"hello\",\"versions\":[1]}\n");
    let hello2: Value = serde_json::from_str(&raw2.read_line(CALL).unwrap()).unwrap();
    assert_eq!(hello2["ok"]["peerMessaging"], true);
    assert_eq!(
        err_code(d.client().call(json!({"id":0,"op":"peers"}), CALL)),
        "mesh_unavailable"
    );

    // Rejected reload keeps live configuration enabled.
    let bad = reload_config(&d, "\n[backends.omp-mesh]\nenabled = \"nope\"\n");
    assert_eq!(err_code(bad), "reload_failed");
    assert_eq!(
        err_code(d.client().call(json!({"id":0,"op":"peers"}), CALL)),
        "mesh_unavailable"
    );

    // ACP spawn still succeeds while OMP is offline.
    let ws = private_dir();
    let spawned = ok_of(d.client().call(spawn(ws.path(), "peer", "echo"), CALL));
    let h = spawned["handle"].as_str().unwrap();
    ok_of(d.client().call(close(ws.path(), h), CALL));
}

#[test]
#[ignore]
fn mesh_untrusted_and_incompatible_endpoints() {
    // 1. Untrusted directory (0777) receives zero tokens.
    let fake = FakeOmpDaemon::start(Behavior::default(), vec![]);
    let h = fake.handle();
    set_mode(fake.path(), 0o777);
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );
    assert_eq!(
        err_code(d.client().call(json!({"id":0,"op":"peers"}), CALL)),
        "mesh_untrusted"
    );
    assert!(h.tokens_received().is_empty());
    drop(d);
    set_mode(fake.path(), 0o700);
    drop(fake);

    // 2. Incompatible versions send zero open requests.
    let bad_ver = Behavior {
        caps: json!({"agents": 4}),
        ..Default::default()
    };
    let fake_v = FakeOmpDaemon::start(bad_ver, vec![]);
    let hv = fake_v.handle();
    let rt2 = private_dir();
    let d2 = launch_with_mesh(
        rt2.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_v.path()
        ),
    );
    let reply = d2.client().call(json!({"id":0,"op":"peers"}), CALL);
    match reply {
        Reply::Err { code, message } => {
            assert_eq!(code, "mesh_incompatible");
            assert!(
                message.contains("1") && message.contains("3") && message.contains("4"),
                "{message}"
            );
        }
        other => panic!("expected mesh_incompatible, got {other:?}"),
    }
    assert!(
        hv.control_ops().is_empty(),
        "open must not be sent on incompatible version"
    );
    drop(d2);
    drop(fake_v);

    // 3. Valid join sends ONLY open and attach control ops and minimal presence state.
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let b = Behavior {
        split_chunks: Some(4),
        joined_extra_roster: true,
        ..Default::default()
    };
    let fake_ok = FakeOmpDaemon::start(
        b,
        vec![FakePeer::new(5001, &ws_s, Some("sid-1"), Some("p1"))],
    );
    let ho = fake_ok.handle();
    let rt3 = private_dir();
    let d3 = launch_with_mesh(
        rt3.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_ok.path()
        ),
    );
    let listed = ok_of(
        d3.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    assert_eq!(listed["peers"].as_array().unwrap().len(), 1);
    let ops = ho.control_ops();
    assert_eq!(
        ops,
        vec!["open", "attach"],
        "unexpected control ops: {ops:?}"
    );
    assert!(wait_until(CALL, || !ho.published_states().is_empty()));
    let states = ho.published_states();
    assert_eq!(states[0]["state"]["project"], "/");
    assert_eq!(states[0]["state"]["title"], "acporter");
    assert!(states[0]["state"]["sessionFile"].is_null());
}

#[test]
#[ignore]
fn mesh_concurrent_join_discovery_and_oversized_frame_guard() {
    let ws_a = private_dir();
    let ws_b = private_dir();
    let a = ws_a.path().to_string_lossy().into_owned();
    let b = ws_b.path().to_string_lossy().into_owned();
    let hostile_title = format!("hi\u{1b}[31m\u{202e}{}", "ж".repeat(140));
    let behavior = Behavior {
        join_delay: Duration::from_millis(120),
        ..Default::default()
    };
    let fake = FakeOmpDaemon::start(
        behavior,
        vec![
            FakePeer::new(6001, &a, Some("sid-a"), Some(&hostile_title)).with_agents(2),
            FakePeer::new(6002, &a, Some("sid-b"), Some("moved")).with_cwd(&b),
            FakePeer::new(6003, &a, None, Some("no-sid")),
        ],
    );
    let h = fake.handle();
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );

    // Concurrent first callers share one link.
    let sock1 = d.socket.clone();
    let sock2 = d.socket.clone();
    let a1 = a.clone();
    let a2 = a.clone();
    let t1 = thread::spawn(move || {
        ok_of(
            Client::connect(&sock1)
                .unwrap()
                .call(json!({"id":0,"op":"peers","cwd":a1}), CALL),
        )
    });
    let t2 = thread::spawn(move || {
        ok_of(
            Client::connect(&sock2)
                .unwrap()
                .call(json!({"id":0,"op":"peers","cwd":a2}), CALL),
        )
    });
    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();
    assert_eq!(r1, r2);
    assert_eq!(h.room_attaches(), 1, "concurrent first use shares one link");

    let peers_a = r1["peers"].as_array().unwrap();
    assert_eq!(
        peers_a.len(),
        2,
        "only ws_a peers (moved peer excluded): {peers_a:?}"
    );
    let with_ref = peers_a.iter().find(|p| p["peer"].is_string()).unwrap();
    let without_ref = peers_a.iter().find(|p| p["peer"].is_null()).unwrap();
    assert_eq!(without_ref["title"], "no-sid");
    assert_eq!(with_ref["subagents"], 2);
    let title = with_ref["title"].as_str().unwrap();
    assert_eq!(title.chars().count(), 120);
    assert!(!title.chars().any(char::is_control));
    let old_ref = with_ref["peer"].as_str().unwrap().to_owned();

    // Moved peer appears in ws_b and its ref fails under ws_a scope.
    let peers_b = ok_of(d.client().call(json!({"id":0,"op":"peers","cwd":b}), CALL));
    let b_ref = peers_b["peers"][0]["peer"].as_str().unwrap().to_owned();
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":a,"peer":b_ref,"prompt":"x"}),
            CALL
        )),
        "unknown_peer"
    );

    // PID reuse / session switch invalidates old ref.
    h.push_peer(FakePeer::new(
        6001,
        &a,
        Some("sid-switched"),
        Some("switched"),
    ));
    assert!(wait_until(CALL, || {
        let p = ok_of(d.client().call(json!({"id":0,"op":"peers","cwd":a}), CALL));
        p["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["title"] == "switched")
    }));
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":a,"peer":old_ref,"prompt":"x"}),
            CALL
        )),
        "unknown_peer"
    );
    assert!(h.sends_received().is_empty());

    // Exact MAX_FRAME accepted; MAX_FRAME + 1 refused cleanly without dropping connection.
    let probe_title = "a".repeat(120);
    let sample_peer = FakePeer::new(7000, &a, Some("s0"), Some(&probe_title));
    h.push_roster(vec![sample_peer]);
    assert!(wait_until(CALL, || {
        ok_of(d.client().call(json!({"id":0,"op":"peers","cwd":a}), CALL))["peers"]
            .as_array()
            .is_some_and(|arr| arr.len() == 1)
    }));
    let mut raw = Client::raw(&d.socket).unwrap();
    raw.send_raw(format!("{}\n", hello()).as_bytes());
    let _ = raw.read_line(CALL).unwrap();
    raw.send_raw(format!("{}\n", json!({"id":1,"op":"peers","cwd":a})).as_bytes());
    let one_line = raw.read_line(CALL).unwrap();
    let one_len = one_line.trim_end_matches('\n').len();

    let mut crowd = Vec::new();
    let mut approx = one_len;
    let base_overhead = "{\"id\":1,\"ok\":{\"peers\":[]}}".len();
    let per_peer_approx = one_len - base_overhead + 1;
    let count = (ipc::MAX_FRAME - base_overhead) / per_peer_approx;
    for i in 0..count {
        let title = "a".repeat(120);
        crowd.push(FakePeer::new(
            7000 + i as u32,
            &a,
            Some(&format!("s{i}")),
            Some(&title),
        ));
        approx += per_peer_approx;
    }
    let _ = approx;
    h.push_roster(crowd.clone());
    assert!(wait_until(CALL, || {
        ok_of(d.client().call(json!({"id":0,"op":"peers","cwd":a}), CALL))["peers"]
            .as_array()
            .is_some_and(|arr| arr.len() == count)
    }));
    raw.send_raw(format!("{}\n", json!({"id":1,"op":"peers","cwd":a})).as_bytes());
    let current_line = raw.read_line(CALL).unwrap();
    let current_len = current_line.trim_end_matches('\n').len();
    assert!(
        current_len < ipc::MAX_FRAME,
        "expected room to tune to MAX_FRAME, got {current_len}"
    );

    let mut need = ipc::MAX_FRAME - current_len;
    for peer in &mut crowd {
        if need == 0 {
            break;
        }
        let flips = need.min(120);
        let mut t = "\\".repeat(flips);
        t.push_str(&"a".repeat(120 - flips));
        peer.title = Some(t);
        need -= flips;
    }
    assert_eq!(need, 0, "roster must be tunable to exact MAX_FRAME");
    // Ensure one peer still has an 'a' we can flip to '\\' for +1 byte.
    let last_title = crowd.last().unwrap().title.as_deref().unwrap();
    assert!(
        last_title.contains('a'),
        "expected spare ASCII char for +1 byte test"
    );
    let marker = "exact-frame-marker";
    let _ = marker;
    h.push_roster(crowd.clone());
    assert!(wait_until(CALL, || {
        let res = ok_of(d.client().call(json!({"id":0,"op":"peers","cwd":a}), CALL));
        res["peers"].as_array().is_some_and(|arr| {
            arr.iter()
                .any(|p| p["title"].as_str().is_some_and(|t| t.contains('\\')))
        })
    }));
    raw.send_raw(format!("{}\n", json!({"id":1,"op":"peers","cwd":a})).as_bytes());
    let exact_line = raw.read_line(CALL).unwrap();
    assert_eq!(exact_line.trim_end_matches('\n').len(), ipc::MAX_FRAME);
    let exact_val: Value = serde_json::from_str(&exact_line).unwrap();
    assert!(
        exact_val.get("ok").is_some(),
        "exact MAX_FRAME must succeed"
    );

    // Flip one 'a' to '\\' -> exact MAX_FRAME + 1.
    let last = crowd.last_mut().unwrap();
    let t = last.title.take().unwrap().replacen('a', "\\", 1);
    last.title = Some(t);
    h.push_roster(crowd);
    assert!(wait_until(CALL, || {
        matches!(d.client().call(json!({"id":0,"op":"peers","cwd":a}), CALL), Reply::Err { ref code, .. } if code == "response_too_large")
    }));
    let mut persistent = d.client();
    assert_eq!(
        err_code(persistent.call(json!({"id":0,"op":"peers","cwd":a}), CALL)),
        "response_too_large"
    );
    assert!(
        matches!(persistent.call(status(ws_a.path()), CALL), Reply::Ok(_)),
        "status works after oversized peers reply"
    );
}

#[test]
#[ignore]
fn mesh_delivery_state_machine_correlation_reload_and_cancel() {
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(8001, &ws_s, Some("sid-1"), Some("target"))],
    );
    let h = fake.handle();
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[limits]\nmax_prompt_bytes = 64\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );
    let peers = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    let target = peers["peers"][0]["peer"].as_str().unwrap().to_owned();

    // Prompt too large refused before send.
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"x".repeat(65)}),
            CALL
        )),
        "prompt_too_large"
    );
    assert!(h.sends_received().is_empty());

    // wait=0 admitted -> no_reply/not_requested.
    h.push_receipt_mode(ReceiptMode::Admit("woken"));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p0","waitSeconds":0}),
        CALL,
    ));
    assert_eq!(r, json!({"outcome": "no_reply", "reason": "not_requested"}));

    // Rejected: not_found, refused.
    h.push_receipt_mode(ReceiptMode::Fail(
        "No live omp instance with pid 8001.".to_owned(),
    ));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p1"}),
        CALL,
    ));
    assert_eq!(r["outcome"], "rejected");
    assert_eq!(r["reason"], "not_found");

    h.push_receipt_mode(ReceiptMode::Fail("Refused: budget exceeded".to_owned()));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p2"}),
        CALL,
    ));
    assert_eq!(r["outcome"], "rejected");
    assert_eq!(r["reason"], "refused");

    // Unconfirmed: unknown, deadline, peer_left.
    h.push_receipt_mode(ReceiptMode::Fail("Future unrecognized error".to_owned()));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p3"}),
        CALL,
    ));
    assert_eq!(r["outcome"], "unconfirmed");
    assert_eq!(r["reason"], "unknown");
    assert_eq!(r["warning"], UNCONFIRMED_WARNING);

    h.push_receipt_mode(ReceiptMode::Fail(
        "Delivery unconfirmed (timed out).".to_owned(),
    ));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p4"}),
        CALL,
    ));
    assert_eq!(r["outcome"], "unconfirmed");
    assert_eq!(r["reason"], "deadline");

    h.push_receipt_mode(ReceiptMode::Fail("Instance 8001 left.".to_owned()));
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p5"}),
        CALL,
    ));
    assert_eq!(r["outcome"], "unconfirmed");
    assert_eq!(r["reason"], "peer_left");

    // Reply before delayed receipt wins and late receipt is ignored.
    h.push_receipt_mode(ReceiptMode::ReplyBeforeReceipt {
        reply: "early-reply".to_owned(),
        receipt: Some(Box::new(ReceiptMode::Fail("Refused: late".to_owned()))),
        receipt_delay: Duration::from_millis(50),
    });
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"p6"}),
        CALL,
    ));
    assert_eq!(
        r,
        json!({"outcome": "replied", "reply": "early-reply", "truncated": false})
    );

    // Progress, foreign PID, unsolicited Main, late & repeated receipts.
    let sent_before = h.sends_received().len();
    let sock = d.socket.clone();
    let ws_c = ws_s.clone();
    let t_c = target.clone();
    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    let waiter = thread::spawn(move || {
        ok_of(Client::connect(&sock).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":ws_c,"peer":t_c,"prompt":"corr"}),
            CALL,
        ))
    });
    assert!(h.wait_for_sends(sent_before + 1, CALL));
    let sender = h.sends_received().last().unwrap()["from"]
        .as_str()
        .unwrap()
        .to_owned();
    let rcpt_before = h.receipts_received().len();
    h.push_deliver("d-unsol", 8001, "Main", "Main", "noise", false);
    h.push_deliver("d-foreign", 9999, "Main", &sender, "spoof", false);
    h.push_deliver("d-prog", 8001, "Main", &sender, "working", true);
    assert!(h.wait_for_receipts(rcpt_before + 3, CALL));
    let mut big_reply = "a".repeat(128 * 1024 - 1);
    big_reply.push('😀');
    h.push_deliver("d-final", 8001, "Main", &sender, &big_reply, false);
    let corr_res = waiter.join().unwrap();
    assert_eq!(corr_res["outcome"], "replied");
    assert_eq!(corr_res["truncated"], true);
    assert_eq!(corr_res["reply"].as_str().unwrap().len(), 128 * 1024 - 1);
    // Repeated/late reply gets refused receipt.
    let rcpt_before2 = h.receipts_received().len();
    h.push_deliver("d-late", 8001, "Main", &sender, "late", false);
    assert!(h.wait_for_receipts(rcpt_before2 + 1, CALL));
    assert_eq!(
        h.receipts_received().last().unwrap()["receipt"]["outcome"],
        "failed"
    );

    // Disablement during wait before and after admission.
    let sent_dis = h.sends_received().len();
    h.push_receipt_mode(ReceiptMode::Delayed {
        tag: "hold".to_owned(),
        then: Box::new(ReceiptMode::Admit("injected")),
    });
    let sock_pre = d.socket.clone();
    let ws_pre = ws_s.clone();
    let t_pre = target.clone();
    let wait_pre = thread::spawn(move || {
        ok_of(Client::connect(&sock_pre).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":ws_pre,"peer":t_pre,"prompt":"pre"}),
            CALL,
        ))
    });
    assert!(h.wait_for_sends(sent_dis + 1, CALL));
    let sock_adm = d.socket.clone();
    let ws_adm = ws_s.clone();
    let t_adm = target.clone();
    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    let wait_adm = thread::spawn(move || {
        ok_of(Client::connect(&sock_adm).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":ws_adm,"peer":t_adm,"prompt":"adm"}),
            CALL,
        ))
    });
    assert!(h.wait_for_sends(sent_dis + 2, CALL));
    thread::sleep(Duration::from_millis(50));
    let mut existing = d.client();
    ok_of(reload_config(
        &d,
        "\n[backends.omp-mesh]\nenabled = false\n",
    ));
    let r_pre = wait_pre.join().unwrap();
    let r_adm = wait_adm.join().unwrap();
    assert_eq!(r_pre["outcome"], "unconfirmed");
    assert_eq!(r_pre["reason"], "disabled");
    assert_eq!(r_adm["outcome"], "no_reply");
    assert_eq!(r_adm["reason"], "disabled");
    assert_eq!(
        err_code(existing.call(json!({"id":0,"op":"peers"}), CALL)),
        "mesh_disabled"
    );
}

fn after_tag(text: &str, tag: &str) -> String {
    let start = text
        .find(tag)
        .unwrap_or_else(|| panic!("marker {tag} missing from: {text}"));
    let rest = &text[start + tag.len()..];
    let end = rest.find('\n').unwrap_or(rest.len());
    rest[..end].trim().to_owned()
}

#[test]
#[ignore]
fn mesh_nested_helper() {
    let Ok(socket) = std::env::var("ACP_TEST_MESH_NESTED_SOCKET") else {
        return;
    };
    let unit = std::env::var("ACP_TEST_MESH_NESTED_UNIT").expect("unit name");
    let cwd = std::env::var("ACP_TEST_MESH_NESTED_CWD").expect("cwd");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let group = fs::read_to_string("/proc/self/cgroup").expect("/proc/self/cgroup");
        if group.contains(&unit) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "never joined worker cgroup: {group}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let mut client = Client::raw(Path::new(&socket)).expect("socket connects");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("hello reply");
    assert!(reply.contains("\"ok\""), "hello failed: {reply}");

    client.send_raw(format!("{}\n", json!({"id": 1, "op": "peers", "cwd": cwd})).as_bytes());
    let peers_reply = client
        .read_line(Duration::from_secs(5))
        .expect("peers reply");
    let peers_frame: Value = serde_json::from_str(peers_reply.trim()).unwrap();
    let peers_code = peers_frame["error"]["code"].as_str().unwrap_or("");
    assert_eq!(peers_code, "nested_control", "peers reply: {peers_reply}");
    println!("NESTED_PEERS {peers_code}");

    client.send_raw(
        format!(
            "{}\n",
            json!({"id": 2, "op": "peer-send", "cwd": cwd, "peer": "p-0000", "prompt": "x"})
        )
        .as_bytes(),
    );
    let send_reply = client
        .read_line(Duration::from_secs(5))
        .expect("peer-send reply");
    let send_frame: Value = serde_json::from_str(send_reply.trim()).unwrap();
    let send_code = send_frame["error"]["code"].as_str().unwrap_or("");
    assert_eq!(send_code, "nested_control", "peer-send reply: {send_reply}");
    println!("NESTED_PEER_SEND {send_code}");
}

#[test]
#[ignore]
fn mesh_nested_worker_and_self_peer_refused() {
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let fake = FakeOmpDaemon::start(Behavior::default(), vec![]);
    let h = fake.handle();
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );

    // Self-peer: put current test process PID in roster so caller is its own ancestor.
    h.set_peers(vec![FakePeer::new(
        std::process::id(),
        &ws_s,
        Some("self-sid"),
        Some("self"),
    )]);
    let peers = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    let self_ref = peers["peers"][0]["peer"].as_str().unwrap().to_owned();
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":self_ref,"prompt":"loop"}),
            CALL
        )),
        "self_peer"
    );
    assert!(h.sends_received().is_empty());

    // Deterministic nested worker check inside worker cgroup.
    let spawned = ok_of(d.client().call(spawn(ws.path(), "peer", "reply ok"), CALL));
    let mut worker = String::new();
    assert!(wait_until(CALL, || {
        if let Some(dir) = d.state_dirs().first() {
            worker.clone_from(dir);
            true
        } else {
            false
        }
    }));
    let unit = unit_name(&worker);
    let cgroup = cgroup_dir(&unit).unwrap();
    let attaches_before = h.room_attaches();
    let helper_exe = std::env::current_exe().unwrap();
    let child = Command::new(helper_exe)
        .args([
            "mesh_nested_helper",
            "--exact",
            "--ignored",
            "--test-threads=1",
            "--nocapture",
        ])
        .env("ACP_TEST_MESH_NESTED_SOCKET", &d.socket)
        .env("ACP_TEST_MESH_NESTED_UNIT", &unit)
        .env("ACP_TEST_MESH_NESTED_CWD", ws.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fs::write(cgroup.join("cgroup.procs"), format!("{}\n", child.id())).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "nested helper failed: {stdout}\n{stderr}"
    );
    assert_eq!(after_tag(&stdout, "NESTED_PEERS "), "nested_control");
    assert_eq!(after_tag(&stdout, "NESTED_PEER_SEND "), "nested_control");
    assert_eq!(h.room_attaches(), attaches_before);
    ok_of(
        d.client()
            .call(close(ws.path(), spawned["handle"].as_str().unwrap()), CALL),
    );
}

#[test]
#[ignore]
fn mesh_dir_switch_cooldown_and_retired_events() {
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let fake_a = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(8201, &ws_s, Some("sid-a"), Some("peer-a"))],
    );
    let ha = fake_a.handle();
    let fake_b = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(8202, &ws_s, Some("sid-b"), Some("peer-b"))],
    );
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_a.path()
        ),
    );
    let peers_a = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    let ref_a = peers_a["peers"][0]["peer"].as_str().unwrap().to_owned();

    // Open pre-admission and post-admission waits against fake_a, then reload to fake_b.
    ha.push_receipt_mode(ReceiptMode::Delayed {
        tag: "switch-hold".to_owned(),
        then: Box::new(ReceiptMode::Admit("injected")),
    });
    let sock1 = d.socket.clone();
    let ws1 = ws_s.clone();
    let ref1 = ref_a.clone();
    let wait_pre = thread::spawn(move || {
        ok_of(Client::connect(&sock1).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":ws1,"peer":ref1,"prompt":"pre"}),
            CALL,
        ))
    });
    assert!(ha.wait_for_sends(1, CALL));
    ha.push_receipt_mode(ReceiptMode::Admit("injected"));
    let sock2 = d.socket.clone();
    let ws2 = ws_s.clone();
    let ref2 = ref_a.clone();
    let wait_adm = thread::spawn(move || {
        ok_of(Client::connect(&sock2).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":ws2,"peer":ref2,"prompt":"adm"}),
            CALL,
        ))
    });
    assert!(ha.wait_for_sends(2, CALL));
    thread::sleep(Duration::from_millis(50));
    let sender_a = ha.sends_received()[0]["from"].as_str().unwrap().to_owned();
    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_b.path()
        ),
    ));
    let r_pre = wait_pre.join().unwrap();
    let r_adm = wait_adm.join().unwrap();
    assert_eq!(r_pre["outcome"], "unconfirmed");
    assert_eq!(r_pre["reason"], "disabled");
    assert_eq!(r_adm["outcome"], "no_reply");
    assert_eq!(r_adm["reason"], "disabled");

    // Late receipt and late deliver on retired fake_a are ignored.
    let _ = ha.release_delayed("switch-hold");
    ha.push_deliver("d-retired", 8201, "Main", &sender_a, "stale", false);

    // Next peers call joins fake_b cleanly and old fake_a ref is unknown.
    let peers_b = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    assert_eq!(peers_b["peers"].as_array().unwrap().len(), 1);
    assert_eq!(peers_b["peers"][0]["title"], "peer-b");
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":ref_a,"prompt":"x"}),
            CALL
        )),
        "unknown_peer"
    );

    // 1s failure cooldown prevents hot reconnect loop on rejected hello.
    let fake_bad = FakeOmpDaemon::start(Behavior::default(), vec![]);
    let tok_path = fake_bad.path().join("token");
    fs::write(&tok_path, "different-token\n").unwrap();
    set_mode(&tok_path, 0o600);
    let hbad = fake_bad.handle();
    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_bad.path()
        ),
    ));
    let t0 = Instant::now();
    assert_eq!(
        err_code(
            d.client()
                .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL)
        ),
        "mesh_unavailable"
    );
    assert_eq!(
        err_code(
            d.client()
                .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL)
        ),
        "mesh_unavailable"
    );
    assert!(t0.elapsed() < Duration::from_millis(500));
    assert_eq!(
        hbad.connections_accepted(),
        1,
        "cooldown must coalesce back-to-back failures"
    );
}

#[test]
#[ignore]
fn mesh_cancel_disconnect_no_replay_and_concurrent_replies() {
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();

    // 1. Cancel before dispatch sends 0 messages.
    let slow_b = Behavior {
        join_delay: Duration::from_millis(300),
        ..Default::default()
    };
    let fake_slow = FakeOmpDaemon::start(
        slow_b,
        vec![FakePeer::new(8301, &ws_s, Some("sid-s"), Some("slow"))],
    );
    let h_slow = fake_slow.handle();
    let rt1 = private_dir();
    let d1 = launch_with_mesh(
        rt1.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake_slow.path()
        ),
    );
    let mut raw1 = Client::raw(&d1.socket).unwrap();
    raw1.send_raw(format!("{}\n", hello()).as_bytes());
    let _ = raw1.read_line(CALL).unwrap();
    raw1.send_raw(
        format!(
            "{}\n",
            json!({"id": 7, "op": "peer-send", "cwd": ws_s, "peer": "p-00000000000000000000000000000000", "prompt": "early"})
        )
        .as_bytes(),
    );
    thread::sleep(Duration::from_millis(30));
    raw1.send_raw(format!("{}\n", json!({"id": 7, "op": "cancel"})).as_bytes());
    let cancel_line = raw1.read_line(CALL).unwrap();
    let cancel_val: Value = serde_json::from_str(&cancel_line).unwrap();
    assert_eq!(cancel_val["error"]["code"], "cancelled");
    assert!(h_slow.sends_received().is_empty());
    drop(d1);

    // 2. Cancel after dispatch (pre- and post-receipt), client disconnect, drop no-replay,
    //    and concurrent out-of-order replies.
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(8302, &ws_s, Some("sid-c"), Some("target"))],
    );
    let h = fake.handle();
    let rt2 = private_dir();
    let d = launch_with_mesh(
        rt2.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );
    let peers = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    let target = peers["peers"][0]["peer"].as_str().unwrap().to_owned();

    // Cancel pre-receipt -> unconfirmed/cancelled, exactly 1 send.
    h.push_receipt_mode(ReceiptMode::Silent);
    let mut c_pre = Client::raw(&d.socket).unwrap();
    c_pre.send_raw(format!("{}\n", hello()).as_bytes());
    let _ = c_pre.read_line(CALL).unwrap();
    c_pre.send_raw(
        format!(
            "{}\n",
            json!({"id": 11, "op": "peer-send", "cwd": ws_s, "peer": target, "prompt": "cp"})
        )
        .as_bytes(),
    );
    assert!(h.wait_for_sends(1, CALL));
    c_pre.send_raw(format!("{}\n", json!({"id": 11, "op": "cancel"})).as_bytes());
    let r_pre: Value = serde_json::from_str(&c_pre.read_line(CALL).unwrap()).unwrap();
    assert_eq!(r_pre["ok"]["outcome"], "unconfirmed");
    assert_eq!(r_pre["ok"]["reason"], "cancelled");
    assert_eq!(h.sends_received().len(), 1);

    // Cancel post-receipt -> no_reply/cancelled, exactly 1 more send.
    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    let mut c_post = Client::raw(&d.socket).unwrap();
    c_post.send_raw(format!("{}\n", hello()).as_bytes());
    let _ = c_post.read_line(CALL).unwrap();
    c_post.send_raw(
        format!(
            "{}\n",
            json!({"id": 12, "op": "peer-send", "cwd": ws_s, "peer": target, "prompt": "ca"})
        )
        .as_bytes(),
    );
    assert!(h.wait_for_sends(2, CALL));
    thread::sleep(Duration::from_millis(50));
    c_post.send_raw(format!("{}\n", json!({"id": 12, "op": "cancel"})).as_bytes());
    let r_post: Value = serde_json::from_str(&c_post.read_line(CALL).unwrap()).unwrap();
    assert_eq!(r_post["ok"]["outcome"], "no_reply");
    assert_eq!(r_post["ok"]["reason"], "cancelled");
    assert_eq!(h.sends_received().len(), 2);

    // Client disconnect after dispatch sends no second copy.
    h.push_receipt_mode(ReceiptMode::Silent);
    let mut c_drop = Client::raw(&d.socket).unwrap();
    c_drop.send_raw(format!("{}\n", hello()).as_bytes());
    let _ = c_drop.read_line(CALL).unwrap();
    c_drop.send_raw(
        format!(
            "{}\n",
            json!({"id": 13, "op": "peer-send", "cwd": ws_s, "peer": target, "prompt": "dc"})
        )
        .as_bytes(),
    );
    assert!(h.wait_for_sends(3, CALL));
    drop(c_drop);
    thread::sleep(Duration::from_millis(80));
    assert_eq!(h.sends_received().len(), 3);

    // DropConnection -> unconfirmed/disconnected; rejoin sends no replay.
    h.push_receipt_mode(ReceiptMode::DropConnection);
    let r_drop = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":target,"prompt":"lost"}),
        CALL,
    ));
    assert_eq!(r_drop["outcome"], "unconfirmed");
    assert_eq!(r_drop["reason"], "disconnected");
    assert_eq!(h.sends_received().len(), 4);
    thread::sleep(Duration::from_millis(1050));
    let _ = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    assert_eq!(h.sends_received().len(), 4, "rejoin must never replay");

    // Concurrent out-of-order replies match their own callers.
    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    let s1 = d.socket.clone();
    let s2 = d.socket.clone();
    let w1 = ws_s.clone();
    let w2 = ws_s.clone();
    let t1 = target.clone();
    let t2 = target.clone();
    let call1 = thread::spawn(move || {
        ok_of(Client::connect(&s1).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":w1,"peer":t1,"prompt":"first"}),
            CALL,
        ))
    });
    let call2 = thread::spawn(move || {
        ok_of(Client::connect(&s2).unwrap().call(
            json!({"id":0,"op":"peer-send","cwd":w2,"peer":t2,"prompt":"second"}),
            CALL,
        ))
    });
    assert!(h.wait_for_sends(6, CALL));
    let sends = h.sends_received();
    let (from_first, from_second) = if sends[4]["body"] == "first" {
        (
            sends[4]["from"].as_str().unwrap().to_owned(),
            sends[5]["from"].as_str().unwrap().to_owned(),
        )
    } else {
        (
            sends[5]["from"].as_str().unwrap().to_owned(),
            sends[4]["from"].as_str().unwrap().to_owned(),
        )
    };
    h.push_deliver(
        "d-r2",
        8302,
        "Main",
        &from_second,
        "reply-for-second",
        false,
    );
    h.push_deliver("d-r1", 8302, "Main", &from_first, "reply-for-first", false);
    let out1 = call1.join().unwrap();
    let out2 = call2.join().unwrap();
    assert_eq!(out1["reply"], "reply-for-first");
    assert_eq!(out2["reply"], "reply-for-second");
}

#[test]
#[ignore]
fn mesh_acp_unaffected_by_mesh_faults_and_doc_commands() {
    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(
            8401,
            &ws_s,
            Some("sid-doc"),
            Some("doc-peer"),
        )],
    );
    let h = fake.handle();
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );

    // Documented CLI commands succeed against fake daemon.
    let c1 = d
        .command(&["peers"])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c1.status.code(), Some(0));
    let c2 = d
        .command(&["peers", "--all"])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c2.status.code(), Some(0));
    let c3 = d
        .command(&["--json", "peers"])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c3.status.code(), Some(0));
    let peers_json: Value = serde_json::from_slice(&c3.stdout).unwrap();
    let peer_ref = peers_json["peers"][0]["peer"].as_str().unwrap().to_owned();

    h.push_receipt_mode(ReceiptMode::Admit("injected"));
    let c4 = d
        .command(&["peer-send", "--wait", "0", &peer_ref, "ping"])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c4.status.code(), Some(0));

    h.push_receipt_mode(ReceiptMode::AdmitAndReply {
        outcome: "injected",
        reply: "status-ok".to_owned(),
        reply_delay: Duration::from_millis(10),
    });
    let c5 = d
        .command(&[
            "--json",
            "peer-send",
            "--wait",
            "30",
            &peer_ref,
            "report status",
        ])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c5.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&c5.stdout).unwrap()["reply"],
        "status-ok"
    );

    h.push_receipt_mode(ReceiptMode::AdmitAndReply {
        outcome: "injected",
        reply: "status-all-ok".to_owned(),
        reply_delay: Duration::from_millis(10),
    });
    let c6 = d
        .command(&[
            "peer-send",
            "--all",
            "--wait",
            "120",
            &peer_ref,
            "report status",
        ])
        .current_dir(ws.path())
        .output()
        .unwrap();
    assert_eq!(c6.status.code(), Some(0));

    // ACP spawn + send + close succeed while mesh delivers malformed JSON and disconnects.
    let sp = ok_of(d.client().call(spawn(ws.path(), "peer", "echo"), CALL));
    let handle = sp["handle"].as_str().unwrap().to_owned();
    h.push_raw_line("{not-json");
    let _ = h.wait_for_room_close(CALL);
    let reply = ok_of(d.client().call(send(ws.path(), &handle, "echo"), CALL));
    assert!(
        reply.get("answer").is_some(),
        "acp send failed during mesh fault: {reply}"
    );
    ok_of(d.client().call(close(ws.path(), &handle), CALL));
}

#[test]
#[ignore]
fn mesh_privacy_and_warm_status_p95_with_32_pending_waits() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let otlp_body = Arc::new(Mutex::new(Vec::<u8>::new()));
    let otlp_c = Arc::clone(&otlp_body);
    let stop_otlp = Arc::new(AtomicBool::new(false));
    let stop_c = Arc::clone(&stop_otlp);
    let otlp_thread = thread::spawn(move || {
        while !stop_c.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let mut buf = [0u8; 8192];
            if let Ok(n) = stream.read(&mut buf) {
                otlp_c.lock().unwrap().extend_from_slice(&buf[..n]);
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });

    let ws = private_dir();
    let ws_s = ws.path().to_string_lossy().into_owned();
    let m_title = "SECRET_TITLE_MARKER_9911";
    let m_sid = "SECRET_SID_MARKER_9922";
    let m_msg = "SECRET_MSG_MARKER_9933";
    let m_reply = "SECRET_REPLY_MARKER_9944";
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![FakePeer::new(9101, &ws_s, Some(m_sid), Some(m_title))],
    );
    let h = fake.handle();
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[telemetry]\nexport = \"otlp\"\nendpoint = \"http://{addr}\"\ninterval_secs = 1\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
            fake.path()
        ),
    );
    let peers = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":ws_s}), CALL),
    );
    let m_ref = peers["peers"][0]["peer"].as_str().unwrap().to_owned();
    h.push_receipt_mode(ReceiptMode::AdmitAndReply {
        outcome: "injected",
        reply: m_reply.to_owned(),
        reply_delay: Duration::from_millis(10),
    });
    let r = ok_of(d.client().call(
        json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":m_ref,"prompt":m_msg}),
        CALL,
    ));
    assert_eq!(r["outcome"], "replied");

    // Queue 32 pending waits and verify 33rd returns busy + warm-status p95 < 1ms.
    h.set_default_receipt(ReceiptMode::Silent);
    let mut waiters = Vec::new();
    for i in 0..32 {
        let sock = d.socket.clone();
        let ws_c = ws_s.clone();
        let ref_c = m_ref.clone();
        waiters.push(thread::spawn(move || {
            let mut c = Client::connect(&sock).unwrap();
            c.call(
                json!({"id":0,"op":"peer-send","cwd":ws_c,"peer":ref_c,"prompt":format!("w{i}")}),
                Duration::from_secs(60),
            )
        }));
    }
    assert!(h.wait_for_sends(33, CALL));
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":ws_s,"peer":m_ref,"prompt":"overflow"}),
            CALL
        )),
        "busy"
    );

    let mut client = d.client();
    let _ = ok_of(client.call(status(ws.path()), CALL));
    let mut samples = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        let _ = ok_of(client.call(status(ws.path()), CALL));
        samples.push(t0.elapsed().as_micros() as u64);
    }
    samples.sort();
    let p95 = samples[(samples.len() * 95) / 100 - 1];
    assert!(
        p95 < 1000,
        "warm-status p95 {p95}us exceeded 1000us with 32 pending peer waits"
    );

    // ACP spawn & send still succeed while mesh waits are stalled.
    let sp = ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL));
    ok_of(client.call(close(ws.path(), sp["handle"].as_str().unwrap()), CALL));

    // Drop room to settle pending waits cleanly.
    h.drop_room_connection();
    for w in waiters {
        let _ = w.join().unwrap();
    }

    // Privacy sweep across daemon log, OTLP capture, and telemetry directory.
    thread::sleep(Duration::from_millis(1200));
    stop_otlp.store(true, Ordering::Release);
    let _ = otlp_thread.join();
    let mut corpus = d.log();
    corpus.push_str(&String::from_utf8_lossy(&otlp_body.lock().unwrap()));
    fn collect_files(dir: &Path, out: &mut String) {
        if let Ok(rd) = fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    collect_files(&p, out);
                } else if let Ok(bytes) = fs::read(&p) {
                    out.push_str(&String::from_utf8_lossy(&bytes));
                }
            }
        }
    }
    collect_files(&d.telemetry_dir(), &mut corpus);
    for needle in [
        m_title,
        m_sid,
        m_msg,
        m_reply,
        &m_ref,
        "9101",
        DEFAULT_TOKEN,
    ] {
        assert!(
            !corpus.contains(needle),
            "marker {needle} leaked into retained data"
        );
    }
}

#[test]
#[ignore]
fn named_fleet_mesh_opt_in_and_subtree_scope() {
    let ws = private_dir();
    let ws_root = ws.path().join("projects");
    let ws_child = ws_root.join("sub").join("repo");
    let ws_sibling = ws_root.with_file_name("projects-other");
    let ws_outside = ws.path().join("outside");
    for dir in [&ws_root, &ws_child, &ws_sibling, &ws_outside] {
        fs::create_dir_all(dir).unwrap();
    }
    let escape_link = ws_root.join("escape-link");
    symlink(&ws_outside, &escape_link).unwrap();
    let dangling_link = ws_root.join("dangling-link");
    symlink(ws.path().join("missing"), &dangling_link).unwrap();

    let root_s = ws_root.to_string_lossy().into_owned();
    let child_s = ws_child.to_string_lossy().into_owned();
    let sibling_s = ws_sibling.to_string_lossy().into_owned();
    let outside_s = ws_outside.to_string_lossy().into_owned();
    let symlink_s = escape_link.to_string_lossy().into_owned();
    let dangling_s = dangling_link.to_string_lossy().into_owned();
    let traversal_s = format!("{}/sub/../../outside", root_s);
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![
            FakePeer::new(8101, &root_s, Some("sid-root"), Some("root")),
            FakePeer::new(8102, &child_s, Some("sid-child"), Some("child")),
            FakePeer::new(8103, &sibling_s, Some("sid-sibling"), Some("sibling")),
            FakePeer::new(8104, &outside_s, Some("sid-outside"), Some("outside")),
            FakePeer::new(8105, &symlink_s, Some("sid-symlink"), Some("symlink")),
            FakePeer::new(8106, &traversal_s, Some("sid-traversal"), Some("traversal")),
            FakePeer::new(8107, &dangling_s, Some("sid-dangling"), Some("dangling")),
        ],
    );
    let h = fake.handle();
    h.set_default_receipt(ReceiptMode::AdmitAndReply {
        outcome: "injected",
        reply: "pong-child".to_owned(),
        reply_delay: Duration::from_millis(10),
    });

    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
             [fleets.subtree-ok]\nmesh = true\nmesh_scope = \"subtree\"\n\
             [fleets.exact-ok]\nmesh = true\n\
             [fleets.no-mesh]\n",
            fake.path()
        ),
    );
    fn find_id(res: &[Value], id: u64) -> &Value {
        res.iter()
            .find(|r| r["id"] == id)
            .unwrap_or_else(|| panic!("expected id={id} in {res:?}"))
    }
    // Fleet with mesh=true and mesh_scope="subtree" sees root + child, excludes sibling prefix + outside.
    let res_sub = mcp_exchange(
        rt.path(),
        &ws_root,
        &["--fleet", "subtree-ok"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_peers","arguments":{}}}),
        ]),
    );
    assert_eq!(
        tool_names(&find_id(&res_sub, 2)["result"]["tools"]),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents",
            "mesh_peers",
            "mesh_send"
        ]
    );
    let sub_peers = find_id(&res_sub, 3)["result"]["structuredContent"]["peers"]
        .as_array()
        .unwrap()
        .clone();
    let mut sub_titles: Vec<&str> = sub_peers
        .iter()
        .map(|p| p["title"].as_str().unwrap())
        .collect();
    sub_titles.sort();
    assert_eq!(sub_titles, vec!["child", "root"]);
    let child_ref = sub_peers.iter().find(|p| p["title"] == "child").unwrap()["peer"]
        .as_str()
        .unwrap()
        .to_owned();

    // Send reaches child peer via subtree fleet bridge.
    let res_send = mcp_exchange(
        rt.path(),
        &ws_root,
        &["--fleet", "subtree-ok"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_send","arguments":{"peer":child_ref,"prompt":"ping-child","waitSeconds":10}}}),
        ]),
    );
    assert_eq!(
        find_id(&res_send, 3)["result"]["structuredContent"]["outcome"],
        "replied"
    );
    assert_eq!(
        find_id(&res_send, 3)["result"]["structuredContent"]["reply"],
        "pong-child"
    );

    // Get leaked peer refs via unscoped daemon call and confirm subtree fleet refuses them.
    let all_peers = ok_of(d.client().call(json!({"id":0,"op":"peers"}), CALL))["peers"]
        .as_array()
        .unwrap()
        .clone();
    let peer_ref = |title: &str| -> String {
        all_peers
            .iter()
            .find(|p| p["title"] == title)
            .unwrap_or_else(|| panic!("missing peer {title} in {all_peers:?}"))["peer"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    for title in ["outside", "sibling", "symlink", "traversal", "dangling"] {
        let peer = peer_ref(title);
        assert_eq!(
            err_code(d.client().call(
                json!({"id":0,"op":"peer-send","cwd":root_s,"fleet":"subtree-ok","peer":peer,"prompt":"blocked"}),
                CALL
            )),
            "unknown_peer",
            "subtree fleet accepted {title}"
        );
    }

    // Explicit default matches the unscoped workspace mesh view, CLI and daemon alike.
    let default_peers = ok_of(d.client().call(
        json!({"id":0,"op":"peers","cwd":root_s,"fleet":"default"}),
        CALL,
    ))["peers"]
        .clone();
    let omitted_peers = ok_of(
        d.client()
            .call(json!({"id":0,"op":"peers","cwd":root_s}), CALL),
    )["peers"]
        .clone();
    assert_eq!(default_peers, omitted_peers);
    assert_eq!(peer_titles(&default_peers), vec!["root"]);
    let out = d
        .command(&["--json", "peers", "--fleet", "default"])
        .current_dir(&ws_root)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cli_peers: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(peer_titles(&cli_peers["peers"]), vec!["root"]);

    // CLI peer-send matches the default workspace view for both flag forms.
    let root_ref = peer_ref("root");
    let child_ref_cli = peer_ref("child");
    for args in [
        vec!["--json", "peer-send", root_ref.as_str(), "ping-root"],
        vec![
            "--json",
            "peer-send",
            "--fleet",
            "default",
            root_ref.as_str(),
            "ping-root",
        ],
    ] {
        let out = d.command(&args).current_dir(&ws_root).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "args {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let sent: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(sent["outcome"], "replied", "args {args:?}");
        assert_eq!(sent["reply"], "pong-child", "args {args:?}");
    }
    for args in [
        vec!["--json", "peer-send", child_ref_cli.as_str(), "blocked"],
        vec![
            "--json",
            "peer-send",
            "--fleet",
            "default",
            child_ref_cli.as_str(),
            "blocked",
        ],
    ] {
        let out = d.command(&args).current_dir(&ws_root).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "args {args:?}");
        assert!(
            out.stdout.is_empty(),
            "args {args:?}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("no live peer matches this reference in scope"),
            "args {args:?}: {stderr}"
        );
    }

    // Fleet with mesh=true (default workspace scope) sees only exact root.
    let res_exact = mcp_exchange(
        rt.path(),
        &ws_root,
        &["--fleet", "exact-ok"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_peers","arguments":{}}}),
        ]),
    );
    let exact_peers = find_id(&res_exact, 3)["result"]["structuredContent"]["peers"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(exact_peers.len(), 1);
    assert_eq!(exact_peers[0]["title"], "root");
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":root_s,"fleet":"exact-ok","peer":child_ref,"prompt":"blocked"}),
            CALL
        )),
        "unknown_peer"
    );

    // Fleet without mesh=true omits tools and fails with mesh_forbidden at both bridge and daemon.
    let res_no = mcp_exchange(
        rt.path(),
        &ws_root,
        &["--fleet", "no-mesh"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_peers","arguments":{}}}),
        ]),
    );
    assert_eq!(
        tool_names(&find_id(&res_no, 2)["result"]["tools"]),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    assert_eq!(
        find_id(&res_no, 3)["result"]["structuredContent"]["code"],
        "mesh_forbidden"
    );
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peers","cwd":root_s,"fleet":"no-mesh"}),
            CALL
        )),
        "mesh_forbidden"
    );
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peer-send","cwd":root_s,"fleet":"no-mesh","peer":child_ref,"prompt":"blocked"}),
            CALL
        )),
        "mesh_forbidden"
    );
    assert_eq!(
        err_code(
            d.client()
                .call(json!({"id":0,"op":"peers","fleet":"subtree-ok"}), CALL)
        ),
        "invalid_workspace"
    );
    assert_eq!(
        err_code(d.client().call(
            json!({"id":0,"op":"peers","cwd":root_s,"fleet":"missing-fleet"}),
            CALL
        )),
        "unknown_fleet"
    );

    let bad = reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
             [fleets.bad]\nmesh_scope = \"subtree\"\n",
            fake.path()
        ),
    );
    match bad {
        Reply::Err { code, message } => {
            assert_eq!(code, "reload_failed");
            assert!(
                message.contains("fleets.bad.mesh_scope must be empty when mesh is false"),
                "unexpected reload error: {message}"
            );
        }
        other => panic!("expected reload_failed, got {other:?}"),
    }
    assert_eq!(ok_of(d.agents_in("subtree-ok"))["mesh"], true);

    h.drop_room_connection();
}

#[test]
#[ignore]
fn fleet_mesh_live_bridge_reload_and_scope() {
    let ws = private_dir();
    let ws_root = ws.path().join("projects");
    let ws_child = ws_root.join("sub").join("repo");
    for dir in [&ws_root, &ws_child] {
        fs::create_dir_all(dir).unwrap();
    }
    let root_s = ws_root.to_string_lossy().into_owned();
    let child_s = ws_child.to_string_lossy().into_owned();
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![
            FakePeer::new(8201, &root_s, Some("sid-root"), Some("root")),
            FakePeer::new(8202, &child_s, Some("sid-child"), Some("child")),
        ],
    );
    let rt = private_dir();
    let d = launch_with_mesh(
        rt.path(),
        &format!(
            "\n[backends.omp-mesh]\nenabled = false\ndir = {:?}\n\
             [fleets.live]\nmesh = true\n",
            fake.path()
        ),
    );
    let base_tools = || {
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents",
        ]
    };
    let mesh_tools = || {
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents",
            "mesh_peers",
            "mesh_send",
        ]
    };
    let mut bridge = LiveMcp::open(rt.path(), &ws_root, "live");

    let listed = bridge.list_tools(2);
    assert_eq!(tool_names(&listed["result"]["tools"]), base_tools());
    let denied = bridge.call_tool(3, "mesh_peers", json!({}));
    assert_eq!(
        denied["result"]["structuredContent"]["code"],
        "mesh_disabled"
    );

    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
             [fleets.live]\nmesh = true\nmesh_scope = \"workspace\"\n",
            fake.path()
        ),
    ));
    let listed = bridge.list_tools(4);
    assert_eq!(tool_names(&listed["result"]["tools"]), mesh_tools());
    let peers_tool = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "mesh_peers")
        .unwrap();
    let description = peers_tool["description"].as_str().unwrap();
    assert!(
        description.contains("the current workspace from"),
        "{description}"
    );
    assert!(!description.contains("subdirectories"), "{description}");
    let listed_peers = bridge.call_tool(5, "mesh_peers", json!({}));
    assert_eq!(
        peer_titles(&listed_peers["result"]["structuredContent"]["peers"]),
        vec!["root"]
    );
    let root_peer = listed_peers["result"]["structuredContent"]["peers"][0]["peer"]
        .as_str()
        .unwrap()
        .to_owned();
    fake.handle().push_receipt_mode(ReceiptMode::Admit("woken"));
    let sent = bridge.call_tool(
        6,
        "mesh_send",
        json!({"peer": root_peer, "prompt": "ping-root", "waitSeconds": 0}),
    );
    assert_eq!(
        sent["result"]["structuredContent"],
        json!({"outcome": "no_reply", "reason": "not_requested"})
    );

    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
             [fleets.live]\nmesh = true\nmesh_scope = \"subtree\"\n",
            fake.path()
        ),
    ));
    let listed = bridge.list_tools(7);
    assert_eq!(tool_names(&listed["result"]["tools"]), mesh_tools());
    let peers_tool = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "mesh_peers")
        .unwrap();
    let description = peers_tool["description"].as_str().unwrap();
    assert!(
        description.contains("the current workspace and its subdirectories from"),
        "{description}"
    );
    let listed_peers = bridge.call_tool(8, "mesh_peers", json!({}));
    assert_eq!(
        peer_titles(&listed_peers["result"]["structuredContent"]["peers"]),
        vec!["child", "root"]
    );

    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
             [fleets.live]\nmesh = false\n",
            fake.path()
        ),
    ));
    let listed = bridge.list_tools(9);
    assert_eq!(tool_names(&listed["result"]["tools"]), base_tools());
    let denied = bridge.call_tool(10, "mesh_peers", json!({}));
    assert_eq!(
        denied["result"]["structuredContent"]["code"],
        "mesh_forbidden"
    );

    ok_of(reload_config(
        &d,
        &format!(
            "\n[backends.omp-mesh]\nenabled = false\ndir = {:?}\n\
             [fleets.live]\nmesh = true\n",
            fake.path()
        ),
    ));
    let listed = bridge.list_tools(11);
    assert_eq!(tool_names(&listed["result"]["tools"]), base_tools());
    let denied = bridge.call_tool(12, "mesh_peers", json!({}));
    assert_eq!(
        denied["result"]["structuredContent"]["code"],
        "mesh_disabled"
    );
    let denied = bridge.call_tool(
        13,
        "mesh_send",
        json!({"peer": root_peer, "prompt": "blocked", "waitSeconds": 0}),
    );
    assert_eq!(
        denied["result"]["structuredContent"]["code"],
        "mesh_disabled"
    );

    bridge.finish();
    fake.handle().drop_room_connection();
}

#[test]
#[ignore]
fn drop_in_fleet_patch_merges_and_preserves_allow_lists() {
    let ws = private_dir();
    let ws_root = ws.path().join("projects");
    let ws_child = ws_root.join("sub").join("repo");
    for dir in [&ws_root, &ws_child] {
        fs::create_dir_all(dir).unwrap();
    }
    let root_s = ws_root.to_string_lossy().into_owned();
    let child_s = ws_child.to_string_lossy().into_owned();
    let fake = FakeOmpDaemon::start(
        Behavior::default(),
        vec![
            FakePeer::new(8301, &root_s, Some("sid-root"), Some("root")),
            FakePeer::new(8302, &child_s, Some("sid-child"), Some("child")),
        ],
    );
    let rt = private_dir();
    let base = format!(
        "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n\
         [fleets.review]\nsources = []\n",
        fake.path()
    );
    let d = launch_with_mesh(rt.path(), &base);
    let conf_d = d.runtime.join("xdg/acporter/conf.d");
    fs::create_dir(&conf_d).unwrap();
    set_mode(&conf_d, 0o700);
    let patch = conf_d.join("10-mesh.toml");
    fs::write(
        &patch,
        "[fleets.review]\nmesh = true\nmesh_scope = \"subtree\"\n",
    )
    .unwrap();
    set_mode(&patch, 0o600);

    ok_of(reload_config(&d, &base));
    let catalog = ok_of(d.agents_in("review"));
    assert_eq!(catalog["mesh"], true);
    assert_eq!(catalog["meshScope"], "subtree");
    assert_eq!(catalog["sources"], json!([]));
    assert_eq!(catalog["agents"], json!([]));
    let peers = ok_of(d.client().call(
        json!({"id":0,"op":"peers","cwd":root_s,"fleet":"review"}),
        CALL,
    ));
    assert_eq!(peer_titles(&peers["peers"]), vec!["child", "root"]);
    fake.handle().drop_room_connection();
}

#[test]
fn legacy_daemon_refuses_fleet_mesh_requests() {
    let d = ScriptedDaemon::start_legacy(true, true, |req| json!({"id": req["id"], "ok": {}}));
    let ws = private_dir();
    let refusal = "acporter: the connected daemon does not support fleet-scoped mesh peer operations; upgrade the daemon to use --fleet with mesh\n";
    for args in [
        vec!["--json", "peers", "--fleet", "default"],
        vec!["peer-send", "--fleet", "default", "p-1", "hi"],
    ] {
        let out = d.command(&args).current_dir(ws.path()).output().unwrap();
        assert_eq!(out.status.code(), Some(1), "args {args:?}");
        assert!(out.stdout.is_empty(), "args {args:?} wrote stdout");
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            refusal,
            "args {args:?}"
        );
    }
    assert!(
        d.requests().is_empty(),
        "fleet mesh refusal must not write a request frame"
    );

    let res = mcp_exchange(
        d.runtime(),
        ws.path(),
        &["--fleet", "review"],
        &legacy_session(vec![
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_peers","arguments":{}}}),
        ]),
    );
    fn by_id(res: &[Value], id: u64) -> &Value {
        res.iter()
            .find(|r| r["id"] == id)
            .unwrap_or_else(|| panic!("expected id={id} in {res:?}"))
    }
    assert_eq!(
        tool_names(&by_id(&res, 2)["result"]["tools"]),
        vec![
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    assert_eq!(
        by_id(&res, 3)["result"]["structuredContent"]["code"],
        "mesh_unavailable"
    );
    let requests = d.requests();
    let ops: Vec<&str> = requests.iter().filter_map(|r| r["op"].as_str()).collect();
    assert_eq!(
        ops,
        vec!["agents"],
        "legacy bridge must not send mesh frames"
    );
}
