//! Ignored smoke tests against the real installed OMP 19.8.14 binary.
//! All processes run inside disposable temp HOME, OMP_DAEMON_DIR, XDG_* and
//! workspace directories with credentials removed.

mod support;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::{Daemon, private_dir};

struct OmpSandbox {
    _root: tempfile::TempDir,
    home: PathBuf,
    daemon_dir: PathBuf,
    xdg_config: PathBuf,
    xdg_state: PathBuf,
    xdg_runtime: PathBuf,
    workspace: PathBuf,
    sessions: Vec<Child>,
    daemon_pid: Option<u32>,
}

impl OmpSandbox {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("temp sandbox");
        let base = root.path();
        let home = base.join("home");
        let daemon_dir = base.join("omp-daemon");
        let xdg_config = base.join("config");
        let xdg_state = base.join("state");
        let xdg_runtime = base.join("run");
        let workspace = base.join("ws");
        for dir in [
            &home,
            &daemon_dir,
            &xdg_config,
            &xdg_state,
            &xdg_runtime,
            &workspace,
        ] {
            fs::create_dir_all(dir).expect("sandbox dir");
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
        Self {
            _root: root,
            home,
            daemon_dir,
            xdg_config,
            xdg_state,
            xdg_runtime,
            workspace,
            sessions: Vec::new(),
            daemon_pid: None,
        }
    }

    fn spawn_rpc(&mut self, extra_args: &[&str]) -> u32 {
        let mut cmd = Command::new("omp");
        cmd.args(["--mode", "rpc", "--no-session"])
            .args(extra_args)
            .current_dir(&self.workspace)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").expect("PATH"))
            .env("LANG", "C")
            .env("HOME", &self.home)
            .env("OMP_DAEMON_DIR", &self.daemon_dir)
            .env("XDG_CONFIG_HOME", &self.xdg_config)
            .env("XDG_STATE_HOME", &self.xdg_state)
            .env("XDG_RUNTIME_DIR", &self.xdg_runtime)
            .env(
                "TMPDIR",
                std::env::var_os("TMPDIR").unwrap_or_else(|| "/tmp".into()),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let child = cmd.spawn().expect("omp --mode rpc starts");
        let pid = child.id();
        self.sessions.push(child);
        pid
    }

    fn wait_for_socket(&mut self, timeout: Duration) -> (PathBuf, PathBuf) {
        let sock = self.daemon_dir.join("daemon.sock");
        let token = self.daemon_dir.join("token");
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if sock.exists() && token.exists() {
                return (sock, token);
            }
            thread::sleep(Duration::from_millis(50));
        }
        let mut diag = String::new();
        for (i, child) in self.sessions.iter_mut().enumerate() {
            let status = child.try_wait().ok().flatten();
            let mut err = String::new();
            if status.is_some()
                && let Some(mut s) = child.stderr.take()
            {
                let _ = s.read_to_string(&mut err);
            }
            diag.push_str(&format!(" session[{i}] status={status:?} stderr={err:?}"));
        }
        panic!(
            "isolated OMP daemon socket did not appear at {}:{diag}",
            sock.display()
        );
    }

    fn record_daemon_pid(&mut self, pid: u32) {
        if pid > 1 {
            self.daemon_pid = Some(pid);
        }
    }

    fn shutdown_and_verify_clean(&mut self) {
        for mut child in self.sessions.drain(..) {
            drop(child.stdin.take());
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(pid) = self.daemon_pid.take() {
            let pid_i32 = pid as libc::pid_t;
            let _ = unsafe { libc::kill(pid_i32, libc::SIGTERM) };
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                let alive = unsafe { libc::kill(pid_i32, 0) } == 0;
                if !alive {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            if unsafe { libc::kill(pid_i32, 0) } == 0 {
                let _ = unsafe { libc::kill(pid_i32, libc::SIGKILL) };
                thread::sleep(Duration::from_millis(200));
            }
            assert_ne!(
                unsafe { libc::kill(pid_i32, 0) },
                0,
                "isolated OMP daemon pid {pid} still alive after cleanup"
            );
        }
    }
}

impl Drop for OmpSandbox {
    fn drop(&mut self) {
        for mut child in self.sessions.drain(..) {
            drop(child.stdin.take());
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(pid) = self.daemon_pid.take() {
            let pid_i32 = pid as libc::pid_t;
            let _ = unsafe { libc::kill(pid_i32, libc::SIGTERM) };
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                if unsafe { libc::kill(pid_i32, 0) } != 0 {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            if unsafe { libc::kill(pid_i32, 0) } == 0 {
                let _ = unsafe { libc::kill(pid_i32, libc::SIGKILL) };
            }
        }
    }
}

fn omp_hello(stream: &mut UnixStream, reader: &mut BufReader<UnixStream>, token: &str) -> Value {
    let exe = std::env::current_exe()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let frame = json!({
        "v": 1,
        "token": token,
        "client": {
            "pid": std::process::id(),
            "build": "smoke",
            "exe": [exe],
        }
    });
    writeln!(stream, "{frame}").unwrap();
    stream.flush().unwrap();
    let mut line = String::new();
    reader.read_line(&mut line).expect("welcome line");
    serde_json::from_str(line.trim()).expect("welcome json")
}

#[test]
#[ignore]
fn omp_mesh_raw_join_smoke() {
    let mut sandbox = OmpSandbox::new();
    let agent_dir = sandbox.home.join(".omp/agent");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("models.yml"),
        "providers:\n  local-smoke:\n    baseUrl: http://127.0.0.1:9/v1\n    api: openai-completions\n    apiKey: dummy-local\n    models:\n      - id: smoke-1\n        name: Smoke 1\n        reasoning: false\n        input: [text]\n        contextWindow: 32000\n        maxTokens: 1024\n",
    )
    .unwrap();
    let pid1 = sandbox.spawn_rpc(&["--model", "local-smoke/smoke-1"]);
    let pid2 = sandbox.spawn_rpc(&["--model", "local-smoke/smoke-1"]);
    let (sock, token_path) = sandbox.wait_for_socket(Duration::from_secs(20));
    let token = fs::read_to_string(&token_path).unwrap().trim().to_owned();

    let mut ctrl = UnixStream::connect(&sock).expect("connect control");
    ctrl.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut ctrl_reader = BufReader::new(ctrl.try_clone().unwrap());
    let welcome = omp_hello(&mut ctrl, &mut ctrl_reader, &token);
    assert_eq!(welcome["v"], 1, "welcome: {welcome}");
    assert_eq!(welcome["caps"]["agents"], 3, "welcome: {welcome}");
    let daemon_pid = welcome["daemon"]["pid"].as_u64().expect("daemon pid") as u32;
    sandbox.record_daemon_pid(daemon_pid);

    writeln!(
        ctrl,
        "{}",
        json!({"id":"1","op":"open","kind":"agents","scope":{"kind":"global"},"key":"room","label":"agent mesh"})
    )
    .unwrap();
    let mut line = String::new();
    ctrl_reader.read_line(&mut line).unwrap();
    let opened: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(opened["ok"], true, "open: {opened}");
    let unit_id = opened["result"]["unit"]["id"].as_str().unwrap().to_owned();

    let mut room = UnixStream::connect(&sock).expect("connect room");
    room.set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let mut room_reader = BufReader::new(room.try_clone().unwrap());
    let _ = omp_hello(&mut room, &mut room_reader, &token);
    writeln!(room, "{}", json!({"id":"2","op":"attach","unit":unit_id})).unwrap();
    line.clear();
    room_reader.read_line(&mut line).unwrap();
    let attached: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(attached["ok"], true, "attach: {attached}");

    writeln!(
        room,
        "{}",
        json!({
            "t": "state",
            "state": {
                "project": "/",
                "sessionFile": null,
                "status": "idle",
                "agents": [],
                "title": "acporter-smoke"
            }
        })
    )
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut seen = std::collections::BTreeSet::new();
    while Instant::now() < deadline && !(seen.contains(&pid1) && seen.contains(&pid2)) {
        line.clear();
        if room_reader.read_line(&mut line).unwrap_or(0) == 0 {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        match msg.get("t").and_then(Value::as_str) {
            Some("roster") => {
                if let Some(peers) = msg.get("peers").and_then(Value::as_array) {
                    for p in peers {
                        if let Some(pid) = p.get("pid").and_then(Value::as_u64) {
                            seen.insert(pid as u32);
                        }
                    }
                }
            }
            Some("peer") => {
                if let Some(pid) = msg.pointer("/peer/pid").and_then(Value::as_u64) {
                    seen.insert(pid as u32);
                }
            }
            _ => {}
        }
    }
    assert!(
        seen.contains(&pid1) && seen.contains(&pid2),
        "expected both RPC peers ({pid1}, {pid2}) in roster, saw {seen:?}"
    );

    writeln!(
        room,
        "{}",
        json!({
            "t": "send",
            "id": "smoke-send-1",
            "toPid": pid1,
            "to": "Main",
            "from": "r-smoke0001",
            "body": "raw smoke ping"
        })
    )
    .unwrap();

    let mut receipt = None;
    let r_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < r_deadline {
        line.clear();
        if room_reader.read_line(&mut line).unwrap_or(0) == 0 {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if msg.get("t").and_then(Value::as_str) == Some("receipt")
            && msg.get("id").and_then(Value::as_str) == Some("smoke-send-1")
        {
            receipt = Some(msg);
            break;
        }
    }
    let receipt = receipt.expect("raw send receipt arrived");
    let outcome = receipt["receipt"]["outcome"].as_str().unwrap_or("");
    assert!(
        matches!(outcome, "injected" | "woken" | "revived"),
        "unexpected receipt: {receipt}"
    );

    drop(room_reader);
    drop(room);
    drop(ctrl_reader);
    drop(ctrl);
    sandbox.shutdown_and_verify_clean();
}

/// Minimal local OpenAI-compatible SSE server: when an incoming prompt
/// mentions `agent://<pid>/r-<hex>`, it emits one `write` tool call to
/// send the correlated reply back to acporter; on the next turn it finishes.
fn start_mock_provider() -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback provider");
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        while !stop_flag.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let req = read_http_request(&mut stream);
            let req_line = req.lines().next().unwrap_or("");
            if req_line.starts_with("GET /v1/models") {
                let body = r#"{"object":"list","data":[{"id":"smoke-1","object":"model"}]}"#;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
                continue;
            }
            let body = req.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
            let json_body: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            let messages = json_body.get("messages").and_then(Value::as_array);
            let last_role = messages
                .and_then(|ms| ms.last())
                .and_then(|m| m.get("role"))
                .and_then(Value::as_str);
            let reply_target = if last_role == Some("tool") {
                None
            } else {
                messages
                    .and_then(|ms| {
                        ms.iter()
                            .rev()
                            .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
                    })
                    .and_then(|m| extract_agent_reply_uri(&m["content"].to_string()))
            };
            let sse = if let Some(uri) = reply_target {
                let args = serde_json::to_string(&json!({
                    "path": uri,
                    "content": "smoke-correlated-reply",
                }))
                .unwrap();
                let chunk1 = json!({
                    "id": "chatcmpl-smoke-1",
                    "object": "chat.completion.chunk",
                    "created": 1_760_000_000,
                    "model": "smoke-1",
                    "choices": [{
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "tool_calls": [{
                                "index": 0,
                                "id": "call_smoke_reply",
                                "type": "function",
                                "function": { "name": "write", "arguments": args }
                            }]
                        },
                        "finish_reason": null
                    }]
                });
                let chunk2 = json!({
                    "id": "chatcmpl-smoke-1",
                    "object": "chat.completion.chunk",
                    "created": 1_760_000_000,
                    "model": "smoke-1",
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": "tool_calls"
                    }]
                });
                format!("data: {chunk1}\n\ndata: {chunk2}\n\ndata: [DONE]\n\n")
            } else {
                let chunk1 = json!({
                    "id": "chatcmpl-smoke-2",
                    "object": "chat.completion.chunk",
                    "created": 1_760_000_000,
                    "model": "smoke-1",
                    "choices": [{
                        "index": 0,
                        "delta": { "role": "assistant", "content": "done" },
                        "finish_reason": null
                    }]
                });
                let chunk2 = json!({
                    "id": "chatcmpl-smoke-2",
                    "object": "chat.completion.chunk",
                    "created": 1_760_000_000,
                    "model": "smoke-1",
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": "stop"
                    }]
                });
                format!("data: {chunk1}\n\ndata: {chunk2}\n\ndata: [DONE]\n\n")
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse.len(),
                sse
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}/v1"), stop, handle)
}

fn read_http_request(stream: &mut std::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut content_len = None;
    let mut header_end = None;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let headers = String::from_utf8_lossy(&buf[..pos]);
                    for line in headers.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse::<usize>().ok();
                        }
                    }
                }
                if let (Some(hend), Some(clen)) = (header_end, content_len)
                    && buf.len() >= hend + clen
                {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn extract_agent_reply_uri(text: &str) -> Option<String> {
    let mut search = text;
    while let Some(pos) = search.find("agent://") {
        let candidate = &search[pos + "agent://".len()..];
        let end = candidate
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '/' | '-' | '_' | '.')))
            .unwrap_or(candidate.len());
        let path = &candidate[..end];
        if path.contains("/r-") {
            return Some(format!("agent://{path}"));
        }
        search = &search[pos + "agent://".len()..];
    }
    None
}

#[test]
#[ignore]
fn omp_mesh_cli_smoke() {
    let (base_url, stop_provider, provider_thread) = start_mock_provider();
    let mut sandbox = OmpSandbox::new();
    let agent_dir = sandbox.home.join(".omp/agent");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("models.yml"),
        format!(
            "providers:\n  local-smoke:\n    baseUrl: {base_url}\n    api: openai-completions\n    apiKey: dummy-local\n    models:\n      - id: smoke-1\n        name: Smoke 1\n        reasoning: false\n        input: [text]\n        contextWindow: 32000\n        maxTokens: 1024\n"
        ),
    )
    .unwrap();

    let _pid1 = sandbox.spawn_rpc(&["--model", "local-smoke/smoke-1"]);
    let _pid2 = sandbox.spawn_rpc(&["--model", "local-smoke/smoke-1"]);
    let (sock, token_path) = sandbox.wait_for_socket(Duration::from_secs(20));

    let token = fs::read_to_string(&token_path).unwrap().trim().to_owned();
    let mut probe = UnixStream::connect(&sock).unwrap();
    probe
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut probe_reader = BufReader::new(probe.try_clone().unwrap());
    let welcome = omp_hello(&mut probe, &mut probe_reader, &token);
    sandbox.record_daemon_pid(welcome["daemon"]["pid"].as_u64().unwrap() as u32);
    drop(probe_reader);
    drop(probe);

    let rt = private_dir();
    let cfg = format!(
        "\n[backends.omp-mesh]\nenabled = true\ndir = {:?}\n",
        sandbox.daemon_dir
    );
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(rt.path()), &cfg);
    daemon.await_ready();

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut peer_refs = Vec::new();
    while Instant::now() < deadline {
        let out = daemon
            .command(&["--json", "peers"])
            .current_dir(&sandbox.workspace)
            .output()
            .expect("acporter peers runs");
        if out.status.success()
            && let Ok(val) = serde_json::from_slice::<Value>(&out.stdout)
            && let Some(peers) = val.get("peers").and_then(Value::as_array)
            && peers.len() >= 2
        {
            peer_refs = peers
                .iter()
                .filter_map(|p| p["peer"].as_str().map(str::to_owned))
                .collect();
            if peer_refs.len() >= 2 {
                break;
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    assert!(
        peer_refs.len() >= 2,
        "both OMP peers discovered with opaque refs"
    );
    let ping_target = &peer_refs[1];
    let target = &peer_refs[0];

    let ping = daemon
        .command(&[
            "--json",
            "peer-send",
            "--wait",
            "0",
            ping_target,
            "smoke ping",
        ])
        .current_dir(&sandbox.workspace)
        .output()
        .expect("peer-send --wait 0");
    assert_eq!(
        ping.status.code(),
        Some(0),
        "ping stderr: {}",
        String::from_utf8_lossy(&ping.stderr)
    );
    let ping_json: Value = serde_json::from_slice(&ping.stdout).unwrap();
    assert_eq!(ping_json["outcome"], "no_reply");
    assert_eq!(ping_json["reason"], "not_requested");

    let reply = daemon
        .command(&[
            "--json",
            "peer-send",
            "--wait",
            "30",
            &target,
            "reply with smoke-correlated-reply",
        ])
        .current_dir(&sandbox.workspace)
        .output()
        .expect("peer-send --wait 30");
    assert_eq!(
        reply.status.code(),
        Some(0),
        "reply stdout={} stderr={}",
        String::from_utf8_lossy(&reply.stdout),
        String::from_utf8_lossy(&reply.stderr)
    );
    let reply_json: Value = serde_json::from_slice(&reply.stdout).unwrap();
    assert_eq!(reply_json["outcome"], "replied", "reply: {reply_json}");
    assert_eq!(reply_json["reply"], "smoke-correlated-reply");
    assert_eq!(reply_json["truncated"], false);

    let _ = daemon.terminate();
    stop_provider.store(true, Ordering::Release);
    let _ = provider_thread.join();
    sandbox.shutdown_and_verify_clean();
}
