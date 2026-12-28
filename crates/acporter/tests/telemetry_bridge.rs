//! The telemetry bridge against a fixture daemon socket: the usage
//! gate before any contact, the exact typed tool list over both MCP
//! revisions, the legacy handshake grammar, pre-contact argument
//! refusals, and one scoped daemon frame per accepted call.

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead as _, BufReader, BufWriter, Write as _};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Map, Value, json};

mod support;

use support::{Daemon, MAX_FRAME, Reply, private_dir};

const MODERN_META: &str = "io.modelcontextprotocol/protocolVersion";
const CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER_INFO_META: &str = "io.modelcontextprotocol/serverInfo";
const MODERN: &str = "2026-07-28";
const LEGACY_PROTOCOL: &str = "2025-11-25";
const INSTRUCTIONS: &str = "Read-only telemetry of the local ACP broker: live snapshot, minute history with findings, and a content-free event journal. No prompts, answers, paths or handles are recorded. Omit cwd for all workspaces.";
const UNAVAILABLE_MESSAGE: &str =
    "acporter-telemetry: daemon_unavailable: the daemon socket is unreachable";

/// One scripted daemon reply: the payload under `ok`, or the static
/// code and message under `error`.
enum Scripted {
    Ok(Value),
    Error(&'static str, &'static str),
}

/// A socket serving `acporter.sock` in a private runtime directory.
/// Hello always answers with revision 1; each scripted operation pops
/// its next reply while every non-hello frame and every connection is
/// recorded, so a test can prove exactly how often the bridge called.
struct Fake {
    _dir: tempfile::TempDir,
    requests: Arc<Mutex<Vec<Value>>>,
    connections: Arc<Mutex<usize>>,
    streams: Arc<Mutex<Vec<UnixStream>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for stream in self.streams.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Fake {
    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn connections(&self) -> usize {
        *self.connections.lock().unwrap()
    }
}

fn fake_daemon(script: Vec<(&'static str, Scripted)>) -> Fake {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the fixture socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let mut queue: HashMap<String, VecDeque<Scripted>> = HashMap::new();
    for (op, reply) in script {
        queue.entry(op.to_owned()).or_default().push_back(reply);
    }
    let queue = Arc::new(Mutex::new(queue));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let connections = Arc::new(Mutex::new(0usize));
    let streams: Arc<Mutex<Vec<UnixStream>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server_requests = Arc::clone(&requests);
    let server_connections = Arc::clone(&connections);
    let server_streams = Arc::clone(&streams);
    let handle = thread::spawn(move || {
        let mut workers = Vec::new();
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    *server_connections.lock().unwrap() += 1;
                    if let Ok(cloned) = stream.try_clone() {
                        server_streams.lock().unwrap().push(cloned);
                    }
                    let queue = Arc::clone(&queue);
                    let reqs = Arc::clone(&server_requests);
                    workers.push(thread::spawn(move || serve(stream, queue, reqs)));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
        for stream in server_streams.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
        for worker in workers {
            let _ = worker.join();
        }
    });
    Fake {
        _dir: dir,
        requests,
        connections,
        streams,
        stop,
        handle: Some(handle),
    }
}

fn serve(
    stream: UnixStream,
    queue: Arc<Mutex<HashMap<String, VecDeque<Scripted>>>>,
    requests: Arc<Mutex<Vec<Value>>>,
) {
    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let Ok(frame) = serde_json::from_str::<Value>(line.trim()) else {
            break;
        };
        if frame.get("op").and_then(Value::as_str) == Some("hello") {
            let id = frame.get("id").cloned().unwrap_or(json!(0));
            let scripted = queue
                .lock()
                .unwrap()
                .get_mut("hello")
                .and_then(VecDeque::pop_front);
            let reply = match scripted {
                Some(Scripted::Error(code, message)) => {
                    json!({"id": id, "error": {"code": code, "message": message}})
                }
                Some(Scripted::Ok(value)) => json!({"id": id, "ok": value}),
                None => json!({"ok": {"revision": 1, "build": "fixture"}}),
            };
            writeln!(writer, "{reply}").expect("the hello reply is written");
            writer.flush().expect("the hello reply is flushed");
        } else {
            requests.lock().unwrap().push(frame.clone());
            let op = frame
                .get("op")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let id = frame.get("id").cloned().unwrap_or(json!(0));
            let scripted = queue
                .lock()
                .unwrap()
                .get_mut(&op)
                .and_then(VecDeque::pop_front);
            let reply = match scripted {
                Some(Scripted::Ok(value)) => json!({"id": id, "ok": value}),
                Some(Scripted::Error(code, message)) => {
                    json!({"id": id, "error": {"code": code, "message": message}})
                }
                None => json!({
                    "id": id,
                    "error": {"code": "unscripted", "message": "the fixture has no reply"},
                }),
            };
            writeln!(writer, "{reply}").expect("the fixture reply is written");
            writer.flush().expect("the fixture reply is flushed");
        }
        line.clear();
    }
}

/// One `acporter telemetry-bridge` child driven over stdio, against a
/// chosen runtime directory.
struct Bridge {
    child: Child,
    stdin: BufWriter<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

fn start_bridge(runtime: &std::path::Path) -> Bridge {
    let mut child = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg("telemetry-bridge")
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the bridge starts");
    let stdin = child.stdin.take().expect("the bridge has stdin");
    let stdout = child.stdout.take().expect("the bridge has stdout");
    Bridge {
        child,
        stdin: BufWriter::new(stdin),
        stdout: BufReader::new(stdout),
    }
}

impl Bridge {
    /// Sends one JSON-RPC request line and reads its reply; the bridge
    /// answers before it reads again.
    fn rpc(&mut self, request: &Value) -> Value {
        self.rpc_measured(request).1
    }

    /// One reply with the raw byte length of the complete encoded MCP
    /// line, so a scenario can measure the actual framing.
    fn rpc_measured(&mut self, request: &Value) -> (usize, Value) {
        writeln!(self.stdin, "{request}").expect("the request is written");
        self.stdin.flush().expect("the request is flushed");
        let mut line = String::new();
        self.stdout.read_line(&mut line).expect("the reply is read");
        let parsed = serde_json::from_str(line.trim()).expect("one JSON-RPC reply");
        (line.trim_end_matches(['\r', '\n']).len(), parsed)
    }

    /// Sends one notification, which by the protocol gets no reply.
    fn notify(&mut self, method: &str, params: &Value) {
        writeln!(
            self.stdin,
            "{}",
            json!({"jsonrpc": "2.0", "method": method, "params": params})
        )
        .expect("the notification is written");
        self.stdin.flush().expect("the notification is flushed");
    }

    fn legacy(&mut self, id: u64, method: &str, params: &Value) -> Value {
        self.rpc(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
    }

    fn modern(&mut self, method: &str, params: &Value) -> Value {
        self.rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": modern_params(params),
        }))
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn modern_params(params: &Value) -> Value {
    let mut params = params.clone();
    params["_meta"] = json!({
        MODERN_META: MODERN,
        CLIENT_CAPABILITIES: {},
    });
    params
}

/// The typed contract of the tool list: the three names in order, the
/// exact property sets with their types, read-only annotations, no
/// required fields and no extra schema members.
fn assert_typed_tool_list(tools: &Value) {
    let entries = tools.as_array().expect("the tools are an array");
    let names: Vec<&str> = entries
        .iter()
        .map(|entry| entry["name"].as_str().expect("each tool names itself"))
        .collect();
    assert_eq!(names, ["acp_telemetry", "acp_history", "acp_events"]);
    let expected: &[(&str, &[(&str, &str)])] = &[
        ("acp_telemetry", &[("cwd", "string")]),
        (
            "acp_history",
            &[
                ("cwd", "string"),
                ("source", "string"),
                ("agent", "string"),
                ("controller", "string"),
                ("from", "integer"),
                ("to", "integer"),
                ("limit", "integer"),
                ("cursor", "string"),
            ],
        ),
        (
            "acp_events",
            &[
                ("cwd", "string"),
                ("from", "integer"),
                ("to", "integer"),
                ("source", "string"),
                ("agent", "string"),
                ("controller", "string"),
                ("instance", "string"),
                ("worker", "integer"),
                ("kind", "string"),
                ("limit", "integer"),
                ("cursor", "string"),
            ],
        ),
    ];
    for (entry, (name, properties)) in entries.iter().zip(expected) {
        assert_eq!(entry["name"], json!(name), "{name}");
        assert_eq!(
            entry["annotations"],
            json!({"readOnlyHint": true}),
            "{name}"
        );
        let schema = &entry["inputSchema"];
        assert_eq!(schema["type"], json!("object"), "{name}");
        assert_eq!(schema["required"], json!([]), "{name}");
        assert_eq!(schema["additionalProperties"], json!(false), "{name}");
        let mut expected_map = Map::new();
        for (field, kind) in *properties {
            expected_map.insert((*field).to_owned(), json!({"type": kind}));
        }
        assert_eq!(
            schema["properties"],
            Value::Object(expected_map),
            "{name} property types"
        );
        assert_eq!(
            schema.as_object().unwrap().len(),
            4,
            "{name} carries no schema members beyond the contract"
        );
    }
}

/// A spawned process result with its stderr as text.
struct Run {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

fn run(args: &[&str], runtime: &std::path::Path) -> Run {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(args)
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime)
        .output()
        .expect("the binary runs");
    Run {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

#[test]
fn arguments_are_a_usage_error_before_any_contact() {
    let fake = fake_daemon(Vec::new());
    let run = run(&["telemetry-bridge", "x"], fake._dir.path());
    assert_eq!(run.code, Some(2), "stderr: {}", run.stderr);
    assert_eq!(
        run.stderr,
        "acporter: invalid arguments. Usage: acporter telemetry-bridge. See 'acporter telemetry-bridge --help'.\n"
    );
    assert!(run.stdout.is_empty());
    assert_eq!(fake.connections(), 0, "no socket was used");
}

#[test]
fn both_revisions_see_the_exact_typed_tool_list() {
    let fake = fake_daemon(Vec::new());
    let mut bridge = start_bridge(fake._dir.path());
    let legacy = bridge.legacy(
        1,
        "initialize",
        &json!({"protocolVersion": LEGACY_PROTOCOL}),
    );
    assert_eq!(legacy["result"]["protocolVersion"], json!(LEGACY_PROTOCOL));
    assert_eq!(
        legacy["result"]["serverInfo"],
        json!({"name": "acporter-telemetry", "version": env!("CARGO_PKG_VERSION")})
    );
    assert_eq!(legacy["result"]["instructions"], json!(INSTRUCTIONS));
    bridge.notify("notifications/initialized", &json!({}));
    let legacy_tools = bridge.legacy(3, "tools/list", &json!({}));
    assert_typed_tool_list(&legacy_tools["result"]["tools"]);

    let modern_tools = bridge.modern("tools/list", &json!({}));
    assert_eq!(modern_tools["result"]["resultType"], json!("complete"));
    assert_eq!(modern_tools["result"]["cacheScope"], json!("private"));
    assert_typed_tool_list(&modern_tools["result"]["tools"]);
    assert_eq!(fake.request_count(), 0, "listing never touches the daemon");
}

#[test]
fn legacy_initialize_negotiates_supported_versions() {
    let fake = fake_daemon(Vec::new());
    let mut older = start_bridge(fake._dir.path());
    let reply = older.legacy(1, "initialize", &json!({"protocolVersion": "2025-06-18"}));
    assert_eq!(reply["result"]["protocolVersion"], json!("2025-06-18"));

    let mut unknown = start_bridge(fake._dir.path());
    let reply = unknown.legacy(1, "initialize", &json!({"protocolVersion": "2024-11-05"}));
    assert_eq!(reply["result"]["protocolVersion"], json!(LEGACY_PROTOCOL));
}

#[test]
fn the_legacy_gate_follows_the_session_bridge_grammar() {
    let fake = fake_daemon(vec![(
        "analyst-snapshot",
        Scripted::Ok(json!({"scope": {"workspace": "abc"}})),
    )]);
    let mut bridge = start_bridge(fake._dir.path());
    let early = bridge.legacy(1, "tools/call", &json!({"name": "acp_telemetry"}));
    assert_eq!(early["error"]["code"], json!(-32000));
    assert_eq!(early["error"]["message"], json!("Server not initialized"));
    let ready = bridge.legacy(
        2,
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert!(
        ready["error"]["code"] == json!(-32000),
        "tools/call waits for notifications/initialized"
    );
    let initialized = bridge.legacy(
        3,
        "initialize",
        &json!({"protocolVersion": LEGACY_PROTOCOL}),
    );
    assert!(initialized.get("result").is_some());
    bridge.notify("notifications/initialized", &json!({}));
    let served = bridge.legacy(
        5,
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(
        served["result"]["structuredContent"],
        json!({"scope": {"workspace": "abc"}}),
        "the initialized notification completes the handshake"
    );
    let again = bridge.legacy(
        6,
        "initialize",
        &json!({"protocolVersion": LEGACY_PROTOCOL}),
    );
    assert_eq!(again["error"]["code"], json!(-32600));
    assert_eq!(
        again["error"]["message"],
        json!("Invalid Request: already initialized")
    );
}

#[test]
fn the_modern_guard_names_the_supported_version() {
    let fake = fake_daemon(Vec::new());
    let mut bridge = start_bridge(fake._dir.path());
    let without_caps = bridge.rpc(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {"_meta": {MODERN_META: MODERN}},
    }));
    assert_eq!(without_caps["error"]["code"], json!(-32602));
    assert_eq!(
        without_caps["error"]["message"],
        json!("_meta.io.modelcontextprotocol/clientCapabilities is required")
    );
    let wrong_version = bridge.rpc(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {"_meta": {MODERN_META: "1999-01-01", CLIENT_CAPABILITIES: {}}},
    }));
    assert_eq!(wrong_version["error"]["code"], json!(-32022));
    let discover = bridge.modern("server/discover", &json!({}));
    assert_eq!(discover["result"]["supportedVersions"], json!([MODERN]));
    assert_eq!(
        discover["result"]["_meta"][SERVER_INFO_META]["name"],
        json!("acporter-telemetry")
    );
    assert_eq!(discover["result"]["instructions"], json!(INSTRUCTIONS));
    let ping = bridge.modern("ping", &json!({}));
    assert_eq!(ping["result"], json!({"resultType": "complete"}));
    assert_eq!(fake.request_count(), 0);
}

#[test]
fn session_tools_are_refused_without_contact() {
    let fake = fake_daemon(Vec::new());
    let mut bridge = start_bridge(fake._dir.path());
    for name in ["acp_spawn", "acp_send", "acp_close"] {
        let refused = bridge.modern("tools/call", &json!({"name": name, "arguments": {}}));
        assert_eq!(refused["error"]["code"], json!(-32602), "{name}");
        assert_eq!(
            refused["error"]["message"],
            json!("the call names an unknown tool"),
            "{name}"
        );
    }
    assert_eq!(fake.request_count(), 0);
    assert_eq!(fake.connections(), 0);
}

#[test]
fn malformed_calls_are_refused_before_any_contact() {
    let fake = fake_daemon(Vec::new());
    let mut bridge = start_bridge(fake._dir.path());
    let cases = [
        json!({"name": "acp_telemetry", "arguments": {"bogus": 1}}),
        json!({"name": "acp_telemetry", "arguments": {"cwd": 5}}),
        json!({"name": "acp_telemetry", "arguments": {"cwd": ""}}),
        json!({"name": "acp_history", "arguments": {"cwd": ""}}),
        json!({"name": "acp_events", "arguments": {"cwd": ""}}),
        json!({"name": "acp_history", "arguments": {"from": 2000, "to": 1000}}),
        json!({"name": "acp_history", "arguments": {"from": "5"}}),
        json!({"name": "acp_events", "arguments": {"worker": 2}}),
        json!({"name": "acp_events", "arguments": {"worker": 0, "instance": "i"}}),
        json!({"name": "acp_events", "arguments": {"kind": "", "from": 1}}),
        json!({"name": "acp_history", "arguments": {"agent": ""}}),
        json!({"name": "acp_history", "arguments": {"cursor": "t", "from": 1}}),
        json!({"name": "acp_events", "arguments": {"cursor": "t", "limit": 5}}),
        json!({"name": "acp_events", "arguments": {"limit": 0}}),
        json!({"name": "acp_events", "arguments": {"limit": 2001}}),
        json!({"name": "acp_events", "arguments": {"from": 2000, "to": 1000}}),
        json!({"name": "acp_events", "arguments": {"from": 0}}),
    ];
    for call in cases {
        let refused = bridge.modern("tools/call", &call);
        assert_eq!(refused["error"]["code"], json!(100), "{call}");
        assert_eq!(
            refused["error"]["data"],
            json!({"code": "invalid_arguments"}),
            "{call}"
        );
    }
    assert_eq!(
        fake.request_count(),
        0,
        "no malformed call reached the daemon"
    );
    assert_eq!(fake.connections(), 0);
}

#[test]
fn a_missing_socket_reports_daemon_unavailable() {
    let dir = private_dir();
    let mut bridge = start_bridge(dir.path());
    let failed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(failed["error"]["code"], json!(100));
    assert_eq!(
        failed["error"]["data"],
        json!({"code": "daemon_unavailable"})
    );
    assert_eq!(failed["error"]["message"], json!(UNAVAILABLE_MESSAGE));
}

#[test]
fn tool_calls_map_to_one_scoped_daemon_frame() {
    let snapshot_ok = json!({"scope": {"workspace": "abc"}, "slots": {"used": 1}});
    let events_ok = json!({"events": [], "coverage": {"gaps": 0}});
    let fake = fake_daemon(vec![
        ("analyst-snapshot", Scripted::Ok(snapshot_ok.clone())),
        (
            "analyst-history",
            Scripted::Ok(json!({"rows": [], "findings": []})),
        ),
        ("events", Scripted::Ok(events_ok.clone())),
        ("events", Scripted::Ok(events_ok.clone())),
        ("events", Scripted::Ok(events_ok.clone())),
    ]);
    let mut bridge = start_bridge(fake._dir.path());

    let snapshot = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {"cwd": "/w"}}),
    );
    assert_eq!(snapshot["result"]["structuredContent"], snapshot_ok);
    assert_eq!(snapshot["result"]["resultType"], json!("complete"));
    assert_eq!(
        snapshot["result"]["content"][0]["text"],
        json!(snapshot_ok.to_string()),
        "the text is the compact JSON of the daemon ok value"
    );

    let history = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"cwd": "/w", "source": "peer", "from": 1, "to": 2, "limit": 3}}),
    );
    assert_eq!(
        history["result"]["structuredContent"],
        json!({"rows": [], "findings": []})
    );

    let events = bridge.modern(
        "tools/call",
        &json!({"name": "acp_events", "arguments": {"instance": "i", "worker": 1, "kind": "k", "from": 1000, "to": 2000, "limit": 5}}),
    );
    assert_eq!(events["result"]["structuredContent"], events_ok);

    let page = bridge.modern(
        "tools/call",
        &json!({"name": "acp_events", "arguments": {"cursor": "t1", "instance": "i", "worker": 1}}),
    );
    assert_eq!(page["result"]["structuredContent"], events_ok);

    let lookahead = bridge.modern(
        "tools/call",
        &json!({"name": "acp_events", "arguments": {"to": 5_000_000_000u64}}),
    );
    assert_eq!(lookahead["result"]["structuredContent"], events_ok);

    let requests = fake.requests();
    assert_eq!(requests.len(), 5, "one daemon frame per tool call");
    assert_eq!(requests[0]["op"], json!("analyst-snapshot"));
    assert_eq!(requests[0]["cwd"], json!("/w"));
    assert_eq!(requests[1]["op"], json!("analyst-history"));
    assert_eq!(
        requests[1],
        json!({"id": requests[1]["id"], "op": "analyst-history", "cwd": "/w", "source": "peer", "from": 1, "to": 2, "limit": 3}),
        "the history frame carries exactly the requested fields"
    );
    assert_eq!(
        requests[2],
        json!({"id": requests[2]["id"], "op": "events", "instance": "i", "worker": 1, "kind": "k", "from": 1000, "to": 2000, "limit": 5}),
    );
    assert_eq!(requests[3]["cursor"], json!("t1"));
    assert_eq!(requests[3]["instance"], json!("i"));
    assert_eq!(requests[3]["worker"], json!(1));
    assert!(
        ["from", "to", "limit"]
            .iter()
            .all(|field| requests[3].get(*field).is_none()),
        "a cursor page keeps the frozen range"
    );
    assert_eq!(
        requests[4]["from"],
        json!(5_000_000_000u64 - 3_600_000u64),
        "the default from is one hour before the explicit to"
    );
    assert_eq!(requests[4]["to"], json!(5_000_000_000u64));
    assert_eq!(fake.connections(), 1, "one persistent connection reused");
    drop(bridge);
    drop(fake);
}

#[test]
fn equal_history_bounds_and_omitted_cwd_reach_the_daemon() {
    let history_ok = json!({"rows": [], "findings": []});
    let snapshot_ok = json!({"scope": {"workspace": null, "label": "*"}});
    let fake = fake_daemon(vec![
        ("analyst-history", Scripted::Ok(history_ok.clone())),
        ("analyst-snapshot", Scripted::Ok(snapshot_ok.clone())),
    ]);
    let mut bridge = start_bridge(fake._dir.path());

    let history = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"from": 5, "to": 5}}),
    );
    assert_eq!(history["result"]["structuredContent"], history_ok);
    let snapshot = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(snapshot["result"]["structuredContent"], snapshot_ok);

    let requests = fake.requests();
    assert_eq!(requests.len(), 2, "one daemon frame per tool call");
    assert_eq!(requests[0]["op"], json!("analyst-history"));
    assert_eq!(requests[0]["from"], json!(5));
    assert_eq!(requests[0]["to"], json!(5));
    assert!(
        requests[0].get("cwd").is_none(),
        "an omitted cwd stays the global scope"
    );
    assert_eq!(requests[1]["op"], json!("analyst-snapshot"));
    assert!(
        requests[1].get("cwd").is_none(),
        "an omitted cwd stays the global scope"
    );
    assert_eq!(fake.connections(), 1);
    drop(bridge);
    drop(fake);
}

#[test]
fn unknown_workspace_refusal_uses_the_static_sentence_without_detail() {
    let fake = fake_daemon(vec![(
        "analyst-history",
        Scripted::Error("unknown_workspace", "MARK_WORKSPACE_DETAIL"),
    )]);
    let mut bridge = start_bridge(fake._dir.path());
    let failed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"cwd": "/w"}}),
    );
    assert_eq!(failed["error"]["code"], json!(100));
    assert_eq!(
        failed["error"]["data"],
        json!({"code": "unknown_workspace"})
    );
    assert_eq!(
        failed["error"]["message"],
        json!("acporter-telemetry: unknown_workspace: the workspace key is unknown to this daemon")
    );
    assert!(
        !failed.to_string().contains("MARK"),
        "daemon detail never reaches the client"
    );
    assert_eq!(fake.request_count(), 1);
    drop(bridge);
    drop(fake);
}

#[test]
fn handshake_refusals_map_through_the_shared_read_code() {
    let fake = fake_daemon(vec![
        (
            "hello",
            Scripted::Error("unknown_workspace", "MARK_HELLO_DETAIL"),
        ),
        (
            "hello",
            Scripted::Error("MARK_HELLO_CODE", "MARK_HELLO_WORDS"),
        ),
    ]);
    let mut bridge = start_bridge(fake._dir.path());

    let allowed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(allowed["error"]["code"], json!(100));
    assert_eq!(
        allowed["error"]["data"],
        json!({"code": "unknown_workspace"})
    );
    assert_eq!(
        allowed["error"]["message"],
        json!("acporter-telemetry: unknown_workspace: the workspace key is unknown to this daemon")
    );
    assert!(
        !allowed.to_string().contains("MARK"),
        "handshake detail never reaches the client"
    );

    let unknown = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(unknown["error"]["code"], json!(100));
    assert_eq!(unknown["error"]["data"], json!({"code": "daemon_error"}));
    assert_eq!(
        unknown["error"]["message"],
        json!("acporter-telemetry: daemon_error: the daemon refused the request")
    );
    assert!(
        !unknown.to_string().contains("MARK"),
        "unknown handshake detail never reaches the client"
    );
    assert_eq!(
        fake.request_count(),
        0,
        "a handshake refusal never sends a call frame"
    );
    assert_eq!(fake.connections(), 2, "each refusal is one handshake");
    drop(bridge);
    drop(fake);
}

#[test]
fn a_failed_scoped_read_is_returned_once_without_a_global_retry() {
    let fake = fake_daemon(vec![(
        "analyst-history",
        Scripted::Error(
            "invalid_workspace",
            "the daemon's own words are never echoed",
        ),
    )]);
    let mut bridge = start_bridge(fake._dir.path());
    let failed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"cwd": "/w"}}),
    );
    assert_eq!(failed["error"]["code"], json!(100));
    assert_eq!(
        failed["error"]["data"],
        json!({"code": "invalid_workspace"})
    );
    assert_eq!(
        failed["error"]["message"],
        json!("acporter-telemetry: invalid_workspace: the workspace is not served by this daemon")
    );
    assert!(
        !failed.to_string().contains("never echoed"),
        "daemon detail never reaches the client"
    );
    assert_eq!(
        fake.request_count(),
        1,
        "exactly one request, no global retry"
    );
    assert_eq!(fake.connections(), 1);
    drop(bridge);
    drop(fake);
}

/// Manager tier: the real daemon answers the private analyst tags with
/// the fail-closed projection while the legacy tags keep their shape.
#[ignore]
#[test]
fn the_real_daemon_projects_analyst_reads_fail_closed() {
    let base = private_dir();
    let ws = base.path().join("probe-parent").join("probe-ws");
    std::fs::create_dir_all(&ws).expect("the marked workspace is created");
    let path = ws.to_str().expect("the marker path is utf-8").to_owned();
    let label = format!(
        "{}/{}",
        ws.parent().unwrap().file_name().unwrap().to_str().unwrap(),
        ws.file_name().unwrap().to_str().unwrap()
    );
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let deadline = Duration::from_secs(20);

    let reply = client.call(json!({"op": "snapshot", "cwd": &path}), deadline);
    let Reply::Ok(snapshot) = reply else {
        panic!("the legacy snapshot is answered: {reply:?}");
    };
    let key = snapshot["scope"]["workspace"]
        .as_str()
        .expect("the key")
        .to_owned();
    assert_eq!(
        snapshot["scope"]["label"],
        json!(label),
        "legacy: {snapshot}"
    );

    let reply = client.call(json!({"op": "analyst-snapshot", "cwd": &path}), deadline);
    let Reply::Ok(safe) = reply else {
        panic!("the analyst snapshot is answered: {reply:?}");
    };
    let text = safe.to_string();
    assert!(!text.contains("probe-parent"), "no path label: {text}");
    assert!(!text.contains(&path), "no path: {text}");
    assert_eq!(safe["scope"]["workspace"], json!(key));
    assert_eq!(safe["scope"]["label"], json!(format!("ws-{}", &key[..8])));

    let reply = client.call(json!({"op": "analyst-history", "cwd": &path}), deadline);
    let Reply::Ok(page) = reply else {
        panic!("the analyst history is answered: {reply:?}");
    };
    let text = page.to_string();
    assert!(!text.contains("probe-parent"), "no path label: {text}");
    assert_eq!(page["workspace"]["key"], json!(key));
    assert_eq!(
        page["workspace"]["label"],
        json!(format!("ws-{}", &key[..8]))
    );

    let reply = client.call(json!({"op": "history", "cwd": &path}), deadline);
    let Reply::Ok(legacy_page) = reply else {
        panic!("the legacy history is answered: {reply:?}");
    };
    assert_eq!(legacy_page["workspace"]["label"], json!(label));

    let reply = client.call(json!({"op": "analyst-snapshot"}), deadline);
    let Reply::Ok(all) = reply else {
        panic!("the all-workspace analyst snapshot is answered: {reply:?}");
    };
    assert_eq!(all["scope"]["workspace"], Value::Null);
    assert_eq!(
        all["scope"]["label"],
        json!("*"),
        "the daemon scope keeps its sentinel: {all}"
    );
    assert!(
        all["history"]["lastError"].is_null(),
        "history health stays masked: {all}"
    );
    assert!(
        all["exporter"]["lastError"].is_null(),
        "exporter health stays masked: {all}"
    );
    for engine in all["engines"].as_array().into_iter().flatten() {
        assert!(engine["lastError"].is_null(), "engine health: {engine}");
    }

    let reply = client.call(json!({"op": "snapshot"}), deadline);
    let Reply::Ok(operator) = reply else {
        panic!("the operator snapshot is answered: {reply:?}");
    };
    assert_eq!(
        operator["scope"]["label"],
        json!("*"),
        "the operator keeps its sentinel: {operator}"
    );
}

#[test]
fn unknown_daemon_fault_codes_collapse_to_daemon_error() {
    let fake = fake_daemon(vec![
        (
            "analyst-history",
            Scripted::Error("MARK_CODE_7e2b", "the daemon's own words are never echoed"),
        ),
        (
            "events",
            Scripted::Error("MARK_second_3d9f", "more marker words"),
        ),
    ]);
    let mut bridge = start_bridge(fake._dir.path());

    let failed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"cwd": "/w"}}),
    );
    assert_eq!(failed["id"], json!(1), "the modern id is echoed");
    assert_eq!(failed["error"]["code"], json!(100));
    assert_eq!(failed["error"]["data"], json!({"code": "daemon_error"}));
    assert_eq!(
        failed["error"]["message"],
        json!("acporter-telemetry: daemon_error: the daemon refused the request")
    );

    let init = bridge.legacy(
        1,
        "initialize",
        &json!({"protocolVersion": LEGACY_PROTOCOL}),
    );
    assert!(init.get("result").is_some());
    bridge.notify("notifications/initialized", &json!({}));
    let legacy = bridge.legacy(
        7,
        "tools/call",
        &json!({"name": "acp_events", "arguments": {"from": 1000, "to": 2000}}),
    );
    assert_eq!(legacy["id"], json!(7), "the legacy id is echoed");
    assert_eq!(legacy["error"]["code"], json!(100));
    assert_eq!(legacy["error"]["data"], json!({"code": "daemon_error"}));
    assert_eq!(
        legacy["error"]["message"],
        json!("acporter-telemetry: daemon_error: the daemon refused the request")
    );

    let text = format!("{failed}{legacy}");
    assert!(
        !text.contains("MARK"),
        "no marker reaches the client: {text}"
    );
    assert_eq!(fake.request_count(), 2, "one daemon frame per tool call");
    drop(bridge);
    drop(fake);
}

#[test]
fn an_unresolvable_endpoint_ends_the_bridge() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg("telemetry-bridge")
        .env_clear()
        .stdin(Stdio::null())
        .output()
        .expect("the bridge runs");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: telemetry-bridge: daemon_unavailable\n",
        "endpoint resolution never echoes its own detail"
    );
    assert!(output.stdout.is_empty());
}

/// A modern `acp_events` chain over the fixture daemon: the continuation
/// repeats only the cursor, both pages traverse without duplication, and
/// the actual complete encoded MCP line is measured against the framing
/// bound.
#[test]
fn acp_events_pages_chain_the_cursor_within_the_framing_bound() {
    let row = |seq: u64, at_ms: u64| {
        json!({
            "seq": seq,
            "kind": "turn_started",
            "at": "2026-01-01T00:00:00.000Z",
            "atMs": at_ms,
            "instance": "c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5",
            "workspace": null,
            "source": "peer",
            "worker": 1,
            "agent": "peer",
            "controller": "omp",
            "turn": 1,
            "measure": {},
            "outcome": null,
            "tool": null,
        })
    };
    let first_rows: Vec<Value> = (0..12u64)
        .map(|index| row(100 - index, 50_000 - index * 1000))
        .collect();
    let page1 = json!({
        "v": 1,
        "workspace": null,
        "from": 1_000,
        "to": 60_000,
        "retainedFrom": 1_000,
        "events": first_rows,
        "cursor": "instance-tok1",
        "coverage": {"gaps": 0, "lost": 0},
    });
    let page2 = json!({
        "v": 1,
        "workspace": null,
        "from": 1_000,
        "to": 60_000,
        "retainedFrom": 1_000,
        "events": [row(88, 37_000)],
        "cursor": null,
        "coverage": {"gaps": 0, "lost": 0},
    });
    let fake = fake_daemon(vec![
        ("events", Scripted::Ok(page1.clone())),
        ("events", Scripted::Ok(page2.clone())),
    ]);
    let mut bridge = start_bridge(fake._dir.path());

    let (measured1, first) = bridge.rpc_measured(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": modern_params(&json!({
            "name": "acp_events",
            "arguments": {"from": 1_000, "to": 60_000, "limit": 12},
        })),
    }));
    let structured1 = first["result"]["structuredContent"].clone();
    assert_eq!(structured1["cursor"], json!("instance-tok1"));
    assert_eq!(
        structured1["events"].as_array().map(Vec::len),
        Some(12),
        "page one traverses: {structured1}"
    );

    // The complete encoded line carries the page twice, once as the
    // escaped text copy, and stays inside the framing bound.
    let compact = serde_json::to_string(&page1).expect("the page encodes");
    assert!(
        measured1 >= 2 * compact.len(),
        "the encoded line duplicates the page: {measured1} bytes vs compact {}",
        compact.len()
    );
    assert!(
        measured1 < MAX_FRAME,
        "the complete encoded MCP line fits the framing bound: {measured1} bytes"
    );

    let (measured2, second) = bridge.rpc_measured(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": modern_params(&json!({
            "name": "acp_events",
            "arguments": {"cursor": "instance-tok1"},
        })),
    }));
    let structured2 = second["result"]["structuredContent"].clone();
    assert_eq!(structured2["cursor"], Value::Null, "the chain ends");
    assert!(measured2 < MAX_FRAME, "page two fits: {measured2} bytes");

    // The continuation repeats only the cursor: the frozen window and the
    // limit travel in the token, not in the request.
    let requests = fake.requests();
    assert_eq!(requests.len(), 2, "one daemon frame per page");
    assert_eq!(requests[0]["from"], json!(1_000));
    assert_eq!(requests[0]["limit"], json!(12));
    assert_eq!(requests[1]["cursor"], json!("instance-tok1"));
    assert!(
        ["from", "to", "limit"]
            .iter()
            .all(|field| requests[1].get(*field).is_none()),
        "the continuation carries no window: {:?}",
        requests[1]
    );
    assert_eq!(
        fake.connections(),
        1,
        "one persistent connection reused across pages"
    );

    // Both pages traverse without duplication.
    let mut seqs: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    for page in [&structured1, &structured2] {
        seqs.extend(
            page["events"]
                .as_array()
                .expect("the page rows")
                .iter()
                .map(|row| row["seq"].as_u64().expect("the seq")),
        );
    }
    assert_eq!(seqs.len(), 13, "no row repeats across pages: {seqs:?}");
    drop(bridge);
    drop(fake);
}

/// An encoded id beyond the page reserve is refused with a static
/// bounded error and a null id before any dispatch, on malformed calls
/// too, and the daemon never sees the request.
#[test]
fn oversized_ids_are_refused_with_null_before_any_contact() {
    let fake = fake_daemon(vec![(
        "analyst-snapshot",
        Scripted::Ok(json!({"scope": {}})),
    )]);
    let mut bridge = start_bridge(fake._dir.path());
    let oversized = "x".repeat(600);

    let refused = bridge.rpc(&json!({
        "jsonrpc": "2.0",
        "id": oversized,
        "method": "tools/call",
        "params": modern_params(&json!({"name": "acp_telemetry", "arguments": {"cwd": "/w"}})),
    }));
    assert_eq!(
        refused["id"],
        Value::Null,
        "an oversized id is never echoed"
    );
    assert_eq!(refused["error"]["code"], json!(-32600));
    assert_eq!(
        refused["error"]["message"],
        json!("Invalid Request: the id exceeds the size limit")
    );

    let malformed = bridge.rpc(&json!({
        "jsonrpc": "1.0",
        "id": oversized,
        "method": "tools/call",
        "params": {},
    }));
    assert_eq!(
        malformed["id"],
        Value::Null,
        "a malformed reply never echoes an oversized id either"
    );
    assert_eq!(malformed["error"]["code"], json!(-32600));

    // An encoded id within the reserve still traverses and is echoed.
    let at_cap = "y".repeat(510);
    let echoed = bridge.rpc(&json!({
        "jsonrpc": "2.0",
        "id": at_cap,
        "method": "tools/call",
        "params": modern_params(&json!({"name": "acp_telemetry", "arguments": {"cwd": "/w"}})),
    }));
    assert_eq!(echoed["id"], json!(at_cap), "an at-cap id is echoed");
    assert_eq!(
        echoed["result"]["structuredContent"],
        json!({"scope": {}}),
        "the capped request dispatched"
    );
    assert_eq!(
        fake.request_count(),
        1,
        "only the at-cap request reached the daemon"
    );
    assert_eq!(fake.connections(), 1, "refusals never connect");
    drop(bridge);
    drop(fake);
}

#[test]
fn reconnects_once_on_cursor_free_disconnect_and_never_replays_cursor() {
    let dir = private_dir();
    let sock = dir.path().join("acporter.sock");
    let listener = UnixListener::bind(&sock).expect("bind");
    let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_conns = Arc::clone(&connections);
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let server_reqs = Arc::clone(&requests);
    let server = thread::spawn(move || {
        // Connection 1: answer first call, then close before second call's reply.
        let (s1, _) = listener.accept().unwrap();
        server_conns.fetch_add(1, Ordering::SeqCst);
        let mut r1 = BufReader::new(&s1);
        let mut w1 = BufWriter::new(&s1);
        let mut line = String::new();
        r1.read_line(&mut line).unwrap();
        writeln!(w1, r#"{{"ok":{{"revision":1,"build":"fixture"}}}}"#).unwrap();
        w1.flush().unwrap();
        line.clear();
        r1.read_line(&mut line).unwrap();
        let req1: Value = serde_json::from_str(line.trim()).unwrap();
        server_reqs.lock().unwrap().push(req1.clone());
        writeln!(w1, "{{\"id\":{},\"ok\":{{\"scope\":{{}}}}}}", req1["id"]).unwrap();
        w1.flush().unwrap();
        line.clear();
        if r1.read_line(&mut line).unwrap() > 0 {
            let req2: Value = serde_json::from_str(line.trim()).unwrap();
            server_reqs.lock().unwrap().push(req2);
        }
        drop(r1);
        drop(w1);
        drop(s1);

        // Connection 2: serves retry of cursor-free read, then answers fault,
        // then drops on cursor continuation (must NOT trigger connection 3).
        let (s2, _) = listener.accept().unwrap();
        server_conns.fetch_add(1, Ordering::SeqCst);
        let mut r2 = BufReader::new(&s2);
        let mut w2 = BufWriter::new(&s2);
        line.clear();
        r2.read_line(&mut line).unwrap();
        writeln!(w2, r#"{{"ok":{{"revision":1,"build":"fixture"}}}}"#).unwrap();
        w2.flush().unwrap();
        line.clear();
        r2.read_line(&mut line).unwrap();
        let req3: Value = serde_json::from_str(line.trim()).unwrap();
        server_reqs.lock().unwrap().push(req3.clone());
        writeln!(w2, "{{\"id\":{},\"ok\":{{\"scope\":{{}}}}}}", req3["id"]).unwrap();
        w2.flush().unwrap();
        line.clear();
        r2.read_line(&mut line).unwrap();
        let req4: Value = serde_json::from_str(line.trim()).unwrap();
        server_reqs.lock().unwrap().push(req4.clone());
        writeln!(
            w2,
            "{{\"id\":{},\"error\":{{\"code\":\"invalid_workspace\",\"message\":\"no\"}}}}",
            req4["id"]
        )
        .unwrap();
        w2.flush().unwrap();
        line.clear();
        if r2.read_line(&mut line).unwrap() > 0 {
            let req5: Value = serde_json::from_str(line.trim()).unwrap();
            server_reqs.lock().unwrap().push(req5);
        }
        drop(r2);
        drop(w2);
        drop(s2);

        // Connection 3: fresh independent call after lost continuation succeeds.
        let (s3, _) = listener.accept().unwrap();
        server_conns.fetch_add(1, Ordering::SeqCst);
        let mut r3 = BufReader::new(&s3);
        let mut w3 = BufWriter::new(&s3);
        line.clear();
        r3.read_line(&mut line).unwrap();
        writeln!(w3, r#"{{"ok":{{"revision":1,"build":"fixture"}}}}"#).unwrap();
        w3.flush().unwrap();
        line.clear();
        r3.read_line(&mut line).unwrap();
        let req6: Value = serde_json::from_str(line.trim()).unwrap();
        server_reqs.lock().unwrap().push(req6.clone());
        writeln!(w3, "{{\"id\":{},\"ok\":{{\"scope\":{{}}}}}}", req6["id"]).unwrap();
        w3.flush().unwrap();
    });

    let mut bridge = start_bridge(dir.path());
    let ok1 = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(ok1["result"]["structuredContent"], json!({"scope": {}}));

    let ok2 = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(ok2["result"]["structuredContent"], json!({"scope": {}}));

    let fault = bridge.modern(
        "tools/call",
        &json!({"name": "acp_history", "arguments": {"cwd": "/missing"}}),
    );
    assert_eq!(fault["error"]["data"]["code"], json!("invalid_workspace"));

    let lost_cursor = bridge.modern(
        "tools/call",
        &json!({"name": "acp_events", "arguments": {"cursor": "single-use"}}),
    );
    assert_eq!(
        lost_cursor["error"]["data"]["code"],
        json!("daemon_unavailable")
    );

    let ok3 = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(ok3["result"]["structuredContent"], json!({"scope": {}}));

    drop(bridge);
    server.join().unwrap();
    assert_eq!(connections.load(Ordering::SeqCst), 3);
    let reqs = requests.lock().unwrap();
    assert_eq!(
        reqs.iter().filter(|r| r.get("cursor").is_some()).count(),
        1,
        "cursor continuation must never replay: {reqs:?}"
    );
}

#[test]
fn second_consecutive_disconnect_fails_without_third_attempt() {
    let dir = private_dir();
    let sock = dir.path().join("acporter.sock");
    let listener = UnixListener::bind(&sock).expect("bind");
    let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_conns = Arc::clone(&connections);
    let server = thread::spawn(move || {
        for _ in 0..2 {
            let (stream, _) = listener.accept().unwrap();
            server_conns.fetch_add(1, Ordering::SeqCst);
            let mut reader = BufReader::new(&stream);
            let mut writer = BufWriter::new(&stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            writeln!(writer, r#"{{"ok":{{"revision":1,"build":"fixture"}}}}"#).unwrap();
            writer.flush().unwrap();
            line.clear();
            let _ = reader.read_line(&mut line);
        }
    });

    let mut bridge = start_bridge(dir.path());
    let failed = bridge.modern(
        "tools/call",
        &json!({"name": "acp_telemetry", "arguments": {}}),
    );
    assert_eq!(failed["error"]["data"]["code"], json!("daemon_unavailable"));

    drop(bridge);
    server.join().unwrap();
    assert_eq!(
        connections.load(Ordering::SeqCst),
        2,
        "cursor-free call retries once and stops after second disconnect"
    );
}
