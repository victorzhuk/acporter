//! MCP bridge scenarios: the legacy handshake and tool calls, the modern
//! per-request protocol, elicitation, continuations, cancellation and
//! disconnect cleanup. Tests that need a user manager run serially
//! behind the disposable manager wrapper.

mod support;

use std::{
    collections::VecDeque,
    fs,
    io::{BufRead as _, BufReader, ErrorKind, Read as _, Write as _},
    os::unix::net::{UnixListener, UnixStream},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use support::{Daemon, Reply, private_dir, status_of, wait_until};

const AWAIT: Duration = Duration::from_secs(30);
const PROTOCOL: &str = "2025-11-25";
const MODERN: &str = "2026-07-28";

/// Manager-tier scenarios assert their prerequisites instead of skipping.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

/// One `acporter stdio-bridge` process over piped stdio; inbound messages queue in
/// arrival order so tests can pull responses by id and requests by method.
struct Bridge {
    child: Mutex<Child>,
    stdin: Mutex<Option<ChildStdin>>,
    inbox: Arc<Mutex<VecDeque<Value>>>,
    stderr: Arc<Mutex<String>>,
}

impl Bridge {
    fn start(daemon: &Daemon, workspace: &Path) -> Bridge {
        Bridge::start_in(daemon, workspace, &[])
    }

    /// A bridge with launch arguments, such as `--fleet review`, beside
    /// its daemon.
    fn start_in(daemon: &Daemon, workspace: &Path, args: &[&str]) -> Bridge {
        Bridge::start_flags(daemon.command(&["stdio-bridge"]), workspace, args)
    }

    /// A bridge whose daemon socket lives in `runtime`: the legacy-shape
    /// scenarios point `XDG_RUNTIME_DIR` at their own listener.
    fn start_on(daemon: &Daemon, runtime: &Path, workspace: &Path) -> Bridge {
        Bridge::start_on_in(daemon, runtime, workspace, &[])
    }

    /// A runtime-pinned bridge with launch arguments.
    fn start_on_in(daemon: &Daemon, runtime: &Path, workspace: &Path, args: &[&str]) -> Bridge {
        let mut command = daemon.command(&["stdio-bridge"]);
        command.env("XDG_RUNTIME_DIR", runtime);
        Bridge::start_flags(command, workspace, args)
    }

    fn start_flags(mut command: Command, workspace: &Path, args: &[&str]) -> Bridge {
        command.args(args);
        command.current_dir(workspace);
        Bridge::spawn_process(command)
    }

    /// A bridge whose workspace the shell removes before it execs the
    /// bridge, so the startup read of the working directory fails on
    /// every run.
    fn start_in_removed(daemon: &Daemon, workspace: &Path) -> Bridge {
        let command = daemon.command(&["stdio-bridge"]);
        let mut sh = Command::new("sh");
        sh.args(["-c", "rmdir -- \"$1\" || exit 97; shift; exec \"$@\"", "sh"]);
        sh.arg(workspace);
        sh.arg(command.get_program());
        sh.args(command.get_args());
        for (key, value) in command.get_envs() {
            match value {
                Some(value) => sh.env(key, value),
                None => sh.env_remove(key),
            };
        }
        Bridge::start_flags(sh, workspace, &[])
    }

    fn spawn_process(mut command: Command) -> Bridge {
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("the bridge process starts");
        let stdin = child.stdin.take().expect("bridge stdin is piped");
        let stdout = child.stdout.take().expect("bridge stdout is piped");
        let stderr = child.stderr.take().expect("bridge stderr is piped");
        let inbox = Arc::new(Mutex::new(VecDeque::new()));
        let sink = Arc::clone(&inbox);
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if let Ok(message) = serde_json::from_str::<Value>(line.trim()) {
                            sink.lock().expect("the inbox lock").push_back(message);
                        }
                    }
                }
            }
        });
        let log = Arc::new(Mutex::new(String::new()));
        let errors = Arc::clone(&log);
        thread::spawn(move || {
            let mut pipe = stderr;
            let mut chunk = [0u8; 4096];
            while let Ok(read) = pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                if let Ok(mut text) = errors.lock() {
                    text.push_str(&String::from_utf8_lossy(&chunk[..read]));
                }
            }
        });
        Bridge {
            child: Mutex::new(child),
            stdin: Mutex::new(Some(stdin)),
            inbox,
            stderr: log,
        }
    }

    fn send(&self, message: &Value) {
        self.send_raw(&format!("{message}"));
    }

    fn send_raw(&self, line: &str) {
        let mut guard = self.stdin.lock().expect("the stdin lock");
        let Some(stdin) = guard.as_mut() else {
            panic!("the bridge stdin is already closed");
        };
        stdin
            .write_all(format!("{line}\n").as_bytes())
            .and_then(|()| stdin.flush())
            .expect("the bridge accepts input");
    }

    fn request(&self, id: &str, method: &str, params: Value) -> Value {
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        self.wait_response(id, AWAIT)
    }

    fn wait_response(&self, id: &str, timeout: Duration) -> Value {
        self.wait_message(timeout, |message| is_response_for(message, id))
    }

    fn wait_elicitation(&self, timeout: Duration) -> Value {
        self.wait_message(timeout, |message| {
            message.get("method").and_then(Value::as_str) == Some("elicitation/create")
        })
    }

    /// Removes and returns the first message matching `want`, polling
    /// until the timeout passes.
    fn wait_message(&self, timeout: Duration, mut want: impl FnMut(&Value) -> bool) -> Value {
        let end = Instant::now() + timeout;
        loop {
            {
                let mut inbox = self.inbox.lock().expect("the inbox lock");
                if let Some(index) = inbox.iter().position(&mut want) {
                    return inbox.remove(index).expect("the position is live");
                }
            }
            if Instant::now() >= end {
                panic!("no matching message within {timeout:?}: {}", self.dump());
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Asserts for `duration` that no response for this id shows up: the
    /// shape a cancelled call must keep.
    fn assert_silent_for(&self, id: &str, duration: Duration) {
        let end = Instant::now() + duration;
        while Instant::now() < end {
            let found = self
                .inbox
                .lock()
                .expect("the inbox lock")
                .iter()
                .any(|message| is_response_for(message, id));
            assert!(
                !found,
                "the cancelled call {id} produced a response: {}",
                self.dump()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// A snapshot of the inbound queue in arrival order.
    fn messages(&self) -> Vec<Value> {
        self.inbox
            .lock()
            .expect("the inbox lock")
            .iter()
            .cloned()
            .collect()
    }

    fn close_stdin(&self) {
        *self.stdin.lock().expect("the stdin lock") = None;
    }

    fn wait_exit(&self, deadline: Duration) -> i32 {
        let end = Instant::now() + deadline;
        loop {
            {
                let mut child = self.child.lock().expect("the child lock");
                if let Some(status) = child.try_wait().expect("the bridge is polled") {
                    return status
                        .code()
                        .unwrap_or_else(|| -status.signal().unwrap_or(0));
                }
            }
            if Instant::now() >= end {
                panic!(
                    "the bridge did not exit within {deadline:?}: {}",
                    self.dump()
                );
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn dump(&self) -> String {
        format!(
            "stderr: {}\ninbox: {:?}",
            self.stderr.lock().expect("the stderr lock"),
            self.messages()
        )
    }
}

fn is_response_for(message: &Value, id: &str) -> bool {
    message.get("method").is_none()
        && message.get("id").and_then(Value::as_str) == Some(id)
        && (message.get("result").is_some() || message.get("error").is_some())
}

fn modern_meta(elicitation: bool) -> Value {
    let mut caps = json!({});
    if elicitation {
        caps["elicitation"] = json!({});
    }
    json!({
        "io.modelcontextprotocol/protocolVersion": MODERN,
        "io.modelcontextprotocol/clientCapabilities": caps,
    })
}

fn call(name: &str, arguments: Value, meta: Value) -> Value {
    json!({"name": name, "arguments": arguments, "_meta": meta})
}

fn is_handle(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|handle| handle.len() == 64 && handle.chars().all(|c| c.is_ascii_hexdigit()))
}

/// How many state directories carry this exact file content.
fn state_count(daemon: &Daemon, suffix: &str, text: &str) -> usize {
    daemon
        .state_dirs()
        .into_iter()
        .filter(|dir| {
            fs::read_to_string(daemon.runtime.join("acporter").join(dir).join(suffix))
                .map(|content| content == text)
                .unwrap_or(false)
        })
        .count()
}

/// Every line of this log across all state directories, sorted.
fn log_lines(daemon: &Daemon, suffix: &str) -> Vec<String> {
    let mut lines: Vec<String> = daemon
        .state_dirs()
        .into_iter()
        .flat_map(|dir| {
            fs::read_to_string(daemon.runtime.join("acporter").join(dir).join(suffix))
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .collect();
    lines.sort();
    lines
}

fn answer_elicitation(bridge: &Bridge, message: &Value, answer: Value) {
    let id = message["id"].as_str().expect("the elicitation id");
    bridge.send(&json!({"jsonrpc": "2.0", "id": id, "result": answer}));
}

fn progress_count(bridge: &Bridge, token: &str) -> usize {
    bridge
        .messages()
        .iter()
        .filter(|message| {
            message.get("method").and_then(Value::as_str) == Some("notifications/progress")
                && message["params"]["progressToken"].as_str() == Some(token)
        })
        .count()
}

#[ignore]
#[test]
fn legacy_handshake_lists_tools_and_calls() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let init = bridge.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
    assert_eq!(init["result"]["capabilities"]["tools"], json!({}));
    assert_eq!(init["result"]["serverInfo"]["name"], "acporter");
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let listed = bridge.request("l", "tools/list", json!({}));
    let tools = listed["result"]["tools"]
        .as_array()
        .expect("the tools array");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("the name"))
        .collect();
    assert_eq!(
        names,
        [
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    for tool in tools {
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    }

    let status = bridge.request("s", "tools/call", call("acp_status", json!({}), json!({})));
    assert_eq!(status["result"]["isError"], false);
    assert_eq!(status["result"]["content"][0]["text"], "{\"sessions\":[]}");
    assert_eq!(
        status["result"]["structuredContent"],
        json!({"sessions": []})
    );

    let spawn = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            json!({}),
        ),
    );
    assert_eq!(spawn["result"]["isError"], false);
    let spawned = &spawn["result"]["structuredContent"];
    assert_eq!(spawned["answer"], "hello world");
    assert_eq!(spawned["stopReason"], "end_turn");
    assert!(is_handle(&spawned["handle"]), "{spawned}");
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let sent = bridge.request(
        "s2",
        "tools/call",
        call(
            "acp_send",
            json!({"handle": handle, "prompt": "reply hi"}),
            json!({}),
        ),
    );
    assert_eq!(sent["result"]["structuredContent"]["answer"], "hi");
    assert_eq!(
        sent["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );

    let closed = bridge.request(
        "c",
        "tools/call",
        call("acp_close", json!({"handle": handle}), json!({})),
    );
    assert_eq!(closed["result"]["isError"], false);
    assert_eq!(closed["result"]["structuredContent"], json!({}));
}

#[ignore]
#[test]
fn turn_telemetry_travels_in_both_result_forms() {
    require_prerequisites();
    let usage = r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100, "cost": {"amount": 1.5, "currency": "USD"}}]"#;
    let daemon = Daemon::start(&["ACP_PEER_USAGE"], &[("ACP_PEER_USAGE", usage)], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());
    bridge.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let both_forms = |result: &Value, what: &str| {
        assert_eq!(result["isError"], false, "{what}");
        let text = result["content"][0]["text"]
            .as_str()
            .expect("the text copy");
        let parsed: Value = serde_json::from_str(text).expect("the text copy parses");
        assert_eq!(parsed, result["structuredContent"], "{what}");
    };

    let spawn = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "usage"}),
            json!({}),
        ),
    );
    both_forms(&spawn["result"], "spawn");
    let spawned = &spawn["result"]["structuredContent"];
    let telemetry = &spawned["turnTelemetry"];
    assert!(telemetry["spawnMs"].is_u64(), "{spawned}");
    assert_eq!(telemetry["usageSource"], json!("acp_context"), "{spawned}");
    assert_eq!(
        telemetry["usage"],
        json!({"contextUsed": 10, "contextSize": 100, "cost": {"amount": 1.5, "currency": "USD"}})
    );
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let sent = bridge.request(
        "s",
        "tools/call",
        call(
            "acp_send",
            json!({"handle": handle, "prompt": "usage"}),
            json!({}),
        ),
    );
    both_forms(&sent["result"], "send");
    let warm = &sent["result"]["structuredContent"]["turnTelemetry"];
    assert_eq!(warm["spawnMs"], Value::Null, "{sent}");
    assert_eq!(warm["usageSource"], json!("acp_context"));

    let listed = bridge.request("l", "tools/call", call("acp_status", json!({}), json!({})));
    both_forms(&listed["result"], "status");
    let rows = listed["result"]["structuredContent"]["sessions"]
        .as_array()
        .expect("the session rows");
    assert_eq!(rows.len(), 1, "{listed}");
    assert!(
        rows[0].get("turnTelemetry").is_none(),
        "a list row stays bare: {}",
        rows[0]
    );

    let handled = bridge.request(
        "h",
        "tools/call",
        call("acp_status", json!({"handle": handle}), json!({})),
    );
    both_forms(&handled["result"], "handled status");
    assert_eq!(
        handled["result"]["structuredContent"]["sessions"][0]["turnTelemetry"],
        sent["result"]["structuredContent"]["turnTelemetry"],
        "the handled status keeps the last completed turn"
    );

    let closed = bridge.request(
        "c",
        "tools/call",
        call("acp_close", json!({"handle": handle}), json!({})),
    );
    assert_eq!(closed["result"]["isError"], false);
    assert_eq!(closed["result"]["structuredContent"], json!({}));
}

#[ignore]
#[test]
fn legacy_role_spawn_delivers_the_role_and_refuses_an_empty_one() {
    require_prerequisites();
    let daemon = Daemon::start(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "z-architect,standard")],
        &[],
    );
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let init = bridge.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let spawn = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify", "role": "z-architect"}),
            json!({}),
        ),
    );
    assert_eq!(spawn["result"]["isError"], false);
    let spawned = &spawn["result"]["structuredContent"];
    assert_eq!(spawned["answer"], "hello worldconfig:role=z-architect;");
    assert_eq!(spawned["stopReason"], "end_turn");
    assert!(is_handle(&spawned["handle"]), "{spawned}");

    let prompts = log_lines(&daemon, "prompts.log");
    assert_eq!(
        prompts.len(),
        1,
        "the role spawn prompts exactly once: {prompts:?}"
    );
    assert!(
        prompts[0].ends_with(" 1"),
        "the prompt follows the selection: {prompts:?}"
    );

    let refused = bridge.request(
        "r",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify", "role": ""}),
            json!({}),
        ),
    );
    assert_eq!(refused["result"]["isError"], true);
    assert_eq!(
        refused["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );
    assert_eq!(
        refused["result"]["structuredContent"]["message"],
        "acp_spawn: `role` must be a non-empty string"
    );
}

#[ignore]
#[test]
fn protocol_errors_match_the_revision() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let early = bridge.request("early", "tools/list", json!({}));
    assert_eq!(early["error"]["code"], -32000);
    assert_eq!(early["error"]["message"], "Server not initialized");

    bridge.send_raw("{not json");
    let parse = bridge.wait_message(AWAIT, |message| {
        message
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64)
            == Some(-32700)
    });
    assert_eq!(parse["id"], Value::Null);

    bridge.send_raw("[1]");
    let array = bridge.wait_message(AWAIT, |message| {
        message
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64)
            == Some(-32600)
    });
    assert_eq!(array["id"], Value::Null);

    bridge.send_raw("{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"ping\"}");
    let null_id = bridge.wait_message(AWAIT, |message| {
        message
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64)
            == Some(-32600)
    });
    assert_eq!(null_id["id"], Value::Null);

    let init = bridge.request(
        "i",
        "initialize",
        json!({"protocolVersion": PROTOCOL, "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let bogus = bridge.request("bogus", "bogus/method", json!({}));
    assert_eq!(bogus["error"]["code"], -32601);
    assert_eq!(bogus["id"], json!("bogus"));

    let unknown_tool = bridge.request("u", "tools/call", json!({"name": "nope", "arguments": {}}));
    assert_eq!(unknown_tool["error"]["code"], -32602);
    assert_eq!(unknown_tool["error"]["message"], "Unknown tool: nope");

    let numeric = bridge.request(
        "n",
        "tools/call",
        json!({"name": "acp_spawn", "arguments": {"source": 5, "prompt": "x"}}),
    );
    assert_eq!(numeric["result"]["isError"], true);
    assert_eq!(
        numeric["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );

    let unknown_key = bridge.request(
        "k",
        "tools/call",
        json!({"name": "acp_spawn", "arguments": {"x": 1}}),
    );
    assert_eq!(
        unknown_key["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );

    let discover = bridge.request("d", "server/discover", json!({"_meta": modern_meta(false)}));
    assert_eq!(discover["result"]["resultType"], "complete");
    assert_eq!(discover["result"]["supportedVersions"], json!([MODERN]));
    assert_eq!(discover["result"]["ttlMs"], json!(3_600_000u64));
    assert_eq!(discover["result"]["cacheScope"], "public");

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(listed["result"]["resultType"], "complete");

    let status = bridge.request(
        "s",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    assert_eq!(status["result"]["resultType"], "complete");

    let old = bridge.request(
        "v",
        "ping",
        json!({"_meta": {"io.modelcontextprotocol/protocolVersion": "1999-01-01", "io.modelcontextprotocol/clientCapabilities": {}}}),
    );
    assert_eq!(old["error"]["code"], -32022);
    assert_eq!(old["error"]["data"]["supported"], json!([MODERN]));
    assert_eq!(old["error"]["data"]["requested"], "1999-01-01");

    let no_caps = bridge.request(
        "c",
        "ping",
        json!({"_meta": {"io.modelcontextprotocol/protocolVersion": MODERN}}),
    );
    assert_eq!(no_caps["error"]["code"], -32602);

    let modern_init = bridge.request(
        "mi",
        "initialize",
        json!({"protocolVersion": PROTOCOL, "_meta": modern_meta(false)}),
    );
    assert_eq!(modern_init["error"]["code"], -32601);
    assert!(
        modern_init["error"]["message"]
            .as_str()
            .expect("the message")
            .contains(MODERN),
        "{}",
        modern_init["error"]["message"]
    );

    let unknown_modern = bridge.request("um", "nope/method", json!({"_meta": modern_meta(false)}));
    assert_eq!(unknown_modern["error"]["code"], -32601);
}

#[ignore]
#[test]
fn legacy_elicitation_relays_choices() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());
    bridge.request(
        "i",
        "initialize",
        json!({"protocolVersion": PROTOCOL, "capabilities": {"elicitation": {}}}),
    );
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let spawn = |bridge: &Bridge, id: &str| {
        bridge.send(&json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": "acp_spawn", "arguments": {"source": "peer", "prompt": "permission"}},
        }));
    };

    spawn(&bridge, "c1");
    let asked = bridge.wait_elicitation(AWAIT);
    assert_eq!(
        asked["params"]["requestedSchema"]["properties"]["choice"]["enum"],
        json!(["Allow", "Reject"])
    );
    assert_eq!(
        asked["params"]["requestedSchema"]["required"],
        json!(["choice"])
    );
    answer_elicitation(
        &bridge,
        &asked,
        json!({"action": "accept", "content": {"choice": "Allow"}}),
    );
    let done = bridge.wait_response("c1", AWAIT);
    assert_eq!(done["result"]["isError"], false);
    assert_eq!(
        done["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        state_count(&daemon, "permission.txt", "selected:allow\n"),
        1
    );

    spawn(&bridge, "c2");
    answer_elicitation(
        &bridge,
        &bridge.wait_elicitation(AWAIT),
        json!({"action": "decline"}),
    );
    let done = bridge.wait_response("c2", AWAIT);
    assert_eq!(
        done["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        state_count(&daemon, "permission.txt", "selected:reject\n"),
        1
    );

    spawn(&bridge, "c3");
    answer_elicitation(
        &bridge,
        &bridge.wait_elicitation(AWAIT),
        json!({"action": "cancel"}),
    );
    let done = bridge.wait_response("c3", AWAIT);
    assert_eq!(
        done["result"]["structuredContent"]["stopReason"],
        "cancelled"
    );
    assert_eq!(state_count(&daemon, "permission.txt", "cancelled:\n"), 1);

    let quiet = Bridge::start(&daemon, ws.path());
    quiet.request(
        "i",
        "initialize",
        json!({"protocolVersion": PROTOCOL, "capabilities": {}}),
    );
    quiet.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let spawn = quiet.request(
        "q",
        "tools/call",
        json!({"name": "acp_spawn", "arguments": {"source": "peer", "prompt": "permission"}}),
    );
    assert_eq!(
        spawn["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
    assert!(
        quiet
            .messages()
            .iter()
            .all(|message| message.get("method").and_then(Value::as_str)
                != Some("elicitation/create")),
        "no elicitation without the capability"
    );
    assert_eq!(
        state_count(&daemon, "permission.txt", "selected:reject\n"),
        2
    );
}

#[ignore]
#[test]
fn modern_continuation_is_atomic() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let mut params = call(
        "acp_spawn",
        json!({"source": "peer", "prompt": "permission"}),
        modern_meta(true),
    );
    let suspended = bridge.request("r1", "tools/call", params.clone());
    assert_eq!(suspended["result"]["resultType"], "input_required");
    assert_eq!(
        suspended["result"]["inputRequests"]["permission"]["method"],
        "elicitation/create"
    );
    let state = suspended["result"]["requestState"]
        .as_str()
        .expect("the request state")
        .to_owned();
    assert!(!state.is_empty());

    params["requestState"] = json!(state.clone());
    params["inputResponses"] =
        json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
    let done = bridge.request("r2", "tools/call", params.clone());
    assert_eq!(
        done["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
    assert_eq!(
        state_count(&daemon, "permission.txt", "selected:allow\n"),
        1
    );
    assert_eq!(log_lines(&daemon, "prompts.log").len(), 1);
    let decisions = log_lines(&daemon, "decisions.log");
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert!(decisions[0].ends_with("selected:allow"), "{decisions:?}");

    let replayed = bridge.request("r3", "tools/call", params.clone());
    assert_eq!(replayed["result"]["isError"], true);
    assert_eq!(
        replayed["result"]["structuredContent"]["code"],
        "consumed_decision"
    );

    // Two concurrent retries: exactly one drives the turn, one tombstones.
    let mut fresh = call(
        "acp_spawn",
        json!({"source": "peer", "prompt": "permission"}),
        modern_meta(true),
    );
    let suspended = bridge.request("r4", "tools/call", fresh.clone());
    let state2 = suspended["result"]["requestState"]
        .as_str()
        .expect("the request state")
        .to_owned();
    fresh["requestState"] = json!(state2);
    fresh["inputResponses"] =
        json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
    let shared = Arc::new(bridge);
    let racers: Vec<_> = (0..2)
        .map(|index| {
            let bridge = Arc::clone(&shared);
            let retry = fresh.clone();
            let id = format!("race{index}");
            thread::spawn(move || bridge.request(&id, "tools/call", retry))
        })
        .collect();
    let mut outcomes = Vec::new();
    for racer in racers {
        outcomes.push(racer.join().expect("the retry finishes"));
    }
    let mut consumed = 0;
    let mut completed = 0;
    for outcome in &outcomes {
        if outcome["result"]["structuredContent"]["code"] == "consumed_decision" {
            consumed += 1;
        } else if outcome["result"]["structuredContent"]["stopReason"] == "end_turn" {
            completed += 1;
        }
    }
    assert_eq!((completed, consumed), (1, 1), "{outcomes:?}");

    // Different arguments under the same state are refused, record kept.
    let mut changed = call(
        "acp_spawn",
        json!({"source": "peer", "prompt": "permission"}),
        modern_meta(true),
    );
    let suspended = shared.request("r5", "tools/call", changed.clone());
    let state3 = suspended["result"]["requestState"]
        .as_str()
        .expect("the request state")
        .to_owned();
    changed["requestState"] = json!(state3.clone());
    changed["arguments"]["prompt"] = json!("permission too");
    let mismatch = shared.request("r6", "tools/call", changed);
    assert_eq!(mismatch["error"]["code"], -32602);
    assert_eq!(
        mismatch["error"]["message"],
        "requestState does not belong to these arguments"
    );

    // Another bridge process presenting this state knows nothing of it,
    // and the first bridge still completes it afterwards.
    let mut foreign = call(
        "acp_spawn",
        json!({"source": "peer", "prompt": "permission"}),
        modern_meta(true),
    );
    foreign["requestState"] = json!(state3.clone());
    foreign["inputResponses"] =
        json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
    let other = Bridge::start(&daemon, ws.path());
    let unknown = other.request("r7", "tools/call", foreign);
    assert_eq!(unknown["result"]["isError"], true);
    assert_eq!(
        unknown["result"]["structuredContent"]["code"],
        "unknown_decision"
    );
    drop(other);
    let finish = shared.request("r8", "tools/call", {
        let mut retry = call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "permission"}),
            modern_meta(true),
        );
        retry["requestState"] = json!(state3);
        retry["inputResponses"] =
            json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
        retry
    });
    assert_eq!(
        finish["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
}

#[ignore]
#[test]
fn expired_continuation_grants_nothing() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &["daemon", "--permission-timeout-secs", "1"]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let mut params = call(
        "acp_spawn",
        json!({"source": "peer", "prompt": "permission"}),
        modern_meta(true),
    );
    let suspended = bridge.request("r1", "tools/call", params.clone());
    assert_eq!(suspended["result"]["resultType"], "input_required");
    let state = suspended["result"]["requestState"]
        .as_str()
        .expect("the request state")
        .to_owned();

    thread::sleep(Duration::from_secs(2));
    params["requestState"] = json!(state);
    params["inputResponses"] =
        json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
    let expired = bridge.request("r2", "tools/call", params);
    assert_eq!(expired["result"]["isError"], true);
    assert_eq!(
        expired["result"]["structuredContent"]["code"],
        "expired_decision"
    );
    assert!(wait_until(Duration::from_secs(10), || state_count(
        &daemon,
        "permission.txt",
        "selected:reject\n"
    ) == 1));
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));

    let plain = bridge.request(
        "r3",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "permission"}),
            modern_meta(false),
        ),
    );
    assert_eq!(
        plain["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );
    // The expired spawn's state directory was reclaimed before this one,
    // so exactly one directory holds a rejected permission now.
    assert_eq!(
        state_count(&daemon, "permission.txt", "selected:reject\n"),
        1
    );
}

#[ignore]
#[test]
fn host_disconnect_reclaims_work() {
    require_prerequisites();
    let daemon = Daemon::start(
        &["ACP_PEER_START_DELAY_MS"],
        &[("ACP_PEER_START_DELAY_MS", "4000")],
        &[],
    );
    let ws = private_dir();

    let bridge = Bridge::start(&daemon, ws.path());
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "a", "method": "tools/call",
        "params": call("acp_spawn", json!({"source": "peer", "prompt": "notify"}), modern_meta(false)),
    }));
    bridge.close_stdin();
    assert_eq!(
        bridge.wait_exit(Duration::from_secs(10)),
        0,
        "{}",
        bridge.dump()
    );
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
    drop(bridge);

    let eliciting = Bridge::start(&daemon, ws.path());
    eliciting.request(
        "i",
        "initialize",
        json!({"protocolVersion": PROTOCOL, "capabilities": {"elicitation": {}}}),
    );
    eliciting.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    eliciting.send(&json!({
        "jsonrpc": "2.0", "id": "b", "method": "tools/call",
        "params": {"name": "acp_spawn", "arguments": {"source": "peer", "prompt": "permission"}},
    }));
    eliciting.wait_elicitation(AWAIT);
    eliciting.close_stdin();
    eliciting.wait_exit(Duration::from_secs(10));
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
    drop(eliciting);

    let claiming = Bridge::start(&daemon, ws.path());
    let spawned = claiming.request(
        "c",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert!(is_handle(&spawned["result"]["structuredContent"]["handle"]));
    claiming.close_stdin();
    assert_eq!(claiming.wait_exit(Duration::from_secs(10)), 0);
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

#[ignore]
#[test]
fn cancelled_notification_stops_the_turn() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let spawned = bridge.request(
        "s",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();

    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "t", "method": "tools/call",
        "params": call("acp_send", json!({"handle": handle, "prompt": "linger"}), modern_meta(false)),
    }));
    let mut observer = daemon.client();
    let mut wait_busy = |handle: &str| {
        assert!(wait_until(AWAIT, || {
            matches!(
                observer.call(status_of(ws.path(), handle), Duration::from_secs(2)),
                Reply::Ok(value) if value["sessions"][0]["state"] == "busy"
            )
        }));
    };
    wait_busy(&handle);
    bridge.send(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "t"},
    }));
    bridge.assert_silent_for("t", Duration::from_secs(5));
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));

    let spawned = bridge.request(
        "s2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .unwrap_or_else(|| panic!("second spawn failed: {spawned}\n{}", daemon.log()))
        .to_owned();
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "t2", "method": "tools/call",
        "params": call("acp_send", json!({"handle": handle, "prompt": "await-cancel"}), modern_meta(false)),
    }));
    wait_busy(&handle);
    bridge.send(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "t2"},
    }));
    bridge.assert_silent_for("t2", Duration::from_secs(5));
    let mut client = daemon.client();
    let listed = client.call(status_of(ws.path(), &handle), Duration::from_secs(10));
    let Reply::Ok(listed) = listed else {
        panic!("the status call answers");
    };
    assert_eq!(listed["sessions"][0]["state"], "idle");
}

#[ignore]
#[test]
fn daemon_death_fails_the_caller_without_retry() {
    require_prerequisites();
    let runtime = private_dir();
    let mut daemon = Daemon::launch(&[], &[], &["daemon"], &[], Some(runtime.path()));
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let spawned = bridge.request(
        "s",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();

    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "t", "method": "tools/call",
        "params": call("acp_send", json!({"handle": handle, "prompt": "slow 10000"}), modern_meta(false)),
    }));
    thread::sleep(Duration::from_millis(300));
    daemon.stop();
    let failed = bridge.wait_response("t", Duration::from_secs(5));
    assert_eq!(failed["result"]["isError"], true);
    assert_eq!(
        failed["result"]["structuredContent"]["code"],
        "daemon_unavailable"
    );

    let mut revived = Daemon::launch(&[], &[], &["daemon"], &[], Some(runtime.path()));
    revived.await_ready();
    thread::sleep(Duration::from_secs(2));
    let status = bridge.request(
        "s2",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    assert_eq!(
        status["result"]["structuredContent"],
        json!({"sessions": []})
    );
}

/// A streamed line past the budget is refused once and the reader is
/// left positioned after its newline, so the next request is served.
#[ignore]
#[test]
fn oversized_line_resyncs_and_the_next_request_is_served() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    bridge.send_raw(&"x".repeat((1 << 20) + 16));
    let rejected = bridge.wait_message(AWAIT, |message| {
        message
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64)
            == Some(-32600)
    });
    assert_eq!(rejected["id"], Value::Null);
    assert_eq!(
        rejected["error"]["message"],
        "Invalid Request: message too large or not UTF-8"
    );
    // The refusal was consumed above; a quiet window proves the rest of
    // the line never resurfaces as follow-up messages.
    thread::sleep(Duration::from_secs(1));
    let refusals = bridge
        .messages()
        .iter()
        .filter(|message| {
            message
                .get("error")
                .and_then(|error| error.get("code"))
                .and_then(Value::as_i64)
                == Some(-32600)
        })
        .count();
    assert_eq!(
        refusals,
        0,
        "the oversized line resurfaced: {}",
        bridge.dump()
    );

    let early = bridge.request("after", "tools/list", json!({}));
    assert_eq!(early["error"]["code"], -32000);
    assert_eq!(early["error"]["message"], "Server not initialized");
}

/// A cancellation written before its request still suppresses the reply
/// through the pre-registration tombstone, and progress for a cancelled
/// request stops once the cancellation is processed.
#[ignore]
#[test]
fn cancellation_before_registration_stays_silent() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let spawned = bridge.request(
        "s",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .unwrap_or_else(|| {
            panic!(
                "the spawn answer carries no handle: {spawned}\nbridge: {}\ndaemon: {}",
                bridge.dump(),
                daemon.log()
            )
        })
        .to_owned();

    bridge.send(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "t"},
    }));
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "t", "method": "tools/call",
        "params": call("acp_send", json!({"handle": handle, "prompt": "linger"}), modern_meta(false)),
    }));
    bridge.assert_silent_for("t", Duration::from_secs(5));
    let closed = bridge.request(
        "c1",
        "tools/call",
        call("acp_close", json!({"handle": handle}), modern_meta(false)),
    );
    // The cancel races the admission of the send. Before the admission it
    // refuses the turn and this close reclaims the session; after it the
    // turn is bound, and a worker that does not answer is released once
    // `close_grace` passes, so the close answers `unknown_handle`.
    assert!(
        closed["result"]["isError"] == false
            || closed["result"]["structuredContent"]["code"] == "unknown_handle",
        "the close answer is outside the contract: {closed}\nbridge: {}\ndaemon: {}",
        bridge.dump(),
        daemon.log()
    );
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));

    let spawned = bridge.request(
        "s2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .unwrap_or_else(|| {
            panic!(
                "the spawn answer carries no handle: {spawned}\nbridge: {}\ndaemon: {}",
                bridge.dump(),
                daemon.log()
            )
        })
        .to_owned();
    let mut params = call(
        "acp_send",
        json!({"handle": handle, "prompt": "flood 20000"}),
        modern_meta(false),
    );
    params["_meta"]["progressToken"] = json!("pt");
    bridge.send(&json!({"jsonrpc": "2.0", "id": "t2", "method": "tools/call", "params": params}));
    bridge.wait_message(AWAIT, |message| {
        message.get("method").and_then(Value::as_str) == Some("notifications/progress")
            && message["params"]["progressToken"].as_str() == Some("pt")
    });
    bridge.send(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "t2"},
    }));
    thread::sleep(Duration::from_millis(500));
    let before = progress_count(&bridge, "pt");
    thread::sleep(Duration::from_secs(2));
    assert_eq!(
        progress_count(&bridge, "pt"),
        before,
        "progress continued after cancellation: {}",
        bridge.dump()
    );
    bridge.assert_silent_for("t2", Duration::from_secs(2));
    let closed = bridge.request(
        "c2",
        "tools/call",
        call("acp_close", json!({"handle": handle}), modern_meta(false)),
    );
    assert_eq!(
        closed["result"]["isError"],
        false,
        "the close answer is outside the contract: {closed}\nbridge: {}\ndaemon: {}",
        bridge.dump(),
        daemon.log()
    );
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

/// A retry whose cancellation the bridge processed first must never
/// grant the choice: registration consumes the tombstone before any
/// decision is submitted, so the daemon only ever sees the cancel.
/// Deterministic: the notification and the retry share one stdin stream
/// the bridge handles in order.
#[ignore]
#[test]
fn cancelled_retry_never_grants_a_choice() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let spawned = bridge.request(
        "s",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "echo"}),
            modern_meta(false),
        ),
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();

    let mut retry = call(
        "acp_send",
        json!({"handle": handle, "prompt": "permission"}),
        modern_meta(true),
    );
    let suspended = bridge.request("r1", "tools/call", retry.clone());
    assert_eq!(suspended["result"]["resultType"], "input_required");
    let state = suspended["result"]["requestState"]
        .as_str()
        .expect("the request state")
        .to_owned();

    retry["requestState"] = json!(state);
    retry["inputResponses"] =
        json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
    bridge.send(&json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "r2"},
    }));
    bridge.send(&json!({"jsonrpc": "2.0", "id": "r2", "method": "tools/call", "params": retry}));

    bridge.assert_silent_for("r2", Duration::from_secs(3));
    assert!(
        wait_until(Duration::from_secs(10), || {
            let decisions = log_lines(&daemon, "decisions.log");
            decisions
                .iter()
                .all(|line| !line.contains("selected:allow"))
                && state_count(&daemon, "permission.txt", "cancelled:\n") == 1
        }),
        "the cancelled retry granted a choice: {:?}",
        log_lines(&daemon, "decisions.log")
    );
    let status = bridge.request(
        "st",
        "tools/call",
        call("acp_status", json!({"handle": handle}), modern_meta(false)),
    );
    assert_eq!(
        status["result"]["structuredContent"]["sessions"][0]["state"],
        "idle"
    );

    let closed = bridge.request(
        "c1",
        "tools/call",
        call("acp_close", json!({"handle": handle}), modern_meta(false)),
    );
    assert_eq!(closed["result"]["isError"], false);
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

/// Answers one connection the way a daemon built before the additive
/// `model` status field: every hello is accepted and every other frame
/// is answered with the canned session entry under the request id,
/// until the client disconnects.
fn serve_legacy(stream: UnixStream, entry: &Value) {
    let mut writer = stream
        .try_clone()
        .expect("the legacy connection is duplicated");
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        let reply = if frame.get("op").and_then(Value::as_str) == Some("hello") {
            json!({"ok": {"revision": 1, "build": "legacy-shape"}})
        } else {
            json!({
                "id": frame.get("id").cloned().unwrap_or(json!(0)),
                "ok": {"sessions": [entry]},
            })
        };
        writeln!(writer, "{reply}").expect("the legacy reply is written");
        line.clear();
    }
}

/// A private runtime directory whose socket serves `entry` the way a
/// legacy daemon would, until `stop` flips. The caller stops the server
/// thread before the directory drops.
fn legacy_runtime(entry: Value) -> (tempfile::TempDir, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the legacy socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                // One thread per connection: a client that stays
                // connected must not block the stop check.
                Ok((stream, _)) => {
                    let entry = entry.clone();
                    thread::spawn(move || serve_legacy(stream, &entry));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (dir, stop, server)
}

/// A private runtime directory whose socket accepts connections and
/// never answers, so a discovery attempt holds the connection until its
/// budget ends. Accepted streams stay open inside the accept thread.
/// The caller stops the loop before the directory drops.
fn silent_runtime() -> (tempfile::TempDir, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the silent socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server = thread::spawn(move || {
        let mut held: Vec<UnixStream> = Vec::new();
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => held.push(stream),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (dir, stop, server)
}

/// Answers one connection: the hello frame gets `hello`, every later
/// frame gets the next entry of `answers`, repeating the last entry
/// once the queue drains.
fn serve_catalog(stream: UnixStream, hello: String, answers: Arc<Mutex<VecDeque<Value>>>) {
    let mut writer = stream
        .try_clone()
        .expect("the catalog connection is duplicated");
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        let reply = if frame.get("op").and_then(Value::as_str) == Some("hello") {
            hello.clone()
        } else {
            let mut queue = answers.lock().expect("the answer queue locks");
            let answer = queue
                .pop_front()
                .or_else(|| queue.back().cloned())
                .unwrap_or(Value::Null);
            json!({
                "id": frame.get("id").cloned().unwrap_or(json!(0)),
                "ok": answer,
            })
            .to_string()
        };
        writeln!(writer, "{reply}").expect("the catalog reply is written");
        line.clear();
    }
}

/// A private runtime directory whose socket answers the hello with
/// `hello` and every later frame with the next entry of `answers`,
/// repeating the last one, until `stop` flips. The caller stops the
/// server thread before the directory drops.
fn catalog_runtime(
    hello: String,
    answers: Vec<Value>,
) -> (tempfile::TempDir, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the catalog socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    let server = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                // One thread per connection: a client that stays
                // connected must not block the stop check.
                Ok((stream, _)) => {
                    let hello = hello.clone();
                    let answers = Arc::clone(&answers);
                    thread::spawn(move || serve_catalog(stream, hello, answers));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (dir, stop, server)
}

/// The sorted key set of one session entry.
fn session_keys(session: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = session
        .as_object()
        .expect("the session entry")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}

/// A newer daemon keeps `model` (null without a confirmed selection) in
/// every entry through both MCP transports, while a legacy daemon's
/// entries pass through without the field at all on either transport:
/// the socket shape, not the handshake, decides what status shows. No
/// handle field appears in any entry. A legacy handled status carries no
/// `turnTelemetry` and stays valid.
#[ignore]
#[test]
fn acp_status_keeps_newer_and_legacy_shapes() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let modern = Bridge::start(&daemon, ws.path());
    let spawned = modern.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert!(is_handle(&spawned["result"]["structuredContent"]["handle"]));
    let status = modern.request(
        "s",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    assert_eq!(status["result"]["resultType"], "complete");
    let session = &status["result"]["structuredContent"]["sessions"][0];
    assert_eq!(
        session_keys(session),
        [
            "agent",
            "cpuUsec",
            "memoryBytes",
            "model",
            "source",
            "state"
        ],
        "the newer entry carries the additive model field: {status}"
    );
    assert_eq!(session["model"], Value::Null);
    assert!(
        session.get("handle").is_none(),
        "the newer entry grows no handle field: {status}"
    );
    assert!(
        session.get("turnTelemetry").is_none(),
        "a list row stays bare of turn telemetry: {status}"
    );
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();
    let handled = modern.request(
        "h",
        "tools/call",
        call(
            "acp_status",
            json!({"handle": handle.clone()}),
            modern_meta(false),
        ),
    );
    assert_eq!(handled["result"]["isError"], false, "{handled}");
    let handled_keys = session_keys(&handled["result"]["structuredContent"]["sessions"][0]);
    assert!(
        handled_keys.contains(&"turnTelemetry"),
        "the handled status of a completed turn carries its telemetry: {handled}"
    );
    assert!(
        !handled_keys.contains(&"handle"),
        "the handled status never names the handle: {handled}"
    );

    let legacy_client = Bridge::start(&daemon, ws.path());
    legacy_client.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    legacy_client.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let status = legacy_client.request("s", "tools/call", call("acp_status", json!({}), json!({})));
    assert_eq!(status["result"]["isError"], false);
    let session = &status["result"]["structuredContent"]["sessions"][0];
    assert_eq!(
        session["model"],
        Value::Null,
        "the legacy transport sees the newer shape too: {status}"
    );

    // The legacy shape is a daemon property: a socket answering entries
    // without `model` keeps that shape on the modern transport before
    // any handshake and on the legacy transport after it.
    let entry = json!({
        "source": "peer",
        "state": "idle",
        "memoryBytes": 4096,
        "cpuUsec": 1500,
    });
    let (runtime, stop, server) = legacy_runtime(entry.clone());
    let mixed = Bridge::start_on(&daemon, runtime.path(), ws.path());
    let status = mixed.request(
        "s1",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    assert_eq!(status["result"]["resultType"], "complete");
    assert_eq!(
        status["result"]["structuredContent"],
        json!({"sessions": [entry]}),
        "the modern transport passes the legacy entry through: {status}"
    );
    assert_eq!(
        session_keys(&status["result"]["structuredContent"]["sessions"][0]),
        ["cpuUsec", "memoryBytes", "source", "state"],
    );

    mixed.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    mixed.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let status = mixed.request("s2", "tools/call", call("acp_status", json!({}), json!({})));
    assert_eq!(status["result"]["isError"], false);
    assert_eq!(
        status["result"]["structuredContent"],
        json!({"sessions": [entry]}),
        "the legacy transport passes the legacy entry through: {status}"
    );
    assert_eq!(
        session_keys(&status["result"]["structuredContent"]["sessions"][0]),
        ["cpuUsec", "memoryBytes", "source", "state"],
    );

    let status = mixed.request(
        "h2",
        "tools/call",
        call("acp_status", json!({"handle": handle}), json!({})),
    );
    assert_eq!(status["result"]["isError"], false);
    assert_eq!(
        status["result"]["structuredContent"],
        json!({"sessions": [entry]}),
        "a legacy handled status without turnTelemetry stays valid: {status}"
    );

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the legacy server stops");
}

/// An approved confirmed display label publishes through `acp_status`,
/// filtered or not, without ever carrying the handle; a confirmed
/// unapproved path stays null and its name is never disclosed.
#[ignore]
#[test]
fn acp_status_publishes_approved_and_hides_unapproved_models() {
    require_prerequisites();
    let approved = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash")],
        &[],
    );
    let ws = private_dir();
    let bridge = Bridge::start(&approved, ws.path());

    let spawned = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({
                "source": "peer",
                "prompt": "notify",
                "role": "Gemini 3.8 Flash",
            }),
            modern_meta(false),
        ),
    );
    assert_eq!(spawned["result"]["isError"], false);
    let handle = spawned["result"]["structuredContent"]["handle"]
        .as_str()
        .expect("the handle")
        .to_owned();

    let status = bridge.request(
        "s1",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    let session = &status["result"]["structuredContent"]["sessions"][0];
    assert_eq!(
        session["model"],
        json!("Gemini 3.8 Flash"),
        "the approved label publishes: {status}"
    );
    assert!(
        session.get("handle").is_none(),
        "status grows no handle field: {status}"
    );

    let filtered = bridge.request(
        "s2",
        "tools/call",
        call("acp_status", json!({"handle": handle}), modern_meta(false)),
    );
    let text = filtered["result"]["structuredContent"].to_string();
    let listed = &filtered["result"]["structuredContent"]["sessions"];
    assert_eq!(listed.as_array().map(Vec::len), Some(1), "{filtered}");
    assert_eq!(listed[0]["model"], json!("Gemini 3.8 Flash"));
    assert!(
        !text.contains(&handle),
        "the filtered status leaks the handle: {filtered}"
    );

    let unapproved = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "secret/model=secret/model")],
        &[],
    );
    let ws = private_dir();
    let bridge = Bridge::start(&unapproved, ws.path());

    let spawned = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({
                "source": "peer",
                "prompt": "notify",
                "role": "secret/model",
            }),
            modern_meta(false),
        ),
    );
    assert_eq!(
        spawned["result"]["structuredContent"]["stopReason"],
        "end_turn"
    );

    let status = bridge.request(
        "s3",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    let text = status["result"]["structuredContent"].to_string();
    let session = &status["result"]["structuredContent"]["sessions"][0];
    assert_eq!(
        session["model"],
        Value::Null,
        "the unapproved path stays null: {status}"
    );
    assert!(
        !text.contains("secret/model"),
        "the unapproved name is disclosed: {status}"
    );
}

/// The packaged sources plus the fixture source, in name order.
const SOURCES_LINE: &str = "Sources: agy, droid, dsh, omp, peer";

/// The exact static spawn description when no catalog is reachable.
const SPAWN_BASE: &str = "Start a session in the current workspace and run the first prompt. Pass agent (a catalog role; source is then optional and picks one of its bindings) or source (a raw ACP source profile, optionally with role). Keep the returned {handle, stopReason, answer} for acp_send and acp_close. role selects one source-advertised role or model by exact name and never an approval or sandbox mode. Sessions close after 15 idle minutes.";

/// A registry appendix with one eligible agent, one disabled agent and
/// one read-only agent without a qualified bundle.
fn agent_catalog_extra() -> &'static str {
    concat!(
        "\n[[agent]]\n",
        "name = \"probe\"\n",
        "description = \"Probes bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-probe\" }]\n",
        "\n[[agent]]\n",
        "name = \"sleeper\"\n",
        "description = \"Disabled example.\"\n",
        "disabled = true\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-sleep\" }]\n",
        "\n[[agent]]\n",
        "name = \"sealed\"\n",
        "description = \"Sealed without a bundle.\"\n",
        "read_only = true\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"mode\", name = \"Read-only\" }]\n",
    )
}

/// The `acp_spawn` description of one `tools/list` reply.
fn spawn_description(listed: &Value) -> &str {
    listed["result"]["tools"]
        .as_array()
        .expect("the tools array")
        .iter()
        .find(|tool| tool["name"] == "acp_spawn")
        .expect("the spawn tool")["description"]
        .as_str()
        .expect("the description")
}

/// The spawn argument rules fire in the bridge, before any daemon
/// connection: the runtime has no socket, so a late validation would
/// answer `daemon_unavailable` instead.
#[ignore]
#[test]
fn acp_spawn_agent_arguments_fail_before_the_daemon() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let runtime = private_dir();
    let bridge = Bridge::start_on(&daemon, runtime.path(), ws.path());

    let refused = bridge.request(
        "r1",
        "tools/call",
        call("acp_spawn", json!({"prompt": "p"}), modern_meta(false)),
    );
    assert_eq!(refused["result"]["isError"], true, "{refused}");
    assert_eq!(
        refused["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );
    assert_eq!(
        refused["result"]["structuredContent"]["message"],
        "acp_spawn: `source` or `agent` is required"
    );

    let refused = bridge.request(
        "r2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"agent": "review", "role": "z", "prompt": "p"}),
            modern_meta(false),
        ),
    );
    assert_eq!(refused["result"]["isError"], true, "{refused}");
    assert_eq!(
        refused["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );
    assert_eq!(
        refused["result"]["structuredContent"]["message"],
        "acp_spawn: `role` and `agent` exclude each other"
    );

    bridge.send_raw(
        r#"{"jsonrpc":"2.0","id":"r3","method":"tools/call","params":{"name":"acp_spawn","arguments":{"agent":"a","agent":"b","prompt":"p"},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}"#,
    );
    let repeated = bridge.wait_response("r3", AWAIT);
    assert_eq!(repeated["result"]["isError"], true, "{repeated}");
    assert_eq!(
        repeated["result"]["structuredContent"]["code"],
        "invalid_arguments"
    );
    assert_eq!(
        repeated["result"]["structuredContent"]["message"],
        "acp_spawn: an argument repeats"
    );
}

/// The listing names only the eligible agent and never carries a
/// selection value, a path, a `readOnly` flag or a disabled agent.
#[ignore]
#[test]
fn tools_list_advertises_eligible_agents_and_safe_sources() {
    require_prerequisites();
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(runtime.path()),
        agent_catalog_extra(),
    );
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(listed["result"]["resultType"], "complete");
    assert_eq!(listed["result"]["cacheScope"], "private");
    assert_eq!(listed["result"]["ttlMs"], 3_600_000i64);
    let description = spawn_description(&listed);
    assert!(
        description.contains("Agents:\n  probe: Probes bundles\n"),
        "{description}"
    );
    assert!(description.ends_with(SOURCES_LINE), "{description}");
    assert!(!description.contains("sleeper"), "{description}");
    assert!(!description.contains("sealed"), "{description}");
    assert!(
        !description.contains("z-probe"),
        "a selection value leaked: {description}"
    );
    assert!(
        !description.contains("Read-only"),
        "a selection name leaked: {description}"
    );
    assert!(
        !description.contains("readOnly"),
        "the readOnly flag leaked: {description}"
    );
    assert!(
        !description.contains("disabled"),
        "the disabled flag leaked: {description}"
    );
    assert!(
        !description.contains(ws.path().to_str().expect("the workspace path")),
        "a path leaked: {description}"
    );
}

/// The catalog tool answers with the daemon catalog: five listed tools,
/// one read-only call, the five projection keys per row, state and
/// binding sources only, no `requestState`, and an unknown fleet
/// surfaces the daemon's fault.
#[ignore]
#[test]
fn acp_agents_answers_the_catalog_and_refuses_request_state() {
    require_prerequisites();
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(runtime.path()),
        agent_catalog_extra(),
    );
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let init = bridge.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
    assert_eq!(init["result"]["capabilities"]["tools"], json!({}));
    assert_eq!(init["result"]["serverInfo"]["name"], "acporter");
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    let tools = listed["result"]["tools"]
        .as_array()
        .expect("the tools array");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("the name"))
        .collect();
    assert_eq!(
        names,
        [
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );
    assert_eq!(tools[4]["annotations"], json!({"readOnlyHint": true}));

    let agents = bridge.request(
        "a",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(agents["result"]["isError"], false, "{agents}");
    let rows = agents["result"]["structuredContent"]["agents"]
        .as_array()
        .expect("the agents array");
    for row in rows {
        let mut keys: Vec<&str> = row
            .as_object()
            .expect("the agent row")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["bindings", "description", "name", "readOnly", "state"]
        );
    }
    let row_of = |name: &str| {
        rows.iter()
            .find(|row| row["name"] == json!(name))
            .expect("the agent row")
    };
    let probe = row_of("probe");
    assert_eq!(probe["state"], "enabled");
    assert_eq!(probe["bindings"], json!(["peer"]));
    assert_eq!(row_of("sleeper")["state"], "disabled");
    assert_eq!(row_of("sealed")["state"], "unavailable");
    let sources = agents["result"]["structuredContent"]["sources"]
        .as_array()
        .expect("the sources array");
    assert!(sources.contains(&json!("peer")), "{sources:?}");
    let text = serde_json::to_string(&agents).expect("the reply is valid JSON");
    for leak in [
        "set",
        "body",
        "env",
        "value",
        "binds",
        "eligible",
        "z-probe",
        "Read-only",
    ] {
        assert!(!text.contains(leak), "`{leak}` leaked: {text}");
    }

    let refused = bridge.request(
        "rs",
        "tools/call",
        json!({"name": "acp_agents", "arguments": {}, "requestState": "st"}),
    );
    assert_eq!(refused["error"]["code"], -32602, "{refused}");
    assert_eq!(
        refused["error"]["message"],
        "requestState is not valid for acp_agents"
    );

    let ghost = Bridge::start_in(&daemon, ws.path(), &["--fleet", "ghost"]);
    let init = ghost.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
    ghost.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let faulted = ghost.request(
        "g",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(faulted["result"]["isError"], true, "{faulted}");
    assert_eq!(
        faulted["result"]["structuredContent"]["code"], "unknown_fleet",
        "{faulted}"
    );
    let text = serde_json::to_string(&faulted["result"]).expect("the result is valid JSON");
    assert!(text.contains("unknown_fleet"), "{text}");
}

/// A catalog without a `sources` array fails the tool with
/// `invalid_catalog` and the reply carries no content of the payload;
/// nested objects in the copied fields project as null without
/// leaking.
#[ignore]
#[test]
fn acp_agents_fails_closed_on_an_unexpected_catalog() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let marked = json!({
        "agents": [{
            "name": {"z-catalog": "m1"},
            "description": "z-description",
            "readOnly": {"z-flag": "m2"},
            "binds": [{"source": {"z-source": "m3"}, "body": "z-body"}],
        }],
    });
    let nested = json!({
        "agents": [{
            "name": {"z-catalog": "m1"},
            "description": {"z-desc": "m4"},
            "readOnly": {"z-flag": "m2"},
            "binds": [{"source": {"z-source": "m3"}, "body": "z-body"}],
        }],
        "sources": ["peer", {"z-peer": "m5"}],
    });
    let (runtime, stop, server) = catalog_runtime(
        "{\"ok\":{\"revision\":1,\"build\":\"fixture\",\"spawnAgent\":true,\"fleets\":true}}"
            .to_owned(),
        vec![marked, nested],
    );
    let bridge = Bridge::start_on(&daemon, runtime.path(), ws.path());

    let failed = bridge.request(
        "a1",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(failed["result"]["isError"], true, "{failed}");
    assert_eq!(
        failed["result"]["structuredContent"]["code"], "invalid_catalog",
        "{failed}"
    );
    assert_eq!(
        failed["result"]["structuredContent"]["message"],
        "the daemon catalog answer has an unexpected shape",
        "{failed}"
    );
    assert!(
        failed["result"]["structuredContent"]
            .get("agents")
            .is_none(),
        "{failed}"
    );
    let text = serde_json::to_string(&failed).expect("the reply is valid JSON");
    for marker in [
        "z-catalog",
        "z-description",
        "z-flag",
        "z-source",
        "z-body",
        "agents",
    ] {
        assert!(!text.contains(marker), "`{marker}` leaked: {text}");
    }

    let projected = bridge.request(
        "a2",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(projected["result"]["isError"], false, "{projected}");
    assert_eq!(
        projected["result"]["structuredContent"],
        json!({
            "agents": [{
                "name": null,
                "description": null,
                "state": "enabled",
                "readOnly": null,
                "bindings": [],
            }],
            "sources": ["peer"],
        }),
        "{projected}"
    );
    let text = serde_json::to_string(&projected).expect("the reply is valid JSON");
    for marker in [
        "z-catalog",
        "z-desc",
        "z-flag",
        "z-source",
        "z-body",
        "z-peer",
    ] {
        assert!(!text.contains(marker), "`{marker}` leaked: {text}");
    }

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the catalog server stops");
}

/// A daemon that cannot be reached fails the catalog call with
/// `daemon_unavailable`, and the reply carries no catalog.
#[ignore]
#[test]
fn acp_agents_unreachable_daemon_fails_without_a_catalog() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let runtime = private_dir();
    let bridge = Bridge::start_on(&daemon, runtime.path(), ws.path());

    let agents = bridge.request(
        "a",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );

    assert_eq!(agents["result"]["isError"], true, "{agents}");
    assert_eq!(
        agents["result"]["structuredContent"]["code"], "daemon_unavailable",
        "{agents}"
    );
    assert!(
        agents["result"]["structuredContent"]
            .get("agents")
            .is_none(),
        "{agents}"
    );
    let text = agents["result"]["content"][0]["text"]
        .as_str()
        .expect("the failure text");
    assert!(!text.contains("agents"), "{text}");
}

/// The catalog tool answers while the working directory of the bridge
/// is gone: the listing still carries `acp_agents`, the call answers
/// the catalog, and a directory tool answers `invalid_workspace`.
#[ignore]
#[test]
fn acp_agents_answers_without_a_workspace_directory() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let cwd = ws.path().join("gone");
    fs::create_dir(&cwd).expect("the workspace directory is created");
    let bridge = Bridge::start_in_removed(&daemon, &cwd);

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .expect("the tools array")
        .iter()
        .map(|tool| tool["name"].as_str().expect("the name"))
        .collect();
    assert_eq!(
        names,
        [
            "acp_spawn",
            "acp_send",
            "acp_close",
            "acp_status",
            "acp_agents"
        ]
    );

    let agents = bridge.request(
        "a",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(agents["result"]["isError"], false, "{agents}");
    assert_eq!(
        agents["result"]["structuredContent"]["agents"],
        json!([]),
        "{agents}"
    );
    assert!(
        agents["result"]["structuredContent"]["sources"].is_array(),
        "{agents}"
    );

    let status = bridge.request(
        "s",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    assert_eq!(status["result"]["isError"], true, "{status}");
    assert_eq!(
        status["result"]["structuredContent"]["code"], "invalid_workspace",
        "{status}"
    );
}

/// Without eligible agents the description stays at the base and keeps
/// the sources line; no agent line or omission line appears.
#[ignore]
#[test]
fn tools_list_without_eligible_agents_still_lists_sources() {
    require_prerequisites();
    let extra = concat!(
        "\n[[agent]]\n",
        "name = \"sleeper\"\n",
        "description = \"Disabled example.\"\n",
        "disabled = true\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-sleep\" }]\n",
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), extra);
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(listed["result"]["cacheScope"], "private");
    let description = spawn_description(&listed);
    assert!(
        description
            .starts_with("Start a session in the current workspace and run the first prompt."),
        "{description}"
    );
    assert!(!description.contains("Agents:"), "{description}");
    assert!(!description.contains("sleeper"), "{description}");
    assert!(description.ends_with(SOURCES_LINE), "{description}");
}

/// An unreachable daemon gives the fallback listing on the modern
/// transport and, after the handshake, on the legacy transport too.
#[ignore]
#[test]
fn tools_list_falls_back_when_the_daemon_is_unreachable() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let runtime = private_dir();
    let bridge = Bridge::start_on(&daemon, runtime.path(), ws.path());

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(listed["result"]["resultType"], "complete");
    assert_eq!(listed["result"]["cacheScope"], "private");
    assert_eq!(spawn_description(&listed), SPAWN_BASE);

    bridge.request(
        "i",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    bridge.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let listed = bridge.request("l2", "tools/list", json!({}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
}

/// The listing follows the live daemon: base while the socket is gone,
/// the fresh catalog once the daemon runs, base again after it stops.
#[ignore]
#[test]
fn discovery_recovery_serves_fresh_entries() {
    require_prerequisites();
    let seed = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let runtime = private_dir();
    let bridge = Bridge::start_on(&seed, runtime.path(), ws.path());

    let listed = bridge.request("d1", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);

    let mut daemon = Daemon::launch_with_config(
        &[],
        &[],
        &[],
        &[],
        Some(runtime.path()),
        agent_catalog_extra(),
    );
    daemon.await_ready();
    let listed = bridge.request("d2", "tools/list", json!({"_meta": modern_meta(false)}));
    let description = spawn_description(&listed);
    assert!(
        description.contains("Agents:\n  probe: Probes bundles\n"),
        "{description}"
    );
    assert!(description.ends_with(SOURCES_LINE), "{description}");

    daemon.stop();
    let listed = bridge.request("d3", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
}

#[test]
fn unread_stdout_cannot_hold_the_bridge_open() {
    use std::os::fd::AsRawFd as _;

    let runtime = private_dir();
    let mut child = Command::new(support::tested_exe())
        .arg("stdio-bridge")
        .env("XDG_RUNTIME_DIR", runtime.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.as_ref().unwrap();
    let pipe_size = unsafe { libc::fcntl(stdout.as_raw_fd(), libc::F_GETPIPE_SZ) };
    assert!(pipe_size > 0, "F_GETPIPE_SZ failed: {pipe_size}");
    let id = "p".repeat(384);
    let request = json!({"jsonrpc": "2.0", "id": id, "method": "ping"});
    let count = pipe_size as usize / id.len() + 4;
    for _ in 0..count {
        if let Err(error) = writeln!(stdin, "{request}") {
            assert_eq!(
                error.kind(),
                ErrorKind::BrokenPipe,
                "stdin write failed: {error}"
            );
            break;
        }
    }
    drop(stdin);
    if !wait_until(Duration::from_secs(15), || {
        child.try_wait().unwrap().is_some()
    }) {
        let _ = child.kill();
        let _ = child.wait();
        panic!("the bridge waited for a stalled stdout reader after EOF");
    }
    assert_eq!(child.wait().unwrap().code(), Some(1));
}

#[test]
fn status_waits_for_an_inflight_discovery_handshake() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock")).unwrap();
    let mut command = Command::new(support::tested_exe());
    command
        .arg("stdio-bridge")
        .env("XDG_RUNTIME_DIR", runtime.path());
    let bridge = Bridge::spawn_process(command);
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "list", "method": "tools/list",
        "params": {"_meta": modern_meta(false)},
    }));
    let (mut stream, _) = listener.accept().unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
    let mut next = || serde_json::from_str::<Value>(&lines.next().unwrap().unwrap()).unwrap();
    assert_eq!(next()["op"], "hello");
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "status", "method": "tools/call",
        "params": call("acp_status", json!({}), modern_meta(false)),
    }));
    bridge.assert_silent_for("status", Duration::from_millis(250));
    let hello = json!({"ok": {"revision": 1, "build": "test"}});
    writeln!(stream, "{hello}").unwrap();
    let status = next();
    assert_eq!(status["op"], "status");
    let ok = json!({"id": status["id"], "ok": {"sessions": []}});
    writeln!(stream, "{ok}").unwrap();
    let reply = bridge.wait_response("status", Duration::from_secs(3));
    assert_eq!(reply["result"]["structuredContent"]["sessions"], json!([]));
    let list = bridge.wait_response("list", Duration::from_secs(3));
    assert_eq!(spawn_description(&list), SPAWN_BASE);
}

#[test]
fn discovery_deadline_covers_a_trickling_handshake() {
    let runtime = private_dir();
    let listener = UnixListener::bind(runtime.path().join("acporter.sock")).unwrap();
    let mut command = Command::new(support::tested_exe());
    command
        .arg("stdio-bridge")
        .env("XDG_RUNTIME_DIR", runtime.path());
    let bridge = Bridge::spawn_process(command);
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "list", "method": "tools/list",
        "params": {"_meta": modern_meta(false)},
    }));
    let peer = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        for _ in 0..10 {
            if stream.write_all(b" ").is_err() {
                return;
            }
            thread::sleep(Duration::from_millis(400));
        }
    });
    let listed = bridge.wait_response("list", Duration::from_secs(3));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
    bridge.close_stdin();
    assert_eq!(bridge.wait_exit(Duration::from_secs(2)), 0);
    peer.join().unwrap();
}

/// A socket that accepts and never answers: `ping` answers within 1 s
/// while the discovery waits out its budget, and `tools/list` answers
/// the fallback within 5 s.
#[ignore]
#[test]
fn discovery_deadline_does_not_block_other_requests() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let (runtime, stop, server) = silent_runtime();
    let bridge = Bridge::start_on(&daemon, runtime.path(), ws.path());

    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "l", "method": "tools/list",
        "params": {"_meta": modern_meta(false)},
    }));
    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "p", "method": "ping",
        "params": {"_meta": modern_meta(false)},
    }));
    let pong = bridge.wait_response("p", Duration::from_secs(1));
    assert_eq!(pong["result"]["resultType"], "complete");
    let listed = bridge.wait_response("l", Duration::from_secs(5));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the silent accept loop stops");
}

/// A `--fleet` bridge lists only the agents and sources of its fleet,
/// the catalog tool answers the scoped projection, and every spawn
/// carries the scope: outside sources are refused as `not_in_fleet`,
/// inside agents run.
#[ignore]
#[test]
fn a_fleet_bridge_lists_only_its_fleet() {
    require_prerequisites();
    let extra = concat!(
        "\n[[agent]]\n",
        "name = \"probe\"\n",
        "description = \"Probes bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", name = \"z-review\" }]\n",
        "\n[[agent]]\n",
        "name = \"sleeper\"\n",
        "description = \"Disabled example.\"\n",
        "disabled = true\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-sleep\" }]\n",
        "\n[fleets.review]\n",
        "description = \"Review fleet\"\n",
        "agents = [\"probe\"]\n",
        "sources = [\"peer\"]\n",
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "z-review")],
        &[],
        &[],
        Some(runtime.path()),
        extra,
    );
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start_in(&daemon, ws.path(), &["--fleet", "review"]);

    let listed = bridge.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    let description = spawn_description(&listed);
    assert!(
        description.contains("Agents:\n  probe: Probes bundles\n"),
        "{description}"
    );
    assert!(description.ends_with("\nSources: peer"), "{description}");
    assert!(!description.contains("sleeper"), "{description}");

    let agents = bridge.request(
        "a",
        "tools/call",
        call("acp_agents", json!({}), modern_meta(false)),
    );
    assert_eq!(agents["result"]["isError"], false, "{agents}");
    assert_eq!(
        agents["result"]["structuredContent"],
        json!({
            "agents": [{
                "name": "probe",
                "description": "Probes bundles",
                "state": "enabled",
                "readOnly": false,
                "bindings": ["peer"],
            }],
            "sources": ["peer"],
        }),
        "{agents}"
    );

    let outside = bridge.request(
        "p1",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "dsh", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(outside["result"]["isError"], true, "{outside}");
    assert_eq!(
        outside["result"]["structuredContent"]["code"], "not_in_fleet",
        "{outside}"
    );

    let inside = bridge.request(
        "p2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"agent": "probe", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(inside["result"]["isError"], false, "{inside}");
    let spawned = &inside["result"]["structuredContent"];
    assert_eq!(spawned["answer"], "hello worldconfig:role=z-review;");
    assert_eq!(spawned["stopReason"], "end_turn");
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let closed = bridge.request(
        "c",
        "tools/call",
        call("acp_close", json!({"handle": handle}), modern_meta(false)),
    );
    assert_eq!(closed["result"]["isError"], false, "{closed}");
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

/// An unknown fleet is never silently widened: the discovery answers
/// the daemon's `unknown_fleet` fault as a JSON-RPC error with the
/// fault code in its data, and a scoped spawn reports the same fault as
/// a tool failure.
#[ignore]
#[test]
fn a_fleet_bridge_forwards_unknown_fleet() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let bridge = Bridge::start_in(&daemon, ws.path(), &["--fleet", "nope"]);

    bridge.send(&json!({
        "jsonrpc": "2.0", "id": "l", "method": "tools/list",
        "params": {"_meta": modern_meta(false)},
    }));
    let listed = bridge.wait_response("l", AWAIT);
    assert!(listed.get("result").is_none(), "{listed}");
    assert_eq!(listed["error"]["code"], -32603);
    assert_eq!(listed["error"]["data"]["code"], "unknown_fleet");
    assert_eq!(
        listed["error"]["message"],
        "unknown_fleet: no configured fleet matches this name"
    );

    let spawned = bridge.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(spawned["result"]["isError"], true, "{spawned}");
    assert_eq!(
        spawned["result"]["structuredContent"]["code"], "unknown_fleet",
        "{spawned}"
    );
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

/// Transport and capability failures keep the base tools under
/// `--fleet`: a silent socket answers the fallback listing, a missing
/// socket reports `daemon_unavailable`, and a legacy daemon refuses the
/// scoped spawn before any frame is written. None of them retries
/// unscoped.
#[ignore]
#[test]
fn a_fleet_bridge_offline_or_legacy_lists_base_tools_only() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let (silent, stop, server) = silent_runtime();
    let offline = Bridge::start_on_in(&daemon, silent.path(), ws.path(), &["--fleet", "review"]);
    let listed = offline.request("l", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(listed["result"]["cacheScope"], "private");
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
    stop.store(true, Ordering::Relaxed);
    server.join().expect("the silent accept loop stops");

    let nowhere = private_dir();
    let unreachable =
        Bridge::start_on_in(&daemon, nowhere.path(), ws.path(), &["--fleet", "review"]);
    let spawned = unreachable.request(
        "p",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(spawned["result"]["isError"], true, "{spawned}");
    assert_eq!(
        spawned["result"]["structuredContent"]["code"], "daemon_unavailable",
        "{spawned}"
    );
    let listed = unreachable.request("l2", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);

    let entry = json!({
        "source": "peer",
        "state": "idle",
        "memoryBytes": 4096,
        "cpuUsec": 1500,
    });
    let (legacy, stop, server) = legacy_runtime(entry);
    let old = Bridge::start_on_in(&daemon, legacy.path(), ws.path(), &["--fleet", "review"]);
    let listed = old.request("l3", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
    let tools = listed["result"]["tools"]
        .as_array()
        .expect("the tools array");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("the name"))
        .collect();
    assert_eq!(names, ["acp_spawn", "acp_send", "acp_close", "acp_status"]);
    let spawned = old.request(
        "p2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(spawned["result"]["isError"], true, "{spawned}");
    let refused = &spawned["result"]["structuredContent"];
    assert_eq!(refused["code"], "fleets_unsupported", "{spawned}");
    assert!(
        refused["message"]
            .as_str()
            .expect("the refusal message")
            .contains("does not support fleets"),
        "{spawned}"
    );
    stop.store(true, Ordering::Relaxed);
    server.join().expect("the legacy server stops");
}

/// Serves one recording connection: the hello is answered, every later
/// frame is recorded and left unanswered.
fn serve_recording(stream: UnixStream, frames: &Mutex<Vec<Value>>, hello: &str) {
    let mut writer = stream
        .try_clone()
        .expect("the recording connection is duplicated");
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        if frame.get("op").and_then(Value::as_str) == Some("hello") {
            writeln!(writer, "{hello}").expect("the hello reply is written");
        } else if let Ok(mut log) = frames.lock() {
            log.push(frame);
        }
        line.clear();
    }
}

/// A private runtime directory whose socket answers one hello with
/// `hello` and records every later frame without replying, so a
/// discovery waits out its budget. The caller stops the loop before the
/// directory drops.
fn recording_runtime(
    hello: String,
    frames: Arc<Mutex<Vec<Value>>>,
) -> (tempfile::TempDir, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the recording socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let frames = Arc::clone(&frames);
                    let hello = hello.clone();
                    thread::spawn(move || serve_recording(stream, &frames, &hello));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (dir, stop, server)
}

/// A fleet-scoped bridge whose daemon accepts the handshake but never
/// answers the scoped catalog asks once per listing, always scoped, and
/// falls back to the base tools without caching the fallback.
#[ignore]
#[test]
fn a_fleet_bridge_without_a_catalog_answer_never_retries_unscoped() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let frames: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let (runtime, stop, server) = recording_runtime(
        "{\"ok\":{\"revision\":1,\"build\":\"fixture\",\"spawnAgent\":true,\"fleets\":true}}"
            .to_owned(),
        Arc::clone(&frames),
    );
    let socket = runtime.path().join("acporter.sock");
    assert!(
        wait_until(AWAIT, || UnixStream::connect(&socket).is_ok()),
        "the recording socket accepts connections"
    );
    let bridge = Bridge::start_on_in(&daemon, runtime.path(), ws.path(), &["--fleet", "review"]);

    for id in ["l1", "l2"] {
        let listed = bridge.request(id, "tools/list", json!({"_meta": modern_meta(false)}));
        assert_eq!(listed["result"]["resultType"], "complete", "{listed}");
        assert_eq!(spawn_description(&listed), SPAWN_BASE);
    }

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the recording server stops");

    let catalog: Vec<Value> = frames
        .lock()
        .expect("the frame log locks")
        .iter()
        .filter(|frame| frame["op"] == "agents")
        .cloned()
        .collect();
    assert_eq!(
        catalog.len(),
        2,
        "one catalog request per listing: {catalog:?}"
    );
    assert!(
        catalog.iter().all(|frame| frame["fleet"] == "review"),
        "every catalog request stays scoped: {catalog:?}"
    );
}

/// The fleet listing follows the live daemon like the base one: base
/// while the socket is gone, the scoped catalog once the daemon runs,
/// base again after it stops.
#[ignore]
#[test]
fn fleet_discovery_uses_fresh_data_after_recovery() {
    require_prerequisites();
    let seed = Daemon::start(&[], &[], &[]);
    let ws = private_dir();
    let runtime = private_dir();
    let bridge = Bridge::start_on_in(&seed, runtime.path(), ws.path(), &["--fleet", "review"]);

    let listed = bridge.request("d1", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);

    let extra = concat!(
        "\n[[agent]]\n",
        "name = \"probe\"\n",
        "description = \"Probes bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-review\" }]\n",
        "\n[fleets.review]\n",
        "description = \"Review fleet\"\n",
        "agents = [\"probe\"]\n",
        "sources = [\"peer\"]\n",
    );
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), extra);
    daemon.await_ready();
    let listed = bridge.request("d2", "tools/list", json!({"_meta": modern_meta(false)}));
    let description = spawn_description(&listed);
    assert!(
        description.contains("Agents:\n  probe: Probes bundles\n"),
        "{description}"
    );
    assert!(description.ends_with("\nSources: peer"), "{description}");

    daemon.stop();
    let listed = bridge.request("d3", "tools/list", json!({"_meta": modern_meta(false)}));
    assert_eq!(spawn_description(&listed), SPAWN_BASE);
}

/// Two fleet bridges on one daemon never see each other's listing:
/// interleaved `tools/list` calls answer their own scope only, because
/// each call recomputes from its own fleet.
#[ignore]
#[test]
fn fleet_discovery_never_shares_another_fleets_list() {
    require_prerequisites();
    let extra = concat!(
        "\n[[agent]]\n",
        "name = \"probe\"\n",
        "description = \"Probes bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-review\" }]\n",
        "\n[[agent]]\n",
        "name = \"audit\"\n",
        "description = \"Audits bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", value = \"z-audit\" }]\n",
        "\n[fleets.review]\n",
        "description = \"Review fleet\"\n",
        "agents = [\"probe\"]\n",
        "sources = [\"peer\"]\n",
        "\n[fleets.audit]\n",
        "description = \"Audit fleet\"\n",
        "agents = [\"audit\"]\n",
        "sources = [\"peer\"]\n",
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(runtime.path()), extra);
    daemon.await_ready();
    let ws = private_dir();
    let review = Bridge::start_in(&daemon, ws.path(), &["--fleet", "review"]);
    let audit = Bridge::start_in(&daemon, ws.path(), &["--fleet", "audit"]);

    // Interleaved across the two bridges, serialized within one: a
    // bridge answers one discovery at a time, and each recomputes from
    // its own fleet.
    for (id, bridge, own, foreign) in [
        ("r1", &review, "  probe: Probes bundles\n", "audit"),
        ("a1", &audit, "  audit: Audits bundles\n", "probe"),
        ("r2", &review, "  probe: Probes bundles\n", "audit"),
        ("a2", &audit, "  audit: Audits bundles\n", "probe"),
    ] {
        bridge.send(&json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/list",
            "params": {"_meta": modern_meta(false)},
        }));
        let listed = bridge.wait_response(id, AWAIT);
        let description = spawn_description(&listed);
        assert!(description.contains(own), "{description}");
        assert!(!description.contains(foreign), "{description}");
        assert!(description.ends_with("\nSources: peer"), "{description}");
    }
}

/// An `agent` argument spawns the first runnable binding, an explicit
/// `source` pin selects that binding, and a pin the agent does not bind
/// reports `agent_unavailable`.
#[ignore]
#[test]
fn acp_spawn_with_agent_selects_a_binding() {
    require_prerequisites();
    let extra = concat!(
        "\n[[agent]]\n",
        "name = \"probe\"\n",
        "description = \"Probes bundles\"\n",
        "\n[[agent.bind]]\n",
        "source = \"peer\"\n",
        "set = [{ id = \"role\", name = \"z-architect\" }]\n",
    );
    let runtime = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "z-architect,standard")],
        &[],
        &[],
        Some(runtime.path()),
        extra,
    );
    daemon.await_ready();
    let ws = private_dir();
    let bridge = Bridge::start(&daemon, ws.path());

    let spawned = bridge.request(
        "p1",
        "tools/call",
        call(
            "acp_spawn",
            json!({"agent": "probe", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(spawned["result"]["isError"], false, "{spawned}");
    let first = &spawned["result"]["structuredContent"];
    assert_eq!(first["answer"], "hello worldconfig:role=z-architect;");
    assert_eq!(first["stopReason"], "end_turn");
    assert!(is_handle(&first["handle"]), "{first}");
    let first_handle = first["handle"].as_str().expect("the handle").to_owned();

    let status = bridge.request(
        "s1",
        "tools/call",
        call("acp_status", json!({}), modern_meta(false)),
    );
    let session = &status["result"]["structuredContent"]["sessions"][0];
    assert_eq!(session["agent"], json!("probe"), "{status}");
    assert_eq!(session["source"], json!("peer"), "{status}");

    let pinned = bridge.request(
        "p2",
        "tools/call",
        call(
            "acp_spawn",
            json!({"agent": "probe", "source": "peer", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(pinned["result"]["isError"], false, "{pinned}");
    let second = &pinned["result"]["structuredContent"];
    assert_eq!(second["answer"], "hello worldconfig:role=z-architect;");
    assert_eq!(second["stopReason"], "end_turn");
    let second_handle = second["handle"].as_str().expect("the handle").to_owned();

    let wrong_pin = bridge.request(
        "p3",
        "tools/call",
        call(
            "acp_spawn",
            json!({"agent": "probe", "source": "dsh", "prompt": "notify"}),
            modern_meta(false),
        ),
    );
    assert_eq!(wrong_pin["result"]["isError"], true, "{wrong_pin}");
    assert_eq!(
        wrong_pin["result"]["structuredContent"]["code"], "agent_unavailable",
        "{wrong_pin}"
    );

    let closed = bridge.request(
        "c1",
        "tools/call",
        call(
            "acp_close",
            json!({"handle": first_handle}),
            modern_meta(false),
        ),
    );
    assert_eq!(closed["result"]["isError"], false, "{closed}");
    let closed = bridge.request(
        "c2",
        "tools/call",
        call(
            "acp_close",
            json!({"handle": second_handle}),
            modern_meta(false),
        ),
    );
    assert_eq!(closed["result"]["isError"], false, "{closed}");
    assert!(wait_until(Duration::from_secs(10), || daemon
        .state_dirs()
        .is_empty()));
}

#[test]
fn legacy_initialize_echoes_supported_versions_and_falls_back() {
    let runtime = private_dir();
    let ws = private_dir();
    let spawn = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_acporter"));
        command.env("XDG_RUNTIME_DIR", runtime.path());
        Bridge::start_flags(command, ws.path(), &["stdio-bridge"])
    };

    let older = spawn();
    let init = older.request(
        "i1",
        "initialize",
        json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");

    let latest = spawn();
    let init = latest.request(
        "i2",
        "initialize",
        json!({
            "protocolVersion": PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);

    let unknown = spawn();
    let init = unknown.request(
        "i3",
        "initialize",
        json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "bridge-test", "version": "0"},
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], PROTOCOL);
}
