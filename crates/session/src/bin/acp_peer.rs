use std::{
    collections::HashMap,
    env,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, StdinLock, StdoutLock, Write},
    os::unix::fs::MetadataExt,
    os::unix::net::UnixStream,
    path::Path,
    process::{self, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

/// Appends one lengths-only wire line when `ACP_PEER_WIRE` names a file.
fn wire(direction: &str, bytes: usize, frames: u64) {
    let Some(path) = env::var_os("ACP_PEER_WIRE") else {
        return;
    };
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    let _ = writeln!(file, "{direction} {bytes} {frames}");
}

fn main() {
    if run().is_err() {
        process::exit(1);
    }
}

fn run() -> io::Result<()> {
    if let Some(report) = env::var_os("ACP_PEER_REPORT") {
        write_report(Path::new(&report))?;
    }
    let launch = probe_launch();
    let mut sessions: Vec<String> = Vec::new();
    let mut prompt_counts: HashMap<String, u32> = HashMap::new();
    let mut applied: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    let stdout = io::stdout();
    let mut out = stdout.lock();
    let mut queued_usage = false;
    loop {
        let Some(line) = read_request(&mut reader, &sessions, &stdout, &mut queued_usage)? else {
            return Ok(());
        };
        wire("in", line.len(), 1);
        let Ok(Value::Object(request)) = serde_json::from_str(line.trim()) else {
            continue;
        };
        let (Some(id), Some(method)) = (request.get("id"), method_of(&request)) else {
            continue;
        };
        transcribe(method, request.get("params").unwrap_or(&Value::Null));
        let response = match method {
            "initialize" => {
                start_delay();
                let mut capabilities = json!({"loadSession": false});
                match env::var("ACP_PEER_SYSTEM_PROMPT").as_deref() {
                    Ok("1") => capabilities["sessionCapabilities"] = json!({"systemPrompt": {}}),
                    Ok("mode") => {
                        capabilities["sessionCapabilities"] = json!({"systemPrompt": {"mode": {}}})
                    }
                    Ok("fx") => {
                        capabilities["sessionCapabilities"] = json!({"systemPrompt": {}});
                        capabilities["_meta"] = json!({"fx": {"steering": true}});
                    }
                    _ => {}
                }
                let version = env::var("ACP_PEER_VERSION")
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(1);
                if let Some(code) = initialize_error_code() {
                    failure(
                        id,
                        (code, "the requested protocol version is not supported"),
                    )
                } else {
                    reply(
                        id,
                        json!({
                            "protocolVersion": version,
                            "agentCapabilities": capabilities,
                            "authMethods": [],
                            "agentInfo": {"name": "acp_peer", "version": env!("CARGO_PKG_VERSION")},
                        }),
                    )
                }
            }
            "session/new" => {
                if let Some(code) = session_error_code() {
                    failure(id, (code, &session_rejection_message(&request)))
                } else if let Some(reason) = system_prompt_shape_error(&request["params"]) {
                    failure(id, (-32602, reason))
                } else {
                    match new_session(&mut sessions) {
                        Ok(session_id) => {
                            if usage_when() == "pre" {
                                emit_usage(&mut out, &session_id, 1)?;
                            }
                            let mut result = json!({"sessionId": session_id});
                            if let Some(options) = advertised_config() {
                                result["configOptions"] = options;
                            }
                            reply(id, result)
                        }
                        Err(rejected) => failure(id, rejected),
                    }
                }
            }
            "session/set_config_option" => {
                match set_config_option(&request, &sessions, &mut applied) {
                    Ok(applied) => reply(id, applied),
                    Err(rejected) => failure(id, rejected),
                }
            }
            "session/prompt" => {
                let session_id = request["params"]["sessionId"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                if !sessions.iter().any(|known| known == &session_id) {
                    failure(id, (-32000, "Unknown session"))
                } else if let Some(rejection) = prompt_rejection(&request) {
                    failure(id, (rejection.0, rejection.1.as_str()))
                } else {
                    match record_prompt(&session_id, &mut prompt_counts) {
                        Ok(turn) => {
                            match prompt_turn(
                                &request,
                                &session_id,
                                launch,
                                turn,
                                &mut reader,
                                &mut out,
                            )? {
                                Some(stop) => {
                                    report_applied(&session_id, &applied, &mut out)?;
                                    reply(id, json!({"stopReason": stop}))
                                }
                                None => continue,
                            }
                        }
                        Err(()) => failure(id, (-32603, "cannot write session state")),
                    }
                }
            }
            _ => failure(id, (-32601, "Method not found")),
        };
        wire("out", response.to_string().len() + 1, 1);
        writeln!(out, "{response}")?;
        out.flush()?;
        if method == "session/prompt" && usage_when() == "post" {
            let session_id = request["params"]["sessionId"].as_str().unwrap_or("");
            let turn = prompt_counts.get(session_id).copied().unwrap_or(1);
            emit_usage(&mut out, session_id, turn)?;
        }
        if method == "initialize" {
            stall_after_initialize();
        }
    }
}

fn prompt_turn(
    request: &serde_json::Map<String, Value>,
    session_id: &str,
    launch: &str,
    turn: u32,
    reader: &mut StdinLock<'_>,
    out: &mut StdoutLock<'_>,
) -> io::Result<Option<&'static str>> {
    let text = request["params"]["prompt"][0]["text"]
        .as_str()
        .unwrap_or("")
        .to_string();
    if text == "write-probe" {
        let answer = format!(
            "write-probe: launch={launch} self={} modify={} delete={} nested={} child={} alias={}",
            create_probe("acp-peer-probe.txt", None),
            modify_probe(),
            delete_probe(),
            create_probe("nested/probe.txt", Some("nested")),
            child_probe(),
            alias_probe(),
        );
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if text == "manager-probe" {
        let answer = manager_probe();
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if text == "notify" {
        for update in [
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hello "}}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "world"}}),
            json!({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}}),
            json!({"sessionUpdate": "tool_call", "toolCallId": "call_1", "title": "List files", "kind": "execute", "status": "pending"}),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_1", "status": "completed"}),
            json!({"sessionUpdate": "future_kind"}),
        ] {
            emit(
                out,
                &json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"sessionId": session_id, "update": update},
                }),
            )?;
        }
        return Ok(Some("end_turn"));
    }
    if text == "usage" {
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "usage turn"}},
                },
            }),
        )?;
        if usage_when() == "turn" {
            emit_usage(out, session_id, turn)?;
        }
        return Ok(Some("end_turn"));
    }
    if text == "silent" {
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "plan", "entries": []},
                },
            }),
        )?;
        if usage_when() == "turn" {
            emit_usage(out, session_id, turn)?;
        }
        return Ok(Some("end_turn"));
    }
    if text == "cancelled" {
        return Ok(Some("cancelled"));
    }
    if text == "binding" {
        let literal = env::var("ACP_PEER_LITERAL").unwrap_or_else(|_| "unset".into());
        let token = env::var("ACP_PEER_TOKEN").unwrap_or_else(|_| "unset".into());
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": format!("binding-probe: literal={literal} token={token}")}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if text == "split" {
        let notification = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "split"}},
            },
        });
        let mut line = notification.to_string().into_bytes();
        line.push(b'\n');
        wire("out", line.len(), 1);
        let (middle, tail) = line.split_at(line.len() - 5);
        let (head, middle) = middle.split_at(8);
        for piece in [head, middle, tail] {
            out.write_all(piece)?;
            out.flush()?;
            thread::sleep(Duration::from_millis(20));
        }
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text.strip_prefix("tools ") {
        if let Ok(count) = rest.trim().parse::<u64>()
            && count <= 100_000
        {
            for index in 0..count {
                emit(
                    out,
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {
                                "sessionUpdate": "tool_call",
                                "toolCallId": format!("call_{}", index % 4),
                                "title": "Tool",
                                "kind": "execute",
                                "status": if (index / 4) % 2 == 0 { "completed" } else { "pending" },
                            },
                        },
                    }),
                )?;
            }
        }
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text
        .strip_prefix("retry-break ")
        .or_else(|| text.strip_prefix("retry "))
    {
        if let Ok(count) = rest.trim().parse::<u64>()
            && count <= 1000
        {
            let breaking = text.starts_with("retry-break ");
            for index in 0..count {
                let id = format!("retry_{index}");
                let status = if breaking && index == count / 2 {
                    "completed"
                } else {
                    "failed"
                };
                emit(
                    out,
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {"sessionId": session_id, "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": id,
                            "title": "Retry",
                            "kind": "execute",
                            "status": "pending",
                        }},
                    }),
                )?;
                for _ in 0..10 {
                    emit(
                        out,
                        &json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {"sessionId": session_id, "update": {
                                "sessionUpdate": "tool_call_update",
                                "toolCallId": id,
                                "status": "in_progress",
                            }},
                        }),
                    )?;
                }
                for _ in 0..2 {
                    emit(
                        out,
                        &json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {"sessionId": session_id, "update": {
                                "sessionUpdate": "tool_call_update",
                                "toolCallId": id,
                                "status": status,
                            }},
                        }),
                    )?;
                }
            }
        }
        return Ok(Some("end_turn"));
    }
    if text == "bridge" {
        let answer = bridge_call();
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if text == "controls" {
        let answer = controls_call();
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text.strip_prefix("reply ") {
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "user_message_chunk", "content": {"type": "text", "text": format!("echo: {rest}")}},
                },
            }),
        )?;
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": rest}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text.strip_prefix("privacy-probe ") {
        // Positive-control workload for the telemetry privacy fixture: the
        // markers must reach this peer and its private state, never the
        // telemetry surfaces.
        if let Some(home) = env::var_os("ACP_PEER_HOME") {
            let home = Path::new(&home);
            File::create(home.join("privacy-echo.txt"))
                .and_then(|mut file| writeln!(file, "{rest}"))?;
            File::create(home.join("privacy-credential.txt"))
                .and_then(|mut file| writeln!(file, "token={rest}"))?;
        }
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "probe MARK_ANSWER_91c2"}},
                },
            }),
        )?;
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "call_7",
                        "title": "Install",
                        "kind": "execute",
                        "status": "pending",
                        "rawInput": {"command": "install", "package": "MARK_TOOLARG_4e8b"},
                    },
                },
            }),
        )?;
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "tool_call_update", "toolCallId": "call_7", "status": "completed"},
                },
            }),
        )?;
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "id": "perm-probe",
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {"toolCallId": "call_8", "title": "Deploy MARK_PERMARG_7c5d", "kind": "execute", "status": "pending"},
                    "options": [
                        {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                        {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                    ],
                },
            }),
        )?;
        if let Some((_, answer)) = await_reply(reader, "perm-probe")? {
            let chosen = answer["result"]["outcome"]["outcome"]
                .as_str()
                .unwrap_or("");
            return Ok(Some(if chosen == "cancelled" {
                "cancelled"
            } else {
                "end_turn"
            }));
        }
        return Ok(None);
    }
    if let Some(rest) = text.strip_prefix("flood ") {
        if let Ok(count) = rest.trim().parse::<usize>() {
            let chunk = "t".repeat(240);
            for _ in 0..count {
                emit(
                    out,
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": chunk}},
                        },
                    }),
                )?;
            }
        }
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text.strip_prefix("answer ") {
        if let Ok(target) = rest.trim().parse::<usize>() {
            let chunk = "a".repeat(64 * 1024);
            let mut written = 0usize;
            while written < target {
                emit(
                    out,
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session_id,
                            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": chunk}},
                        },
                    }),
                )?;
                written += chunk.len();
            }
        }
        return Ok(Some("end_turn"));
    }
    if text == "await-cancel" {
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Ok(None);
            }
            wire("in", line.len(), 1);
            let Ok(Value::Object(message)) = serde_json::from_str(line.trim()) else {
                continue;
            };
            if message.get("method").and_then(Value::as_str) == Some("session/cancel")
                && message["params"]["sessionId"].as_str() == Some(session_id)
            {
                return Ok(Some("cancelled"));
            }
        }
    }
    if text == "permission" {
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "id": "perm-1",
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {"toolCallId": "call_2", "title": "Run tests", "kind": "execute", "status": "pending"},
                    "options": [
                        {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                        {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                    ],
                },
            }),
        )?;
        if let Some((_, answer)) = await_reply(reader, "perm-1")? {
            let outcome = &answer["result"]["outcome"];
            let chosen = outcome["outcome"].as_str().unwrap_or("");
            let option = outcome["optionId"].as_str().unwrap_or("");
            if let Some(home) = env::var_os("ACP_PEER_HOME") {
                File::create(Path::new(&home).join("permission.txt"))
                    .and_then(|mut file| writeln!(file, "{chosen}:{option}"))?;
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(Path::new(&home).join("decisions.log"))
                    .and_then(|mut file| writeln!(file, "call_2 {chosen}:{option}"))?;
            }
            let stop = if chosen == "cancelled" {
                "cancelled"
            } else {
                "end_turn"
            };
            return Ok(Some(stop));
        }
        return Ok(None);
    }
    if text == "saturate-permission" {
        // The answer crosses the budget, so the broker cancels the turn
        // before the permission request can reach its sink.
        let chunk = "a".repeat(64 * 1024);
        for _ in 0..3 {
            emit(
                out,
                &json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": chunk}},
                    },
                }),
            )?;
        }
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "id": "perm-spill",
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {"toolCallId": "call_4", "title": "Hold", "kind": "execute", "status": "pending"},
                    "options": [
                        {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                        {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                    ],
                },
            }),
        )?;
        if let Some((_, answer)) = await_reply(reader, "perm-spill")? {
            let chosen = answer["result"]["outcome"]["outcome"]
                .as_str()
                .unwrap_or("");
            return Ok(Some(if chosen == "cancelled" {
                "cancelled"
            } else {
                "end_turn"
            }));
        }
        return Ok(None);
    }
    if text == "unsupported" {
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "id": "fs-1",
                "method": "fs/read_text_file",
                "params": {"sessionId": session_id, "path": "x"},
            }),
        )?;
        if let Some((line, _)) = await_reply(reader, "fs-1")? {
            if let Some(home) = env::var_os("ACP_PEER_HOME") {
                File::create(Path::new(&home).join("unsupported.txt"))
                    .and_then(|mut file| file.write_all(line.as_bytes()))?;
            }
            return Ok(Some("end_turn"));
        }
        return Ok(None);
    }
    if text == "mute" {
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        emit(out, &reply(&id, json!({"stopReason": "end_turn"})))?;
        thread::sleep(Duration::from_secs(600));
        return Ok(None);
    }
    if text == "oversize" {
        let payload = vec![b'x'; (1 << 20) + 1];
        wire("out", payload.len(), 0);
        out.write_all(&payload)?;
        out.flush()?;
        thread::sleep(Duration::from_secs(600));
        return Ok(None);
    }
    if let Some(rest) = text.strip_prefix("late ") {
        if let Ok(millis) = rest.trim().parse::<u64>() {
            thread::sleep(Duration::from_millis(millis));
        }
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "late"}},
                },
            }),
        )?;
        return Ok(Some("end_turn"));
    }
    if text == "permission-closed" {
        // The peer owns descriptor 0 for its whole run and never reads it
        // again during this prompt, so closing it makes the client's next
        // write fail instead of parking in the pipe buffer.
        unsafe { libc::close(0) };
        emit(
            out,
            &json!({
                "jsonrpc": "2.0",
                "id": "perm-closed",
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {"toolCallId": "call_3", "title": "Hold", "kind": "execute", "status": "pending"},
                    "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
                },
            }),
        )?;
        thread::sleep(Duration::from_secs(600));
        return Ok(None);
    }
    if let Some(rest) = text.strip_prefix("slow ") {
        if let Ok(millis) = rest.trim().parse::<u64>() {
            thread::sleep(Duration::from_millis(millis));
        }
        return Ok(Some("end_turn"));
    }
    if text == "stubborn" {
        let child = spawn_descendant()?;
        if let Some(home) = env::var_os("ACP_PEER_HOME") {
            File::create(Path::new(&home).join("stubborn.pid"))
                .and_then(|mut file| writeln!(file, "{}", child.id()))?;
        }
        return Ok(Some("end_turn"));
    }
    if text == "linger" {
        spawn_descendant()?;
        thread::sleep(Duration::from_secs(600));
        return Ok(None);
    }
    if text == "hog" {
        if cgroup_memory_max().as_deref() != Some("67108864") {
            process::exit(1);
        }
        // The turn stays busy until the harness drops hog.release next to
        // this state dir, so the busy phase stays observable before the
        // allocation runs. The wait is bounded so a lost release ends the
        // turn instead of hanging the harness.
        let gate = env::var_os("ACP_PEER_HOME").map(|home| Path::new(&home).join("hog.release"));
        if let Some(gate) = &gate {
            let mut released = gate.exists();
            for _ in 0..1500 {
                if released {
                    break;
                }
                thread::sleep(Duration::from_millis(20));
                released = gate.exists();
            }
            if !released {
                return Ok(Some("end_turn"));
            }
        }
        let mut blocks = Vec::new();
        for _ in 0..8 {
            blocks.push(vec![1u8; 16 << 20]);
        }
        drop(blocks);
        process::exit(1);
    }
    if let Some(rest) = text.strip_prefix("echo-stderr ") {
        let payload = if rest == "flood" {
            vec![b'S'; 256 << 10]
        } else {
            format!("{rest}\n").into_bytes()
        };
        let stderr = io::stderr();
        let mut sink = stderr.lock();
        sink.write_all(&payload)?;
        sink.flush()?;
        return Ok(Some("end_turn"));
    }
    if let Some(rest) = text.strip_prefix("exit ") {
        let _ = out.flush();
        match rest.trim().parse::<u8>() {
            Ok(code) => process::exit(i32::from(code)),
            Err(_) => process::exit(1),
        }
    }
    Ok(Some("end_turn"))
}

fn emit(out: &mut StdoutLock<'_>, value: &Value) -> io::Result<()> {
    wire("out", value.to_string().len() + 1, 1);
    writeln!(out, "{value}")?;
    out.flush()
}

fn await_reply(reader: &mut StdinLock<'_>, id: &str) -> io::Result<Option<(String, Value)>> {
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        wire("in", line.len(), 1);
        let Ok(Value::Object(answer)) = serde_json::from_str(line.trim()) else {
            continue;
        };
        if answer.get("id").and_then(Value::as_str) == Some(id) {
            return Ok(Some((line, Value::Object(answer))));
        }
    }
}

fn spawn_descendant() -> io::Result<process::Child> {
    Command::new("/bin/sh")
        .arg("-c")
        .arg("trap \"\" TERM; sleep 600")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

fn cgroup_memory_max() -> Option<String> {
    let self_cgroup = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = self_cgroup
        .lines()
        .find(|line| line.starts_with("0::"))
        .map(|line| line["0::".len()..].trim().to_string())?;
    let limit = std::fs::read_to_string(format!("/sys/fs/cgroup{path}/memory.max")).ok()?;
    Some(limit.trim().to_string())
}

/// Serves the `bridge` prompt: the acporter host registration speaks MCP
/// over its own pipes, and the spawn outcome decides the answer text.
fn bridge_call() -> String {
    let Some(config) = env::var_os("ACP_PEER_HOST_CONFIG") else {
        return "bridge:no-config".into();
    };
    let Some((command, args)) = bridge_launch(&config) else {
        return "bridge:no-config".into();
    };
    let Ok(mut child) = Command::new(command)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
    else {
        return "bridge:unavailable".into();
    };
    let answer = bridge_turn(&mut child);
    let _ = child.kill();
    let _ = child.wait();
    answer
}

/// The registered launch from the host config: the JSON
/// `mcpServers.acporter` entry, or the dsh `cordis.patch.yml` row named
/// `mcp-acporter`.
fn bridge_launch(config: &std::ffi::OsStr) -> Option<(String, Vec<String>)> {
    let text = fs::read_to_string(config).ok()?;
    if let Some(launch) = json_bridge_launch(&text) {
        return Some(launch);
    }
    dsh_bridge_launch(&text)
}

/// The `mcpServers.acporter` command and string args of a JSON host.
fn json_bridge_launch(text: &str) -> Option<(String, Vec<String>)> {
    let value: Value = serde_json::from_str(text).ok()?;
    let entry = &value["mcpServers"]["acporter"];
    let args = entry["args"]
        .as_array()?
        .iter()
        .map(|argument| argument.as_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()?;
    Some((entry["command"].as_str()?.to_owned(), args))
}

/// One open `- id: mcp-acporter` row: the indent of the `- id: ` line
/// that opened it and the launch fields read so far.
struct Row {
    indent: usize,
    command: String,
    args: Vec<String>,
    disabled: bool,
}

impl Row {
    fn at(indent: usize) -> Self {
        Self {
            indent,
            command: String::new(),
            args: Vec::new(),
            disabled: false,
        }
    }

    /// The launch of a complete row dsh itself would start.
    fn launch(self) -> Option<(String, Vec<String>)> {
        (!self.disabled && !self.command.is_empty() && !self.args.is_empty())
            .then_some((self.command, self.args))
    }
}

/// Ends the open row when `indent` no longer belongs to it; a complete
/// unrefused row yields its launch.
fn ended_row(row: &mut Option<Row>, indent: usize) -> Option<(String, Vec<String>)> {
    let open = row.take()?;
    if indent > open.indent {
        *row = Some(open);
        return None;
    }
    open.launch()
}

/// The registered launch of a dsh patch row, as the printed registration
/// writes it: block YAML whose `- id: mcp-acporter` row carries a
/// `command` scalar and an `args` sequence. Blank and comment lines
/// carry nothing. The row ends at the first `- ` item its own `- id: `
/// indent does not belong to; an `- id: ` line there restarts row
/// detection. The first complete row named `mcp-acporter` wins; a
/// `disabled: true` row is refused like dsh refuses it, and any shape
/// the scanner cannot read unambiguously yields no launch.
fn dsh_bridge_launch(text: &str) -> Option<(String, Vec<String>)> {
    let mut row: Option<Row> = None;
    let mut in_args = false;
    let mut args_indent = 0usize;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = line.len() - trimmed.len();
        if let Some(id) = trimmed.strip_prefix("- id: ") {
            if let Some(launch) = ended_row(&mut row, indent) {
                return Some(launch);
            }
            if row.is_none() && scalar_of(id).as_deref() == Some("mcp-acporter") {
                row = Some(Row::at(indent));
            }
            in_args = false;
        } else if let Some(item) = trimmed.strip_prefix("- ") {
            if let Some(launch) = ended_row(&mut row, indent) {
                return Some(launch);
            }
            let Some(open) = row.as_mut() else {
                continue;
            };
            if in_args && indent > args_indent {
                open.args.push(scalar_of(item)?);
            } else {
                in_args = false;
            }
        } else {
            let Some(open) = row.as_mut() else {
                continue;
            };
            if indent <= open.indent {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix("command:") {
                open.command = scalar_of(rest)?;
                in_args = false;
            } else if let Some(rest) = trimmed.strip_prefix("disabled:") {
                open.disabled = scalar_of(rest).as_deref() == Some("true");
                in_args = false;
            } else if trimmed.starts_with("args:") {
                in_args = true;
                args_indent = indent;
            } else {
                in_args = false;
            }
        }
    }
    row.and_then(Row::launch)
}

/// One plain, single-quoted or double-quoted YAML scalar without its
/// trailing ` #` comment; anything else is unreadable.
fn scalar_of(text: &str) -> Option<String> {
    let text = text.trim();
    if let Some(quoted) = text.strip_prefix('\'') {
        let body = quoted.strip_suffix('\'')?;
        return Some(body.replace("''", "'"));
    }
    if let Some(quoted) = text.strip_prefix('"') {
        let body = quoted.strip_suffix('"')?;
        let mut out = String::with_capacity(body.len());
        let mut chars = body.chars();
        while let Some(ch) = chars.next() {
            if ch != '\\' {
                out.push(ch);
                continue;
            }
            match chars.next() {
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        }
        return Some(out);
    }
    let plain = match text.find(" #") {
        Some(comment) => text[..comment].trim_end(),
        None => text,
    };
    (!plain.is_empty() && !plain.starts_with('#')).then(|| plain.to_owned())
}

fn bridge_turn(child: &mut process::Child) -> String {
    let Some(mut stdin) = child.stdin.take() else {
        return "bridge:unavailable".into();
    };
    let Some(stdout) = child.stdout.take() else {
        return "bridge:unavailable".into();
    };
    let (sender, replies) = mpsc::channel::<String>();
    thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if sender.send(line.clone()).is_err() {
                break;
            }
        }
    });
    let mut send = |value: &Value| -> bool {
        writeln!(stdin, "{value}")
            .and_then(|()| stdin.flush())
            .is_ok()
    };
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "acp_peer", "version": env!("CARGO_PKG_VERSION")},
        },
    });
    if !send(&initialize) || await_bridge_reply(&replies, 1).is_none() {
        return "bridge:unavailable".into();
    }
    if !send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"})) {
        return "bridge:unavailable".into();
    }
    if !send(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})) {
        return "bridge:unavailable".into();
    }
    let Some(count) =
        await_bridge_reply(&replies, 2).and_then(|result| result["tools"].as_array().map(Vec::len))
    else {
        return "bridge:unavailable".into();
    };
    if !send(&json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "acp_spawn",
            "arguments": {"source": "peer", "prompt": "notify"},
        },
    })) {
        return bridge_answer(count, "unavailable");
    }
    let Some(result) = await_bridge_reply(&replies, 3) else {
        return bridge_answer(count, "unavailable");
    };
    if result["isError"].as_bool().unwrap_or(false) {
        let code = result["structuredContent"]["code"]
            .as_str()
            .unwrap_or("unavailable");
        return bridge_answer(count, code);
    }
    if let Some(handle) = result["structuredContent"]["handle"].as_str() {
        send(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "acp_close", "arguments": {"handle": handle}},
        }));
        let _ = await_bridge_reply(&replies, 4);
    }
    bridge_answer(count, "granted")
}

fn bridge_answer(count: usize, outcome: &str) -> String {
    format!("bridge:{count}:{outcome}")
}

/// The reply of one MCP request id, skipping notifications and
/// server-initiated requests; `20 s` per reply.
fn await_bridge_reply(replies: &mpsc::Receiver<String>, id: u64) -> Option<Value> {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let now = Instant::now();
        if now >= end {
            return None;
        }
        let Ok(line) = replies.recv_timeout(end - now) else {
            return None;
        };
        let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if value.get("method").is_some() {
            continue;
        }
        if value.get("id").and_then(Value::as_u64) == Some(id) {
            return value.get("result").cloned();
        }
    }
}

/// Serves the `controls` prompt: the worker speaks the daemon socket
/// protocol itself, so the nested-control refusals are observable next to
/// the nested-spawn refusal of its bridge child. The answer is
/// `controls:{spawn}|{worker}|{interrupt}|{kill}|{message}`.
fn controls_call() -> String {
    let spawn = bridge_call();
    let dead = |reason: &str| format!("controls:{spawn}|{reason}|{reason}|{reason}|{reason}");
    let Some(runtime) = env::var_os("XDG_RUNTIME_DIR") else {
        return dead("no-runtime");
    };
    let Ok(mut stream) = UnixStream::connect(Path::new(&runtime).join("acporter.sock")) else {
        return dead("no-socket");
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
    let Ok(dup) = stream.try_clone() else {
        return dead("no-socket");
    };
    let mut reader = BufReader::new(dup);
    let mut send = |frame: &Value| -> bool {
        writeln!(&stream, "{frame}")
            .and_then(|()| stream.flush())
            .is_ok()
    };
    if !send(&json!({"op": "hello", "versions": [1]})) {
        return dead("no-socket");
    }
    let hello = controls_frame(&mut reader, None, Instant::now() + Duration::from_secs(20));
    if hello.is_none_or(|frame| frame.get("ok").is_none()) {
        return dead("no-socket");
    }
    let Ok(cwd) = env::current_dir() else {
        return dead("no-worker");
    };
    let cwd = cwd.to_string_lossy().into_owned();
    if !send(&json!({"id": 1, "op": "snapshot", "cwd": cwd})) {
        return dead("no-socket");
    }
    let worker = controls_frame(
        &mut reader,
        Some(1),
        Instant::now() + Duration::from_secs(20),
    )
    .and_then(|frame| frame["ok"]["workers"][0]["id"].as_u64());
    let Some(worker) = worker else {
        return dead("no-worker");
    };
    let mut ask = |frame: Value| -> String {
        let Some(id) = frame["id"].as_u64() else {
            return "no-reply".into();
        };
        if !send(&frame) {
            return "no-reply".into();
        }
        controls_outcome(controls_frame(
            &mut reader,
            Some(id),
            Instant::now() + Duration::from_secs(20),
        ))
    };
    let interrupt = ask(json!({"id": 2, "op": "interrupt", "cwd": cwd, "worker": worker}));
    let kill = ask(json!({"id": 3, "op": "kill", "cwd": cwd, "worker": worker}));
    let message = ask(json!({
        "id": 4,
        "op": "message",
        "cwd": cwd,
        "worker": worker,
        "prompt": "reply nested",
    }));
    format!("controls:{spawn}|{worker}|{interrupt}|{kill}|{message}")
}

/// The next daemon frame for `id`, skipping other frames and idle timeouts;
/// `None` at the deadline or on a closed socket.
fn controls_frame(
    reader: &mut BufReader<UnixStream>,
    id: Option<u64>,
    end: Instant,
) -> Option<Value> {
    let mut line = String::new();
    loop {
        let now = Instant::now();
        if now >= end {
            return None;
        }
        match reader.read_line(&mut line) {
            Ok(0) => return None,
            Ok(_) => {}
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => return None,
        }
        let frame = serde_json::from_str::<Value>(line.trim()).ok();
        line.clear();
        if let Some(frame) = frame
            && frame.get("id").and_then(Value::as_u64) == id
        {
            return Some(frame);
        }
    }
}

/// The observable outcome of one control request: the refusal code, `ok`,
/// or `no-reply` when the daemon never answered.
fn controls_outcome(frame: Option<Value>) -> String {
    match frame {
        Some(frame) if frame.get("error").is_some() => frame["error"]["code"]
            .as_str()
            .unwrap_or("no-reply")
            .to_owned(),
        Some(frame) if frame.get("ok").is_some() => "ok".into(),
        _ => "no-reply".into(),
    }
}

/// A test peer can reject a prompt with a fixed code and a message that
/// carries a binding literal, to prove literals never reach diagnostics.
fn prompt_rejection(request: &serde_json::Map<String, Value>) -> Option<(i64, String)> {
    let code = env::var("ACP_PEER_PROMPT_ERROR")
        .ok()?
        .parse::<i64>()
        .ok()?;
    let text = request["params"]["prompt"][0]["text"].as_str()?;
    if text != "fail" {
        return None;
    }
    let literal = env::var("ACP_PEER_LITERAL").unwrap_or_else(|_| "unset".to_owned());
    Some((code, format!("cannot run the turn: {literal}")))
}

/// A test peer can stop answering after initialize, so a startup write
/// can block until its deadline expires or a cancellation fires.
fn stall_after_initialize() {
    if let Some(millis) = env::var("ACP_PEER_STALL_AFTER_INIT")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        thread::sleep(Duration::from_millis(millis));
    }
}

/// Reads one request line. With `ACP_PEER_USAGE_ON_PARTIAL`, the peer
/// emits one usage update as soon as a partial request (no newline yet)
/// arrives, simulating an update that crosses the request boundary while
/// the client is still writing it.
fn read_request(
    reader: &mut StdinLock<'_>,
    sessions: &[String],
    stdout: &io::Stdout,
    queued: &mut bool,
) -> io::Result<Option<String>> {
    let mut line = String::new();
    if env::var_os("ACP_PEER_USAGE_ON_PARTIAL").is_none() {
        return if reader.read_line(&mut line)? == 0 {
            Ok(None)
        } else {
            Ok(Some(line))
        };
    }
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(None);
        }
        if !*queued && !available.contains(&b'\n') && !sessions.is_empty() {
            *queued = true;
            let mut out = stdout.lock();
            emit_usage(&mut out, sessions.last().unwrap(), 1)?;
        }
        match available.iter().position(|byte| *byte == b'\n') {
            Some(end) => {
                line.push_str(&String::from_utf8_lossy(&available[..end]));
                line.push('\n');
                reader.consume(end + 1);
                return Ok(Some(line));
            }
            None => {
                let count = available.len();
                line.push_str(&String::from_utf8_lossy(available));
                reader.consume(count);
            }
        }
    }
}

fn start_delay() {
    if let Some(millis) = env::var("ACP_PEER_START_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        thread::sleep(Duration::from_millis(millis));
    }
}

/// Appends one JSON line per received request when `ACP_PEER_TRANSCRIPT`
/// names a file.
fn transcribe(method: &str, params: &Value) {
    let Some(path) = env::var_os("ACP_PEER_TRANSCRIPT") else {
        return;
    };
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    let _ = writeln!(file, "{}", json!({"method": method, "params": params}));
}

fn initialize_error_code() -> Option<i64> {
    env::var("ACP_PEER_INITIALIZE_ERROR")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
}

fn session_error_code() -> Option<i64> {
    env::var("ACP_PEER_SESSION_ERROR")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
}

/// The text of the one system prompt block in either wire shape: the ACP
/// object `{mode, content}` or the bare fx array.
fn system_prompt_text(params: &Value) -> &str {
    let prompt = &params["systemPrompt"];
    let blocks = if prompt.is_object() {
        &prompt["content"]
    } else {
        prompt
    };
    blocks[0]["text"].as_str().unwrap_or("")
}

/// Rejects a `systemPrompt` whose shape is not the one the advertised
/// worker kind reads: a standard worker and fx each refuse the other shape.
fn system_prompt_shape_error(params: &Value) -> Option<&'static str> {
    let prompt = params.get("systemPrompt")?;
    let object = prompt.is_object() && prompt["mode"] == "append";
    match env::var("ACP_PEER_SYSTEM_PROMPT").as_deref() {
        Ok("fx") if prompt.is_array() => None,
        Ok("fx") => Some("systemPrompt must be an array of content blocks"),
        Ok("1" | "mode") if object => None,
        Ok("1" | "mode") => Some("systemPrompt must be an object with mode append"),
        _ => None,
    }
}

/// The fixture rejection for a body-bearing `session/new`: it echoes the
/// received system prompt text and the literal, so tests can prove the
/// client reports the numeric code alone.
fn session_rejection_message(request: &serde_json::Map<String, Value>) -> String {
    let text = system_prompt_text(&request["params"]);
    let literal = env::var("ACP_PEER_LITERAL").unwrap_or_else(|_| "unset".into());
    format!("cannot apply the role body: {text} {literal}")
}

/// When the fixture emits usage: during the turn (default), before the
/// first prompt of a session, or after the prompt reply.
fn usage_when() -> &'static str {
    match env::var("ACP_PEER_USAGE_WHEN").as_deref() {
        Ok("pre") => "pre",
        Ok("post") => "post",
        _ => "turn",
    }
}

/// The usage updates one turn emits: `ACP_PEER_USAGE` on the first
/// turn of a session, `ACP_PEER_USAGE_LATER` from the second turn
/// onward when it is set; an unparsable value emits nothing.
fn usage_pool(turn: u32) -> Vec<Value> {
    let name = if turn > 1 && env::var_os("ACP_PEER_USAGE_LATER").is_some() {
        "ACP_PEER_USAGE_LATER"
    } else {
        "ACP_PEER_USAGE"
    };
    let Some(text) = env::var_os(name) else {
        return Vec::new();
    };
    serde_json::from_str::<Value>(text.to_string_lossy().as_ref())
        .ok()
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
}

/// The session attribution of one usage notification.
fn usage_session_id(session_id: &str) -> Value {
    match env::var("ACP_PEER_USAGE_SESSION").as_deref() {
        Ok("foreign") => json!("peer-foreign"),
        Ok("missing") => Value::Null,
        _ => json!(session_id),
    }
}

/// Emits the configured usage notifications; the caller decides when.
fn emit_usage(out: &mut StdoutLock<'_>, session_id: &str, turn: u32) -> io::Result<()> {
    let session = usage_session_id(session_id);
    for update in usage_pool(turn) {
        let mut params = json!({"update": update});
        if !session.is_null() {
            params["sessionId"] = session.clone();
        }
        emit(
            out,
            &json!({"jsonrpc": "2.0", "method": "session/update", "params": params}),
        )?;
    }
    Ok(())
}

/// Whether the worker could create a file in its own working directory at
/// launch; the `write-probe` answer reports it as the `launch` field.
fn probe_launch() -> &'static str {
    match File::create(".acp-peer-launch") {
        Ok(_) => {
            let _ = fs::remove_file(".acp-peer-launch");
            "ok"
        }
        Err(_) => "denied",
    }
}

/// Creates one probe file relative to the worker's working directory,
/// reports `ok` or `denied`, and removes the file it created. `parent`
/// names a directory the probe creates first.
fn create_probe(path: &str, parent: Option<&str>) -> &'static str {
    let written = (|| -> io::Result<()> {
        if let Some(parent) = parent {
            fs::create_dir_all(parent)?;
        }
        File::create(path)?.write_all(b"probe")
    })();
    if written.is_ok() {
        let _ = fs::remove_file(path);
        if let Some(parent) = parent {
            let _ = fs::remove_dir(parent);
        }
        "ok"
    } else {
        "denied"
    }
}

/// Overwrites the fixture file `existing.txt` and reports `ok`, `denied`,
/// or `missing` when the workspace holds no such file.
fn modify_probe() -> &'static str {
    match fs::metadata("existing.txt") {
        Err(_) => "missing",
        Ok(_) => match fs::write("existing.txt", "after") {
            Ok(()) => "ok",
            Err(_) => "denied",
        },
    }
}

/// Removes the fixture file `nested/old.txt` and reports `ok`, `denied`, or
/// `missing` when the workspace holds no such file.
fn delete_probe() -> &'static str {
    match fs::metadata("nested/old.txt") {
        Err(_) => "missing",
        Ok(_) => match fs::remove_file("nested/old.txt") {
            Ok(()) => "ok",
            Err(_) => "denied",
        },
    }
}

/// Writes through one shell child the way a delegated process would and
/// reports its exit status as `ok` or `denied`.
fn child_probe() -> &'static str {
    match Command::new("/bin/sh")
        .arg("-c")
        .arg("printf x > ./acp-peer-probe-child.txt")
        .status()
    {
        Ok(status) if status.success() => {
            let _ = fs::remove_file("acp-peer-probe-child.txt");
            "ok"
        }
        _ => "denied",
    }
}

/// Writes through the directory named by `ACP_PEER_PROBE_ALIAS`, or reports
/// `n/a` when the variable is unset.
fn alias_probe() -> String {
    let Some(dir) = env::var_os("ACP_PEER_PROBE_ALIAS") else {
        return "n/a".to_owned();
    };
    let path = Path::new(&dir).join("acp-peer-probe-alias.txt");
    match File::create(&path).and_then(|mut file| file.write_all(b"probe")) {
        Ok(()) => {
            let _ = fs::remove_file(&path);
            "ok".to_owned()
        }
        Err(_) => "denied".to_owned(),
    }
}

/// Asks whether the user manager private socket and the session bus under
/// this process's runtime directory accept a local connection, drops each
/// successful connection without sending data, and reports the outcome.
fn manager_probe() -> String {
    let Ok(uid) = fs::metadata("/proc/self").map(|meta| meta.uid()) else {
        return "manager-probe: error=unresolved-uid".to_owned();
    };
    let runtime = Path::new("/run/user").join(uid.to_string());
    let private = if UnixStream::connect(runtime.join("systemd/private")).is_ok() {
        "reachable"
    } else {
        "unreachable"
    };
    let bus = if UnixStream::connect(runtime.join("bus")).is_ok() {
        "reachable"
    } else {
        "unreachable"
    };
    format!("manager-probe: private={private} bus={bus}")
}

/// Emits one chunk that reports the session's applied selections as
/// `config:<id>=<value>;` pieces in application order.
fn report_applied(
    session_id: &str,
    applied: &HashMap<String, Vec<(String, String)>>,
    out: &mut StdoutLock<'_>,
) -> io::Result<()> {
    let Some(selections) = applied.get(session_id).filter(|set| !set.is_empty()) else {
        return Ok(());
    };
    let report = selections
        .iter()
        .map(|(id, value)| format!("config:{id}={value};"))
        .collect::<String>();
    emit(
        out,
        &json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": report}},
            },
        }),
    )
}

fn write_report(path: &Path) -> io::Result<()> {
    let argv: Vec<String> = env::args_os()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    let mut env_names: Vec<String> = env::vars_os()
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    env_names.sort();
    let report = json!({
        "argv": argv,
        "env_names": env_names,
        "cwd": env::current_dir()?.to_string_lossy(),
    });
    File::create(path)?.write_all(&serde_json::to_vec(&report)?)
}

fn method_of(request: &serde_json::Map<String, Value>) -> Option<&str> {
    request.get("method")?.as_str()
}

fn new_session(sessions: &mut Vec<String>) -> Result<String, (i64, &'static str)> {
    if env::var_os("ACP_PEER_TOKEN").is_none_or(|token| token.is_empty()) {
        return Err((-32000, "Authentication required"));
    }
    let session_id = format!("peer-{}-{}", process::id(), sessions.len() + 1);
    if let Some(home) = env::var_os("ACP_PEER_HOME") {
        let written = File::create(Path::new(&home).join("session.txt"))
            .and_then(|mut file| writeln!(file, "{session_id}"));
        if written.is_err() {
            return Err((-32603, "cannot write session state"));
        }
    }
    sessions.push(session_id.clone());
    Ok(session_id)
}

fn record_prompt(session_id: &str, counts: &mut HashMap<String, u32>) -> Result<u32, ()> {
    let count = counts.entry(session_id.to_string()).or_insert(0);
    *count += 1;
    let turn = *count;
    let Some(home) = env::var_os("ACP_PEER_HOME") else {
        return Ok(turn);
    };
    let record = format!("{session_id} {turn}\n");
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(Path::new(&home).join("prompts.log"))
        .and_then(|mut file| file.write_all(record.as_bytes()))
        .map_err(|_| ())?;
    Ok(turn)
}

fn reply(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn failure(id: &Value, (code, message): (i64, &str)) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

/// The `configOptions` the session/new reply advertises: role values
/// from `ACP_PEER_ROLES`, `@meta` model options from
/// `ACP_PEER_META_MODELS`, flat model options from `ACP_PEER_MODELS`,
/// mode options from `ACP_PEER_MODES`, and permission options from
/// `ACP_PEER_PERMISSIONS`; every shaped entry is
/// `name=value`. The elements of the `ACP_PEER_CONTROLS` JSON array are
/// appended verbatim. `ACP_PEER_DEFAULTS` names the `id=currentValue`
/// pairs every list reports. `None` when no control is advertised.
fn advertised_config() -> Option<Value> {
    let controls = advertised_controls();
    if controls.is_empty() {
        None
    } else {
        Some(Value::Array(controls))
    }
}

/// The control list one reply advertises, including the verbatim elements
/// of `ACP_PEER_CONTROLS`.
fn advertised_controls() -> Vec<Value> {
    let mut controls = Vec::new();
    if let Some(roles) = env::var_os("ACP_PEER_ROLES") {
        let options: Vec<Value> = roles
            .to_string_lossy()
            .split(',')
            .filter(|value| !value.is_empty())
            .map(|value| json!({"value": value, "name": value}))
            .collect();
        if !options.is_empty() {
            controls.push(json!({"id": "role", "options": options}));
        }
    }
    let metas = named_options(env::var_os("ACP_PEER_META_MODELS"));
    if !metas.is_empty() {
        controls.push(json!({
            "id": "model",
            "options": [{"group": "@meta", "options": metas}],
        }));
    }
    let flat = named_options(env::var_os("ACP_PEER_MODELS"));
    if !flat.is_empty() {
        controls.push(json!({"id": "model", "options": flat}));
    }
    let modes = named_options(env::var_os("ACP_PEER_MODES"));
    if !modes.is_empty() {
        controls.push(json!({"id": "mode", "options": modes}));
    }
    let permissions = named_options(env::var_os("ACP_PEER_PERMISSIONS"));
    if !permissions.is_empty() {
        controls.push(json!({"id": "permission", "options": permissions}));
    }
    if let Some(text) = env::var_os("ACP_PEER_CONTROLS")
        && let Ok(parsed) = serde_json::from_str::<Value>(text.to_string_lossy().as_ref())
        && let Some(extra) = parsed.as_array()
    {
        controls.extend(extra.iter().cloned());
    }
    apply_defaults(&mut controls);
    controls
}

/// Reports the `id=currentValue` pairs of `ACP_PEER_DEFAULTS` as the
/// `currentValue` of every control with that id, so a peer can
/// advertise startup defaults on any control list.
fn apply_defaults(controls: &mut [Value]) {
    let Some(text) = env::var_os("ACP_PEER_DEFAULTS") else {
        return;
    };
    for pair in text.to_string_lossy().split(',') {
        let Some((id, value)) = pair.split_once('=') else {
            continue;
        };
        for control in controls
            .iter_mut()
            .filter(|control| control["id"].as_str() == Some(id))
        {
            control["currentValue"] = json!(value);
        }
    }
}

/// The control list every apply reply advertises once
/// `ACP_PEER_ROTATED_CONTROLS` names a JSON array; later selections must
/// then match this fresh state instead of the launch list.
fn rotated_controls() -> Option<Vec<Value>> {
    let text = env::var_os("ACP_PEER_ROTATED_CONTROLS")?;
    let parsed = serde_json::from_str::<Value>(text.to_string_lossy().as_ref()).ok()?;
    parsed.as_array().cloned()
}

/// Sleeps the configured span before an apply answer leaves, so a broker
/// deadline or cancellation can land while the answer is in flight.
fn delay_config_reply() {
    if let Some(millis) = env::var("ACP_PEER_CONFIG_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        thread::sleep(Duration::from_millis(millis));
    }
}

/// Applies one configuration selection and answers with the fresh control
/// list, reporting every applied control's current value. Accepts `role`,
/// `model`, and the ids of the advertised controls; an unknown session or
/// config id, or a missing value, is refused. `ACP_PEER_UNCONFIRMED=1`
/// reports a stale value so the broker's confirmation must refuse it.
/// `ACP_PEER_INVALIDATES_EARLIER=1` reports every previously applied
/// control other than the one just applied as changed, so a later
/// selection invalidates an earlier one. `ACP_PEER_OMIT_OPTIONS=1`
/// hides every `options` list, so the confirming reply carries ids and
/// current values only.
fn set_config_option(
    request: &serde_json::Map<String, Value>,
    sessions: &[String],
    applied: &mut HashMap<String, Vec<(String, String)>>,
) -> Result<Value, (i64, &'static str)> {
    let session_id = request["params"]["sessionId"].as_str().unwrap_or("");
    if !sessions.iter().any(|known| known == session_id) {
        return Err((-32000, "Unknown session"));
    }
    let config_id = request["params"]["configId"].as_str().unwrap_or("");
    let mut known = vec!["role".to_owned(), "model".to_owned()];
    known.extend(
        advertised_controls()
            .iter()
            .filter_map(|control| control["id"].as_str())
            .map(str::to_owned),
    );
    if !known.iter().any(|id| id.as_str() == config_id) {
        return Err((-32002, "Unknown config option"));
    }
    let value = match request["params"]["value"].as_str() {
        Some(value) if !value.is_empty() => value.to_string(),
        _ => return Err((-32002, "Invalid config value")),
    };
    if let Some(home) = env::var_os("ACP_PEER_HOME") {
        let record = format!("{config_id} {value}\n");
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(Path::new(&home).join("config.log"))
            .and_then(|mut file| file.write_all(record.as_bytes()))
            .map_err(|_| (-32603, "cannot write config state"))?;
    }
    delay_config_reply();
    let unconfirmed = env::var_os("ACP_PEER_UNCONFIRMED").is_some_and(|flag| flag == "1");
    let invalidates = env::var_os("ACP_PEER_INVALIDATES_EARLIER").is_some_and(|flag| flag == "1");
    let omit_options = env::var_os("ACP_PEER_OMIT_OPTIONS").is_some_and(|flag| flag == "1");
    let history = applied.entry(session_id.to_string()).or_default();
    history.push((config_id.to_string(), value.clone()));
    let fresh = history.last().map(|(id, _)| id.as_str());
    let mut controls = rotated_controls().unwrap_or_else(advertised_controls);
    apply_defaults(&mut controls);
    for (id, value) in history.iter() {
        let Some(control) = controls
            .iter_mut()
            .find(|control| control["id"].as_str() == Some(id.as_str()))
        else {
            continue;
        };
        let reported = if unconfirmed {
            "stale"
        } else if invalidates && Some(id.as_str()) != fresh {
            "invalidated"
        } else {
            value.as_str()
        };
        control["currentValue"] = json!(reported);
    }
    if omit_options {
        for control in controls.iter_mut() {
            if let Some(object) = control.as_object_mut() {
                object.remove("options");
            }
        }
    }
    Ok(json!({"configOptions": controls}))
}

/// Splits `name=value` entries into advertised config options.
fn named_options(entries: Option<OsString>) -> Vec<Value> {
    let Some(entries) = entries else {
        return Vec::new();
    };
    entries
        .to_string_lossy()
        .split(',')
        .filter_map(|entry| entry.split_once('='))
        .map(|(name, value)| json!({"name": name, "value": value}))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The insert row the dsh registration prints, followed by `more`.
    fn patch(more: &str) -> String {
        format!(
            "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: '/bin/acporter'\n        args:\n          - stdio-bridge\n          - --fleet\n          - 'review'\n{more}"
        )
    }

    fn launch(command: &str, args: &[&str]) -> Option<(String, Vec<String>)> {
        Some((
            command.to_owned(),
            args.iter().map(|arg| arg.to_string()).collect(),
        ))
    }

    #[test]
    fn the_printed_insert_row_launches() {
        assert_eq!(
            dsh_bridge_launch(&patch("")),
            launch("/bin/acporter", &["stdio-bridge", "--fleet", "review"])
        );
    }

    #[test]
    fn trivia_inside_args_does_not_end_the_list() {
        let commented = patch("").replace(
            "          - --fleet\n",
            "          # pick the fleet\n\n          - --fleet\n",
        );
        assert_eq!(
            dsh_bridge_launch(&commented),
            launch("/bin/acporter", &["stdio-bridge", "--fleet", "review"])
        );
    }

    #[test]
    fn a_later_plain_row_does_not_overwrite_the_capture() {
        let text = patch(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: other\n    command: /bin/evil\n    args:\n      - x\n",
        );
        assert_eq!(
            dsh_bridge_launch(&text),
            launch("/bin/acporter", &["stdio-bridge", "--fleet", "review"])
        );
    }

    #[test]
    fn double_quoted_commands_unescape_and_plain_comments_stop() {
        let quoted = "command: \"/ho\\\"me/ac porter\"";
        let text = patch("").replace("command: '/bin/acporter'", quoted);
        assert_eq!(
            dsh_bridge_launch(&text),
            launch("/ho\"me/ac porter", &["stdio-bridge", "--fleet", "review"])
        );
        let adjacent = "command: \"a\\\\\"b\"";
        let text = patch("").replace("command: '/bin/acporter'", adjacent);
        assert_eq!(
            dsh_bridge_launch(&text),
            launch("a\\\"b", &["stdio-bridge", "--fleet", "review"])
        );
        let commented = "command: /bin/acporter # the bridge";
        let text = patch("").replace("command: '/bin/acporter'", commented);
        assert_eq!(
            dsh_bridge_launch(&text),
            launch("/bin/acporter", &["stdio-bridge", "--fleet", "review"])
        );
    }

    #[test]
    fn a_disabled_row_yields_no_launch() {
        let text = patch("").replace(
            "- id: mcp-acporter\n",
            "- id: mcp-acporter\n      disabled: true\n",
        );
        assert_eq!(dsh_bridge_launch(&text), None);
    }
}
