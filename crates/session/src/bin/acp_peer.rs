use std::{
    env,
    fs::File,
    io::{self, BufRead, Write},
    path::Path,
    process,
};

use serde_json::{Value, json};

fn main() {
    if run().is_err() {
        process::exit(1);
    }
}

fn run() -> io::Result<()> {
    if let Some(report) = env::var_os("ACP_PEER_REPORT") {
        write_report(Path::new(&report))?;
    }
    let mut sessions = 0;
    for line in io::stdin().lock().lines() {
        let Ok(line) = line else { continue };
        let Ok(Value::Object(request)) = serde_json::from_str(&line) else {
            continue;
        };
        let (Some(id), Some(method)) = (request.get("id"), method_of(&request)) else {
            continue;
        };
        let response = match method {
            "initialize" => reply(
                id,
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {"loadSession": false},
                    "authMethods": [],
                    "agentInfo": {"name": "acp_peer", "version": env!("CARGO_PKG_VERSION")},
                }),
            ),
            "session/new" => match new_session(&mut sessions) {
                Ok(session_id) => reply(id, json!({"sessionId": session_id})),
                Err(rejected) => failure(id, rejected),
            },
            "session/prompt" => reply(id, json!({"stopReason": "end_turn"})),
            _ => failure(id, (-32601, "Method not found")),
        };
        writeln!(io::stdout().lock(), "{response}")?;
        io::stdout().flush()?;
    }
    Ok(())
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

fn new_session(sessions: &mut u32) -> Result<String, (i64, &'static str)> {
    if env::var_os("ACP_PEER_TOKEN").is_none_or(|token| token.is_empty()) {
        return Err((-32000, "Authentication required"));
    }
    *sessions += 1;
    let session_id = format!("peer-{}-{sessions}", process::id());
    if let Some(home) = env::var_os("ACP_PEER_HOME") {
        let written = File::create(Path::new(&home).join("session.txt"))
            .and_then(|mut file| writeln!(file, "{session_id}"));
        if written.is_err() {
            return Err((-32603, "cannot write session state"));
        }
    }
    Ok(session_id)
}

fn reply(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn failure(id: &Value, (code, message): (i64, &str)) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}
