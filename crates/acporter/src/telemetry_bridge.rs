//! The read-only telemetry bridge: JSON-RPC over stdio serving the
//! snapshot, history and events tools to analyst MCP clients. It shares
//! the protocol envelope code with the session bridge but keeps its own
//! server identity and never drives a session operation.

use std::env;
use std::ffi::OsString;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::process;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

use crate::analyst::{
    EVENT_LOOKBACK_MS, EVENT_MAX_LIMIT, code_line, events_window_error, read_code,
};
use crate::client::{CallError, Client, ConnectError};
use crate::endpoint;
use crate::help;
use crate::ipc::{self, Request};
use crate::mcp::{self, Identity, Inbound, Legacy, LegacyState, McpError, Parsed};

/// Budget of one analyst read; every telemetry operation is a bounded
/// daemon call.
const CALL: Duration = Duration::from_secs(60);

const INSTRUCTIONS: &str = "Read-only telemetry of the local ACP broker: live snapshot, minute history with findings, and a content-free event journal. No prompts, answers, paths or handles are recorded. Omit cwd for all workspaces.";

/// The identity of the telemetry bridge, independent of the session
/// bridge's `acporter` name.
const IDENTITY: Identity = Identity {
    name: "acporter-telemetry",
    instructions: INSTRUCTIONS,
};

const TIMEOUT_MESSAGE: &str = "the daemon did not answer in time";
const UNAVAILABLE_MESSAGE: &str = "the daemon socket is unreachable";

/// The largest encoded id a reply echoes, capped at 512 bytes
/// independently of the IPC page reserve: the bounded static error
/// still fits one frame with such an id attached, whatever the daemon
/// returned.
const ID_LIMIT: usize = 512;

/// The type of one tool argument.
enum Kind {
    Str,
    Int,
}

/// One read-only tool: order and schemas are part of the contract.
struct Tool {
    name: &'static str,
    description: &'static str,
    fields: &'static [(&'static str, Kind)],
}

const TOOLS: &[Tool] = &[
    Tool {
        name: "acp_telemetry",
        description: "Read the live telemetry snapshot: scope, slots, workers, turns, outcomes, rejections, coverage and storage health. With cwd, one workspace; omitted, every workspace.",
        fields: &[("cwd", Kind::Str)],
    },
    Tool {
        name: "acp_history",
        description: "Read minute history rows and findings. With cwd, one workspace; omitted, every workspace. from and to are Unix minutes. A cursor page repeats the filters but carries no from, to or limit.",
        fields: &[
            ("cwd", Kind::Str),
            ("source", Kind::Str),
            ("agent", Kind::Str),
            ("controller", Kind::Str),
            ("from", Kind::Int),
            ("to", Kind::Int),
            ("limit", Kind::Int),
            ("cursor", Kind::Str),
        ],
    },
    Tool {
        name: "acp_events",
        description: "Read content-free journal events newest first. With cwd, one workspace; omitted, every workspace. from and to are Unix milliseconds in a half-open window of at most 24 hours; worker needs its instance. A cursor page repeats the filters but carries no from, to or limit.",
        fields: &[
            ("cwd", Kind::Str),
            ("from", Kind::Int),
            ("to", Kind::Int),
            ("source", Kind::Str),
            ("agent", Kind::Str),
            ("controller", Kind::Str),
            ("instance", Kind::Str),
            ("worker", Kind::Int),
            ("kind", Kind::Str),
            ("limit", Kind::Int),
            ("cursor", Kind::Str),
        ],
    },
];

/// The static tool list with typed schemas and read-only annotations.
fn tools_value() -> Value {
    Value::Array(
        TOOLS
            .iter()
            .map(|tool| {
                let mut properties = Map::new();
                for (field, kind) in tool.fields {
                    let schema = match kind {
                        Kind::Str => json!({"type": "string"}),
                        Kind::Int => json!({"type": "integer"}),
                    };
                    properties.insert((*field).to_owned(), schema);
                }
                json!({
                    "name": tool.name,
                    "description": tool.description,
                    "inputSchema": {
                        "type": "object",
                        "properties": Value::Object(properties),
                        "required": [],
                        "additionalProperties": false,
                    },
                    "annotations": {"readOnlyHint": true},
                })
            })
            .collect(),
    )
}

/// Schema and contract validation of one call: unknown fields, wrongly
/// typed values, empty filters, a cursor mixed with window fields, an
/// out-of-range limit, a zero worker, a worker without its instance,
/// and an impossible window are refused before any daemon contact.
fn arguments_error(tool: &Tool, arguments: &Map<String, Value>) -> Option<String> {
    for (field, kind) in tool.fields {
        let Some(value) = arguments.get(*field) else {
            continue;
        };
        let fits = match kind {
            Kind::Str => value.is_string(),
            Kind::Int => value.is_u64(),
        };
        if !fits {
            return Some(format!(
                "{}: `{field}` must be {}",
                tool.name,
                match kind {
                    Kind::Str => "a string",
                    Kind::Int => "an integer",
                }
            ));
        }
    }
    if arguments
        .keys()
        .any(|key| !tool.fields.iter().any(|(field, _)| field == key))
    {
        return Some(format!(
            "{}: the call carries an unknown argument",
            tool.name
        ));
    }
    if arguments.contains_key("worker") && !arguments.contains_key("instance") {
        return Some(format!("{}: `worker` requires `instance`", tool.name));
    }
    for (field, kind) in tool.fields {
        if matches!(kind, Kind::Str) && arguments.get(*field).and_then(Value::as_str) == Some("") {
            return Some(format!("{}: `{field}` must not be empty", tool.name));
        }
    }
    if arguments.contains_key("cursor")
        && ["from", "to", "limit"]
            .iter()
            .any(|field| arguments.contains_key(*field))
    {
        return Some(format!(
            "{}: `cursor` excludes `from`, `to` and `limit`",
            tool.name
        ));
    }
    if tool.name == "acp_history"
        && let (Some(from), Some(to)) = (
            arguments.get("from").and_then(Value::as_u64),
            arguments.get("to").and_then(Value::as_u64),
        )
        && from > to
    {
        return Some(format!("{}: `from` must not exceed `to`", tool.name));
    }
    if tool.name == "acp_events" {
        if arguments.get("worker").and_then(Value::as_u64) == Some(0) {
            return Some(format!("{}: `worker` must be positive", tool.name));
        }
        if let Some(limit) = arguments.get("limit").and_then(Value::as_u64)
            && (limit == 0 || limit > EVENT_MAX_LIMIT)
        {
            return Some(format!(
                "{}: `limit` must be between 1 and {EVENT_MAX_LIMIT}",
                tool.name
            ));
        }
        if !arguments.contains_key("cursor")
            && events_window_error(
                arguments.get("from").and_then(Value::as_u64),
                arguments.get("to").and_then(Value::as_u64),
                now_ms(),
            )
        {
            return Some(format!(
                "{}: the window must be a non-negative span of at most 24 hours",
                tool.name
            ));
        }
    }
    None
}

/// The daemon request for one validated call. On a cursor page the
/// window and limit stay unset so the daemon keeps the frozen range;
/// without a cursor an events call that omits `from` reads the last
/// hour, and an omitted limit stays unset so the daemon default holds.
fn tool_request(tool: &Tool, arguments: &Map<String, Value>) -> Request {
    let string = |name: &str| {
        arguments
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let number = |name: &str| arguments.get(name).and_then(Value::as_u64);
    match tool.name {
        "acp_telemetry" => Request::AnalystSnapshot { cwd: string("cwd") },
        "acp_history" => Request::AnalystHistory {
            cwd: string("cwd"),
            workspace: None,
            source: string("source"),
            agent: string("agent"),
            controller: string("controller"),
            from: number("from"),
            to: number("to"),
            cursor: string("cursor"),
            limit: number("limit"),
        },
        _ => Request::Events {
            cwd: string("cwd").map(PathBuf::from),
            workspace: None,
            from: if string("cursor").is_some() {
                0
            } else {
                let end = number("to").unwrap_or_else(now_ms);
                number("from").unwrap_or_else(|| end.saturating_sub(EVENT_LOOKBACK_MS))
            },
            to: if string("cursor").is_some() {
                None
            } else {
                number("to")
            },
            source: string("source"),
            agent: string("agent"),
            controller: string("controller"),
            instance: string("instance"),
            worker: number("worker"),
            kind: string("kind"),
            limit: number("limit").unwrap_or(0),
            cursor: string("cursor"),
        },
    }
}

/// Unix milliseconds of the current time; zero keeps every window
/// check on the daemon when the clock is unreadable.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_millis() as u64)
        .unwrap_or(0)
}

/// The static sentence for one daemon refusal code; daemon detail is
/// never forwarded to the client.
fn daemon_message(code: &str) -> &'static str {
    match code {
        "invalid_request" => "the request was refused before scanning",
        "invalid_workspace" => "the workspace is not served by this daemon",
        "unknown_workspace" => "the workspace key is unknown to this daemon",
        "foreign_cursor" => "the cursor belongs to another scope, filter or daemon instance",
        "expired_cursor" => "the cursor expired; start a fresh query",
        "history_unavailable" => "history storage is unavailable",
        "journal_unavailable" => "the event journal is unavailable",
        _ => "the daemon refused the request",
    }
}

/// One bridge process: no live operations, so the legacy handshake is
/// the only state.
struct Server {
    socket: PathBuf,
    legacy: Legacy,
    client: Option<Client>,
    out: io::Stdout,
}

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    if !args.is_empty() {
        return Err((2, help::usage_error("telemetry-bridge")));
    }
    let socket = endpoint::socket_path(|name| env::var_os(name))
        .map_err(|_| (1, code_line("telemetry-bridge", "daemon_unavailable")))?;
    let mut server = Server {
        socket,
        legacy: Legacy::default(),
        client: None,
        out: io::stdout(),
    };
    serve(&mut server)
}

/// Reads stdin until EOF; each request is answered before the next one
/// is read. A failed stdout write ends the process: the client is gone.
fn serve(server: &mut Server) -> ! {
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    loop {
        match mcp::read_line(&mut reader) {
            Inbound::Eof => process::exit(0),
            Inbound::Rejected => {
                let error = McpError {
                    code: -32600,
                    message: "Invalid Request: message too large or not UTF-8".to_owned(),
                    data: None,
                };
                if !emit(server, &error.reply(&Value::Null)) {
                    process::exit(1);
                }
            }
            Inbound::Text(text) => {
                if !handle_text(server, &text) {
                    process::exit(1);
                }
            }
        }
    }
}

fn handle_text(server: &mut Server, text: &str) -> bool {
    let Ok(message) = serde_json::from_str::<Value>(text) else {
        let error = McpError {
            code: -32700,
            message: "Parse error".to_owned(),
            data: None,
        };
        return emit(server, &error.reply(&Value::Null));
    };
    match mcp::classify(&message) {
        Parsed::Invalid { id } => {
            if oversized(&id) {
                return emit(server, &oversized_id().reply(&Value::Null));
            }
            let error = McpError {
                code: -32600,
                message: "Invalid Request".to_owned(),
                data: None,
            };
            emit(server, &error.reply(&id))
        }
        Parsed::Request { id, method, params } => route_request(server, &id, &method, &params),
        Parsed::Notification { method, .. } => {
            if method == "notifications/initialized"
                && server.legacy.state == LegacyState::Initializing
            {
                server.legacy.state = LegacyState::Ready;
            }
            true
        }
        Parsed::Response { .. } => true,
    }
}

fn route_request(server: &mut Server, id: &Value, method: &str, params: &Value) -> bool {
    if oversized(id) {
        return emit(server, &oversized_id().reply(&Value::Null));
    }
    let outcome = if mcp::is_modern(params) {
        if let Err(error) = mcp::modern_guard(params) {
            Err(error)
        } else {
            modern_request(server, method, params)
        }
    } else {
        legacy_request(server, method, params)
    };
    let message = match outcome {
        Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
        Err(error) => error.reply(id),
    };
    emit_bounded(server, &message, id)
}

/// Emits one reply within the client's framing bound. A complete reply
/// that would not fit as one line — a near-cap page under the modern
/// envelope's escaped duplicate — is replaced by a bounded static
/// protocol error carrying the original id; a reply even that cannot
/// carry reports failure and the process ends.
fn emit_bounded(server: &mut Server, message: &Value, id: &Value) -> bool {
    let line = message.to_string();
    if line.len() < ipc::MAX_FRAME {
        return write_line(server, line);
    }
    let error = McpError {
        code: -32603,
        message: "the reply exceeds the message size limit".to_owned(),
        data: None,
    };
    let line = error.reply(id).to_string();
    if line.len() >= ipc::MAX_FRAME {
        return false;
    }
    write_line(server, line)
}

/// Whether a reply can still carry this id: its encoded form stays
/// within the page reserve. Requests beyond it are refused before any
/// dispatch, so a huge string id can neither reach the daemon nor
/// consume a cursor.
fn oversized(id: &Value) -> bool {
    id.to_string().len() > ID_LIMIT
}

/// The static bounded error of an id the bridge refuses to echo: the
/// reply carries a null id, so it stays one frame whatever the client
/// sent.
fn oversized_id() -> McpError {
    McpError {
        code: -32600,
        message: "Invalid Request: the id exceeds the size limit".to_owned(),
        data: None,
    }
}

fn modern_request(server: &mut Server, method: &str, params: &Value) -> Result<Value, McpError> {
    match method {
        "ping" => Ok(json!({"resultType": "complete"})),
        "server/discover" => Ok(mcp::discover_result(&IDENTITY)),
        "tools/list" => {
            if params.get("cursor").is_some() {
                return Err(McpError::invalid_params("cursor is not supported"));
            }
            Ok(mcp::tools_list_result(true, &tools_value()))
        }
        "tools/call" => call(server, params),
        _ => Err(McpError::method_not_found("Method not found")),
    }
}

fn legacy_request(server: &mut Server, method: &str, params: &Value) -> Result<Value, McpError> {
    match method {
        "initialize" => {
            let capabilities = params
                .get("capabilities")
                .cloned()
                .unwrap_or_else(|| json!({}));
            mcp::legacy_initialize(&mut server.legacy, &IDENTITY, &capabilities, params)
        }
        "ping" => Ok(json!({})),
        "tools/list" | "tools/call" => {
            if server.legacy.state != LegacyState::Ready {
                return Err(McpError {
                    code: -32000,
                    message: "Server not initialized".to_owned(),
                    data: None,
                });
            }
            if method == "tools/list" {
                Ok(mcp::tools_list_result(false, &tools_value()))
            } else {
                call(server, params)
            }
        }
        _ => Err(McpError::method_not_found("Method not found")),
    }
}

/// One tool call: validation first, then one bounded daemon read on the
/// persistent connection. A disconnected cursor-free call retries once
/// within the original deadline; cursor continuations never replay.
fn call(server: &mut Server, params: &Value) -> Result<Value, McpError> {
    let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
        return Err(McpError::invalid_params("name is required"));
    };
    let arguments = match params.get("arguments") {
        None => Map::new(),
        Some(Value::Object(arguments)) => arguments.clone(),
        Some(_) => {
            return Err(McpError::invalid_params("arguments must be an object"));
        }
    };
    let Some(tool) = TOOLS.iter().find(|tool| tool.name == tool_name) else {
        return Err(McpError::invalid_params("the call names an unknown tool"));
    };
    if let Some(message) = arguments_error(tool, &arguments) {
        return Err(McpError {
            code: 100,
            message,
            data: Some(json!({"code": "invalid_arguments"})),
        });
    }
    let has_cursor = arguments.contains_key("cursor");
    let request = tool_request(tool, &arguments);
    let deadline = Instant::now() + CALL;
    let modern = is_modern_params(params);
    let mut attempts = 0usize;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            server.client = None;
            return Err(daemon_failure("daemon_timeout", TIMEOUT_MESSAGE));
        }
        if !server.client.as_ref().is_some_and(Client::is_alive) {
            server.client = None;
            match Client::connect(&server.socket, remaining) {
                Ok(client) => server.client = Some(client),
                Err(ConnectError::Refused { code, .. }) => {
                    let code = read_code(&code);
                    return Err(daemon_failure(code, daemon_message(code)));
                }
                Err(ConnectError::Closed) | Err(ConnectError::Io(_)) => {
                    return Err(daemon_failure("daemon_unavailable", UNAVAILABLE_MESSAGE));
                }
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            server.client = None;
            return Err(daemon_failure("daemon_timeout", TIMEOUT_MESSAGE));
        }
        let result = server
            .client
            .as_ref()
            .expect("client initialized")
            .call(request.clone(), remaining);
        match result {
            Ok(ok) => return Ok(mcp::envelope(&IDENTITY, modern, &ok, false)),
            Err(CallError::Fault { code, .. }) => {
                let code = read_code(&code);
                return Err(daemon_failure(code, daemon_message(code)));
            }
            Err(CallError::Timeout) => {
                server.client = None;
                return Err(daemon_failure("daemon_timeout", TIMEOUT_MESSAGE));
            }
            Err(CallError::Closed) | Err(CallError::Io(_)) => {
                server.client = None;
                if !has_cursor && attempts == 0 {
                    attempts += 1;
                    continue;
                }
                return Err(daemon_failure("daemon_unavailable", UNAVAILABLE_MESSAGE));
            }
        }
    }
}

fn is_modern_params(params: &Value) -> bool {
    mcp::is_modern(params)
}

fn daemon_failure(code: &str, message: &str) -> McpError {
    McpError {
        code: 100,
        message: format!("acporter-telemetry: {code}: {message}"),
        data: Some(json!({"code": code})),
    }
}

fn emit(server: &mut Server, message: &Value) -> bool {
    write_line(server, message.to_string())
}

fn write_line(server: &mut Server, mut line: String) -> bool {
    line.push('\n');
    server
        .out
        .write_all(line.as_bytes())
        .and_then(|()| server.out.flush())
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call_error(tool: &str, arguments: Value) -> Option<String> {
        let tool = TOOLS.iter().find(|entry| entry.name == tool).unwrap();
        let map = arguments.as_object().cloned().unwrap_or_default();
        arguments_error(tool, &map)
    }

    #[test]
    fn every_tool_is_read_only_and_typed() {
        let tools = tools_value();
        let entries = tools.as_array().unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["acp_telemetry", "acp_history", "acp_events"]
        );
        for entry in entries {
            assert_eq!(entry["annotations"]["readOnlyHint"], json!(true));
            assert_eq!(entry["inputSchema"]["additionalProperties"], json!(false));
            assert_eq!(entry["inputSchema"]["required"], json!([]));
        }
        let history = &entries[1]["inputSchema"]["properties"];
        assert_eq!(history["from"], json!({"type": "integer"}));
        assert_eq!(history["cursor"], json!({"type": "string"}));
        let events = &entries[2]["inputSchema"]["properties"];
        assert_eq!(events["worker"], json!({"type": "integer"}));
        assert_eq!(events["instance"], json!({"type": "string"}));
    }

    #[test]
    fn unknown_and_mistyped_arguments_are_refused() {
        assert_eq!(
            call_error("acp_telemetry", json!({"bogus": 1})),
            Some("acp_telemetry: the call carries an unknown argument".to_owned())
        );
        assert_eq!(
            call_error("acp_history", json!({"from": "5"})),
            Some("acp_history: `from` must be an integer".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"worker": -2, "instance": "i"})),
            Some("acp_events: `worker` must be an integer".to_owned())
        );
        assert_eq!(
            call_error("acp_history", json!({"cwd": 5})),
            Some("acp_history: `cwd` must be a string".to_owned())
        );
    }

    #[test]
    fn worker_requires_instance_and_valid_types_pass() {
        assert_eq!(
            call_error("acp_events", json!({"worker": 2})),
            Some("acp_events: `worker` requires `instance`".to_owned())
        );
        let tool = TOOLS
            .iter()
            .find(|entry| entry.name == "acp_events")
            .unwrap();
        let from = now_ms().saturating_sub(60_000);
        let map = json!({"from": from, "instance": "i", "worker": 2, "kind": "x"})
            .as_object()
            .cloned()
            .unwrap();
        assert_eq!(arguments_error(tool, &map), None);
    }

    #[test]
    fn empty_filters_and_mixed_cursors_are_refused() {
        assert_eq!(
            call_error("acp_events", json!({"from": now_ms(), "kind": ""})),
            Some("acp_events: `kind` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_history", json!({"agent": ""})),
            Some("acp_history: `agent` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"instance": ""})),
            Some("acp_events: `instance` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_telemetry", json!({"cwd": ""})),
            Some("acp_telemetry: `cwd` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_history", json!({"cwd": ""})),
            Some("acp_history: `cwd` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"cwd": ""})),
            Some("acp_events: `cwd` must not be empty".to_owned())
        );
        assert_eq!(
            call_error("acp_telemetry", json!({})),
            None,
            "an omitted cwd stays the global scope"
        );
        assert_eq!(
            call_error("acp_history", json!({"from": 2000, "to": 1000})),
            Some("acp_history: `from` must not exceed `to`".to_owned())
        );
        assert_eq!(
            call_error("acp_history", json!({"from": 1000, "to": 1000})),
            None,
            "equal history bounds stay an empty window"
        );
        assert_eq!(
            call_error("acp_history", json!({"cursor": "t", "from": 1})),
            Some("acp_history: `cursor` excludes `from`, `to` and `limit`".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"cursor": "t", "limit": 5})),
            Some("acp_events: `cursor` excludes `from`, `to` and `limit`".to_owned())
        );
    }

    #[test]
    fn event_windows_limits_and_workers_follow_the_daemon_contract() {
        let now = now_ms() + 60_000;
        let old = now - 25 * 3600 * 1000;
        let window = "acp_events: the window must be a non-negative span of at most 24 hours";
        assert_eq!(
            call_error("acp_events", json!({"from": 1000, "to": 1000})),
            None,
            "equal event bounds stay an empty window"
        );
        assert_eq!(
            call_error("acp_events", json!({"from": old})),
            Some(window.to_owned()),
            "an old from with no to is measured against now"
        );
        assert_eq!(
            call_error("acp_events", json!({"from": now + 1_000})),
            Some(window.to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"worker": 0, "instance": "i"})),
            Some("acp_events: `worker` must be positive".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"limit": 0})),
            Some("acp_events: `limit` must be between 1 and 2000".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"limit": 2001})),
            Some("acp_events: `limit` must be between 1 and 2000".to_owned())
        );
        assert_eq!(
            call_error("acp_events", json!({"to": now + 1_800_000})),
            None,
            "a future to defaults from one hour before it"
        );
    }

    #[test]
    fn the_default_from_is_relative_to_an_explicit_to() {
        let tool = TOOLS
            .iter()
            .find(|entry| entry.name == "acp_events")
            .unwrap();
        let to = 5_000_000_000u64;
        let map = json!({"to": to}).as_object().cloned().unwrap();
        match tool_request(tool, &map) {
            Request::Events { from, to: end, .. } => {
                assert_eq!(from, to - EVENT_LOOKBACK_MS);
                assert_eq!(end, Some(to));
            }
            _ => panic!("events request expected"),
        }
    }

    #[test]
    fn cursor_pages_drop_the_window_and_default_limit() {
        let tool = TOOLS
            .iter()
            .find(|entry| entry.name == "acp_events")
            .unwrap();
        let map = json!({"cursor": "t1", "instance": "i", "worker": 1})
            .as_object()
            .cloned()
            .unwrap();
        match tool_request(tool, &map) {
            Request::Events {
                from,
                to,
                limit,
                cursor,
                ..
            } => {
                assert_eq!((from, to, limit), (0, None, 0));
                assert_eq!(cursor.as_deref(), Some("t1"));
            }
            _ => panic!("events request expected"),
        }
        let map = json!({"from": 5, "limit": 7}).as_object().cloned().unwrap();
        match tool_request(tool, &map) {
            Request::Events {
                from,
                to,
                limit,
                cursor,
                ..
            } => {
                assert_eq!(from, 5);
                assert_eq!(to, None);
                assert_eq!(limit, 7);
                assert_eq!(cursor, None);
            }
            _ => panic!("events request expected"),
        }
    }

    #[test]
    fn history_and_snapshot_requests_carry_the_scope() {
        let tool = TOOLS
            .iter()
            .find(|entry| entry.name == "acp_history")
            .unwrap();
        let map = json!({"cwd": "/w", "source": "peer", "from": 1, "to": 2, "limit": 3})
            .as_object()
            .cloned()
            .unwrap();
        match tool_request(tool, &map) {
            Request::AnalystHistory {
                cwd,
                workspace,
                source,
                from,
                to,
                limit,
                ..
            } => {
                assert_eq!(cwd.as_deref(), Some("/w"));
                assert_eq!(workspace, None);
                assert_eq!(source.as_deref(), Some("peer"));
                assert_eq!((from, to, limit), (Some(1), Some(2), Some(3)));
            }
            _ => panic!("history request expected"),
        }
        let tool = TOOLS
            .iter()
            .find(|entry| entry.name == "acp_telemetry")
            .unwrap();
        let map = json!({"cwd": "/w"}).as_object().cloned().unwrap();
        assert_eq!(
            tool_request(tool, &map),
            Request::AnalystSnapshot {
                cwd: Some("/w".to_owned())
            }
        );
    }

    #[test]
    fn daemon_codes_get_static_sentences() {
        assert_eq!(
            daemon_message("foreign_cursor"),
            "the cursor belongs to another scope, filter or daemon instance"
        );
        assert_eq!(
            daemon_message("invalid_workspace"),
            "the workspace is not served by this daemon"
        );
        assert_eq!(
            daemon_message("unknown_workspace"),
            "the workspace key is unknown to this daemon"
        );
        assert_eq!(daemon_message("mystery"), "the daemon refused the request");
        assert_eq!(
            daemon_message("daemon_error"),
            "the daemon refused the request"
        );
    }

    #[test]
    fn oversized_ids_get_the_static_bounded_error() {
        let error = oversized_id();
        assert_eq!(error.code, -32600);
        assert_eq!(
            error.message,
            "Invalid Request: the id exceeds the size limit"
        );
        assert_eq!(error.reply(&Value::Null)["id"], Value::Null);
        assert!(oversized(&json!("x".repeat(600))), "a huge string id");
        assert!(
            !oversized(&json!("x".repeat(510))),
            "an encoded id at the reserve still echoes"
        );
        assert!(!oversized(&json!(7)), "a numeric id always echoes");
    }

    #[test]
    fn a_maximal_modern_reply_fits_one_frame() {
        let id = json!("x".repeat(ID_LIMIT - 2));
        let encoded_id = id.to_string();
        assert_eq!(encoded_id.len(), ID_LIMIT);
        assert!(!oversized(&id));
        let payload = json!("x".repeat(ipc::page_budget() - 5));
        let compact = payload.to_string();
        assert_eq!(ipc::page_bytes(&compact), ipc::page_budget());
        let result = mcp::envelope(&IDENTITY, true, &payload, false);
        let message = json!({"jsonrpc": "2.0", "id": id, "result": result});
        let frame = message.to_string().len() + 1;
        let escaped = serde_json::to_string(&compact).unwrap().len() - 2;
        let fixed = frame - encoded_id.len() - compact.len() - escaped;
        assert_eq!(fixed, 224 + ipc::BUILD.len());
        assert_eq!(ipc::PAGE_RESERVE, ID_LIMIT + fixed);
        assert!(
            frame <= ipc::MAX_FRAME,
            "{frame} exceeds {}",
            ipc::MAX_FRAME
        );
    }
}
