use std::{
    io::{self, BufRead},
    sync::{Arc, PoisonError, atomic::Ordering, mpsc},
};

use serde_json::{Map, Value, json};

use super::{
    CLIENT_CAPABILITIES, Identity, MODERN, MODERN_META, Outcome, SERVER_INFO_META, Server, WRITE,
    fail_disconnect, handle_notification, is_modern, is_valid_id, legacy_request, modern_request,
    oversized,
};

/// One inbound JSON-RPC line; longer lines are refused without parsing.
pub(super) const MAX_LINE: usize = 1 << 20;

/// One JSON-RPC error reply.
#[derive(Debug)]
pub(crate) struct McpError {
    pub(crate) code: i64,
    pub(crate) message: String,
    pub(crate) data: Option<Value>,
}

impl McpError {
    pub(crate) fn invalid_params(message: impl Into<String>) -> McpError {
        McpError {
            code: -32602,
            message: message.into(),
            data: None,
        }
    }

    pub(crate) fn method_not_found(message: impl Into<String>) -> McpError {
        McpError {
            code: -32601,
            message: message.into(),
            data: None,
        }
    }

    pub(crate) fn reply(&self, id: &Value) -> Value {
        let mut error = json!({"code": self.code, "message": self.message});
        if let Some(data) = &self.data {
            error["data"] = data.clone();
        }
        json!({"jsonrpc": "2.0", "id": id, "error": error})
    }
}

/// One inbound line after the JSON-RPC envelope check.
pub(crate) enum Parsed {
    /// Not a valid JSON-RPC message: `-32600` with this id.
    Invalid {
        id: Value,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Response {
        id: Value,
        message: Value,
    },
}

/// Pure envelope classification: era and state are decided later.
pub(crate) fn classify(message: &Value) -> Parsed {
    let Some(object) = message.as_object() else {
        return Parsed::Invalid { id: Value::Null };
    };
    let id = match object.get("id") {
        Some(id) if is_valid_id(id) => id.clone(),
        _ => Value::Null,
    };
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Parsed::Invalid { id };
    }
    if object
        .get("params")
        .is_some_and(|params| !params.is_object())
    {
        return Parsed::Invalid { id };
    }
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    let method = object.get("method").and_then(Value::as_str);
    let id_key = object.contains_key("id");
    let has_valid_id = object.get("id").is_some_and(is_valid_id);
    match (method, has_valid_id) {
        (Some(method), true) => Parsed::Request {
            id: object["id"].clone(),
            method: method.to_owned(),
            params,
        },
        (Some(method), false) if !id_key => Parsed::Notification {
            method: method.to_owned(),
            params,
        },
        (_, true)
            if method.is_none()
                && object.contains_key("result") != object.contains_key("error") =>
        {
            Parsed::Response {
                id,
                message: message.clone(),
            }
        }
        _ => Parsed::Invalid { id },
    }
}

/// Modern requests must name the supported version and present client
/// capabilities before any method dispatch.
pub(crate) fn modern_guard(params: &Value) -> Result<(), McpError> {
    let meta = &params["_meta"];
    if !meta.get(CLIENT_CAPABILITIES).is_some_and(Value::is_object) {
        return Err(McpError::invalid_params(
            "_meta.io.modelcontextprotocol/clientCapabilities is required",
        ));
    }
    let requested = meta.get(MODERN_META).cloned().unwrap_or(Value::Null);
    if requested.as_str() != Some(MODERN) {
        return Err(McpError {
            code: -32022,
            message: "Unsupported protocol version".to_owned(),
            data: Some(json!({"supported": [MODERN], "requested": requested})),
        });
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
pub(crate) enum Inbound {
    Eof,
    Rejected,
    Text(String),
}

/// One bounded read step over the stdin buffer.
enum Step {
    /// A complete line was appended; consume this many bytes.
    Done(usize),
    /// The line ran past the budget; consume and skip the rest.
    Reject(usize),
    /// A partial line was appended; consume and continue.
    Keep(usize),
}

/// Reads one newline-terminated line within `MAX_LINE`: chunks arrive
/// through `fill_buf`, an oversized line is dropped whole and the
/// reader is left positioned after its newline.
pub(crate) fn read_line(reader: &mut impl BufRead) -> Inbound {
    let mut bytes = Vec::new();
    loop {
        let step = {
            let chunk = match reader.fill_buf() {
                Ok([]) => break,
                Ok(chunk) => chunk,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Inbound::Eof,
            };
            match chunk.iter().position(|byte| *byte == b'\n') {
                Some(newline) => {
                    bytes.extend_from_slice(&chunk[..newline]);
                    Step::Done(newline + 1)
                }
                None if bytes.len() + chunk.len() > MAX_LINE => Step::Reject(chunk.len()),
                None => {
                    bytes.extend_from_slice(chunk);
                    Step::Keep(chunk.len())
                }
            }
        };
        match step {
            Step::Done(consumed) => {
                reader.consume(consumed);
                return super::decode_line(bytes);
            }
            Step::Reject(consumed) => {
                reader.consume(consumed);
                skip_line(reader);
                return Inbound::Rejected;
            }
            Step::Keep(consumed) => reader.consume(consumed),
        }
    }
    if bytes.is_empty() {
        return Inbound::Eof;
    }
    super::decode_line(bytes)
}

/// Discards bytes through the next newline, so a rejected line cannot
/// resurface as follow-up messages.
fn skip_line(reader: &mut impl BufRead) {
    loop {
        let (consumed, complete) = {
            let chunk = match reader.fill_buf() {
                Ok([]) => return,
                Ok(chunk) => chunk,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return,
            };
            match chunk.iter().position(|byte| *byte == b'\n') {
                Some(newline) => (newline + 1, true),
                None => (chunk.len(), false),
            }
        };
        reader.consume(consumed);
        if complete {
            return;
        }
    }
}

pub(crate) fn decode_line(bytes: Vec<u8>) -> Inbound {
    if bytes.len() > MAX_LINE {
        return Inbound::Rejected;
    }
    match String::from_utf8(bytes) {
        Ok(mut text) => {
            while text.ends_with('\n') || text.ends_with('\r') {
                text.pop();
            }
            Inbound::Text(text)
        }
        Err(_) => Inbound::Rejected,
    }
}

pub(super) fn handle_text(server: &Arc<Server>, text: &str) {
    let Ok(message) = serde_json::from_str::<Value>(text) else {
        let error = McpError {
            code: -32700,
            message: "Parse error".to_owned(),
            data: None,
        };
        reply(server, &error.reply(&Value::Null));
        return;
    };
    if let Some(id) = message.get("id")
        && matches!(id, Value::String(_) | Value::Number(_))
        && oversized(id)
    {
        let response = message.get("method").and_then(Value::as_str).is_none()
            && (message.get("result").is_some() || message.get("error").is_some());
        if !response {
            let error = McpError {
                code: -32600,
                message: "Invalid Request: the id exceeds the size limit".to_owned(),
                data: None,
            };
            reply(server, &error.reply(&Value::Null));
        }
        return;
    }
    match classify(&message) {
        Parsed::Invalid { id } => {
            let error = McpError {
                code: -32600,
                message: "Invalid Request".to_owned(),
                data: None,
            };
            reply(server, &error.reply(&id));
        }
        Parsed::Request { id, method, params } => route_request(server, id, &method, &params, text),
        Parsed::Notification { method, params } => handle_notification(server, &method, &params),
        Parsed::Response { id, message } => route_response(server, &id, message),
    }
}

fn route_request(server: &Arc<Server>, id: Value, method: &str, params: &Value, text: &str) {
    let modern = is_modern(params);
    let outcome = if modern {
        modern_request(server, &id, method, params, text)
    } else {
        legacy_request(server, &id, method, params, text)
    };
    match outcome {
        Outcome::Result(result) => reply(
            server,
            &json!({"jsonrpc": "2.0", "id": id, "result": result}),
        ),
        Outcome::Error(error) => reply(server, &error.reply(&id)),
        Outcome::Deferred => {}
    }
}

fn route_response(server: &Arc<Server>, id: &Value, message: Value) {
    let Some(elicitation_id) = id.as_str() else {
        return;
    };
    if oversized(id) {
        return;
    }
    let sender = server
        .elicitations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(elicitation_id);
    if let Some(sender) = sender {
        let _ = sender.send(message);
    }
}

pub(crate) fn envelope(
    identity: &Identity,
    modern: bool,
    structured: &Value,
    error: bool,
) -> Value {
    let text = serde_json::to_string(structured).expect("tool values are valid JSON");
    let mut result = json!({
        "content": [{"type": "text", "text": text}],
        "structuredContent": structured,
        "isError": error,
    });
    if modern {
        let mut meta = Map::new();
        meta.insert(SERVER_INFO_META.to_string(), identity.server_info());
        result["resultType"] = json!("complete");
        result["_meta"] = Value::Object(meta);
    }
    result
}

pub(super) struct Output {
    pub(super) line: String,
    pub(super) sent: mpsc::Sender<bool>,
}

pub(super) fn emit(server: &Server, message: &Value) -> bool {
    if server.disconnected.load(Ordering::Acquire) {
        return true;
    }
    let mut line = serde_json::to_string(message).expect("messages are valid JSON");
    line.push('\n');
    let (sent, result) = mpsc::channel();
    server.out.try_send(Output { line, sent }).is_ok()
        && result.recv_timeout(WRITE).unwrap_or(false)
}

pub(super) fn reply(server: &Server, message: &Value) {
    if !emit(server, message) {
        fail_disconnect(server, 1);
    }
}
