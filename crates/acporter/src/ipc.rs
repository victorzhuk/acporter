//! Newline-delimited JSON frames of the private socket.

use serde_json::{Map, Value, json};

pub const MAX_FRAME: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Status {
        cwd: String,
        handle: Option<String>,
    },
    Spawn {
        cwd: String,
        source: String,
        prompt: String,
    },
    Send {
        cwd: String,
        handle: String,
        prompt: String,
    },
    Close {
        cwd: String,
        handle: String,
    },
}

/// `Err` carries the message of an `invalid_request` frame.
pub fn parse(request: &Value) -> Result<(u64, Request), &'static str> {
    let object = request.as_object().ok_or("request must be a JSON object")?;
    let id = object
        .get("id")
        .and_then(Value::as_u64)
        .ok_or("id must be a non-negative integer")?;
    let op = object
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op must be one of status, spawn, send, close")?;
    let request = match op {
        "status" => Request::Status {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: optional_handle(object)?,
        },
        "spawn" => Request::Spawn {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            source: string_of(object, "source", "source must be a string")?,
            prompt: string_of(object, "prompt", "prompt must be a string")?,
        },
        "send" => Request::Send {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: string_of(object, "handle", "handle must be a string")?,
            prompt: string_of(object, "prompt", "prompt must be a string")?,
        },
        "close" => Request::Close {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: string_of(object, "handle", "handle must be a string")?,
        },
        _ => return Err("op must be one of status, spawn, send, close"),
    };
    Ok((id, request))
}

fn string_of(
    object: &Map<String, Value>,
    field: &str,
    message: &'static str,
) -> Result<String, &'static str> {
    object
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(message)
}

fn optional_handle(object: &Map<String, Value>) -> Result<Option<String>, &'static str> {
    match object.get("handle") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|handle| Some(handle.to_owned()))
            .ok_or("handle must be a string"),
    }
}

/// `{"id":N,"ok":…}` plus newline
pub fn ok(id: u64, value: Value) -> String {
    format!("{{\"id\":{id},\"ok\":{value}}}\n")
}

/// `{"id":N|null,"error":{"code":…,"message":…}}` plus newline
pub fn error(id: Option<u64>, code: &str, message: &str) -> String {
    let id = id.map_or("null".to_owned(), |id| id.to_string());
    let error = json!({"code": code, "message": message});
    format!("{{\"id\":{id},\"error\":{error}}}\n")
}

/// `{"sessions":[{"source","state","memoryBytes","cpuUsec"}…]}`
pub fn status_reply(sessions: Vec<Value>) -> Value {
    json!({ "sessions": sessions })
}

/// `{"handle":…,"stopReason":…}`, or `{"stopReason":…}` without a handle
pub fn turn_reply(handle: Option<&str>, stop_reason: &str) -> Value {
    match handle {
        Some(handle) => json!({ "handle": handle, "stopReason": stop_reason }),
        None => json!({ "stopReason": stop_reason }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_accepts_the_four_operations() {
        assert_eq!(
            parse(&json!({"id":1,"op":"status","cwd":"/ws"})),
            Ok((
                1,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: None
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"status","cwd":"/ws","handle":"ab"})),
            Ok((
                2,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: Some("ab".into())
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":3,"op":"status","cwd":"/ws","handle":null})),
            Ok((
                3,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: None
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":4,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo"})),
            Ok((
                4,
                Request::Spawn {
                    cwd: "/ws".into(),
                    source: "peer".into(),
                    prompt: "echo".into(),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":5,"op":"send","cwd":"/ws","handle":"ab","prompt":"echo"})),
            Ok((
                5,
                Request::Send {
                    cwd: "/ws".into(),
                    handle: "ab".into(),
                    prompt: "echo".into(),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":6,"op":"close","cwd":"/ws","handle":"ab"})),
            Ok((
                6,
                Request::Close {
                    cwd: "/ws".into(),
                    handle: "ab".into()
                }
            ))
        );
    }

    #[test]
    fn parse_rejects_invalid_frames() {
        assert_eq!(parse(&json!("frame")), Err("request must be a JSON object"));
        assert_eq!(
            parse(&json!({"op":"status","cwd":"/ws"})),
            Err("id must be a non-negative integer")
        );
        assert_eq!(
            parse(&json!({"id":"1","op":"status","cwd":"/ws"})),
            Err("id must be a non-negative integer")
        );
        assert_eq!(
            parse(&json!({"id":-1,"op":"status","cwd":"/ws"})),
            Err("id must be a non-negative integer")
        );
        assert_eq!(
            parse(&json!({"id":1.5,"op":"status","cwd":"/ws"})),
            Err("id must be a non-negative integer")
        );
        assert_eq!(
            parse(&json!({"id":1})),
            Err("op must be one of status, spawn, send, close")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"destroy","cwd":"/ws"})),
            Err("op must be one of status, spawn, send, close")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"noop","cwd":7})),
            Err("op must be one of status, spawn, send, close")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer"})),
            Err("prompt must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"send","cwd":"/ws","prompt":"echo"})),
            Err("handle must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"status","cwd":"/ws","handle":7})),
            Err("handle must be a string")
        );
    }

    #[test]
    fn frames_match_the_wire() {
        assert_eq!(
            ok(7, json!({"stopReason":"end_turn"})),
            "{\"id\":7,\"ok\":{\"stopReason\":\"end_turn\"}}\n"
        );
        assert_eq!(
            error(Some(7), "busy", "the session is running a turn"),
            "{\"id\":7,\"error\":{\"code\":\"busy\",\"message\":\"the session is running a turn\"}}\n"
        );
        assert_eq!(
            error(None, "busy", "connection limit reached"),
            "{\"id\":null,\"error\":{\"code\":\"busy\",\"message\":\"connection limit reached\"}}\n"
        );
    }
}
