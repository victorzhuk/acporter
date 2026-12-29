//! Newline-delimited JSON frames of the private socket.

use std::{
    collections::BTreeSet,
    fmt,
    io::{self, ErrorKind, Read, Write},
    os::unix::net::UnixStream,
    path::PathBuf,
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};
use session::acp::{Decision, Permission, PermissionOption, SessionStarted, Update};
use session::supervisor::{TurnTelemetry, UsageSource};

pub const MAX_FRAME: usize = 1 << 20;

/// The only IPC revision this build speaks.
pub const REVISION: u64 = 1;

/// The daemon build identity reported in the hello reply.
pub const BUILD: &str = env!("CARGO_PKG_VERSION");

/// Reserve for the fixed members around one page: 223 bytes of JSON-RPC
/// reply wrapper and modern telemetry envelope, the build version, a
/// maximum 512-byte encoded JSON-RPC id, and the trailing newline.
pub const PAGE_RESERVE: usize = 224 + BUILD.len() + 512;

/// The page cost of one serialized fragment: its compact JSON bytes
/// plus one byte per quote or backslash for the escaped MCP text copy
/// and one separator byte.
pub fn page_bytes(compact: &str) -> usize {
    compact.len()
        + 1
        + compact
            .bytes()
            .filter(|&byte| byte == b'"' || byte == b'\\')
            .count()
}

/// The largest page that provably fits one IPC frame and the modern
/// telemetry bridge envelope when the page travels as compact JSON plus
/// its escaped text copy: the escaped copy of any page is at most its
/// compact length again, so half of the frame minus the reserve bounds
/// every accounted fragment.
pub fn page_budget() -> usize {
    MAX_FRAME.saturating_sub(PAGE_RESERVE) / 2
}

/// The shared window rule of the events parse and the daemon's default
/// `to`: the window must not be inverted and spans at most 24 hours.
pub fn window_error(from: u64, to: u64) -> Option<&'static str> {
    if to < from {
        return Some("to must not precede from");
    }
    (to - from > EVENTS_MAX_WINDOW).then_some("an events window spans at most 24 hours")
}

const OP_MESSAGE: &str = "op must be one of status, spawn, send, close, decision, cancel, claim, snapshot, analyst-snapshot, history, analyst-history, events, observe, interrupt, kill, message, agents, reload, peers, peer-send";
pub const PEER_SEND_MAX_WAIT_SECS: u64 = 1800;
const PEERS_FIELDS: [&str; 4] = ["id", "op", "cwd", "fleet"];
const PEER_SEND_FIELDS: [&str; 7] = ["id", "op", "cwd", "peer", "prompt", "waitSeconds", "fleet"];
const EVENTS_DEFAULT_LIMIT: u64 = 500;
pub const EVENTS_MAX_LIMIT: u64 = 2000;
pub const EVENTS_MAX_WINDOW: u64 = 24 * 60 * 60 * 1000;
const HISTORY_FIELDS: [&str; 11] = [
    "id",
    "op",
    "cwd",
    "workspace",
    "source",
    "agent",
    "controller",
    "from",
    "to",
    "cursor",
    "limit",
];
const EVENTS_FIELDS: [&str; 14] = [
    "id",
    "op",
    "cwd",
    "workspace",
    "from",
    "to",
    "source",
    "agent",
    "controller",
    "instance",
    "worker",
    "kind",
    "limit",
    "cursor",
];
const HELLO_FIELDS: [&str; 2] = ["op", "versions"];
const STATUS_FIELDS: [&str; 4] = ["id", "op", "cwd", "handle"];
const SPAWN_FIELDS: [&str; 9] = [
    "id", "op", "cwd", "source", "role", "agent", "fleet", "prompt", "progress",
];
const SEND_FIELDS: [&str; 6] = ["id", "op", "cwd", "handle", "prompt", "progress"];
const CLOSE_FIELDS: [&str; 4] = ["id", "op", "cwd", "handle"];
const AGENTS_FIELDS: [&str; 3] = ["id", "op", "fleet"];
const SNAPSHOT_FIELDS: [&str; 3] = ["id", "op", "cwd"];
const WORKER_FIELDS: [&str; 4] = ["id", "op", "cwd", "worker"];
const MESSAGE_FIELDS: [&str; 5] = ["id", "op", "cwd", "worker", "prompt"];
const DECISION_FIELDS: [&str; 4] = ["id", "op", "action", "decision"];
const CANCEL_FIELDS: [&str; 2] = ["id", "op"];
const CLAIM_FIELDS: [&str; 4] = ["id", "op", "cwd", "handle"];
const WORKER_MESSAGE: &str = "worker must be a positive integer";
const DECISION_MESSAGE: &str = "decision must be \"cancel\" or {\"option\": \"<id>\"}";
pub const UPDATE_TEXT_CUT: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    Hello {
        versions: Vec<u64>,
    },
    Request(u64, Request),
    Decision {
        id: u64,
        action: String,
        decision: Decision,
    },
    Cancel {
        id: u64,
    },
    Claim {
        id: u64,
        cwd: String,
        handle: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Status {
        cwd: String,
        handle: Option<String>,
    },
    Spawn {
        cwd: String,
        source: Option<String>,
        role: Option<String>,
        agent: Option<String>,
        fleet: Option<String>,
        prompt: String,
    },
    Agents {
        fleet: Option<String>,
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
    Snapshot {
        cwd: Option<String>,
    },
    AnalystSnapshot {
        cwd: Option<String>,
    },
    History {
        cwd: Option<String>,
        workspace: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        from: Option<u64>,
        to: Option<u64>,
        cursor: Option<String>,
        limit: Option<u64>,
    },
    AnalystHistory {
        cwd: Option<String>,
        workspace: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        from: Option<u64>,
        to: Option<u64>,
        cursor: Option<String>,
        limit: Option<u64>,
    },
    Events {
        cwd: Option<PathBuf>,
        workspace: Option<String>,
        from: u64,
        to: Option<u64>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        instance: Option<String>,
        worker: Option<u64>,
        kind: Option<String>,
        limit: u64,
        cursor: Option<String>,
    },
    Observe {
        cwd: Option<String>,
    },
    Interrupt {
        cwd: Option<String>,
        worker: u64,
    },
    Kill {
        cwd: Option<String>,
        worker: u64,
    },
    Message {
        cwd: Option<String>,
        worker: u64,
        prompt: String,
    },
    Reload,
    Peers {
        cwd: Option<String>,
        fleet: Option<String>,
    },
    PeerSend {
        cwd: Option<String>,
        fleet: Option<String>,
        peer: String,
        prompt: String,
        wait_seconds: Option<u64>,
    },
}

/// `Err` carries the message of an `invalid_request` frame.
pub fn parse(frame: &Value) -> Result<Input, &'static str> {
    parse_with_progress(frame).map(|(input, _)| input)
}

/// Parses one frame plus its optional `progress` flag (default `true`).
/// `progress` is accepted only as a boolean on `spawn` and `send`.
pub fn parse_with_progress(frame: &Value) -> Result<(Input, bool), &'static str> {
    let object = frame.as_object().ok_or("request must be a JSON object")?;
    let op = object.get("op").and_then(Value::as_str).ok_or(OP_MESSAGE)?;
    let progress = match object.get("progress") {
        None => true,
        Some(value) if matches!(op, "spawn" | "send") => {
            value.as_bool().ok_or("progress must be a boolean")?
        }
        Some(_) => return Err("progress is supported only on spawn and send"),
    };
    check_known_fields(op, object)?;
    let input = match op {
        "hello" => Ok(Input::Hello {
            versions: versions_of(object)?,
        }),
        "status" | "spawn" | "send" | "close" => {
            let id = id_of(object)?;
            Ok(Input::Request(id, request_of(op, object)?))
        }
        "agents" => Ok(Input::Request(
            id_of(object)?,
            Request::Agents {
                fleet: fleet_of(object)?,
            },
        )),
        "reload" => {
            if object.keys().any(|k| k != "id" && k != "op") {
                return Err("reload accepts no arguments");
            }
            Ok(Input::Request(id_of(object)?, Request::Reload))
        }
        "peers" => {
            if object
                .keys()
                .any(|key| !PEERS_FIELDS.contains(&key.as_str()))
            {
                return Err("a peers request carries an unknown field");
            }
            Ok(Input::Request(
                id_of(object)?,
                Request::Peers {
                    cwd: optional_cwd(object)?,
                    fleet: fleet_of(object)?,
                },
            ))
        }
        "peer-send" => {
            if object
                .keys()
                .any(|key| !PEER_SEND_FIELDS.contains(&key.as_str()))
            {
                return Err("a peer-send request carries an unknown field");
            }
            let id = id_of(object)?;
            let cwd = optional_cwd(object)?;
            let fleet = fleet_of(object)?;
            let peer = string_of(object, "peer", "peer must be a non-empty string")?;
            if peer.is_empty() {
                return Err("peer must be a non-empty string");
            }
            let prompt = string_of(object, "prompt", "prompt must be a non-empty string")?;
            if prompt.is_empty() {
                return Err("prompt must be a non-empty string");
            }
            let wait_seconds = match object.get("waitSeconds") {
                None | Some(Value::Null) => None,
                Some(value) => match value.as_u64() {
                    Some(secs) if secs <= PEER_SEND_MAX_WAIT_SECS => Some(secs),
                    _ => return Err("waitSeconds must be an integer between 0 and 1800"),
                },
            };
            Ok(Input::Request(
                id,
                Request::PeerSend {
                    cwd,
                    fleet,
                    peer,
                    prompt,
                    wait_seconds,
                },
            ))
        }
        "snapshot" | "analyst-snapshot" | "observe" => {
            let id = id_of(object)?;
            let cwd = optional_cwd(object)?;
            let request = match op {
                "snapshot" => Request::Snapshot { cwd },
                "analyst-snapshot" => Request::AnalystSnapshot { cwd },
                _ => Request::Observe { cwd },
            };
            Ok(Input::Request(id, request))
        }
        "interrupt" | "kill" | "message" => {
            let id = id_of(object)?;
            let cwd = optional_cwd(object)?;
            let worker = worker_of(object)?;
            let request = match op {
                "interrupt" => Request::Interrupt { cwd, worker },
                "kill" => Request::Kill { cwd, worker },
                _ => {
                    let prompt = string_of(object, "prompt", "prompt must be a string")?;
                    if prompt.is_empty() {
                        return Err("prompt must be a non-empty string");
                    }
                    Request::Message {
                        cwd,
                        worker,
                        prompt,
                    }
                }
            };
            Ok(Input::Request(id, request))
        }
        "history" => Ok(Input::Request(id_of(object)?, history_of(object, false)?)),
        "analyst-history" => Ok(Input::Request(id_of(object)?, history_of(object, true)?)),
        "events" => Ok(Input::Request(id_of(object)?, events_of(object)?)),
        "decision" => Ok(Input::Decision {
            id: id_of(object)?,
            action: action_of(object)?,
            decision: decision_of(object)?,
        }),
        "cancel" => Ok(Input::Cancel { id: id_of(object)? }),
        "claim" => Ok(Input::Claim {
            id: id_of(object)?,
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: string_of(object, "handle", "handle must be a string")?,
        }),
        _ => Err(OP_MESSAGE),
    }?;
    Ok((input, progress))
}

/// Refuses any member outside the operation's accepted fields. Operations
/// with a dedicated unknown-field diagnostic keep their own check.
fn check_known_fields(op: &str, object: &Map<String, Value>) -> Result<(), &'static str> {
    let (fields, message): (&[&str], &'static str) = match op {
        "hello" => (&HELLO_FIELDS, "a hello request carries an unknown field"),
        "status" => (&STATUS_FIELDS, "a status request carries an unknown field"),
        "spawn" => (&SPAWN_FIELDS, "a spawn request carries an unknown field"),
        "send" => (&SEND_FIELDS, "a send request carries an unknown field"),
        "close" => (&CLOSE_FIELDS, "a close request carries an unknown field"),
        "agents" => (&AGENTS_FIELDS, "an agents request carries an unknown field"),
        "snapshot" => (
            &SNAPSHOT_FIELDS,
            "a snapshot request carries an unknown field",
        ),
        "analyst-snapshot" => (
            &SNAPSHOT_FIELDS,
            "an analyst-snapshot request carries an unknown field",
        ),
        "observe" => (
            &SNAPSHOT_FIELDS,
            "an observe request carries an unknown field",
        ),
        "interrupt" => (
            &WORKER_FIELDS,
            "an interrupt request carries an unknown field",
        ),
        "kill" => (&WORKER_FIELDS, "a kill request carries an unknown field"),
        "message" => (
            &MESSAGE_FIELDS,
            "a message request carries an unknown field",
        ),
        "decision" => (
            &DECISION_FIELDS,
            "a decision request carries an unknown field",
        ),
        "cancel" => (&CANCEL_FIELDS, "a cancel request carries an unknown field"),
        "claim" => (&CLAIM_FIELDS, "a claim request carries an unknown field"),
        _ => return Ok(()),
    };
    if object.keys().any(|key| !fields.contains(&key.as_str())) {
        return Err(message);
    }
    Ok(())
}

/// The refusal message for a `fleet` field that names no valid fleet.
const FLEET_MESSAGE: &str = "fleet must be 1 to 64 characters of lowercase letters, digits or '-' that starts with a letter";

/// The optional `fleet` field of `spawn` and `agents` frames; any other
/// value is an `invalid_request`.
fn fleet_of(object: &Map<String, Value>) -> Result<Option<String>, &'static str> {
    match object.get("fleet") {
        None => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|name| session::registry::valid_fleet_name(name))
            .map(|name| Some(name.to_owned()))
            .ok_or(FLEET_MESSAGE),
    }
}

fn request_of(op: &str, object: &Map<String, Value>) -> Result<Request, &'static str> {
    match op {
        "status" => Ok(Request::Status {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: optional_handle(object)?,
        }),
        "spawn" => {
            let role = optional_string(object, "role", "role must be a non-empty string")?;
            let agent = optional_string(object, "agent", "agent must be a non-empty string")?;
            let fleet = fleet_of(object)?;
            let source = match object.get("source") {
                None | Some(Value::Null) => None,
                Some(value) => match value.as_str() {
                    Some(source) if !source.is_empty() => Some(source.to_owned()),
                    _ => {
                        return Err("source must be a non-empty string unless agent is set");
                    }
                },
            };
            if agent.is_none() && source.is_none() {
                return Err("source is required unless agent is set");
            }
            if agent.is_some() && role.is_some() {
                return Err("role and agent exclude each other");
            }
            Ok(Request::Spawn {
                cwd: string_of(object, "cwd", "cwd must be a string")?,
                source,
                role,
                agent,
                fleet,
                prompt: string_of(object, "prompt", "prompt must be a string")?,
            })
        }
        "send" => Ok(Request::Send {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: string_of(object, "handle", "handle must be a string")?,
            prompt: string_of(object, "prompt", "prompt must be a string")?,
        }),
        _ => Ok(Request::Close {
            cwd: string_of(object, "cwd", "cwd must be a string")?,
            handle: string_of(object, "handle", "handle must be a string")?,
        }),
    }
}

fn history_of(object: &Map<String, Value>, analyst: bool) -> Result<Request, &'static str> {
    if object
        .keys()
        .any(|key| !HISTORY_FIELDS.contains(&key.as_str()))
    {
        return Err("a history request carries an unknown field");
    }
    let cursor = optional_string(object, "cursor", "cursor must be a non-empty string")?;
    let from = optional_u64(object, "from", "from must be a non-negative integer")?;
    let to = optional_u64(object, "to", "to must be a non-negative integer")?;
    let limit = optional_u64(object, "limit", "limit must be a non-negative integer")?;
    if cursor.is_some() && (from.is_some() || to.is_some() || limit.is_some()) {
        return Err("a cursor page carries no from, to or limit");
    }
    let cwd = optional_cwd(object)?;
    let workspace = optional_string(object, "workspace", "workspace must be a non-empty string")?;
    if cwd.is_some() && workspace.is_some() {
        return Err("a history request takes cwd or workspace, not both");
    }
    let source = optional_string(object, "source", "source must be a non-empty string")?;
    let agent = optional_string(object, "agent", "agent must be a non-empty string")?;
    let controller = optional_string(
        object,
        "controller",
        "controller must be a non-empty string",
    )?;
    if analyst {
        return Ok(Request::AnalystHistory {
            cwd,
            workspace,
            source,
            agent,
            controller,
            from,
            to,
            cursor,
            limit,
        });
    }
    Ok(Request::History {
        cwd,
        workspace,
        source,
        agent,
        controller,
        from,
        to,
        cursor,
        limit,
    })
}

fn events_of(object: &Map<String, Value>) -> Result<Request, &'static str> {
    if object
        .keys()
        .any(|key| !EVENTS_FIELDS.contains(&key.as_str()))
    {
        return Err("an events request carries an unknown field");
    }
    let cwd = optional_cwd(object)?.map(PathBuf::from);
    let workspace = optional_string(object, "workspace", "workspace must be a non-empty string")?;
    if cwd.is_some() && workspace.is_some() {
        return Err("an events request takes cwd or workspace, not both");
    }
    let source = optional_string(object, "source", "source must be a non-empty string")?;
    let agent = optional_string(object, "agent", "agent must be a non-empty string")?;
    let controller = optional_string(
        object,
        "controller",
        "controller must be a non-empty string",
    )?;
    let instance = optional_string(object, "instance", "instance must be a non-empty string")?;
    let kind = optional_string(object, "kind", "kind must be a non-empty string")?;
    let worker = match object.get("worker") {
        None | Some(Value::Null) => None,
        Some(value) => value
            .as_u64()
            .filter(|worker| *worker > 0)
            .map(Some)
            .ok_or(WORKER_MESSAGE)?,
    };
    let cursor = optional_string(object, "cursor", "cursor must be a non-empty string")?;
    if worker.is_some() && instance.is_none() {
        return Err("a worker filter requires its instance");
    }
    if cursor.is_some() {
        let carries_window = ["from", "to", "limit"]
            .iter()
            .any(|field| object.get(*field).is_some_and(|value| !value.is_null()));
        if carries_window {
            return Err("a cursor page carries no from, to or limit");
        }
        return Ok(Request::Events {
            cwd,
            workspace,
            from: 0,
            to: None,
            source,
            agent,
            controller,
            instance,
            worker,
            kind,
            limit: 0,
            cursor,
        });
    }
    let from = optional_u64(object, "from", "an events request needs from")?
        .ok_or("an events request needs from")?;
    let to = optional_u64(object, "to", "to must not precede from")?;
    if let Some(to) = to
        && let Some(message) = window_error(from, to)
    {
        return Err(message);
    }
    let limit = match optional_u64(object, "limit", "limit must be between 1 and 2000")? {
        Some(limit) if (1..=EVENTS_MAX_LIMIT).contains(&limit) => limit,
        Some(_) => return Err("limit must be between 1 and 2000"),
        None => EVENTS_DEFAULT_LIMIT,
    };
    Ok(Request::Events {
        cwd,
        workspace,
        from,
        to,
        source,
        agent,
        controller,
        instance,
        worker,
        kind,
        limit,
        cursor: None,
    })
}

fn id_of(object: &Map<String, Value>) -> Result<u64, &'static str> {
    object
        .get("id")
        .and_then(Value::as_u64)
        .ok_or("id must be a non-negative integer")
}

fn versions_of(object: &Map<String, Value>) -> Result<Vec<u64>, &'static str> {
    let message = "versions must be a non-empty array of non-negative integers";
    match object.get("versions").and_then(Value::as_array) {
        Some(versions) if !versions.is_empty() => versions
            .iter()
            .map(Value::as_u64)
            .collect::<Option<Vec<_>>>()
            .ok_or(message),
        _ => Err(message),
    }
}

fn action_of(object: &Map<String, Value>) -> Result<String, &'static str> {
    match object.get("action") {
        Some(Value::String(action)) if !action.is_empty() => Ok(action.clone()),
        _ => Err("action must be a non-empty string"),
    }
}

fn decision_of(object: &Map<String, Value>) -> Result<Decision, &'static str> {
    match object.get("decision") {
        Some(Value::String(text)) if text == "cancel" => Ok(Decision::Cancel),
        Some(Value::Object(decision)) => match (decision.get("option"), decision.len()) {
            (Some(Value::String(option)), 1) => Ok(Decision::Select(option.clone())),
            _ => Err(DECISION_MESSAGE),
        },
        _ => Err(DECISION_MESSAGE),
    }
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

fn optional_cwd(object: &Map<String, Value>) -> Result<Option<String>, &'static str> {
    match object.get("cwd") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|cwd| Some(cwd.to_owned()))
            .ok_or("cwd must be a string"),
    }
}

fn optional_u64(
    object: &Map<String, Value>,
    field: &str,
    message: &'static str,
) -> Result<Option<u64>, &'static str> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or(message),
    }
}

/// The snapshot worker id a control operation addresses; zero and missing
/// values are refused alike.
fn worker_of(object: &Map<String, Value>) -> Result<u64, &'static str> {
    match object.get("worker") {
        Some(value) => value
            .as_u64()
            .filter(|worker| *worker > 0)
            .ok_or(WORKER_MESSAGE),
        None => Err(WORKER_MESSAGE),
    }
}

fn optional_string(
    object: &Map<String, Value>,
    field: &str,
    message: &'static str,
) -> Result<Option<String>, &'static str> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|text| !text.is_empty())
            .map(|text| Some(text.to_owned()))
            .ok_or(message),
    }
}

/// The daemon's hello frame announcing the IPC revisions it accepts.
pub fn hello(versions: &[u64]) -> String {
    line(&json!({ "op": "hello", "versions": versions }))
}

/// `{"ok":{"revision":…,"build":…,"spawnRole":…,"workerControl":…,"spawnAgent":…,"fleets":…,"earlyHandle":…}}`
/// for a shared IPC revision; `spawnRole` is present only when the daemon
/// selects roles, `workerControl` only when the daemon resolves
/// worker-addressed control operations, `spawnAgent` only when the daemon
/// serves the agent catalog and agent spawns, `fleets` only when the
/// daemon answers fleet-scoped catalog and spawn requests, and
/// `earlyHandle` only when the daemon announces each spawn's session
/// before its first turn.
pub fn hello_reply(
    revision: u64,
    spawn_role: bool,
    worker_control: bool,
    spawn_agent: bool,
    fleets: bool,
    early_handle: bool,
) -> String {
    hello_reply_with(
        revision,
        spawn_role,
        worker_control,
        spawn_agent,
        fleets,
        early_handle,
        false,
    )
}

/// Non-breaking `hello_reply` variant that also advertises `progressOptOut`.
#[allow(clippy::too_many_arguments)]
pub fn hello_reply_with(
    revision: u64,
    spawn_role: bool,
    worker_control: bool,
    spawn_agent: bool,
    fleets: bool,
    early_handle: bool,
    progress_opt_out: bool,
) -> String {
    hello_reply_capabilities(
        revision,
        spawn_role,
        worker_control,
        spawn_agent,
        fleets,
        early_handle,
        progress_opt_out,
        false,
    )
}

/// Non-breaking `hello_reply` variant that also advertises `peerMessaging`.
#[allow(clippy::too_many_arguments)]
pub fn hello_reply_capabilities(
    revision: u64,
    spawn_role: bool,
    worker_control: bool,
    spawn_agent: bool,
    fleets: bool,
    early_handle: bool,
    progress_opt_out: bool,
    peer_messaging: bool,
) -> String {
    hello_reply_fleet_mesh(
        revision,
        spawn_role,
        worker_control,
        spawn_agent,
        fleets,
        early_handle,
        progress_opt_out,
        peer_messaging,
        false,
    )
}

/// Non-breaking `hello_reply_capabilities` variant that advertises
/// `fleetMesh` for fleet-scoped peer operations.
#[allow(clippy::too_many_arguments)]
pub fn hello_reply_fleet_mesh(
    revision: u64,
    spawn_role: bool,
    worker_control: bool,
    spawn_agent: bool,
    fleets: bool,
    early_handle: bool,
    progress_opt_out: bool,
    peer_messaging: bool,
    fleet_mesh: bool,
) -> String {
    let mut ok = json!({ "revision": revision, "build": BUILD });
    if spawn_role {
        ok["spawnRole"] = json!(true);
    }
    if worker_control {
        ok["workerControl"] = json!(true);
    }
    if spawn_agent {
        ok["spawnAgent"] = json!(true);
    }
    if fleets {
        ok["fleets"] = json!(true);
    }
    if early_handle {
        ok["earlyHandle"] = json!(true);
    }
    if progress_opt_out {
        ok["progressOptOut"] = json!(true);
    }
    if peer_messaging {
        ok["peerMessaging"] = json!(true);
    }
    if fleet_mesh {
        ok["fleetMesh"] = json!(true);
    }
    line(&json!({ "ok": ok }))
}

/// Whether any object in `text` repeats a key. Malformed text counts as
/// repeated too, so callers run it only after the text parsed as a
/// `Value`.
pub fn repeated_key(text: &str) -> bool {
    repeated_key_at(text, &[])
}

/// Whether any object under `path` in `text` repeats a key. Duplicate
/// fields outside the selected subtree are ignored. An empty path checks
/// the whole tree. Malformed text counts as repeated too.
pub fn repeated_key_at(text: &str, path: &[&str]) -> bool {
    struct Unique<'p> {
        path: &'p [&'p str],
    }

    impl<'de, 'p> serde::de::DeserializeSeed<'de> for Unique<'p> {
        type Value = ();
        fn deserialize<D>(self, deserializer: D) -> Result<(), D::Error>
        where
            D: serde::de::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }
    }

    impl<'de, 'p> serde::de::Visitor<'de> for Unique<'p> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("JSON without repeated object keys")
        }

        fn visit_bool<E>(self, _: bool) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_i64<E>(self, _: i64) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_i128<E>(self, _: i128) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_u64<E>(self, _: u64) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_u128<E>(self, _: u128) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_f64<E>(self, _: f64) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_str<E>(self, _: &str) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_unit<E>(self) -> Result<(), E>
        where
            E: serde::de::Error,
        {
            Ok(())
        }

        fn visit_map<A>(self, mut access: A) -> Result<(), A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            match self.path.split_first() {
                None => {
                    let mut seen = BTreeSet::new();
                    while let Some(key) = access.next_key::<String>()? {
                        if !seen.insert(key) {
                            return Err(serde::de::Error::custom("a key repeats"));
                        }
                        access.next_value_seed(Unique { path: &[] })?;
                    }
                }
                Some((target, rest)) => {
                    while let Some(key) = access.next_key::<String>()? {
                        if key == *target {
                            access.next_value_seed(Unique { path: rest })?;
                        } else {
                            access.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
            }
            Ok(())
        }

        fn visit_seq<A>(self, mut access: A) -> Result<(), A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            if self.path.is_empty() {
                while access.next_element_seed(Unique { path: &[] })?.is_some() {}
            } else {
                while access.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            }
            Ok(())
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(text);
    serde::de::DeserializeSeed::deserialize(Unique { path }, &mut deserializer).is_err()
}

/// The shared fields of an operator and an analyst history request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HistoryFields<'a> {
    cwd: &'a Option<String>,
    workspace: &'a Option<String>,
    source: &'a Option<String>,
    agent: &'a Option<String>,
    controller: &'a Option<String>,
    from: &'a Option<u64>,
    to: &'a Option<u64>,
    cursor: &'a Option<String>,
    limit: &'a Option<u64>,
}

/// One snapshot frame under its operation tag: the analyst tag selects
/// the fail-closed projection on a current daemon and is refused by an
/// old one.
fn snapshot_frame(id: u64, op: &str, cwd: &Option<String>) -> String {
    let mut frame = json!({ "id": id, "op": op });
    if let Some(cwd) = cwd {
        frame["cwd"] = json!(cwd);
    }
    line(&frame)
}

/// One history frame under its operation tag, with identical fields
/// for both audiences.
fn history_frame(id: u64, op: &str, read: &HistoryFields) -> String {
    let mut frame = json!({ "id": id, "op": op });
    if let Some(cwd) = &read.cwd {
        frame["cwd"] = json!(cwd);
    }
    if let Some(workspace) = &read.workspace {
        frame["workspace"] = json!(workspace);
    }
    if let Some(source) = &read.source {
        frame["source"] = json!(source);
    }
    if let Some(agent) = &read.agent {
        frame["agent"] = json!(agent);
    }
    if let Some(controller) = &read.controller {
        frame["controller"] = json!(controller);
    }
    if let Some(from) = &read.from {
        frame["from"] = json!(from);
    }
    if let Some(to) = &read.to {
        frame["to"] = json!(to);
    }
    if let Some(cursor) = &read.cursor {
        frame["cursor"] = json!(cursor);
    }
    if let Some(limit) = &read.limit {
        frame["limit"] = json!(limit);
    }
    line(&frame)
}

impl Request {
    /// Encodes this request, emitting `"progress": false` only when
    /// `progress` is `false` on `Spawn` or `Send`.
    pub fn frame_with_progress(&self, id: u64, progress: bool) -> String {
        if progress {
            return self.frame(id);
        }
        match self {
            Request::Spawn {
                cwd,
                source,
                role,
                agent,
                fleet,
                prompt,
            } => {
                let mut frame = json!({
                    "id": id,
                    "op": "spawn",
                    "cwd": cwd,
                    "prompt": prompt,
                    "progress": false,
                });
                if let Some(source) = source {
                    frame["source"] = json!(source);
                }
                if let Some(role) = role {
                    frame["role"] = json!(role);
                }
                if let Some(agent) = agent {
                    frame["agent"] = json!(agent);
                }
                if let Some(fleet) = fleet {
                    frame["fleet"] = json!(fleet);
                }
                line(&frame)
            }
            Request::Send {
                cwd,
                handle,
                prompt,
            } => line(&json!({
                "id": id,
                "op": "send",
                "cwd": cwd,
                "handle": handle,
                "prompt": prompt,
                "progress": false,
            })),
            _ => self.frame(id),
        }
    }

    /// The client frame for this request under the operation id.
    pub fn frame(&self, id: u64) -> String {
        match self {
            Request::Status { cwd, handle } => {
                let mut frame = json!({ "id": id, "op": "status", "cwd": cwd });
                if let Some(handle) = handle {
                    frame["handle"] = Value::String(handle.clone());
                }
                line(&frame)
            }
            Request::Spawn {
                cwd,
                source,
                role,
                agent,
                fleet,
                prompt,
            } => {
                let mut frame = json!({ "id": id, "op": "spawn", "cwd": cwd, "prompt": prompt });
                if let Some(source) = source {
                    frame["source"] = json!(source);
                }
                if let Some(role) = role {
                    frame["role"] = json!(role);
                }
                if let Some(agent) = agent {
                    frame["agent"] = json!(agent);
                }
                if let Some(fleet) = fleet {
                    frame["fleet"] = json!(fleet);
                }
                line(&frame)
            }
            Request::Agents { fleet } => match fleet {
                Some(name) => line(&json!({ "id": id, "op": "agents", "fleet": name })),
                None => line(&json!({ "id": id, "op": "agents" })),
            },
            Request::Reload => line(&json!({ "id": id, "op": "reload" })),
            Request::Peers { cwd, fleet } => {
                let mut frame = json!({ "id": id, "op": "peers" });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                if let Some(fleet) = fleet {
                    frame["fleet"] = json!(fleet);
                }
                line(&frame)
            }
            Request::PeerSend {
                cwd,
                fleet,
                peer,
                prompt,
                wait_seconds,
            } => {
                let mut frame =
                    json!({ "id": id, "op": "peer-send", "peer": peer, "prompt": prompt });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                if let Some(fleet) = fleet {
                    frame["fleet"] = json!(fleet);
                }
                if let Some(wait) = wait_seconds {
                    frame["waitSeconds"] = json!(wait);
                }
                line(&frame)
            }
            Request::Send {
                cwd,
                handle,
                prompt,
            } => line(&json!(
                { "id": id, "op": "send", "cwd": cwd, "handle": handle, "prompt": prompt }
            )),
            Request::Close { cwd, handle } => line(&json!(
                { "id": id, "op": "close", "cwd": cwd, "handle": handle }
            )),
            Request::Snapshot { cwd } => snapshot_frame(id, "snapshot", cwd),
            Request::AnalystSnapshot { cwd } => snapshot_frame(id, "analyst-snapshot", cwd),
            Request::History {
                cwd,
                workspace,
                source,
                agent,
                controller,
                from,
                to,
                cursor,
                limit,
            } => history_frame(
                id,
                "history",
                &HistoryFields {
                    cwd,
                    workspace,
                    source,
                    agent,
                    controller,
                    from,
                    to,
                    cursor,
                    limit,
                },
            ),
            Request::AnalystHistory {
                cwd,
                workspace,
                source,
                agent,
                controller,
                from,
                to,
                cursor,
                limit,
            } => history_frame(
                id,
                "analyst-history",
                &HistoryFields {
                    cwd,
                    workspace,
                    source,
                    agent,
                    controller,
                    from,
                    to,
                    cursor,
                    limit,
                },
            ),
            Request::Events {
                cwd,
                workspace,
                from,
                to,
                source,
                agent,
                controller,
                instance,
                worker,
                kind,
                limit,
                cursor,
            } => {
                let mut frame = json!({ "id": id, "op": "events" });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                if let Some(workspace) = workspace {
                    frame["workspace"] = json!(workspace);
                }
                if cursor.is_none() {
                    frame["from"] = json!(from);
                    if *limit > 0 {
                        frame["limit"] = json!(limit);
                    }
                    if let Some(to) = to {
                        frame["to"] = json!(to);
                    }
                }
                if let Some(source) = source {
                    frame["source"] = json!(source);
                }
                if let Some(agent) = agent {
                    frame["agent"] = json!(agent);
                }
                if let Some(controller) = controller {
                    frame["controller"] = json!(controller);
                }
                if let Some(instance) = instance {
                    frame["instance"] = json!(instance);
                }
                if let Some(worker) = worker {
                    frame["worker"] = json!(worker);
                }
                if let Some(kind) = kind {
                    frame["kind"] = json!(kind);
                }
                if let Some(cursor) = cursor {
                    frame["cursor"] = json!(cursor);
                }
                line(&frame)
            }
            Request::Observe { cwd } => {
                let mut frame = json!({ "id": id, "op": "observe" });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                line(&frame)
            }
            Request::Interrupt { cwd, worker } => {
                let mut frame = json!({ "id": id, "op": "interrupt", "worker": worker });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                line(&frame)
            }
            Request::Kill { cwd, worker } => {
                let mut frame = json!({ "id": id, "op": "kill", "worker": worker });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                line(&frame)
            }
            Request::Message {
                cwd,
                worker,
                prompt,
            } => {
                let mut frame =
                    json!({ "id": id, "op": "message", "worker": worker, "prompt": prompt });
                if let Some(cwd) = cwd {
                    frame["cwd"] = json!(cwd);
                }
                line(&frame)
            }
        }
    }
}

/// `{"id":N,"op":"decision","action":…,"decision":…}`. `Decision::Cancel` and
/// any future decision kind send the `"cancel"` string.
pub fn decision_frame(id: u64, action: &str, decision: &Decision) -> String {
    let decision = match decision {
        Decision::Select(option) => json!({ "option": option }),
        _ => json!("cancel"),
    };
    line(&json!({ "id": id, "op": "decision", "action": action, "decision": decision }))
}

/// `{"id":N,"op":"cancel"}`; the daemon never answers this frame.
pub fn cancel_frame(id: u64) -> String {
    line(&json!({ "id": id, "op": "cancel" }))
}

/// `{"id":N,"op":"claim","cwd":…,"handle":…}`, taking ownership of a spawn result.
pub fn claim_frame(id: u64, cwd: &str, handle: &str) -> String {
    line(&json!({ "id": id, "op": "claim", "cwd": cwd, "handle": handle }))
}

/// The update frame, with texts cut to 256 characters. `Update::Message`
/// becomes the turn answer instead of a frame.
pub fn update(id: u64, update: &Update) -> Option<String> {
    let update = match update {
        Update::Message { .. } => return None,
        Update::Thought { text } => json!({ "kind": "thought", "text": cut(text) }),
        Update::ToolCall {
            id: tool_call_id,
            title,
            status,
            ..
        } => json!({
            "kind": "tool_call",
            "toolCallId": tool_call_id,
            "title": title.as_deref().map(cut),
            "status": status,
        }),
        Update::Other { kind } => json!({ "kind": "other", "name": kind }),
        _ => return None,
    };
    Some(line(&json!({ "id": id, "update": update })))
}

fn cut(text: &str) -> String {
    text.chars().take(UPDATE_TEXT_CUT).collect()
}

/// The permission frame carrying the pending action id and expiry.
pub fn permission(id: u64, action: &str, permission: &Permission, expires_in: Duration) -> String {
    let options: Vec<Value> = permission
        .options
        .iter()
        .map(|option| json!({ "id": option.id, "name": option.name, "kind": option.kind }))
        .collect();
    line(&json!({
        "id": id,
        "permission": {
            "action": action,
            "toolCallId": permission.tool_call_id,
            "title": permission.title,
            "options": options,
            "expiresInMs": expires_in.as_millis() as u64,
        },
    }))
}

/// The pending action, request and expiry of a permission frame.
pub fn parse_permission(frame: &Value) -> Option<(String, Permission, Duration)> {
    let permission = frame.get("permission")?.as_object()?;
    let options = permission
        .get("options")?
        .as_array()?
        .iter()
        .map(|option| {
            Some(PermissionOption {
                id: option.get("id")?.as_str()?.to_owned(),
                name: option.get("name")?.as_str()?.to_owned(),
                kind: option.get("kind")?.as_str()?.to_owned(),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some((
        permission.get("action")?.as_str()?.to_owned(),
        Permission::new(
            permission.get("toolCallId")?.as_str()?.to_owned(),
            permission.get("title")?.as_str()?.to_owned(),
            options,
        ),
        Duration::from_millis(permission.get("expiresInMs")?.as_u64()?),
    ))
}

/// The announced session of a `session` frame: handle, worker, source and
/// the optional agent and model names.
pub type SessionFields = (String, u64, String, Option<String>, Option<String>);

/// The announced session of a `session` frame: handle, worker, source and
/// the optional agent and model names. `agent` and `model` are strings,
/// absent or `null`; any other shape is `None`.
pub fn parse_session(frame: &Value) -> Option<SessionFields> {
    let session = frame.get("session")?.as_object()?;
    let named = |key: &str| match session.get(key) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(name)) => Some(Some(name.clone())),
        _ => None,
    };
    Some((
        session.get("handle")?.as_str()?.to_owned(),
        session.get("worker")?.as_u64()?,
        session.get("source")?.as_str()?.to_owned(),
        named("agent")?,
        named("model")?,
    ))
}

/// `{"id":N,"observation":…}` plus newline: one telemetry stream event.
pub fn observation(id: u64, value: &Value) -> String {
    format!("{{\"id\":{id},\"observation\":{value}}}\n")
}

/// `{"id":N,"session":{"handle":…,"worker":…,"source":…,"agent":…,"model":…}}`
/// plus newline: the identity one spawn announces before its first turn
/// runs. `agent` is the catalog agent name or `null`; `model` appears only
/// when the spawn confirmed one.
pub fn session_frame(id: u64, session: &SessionStarted) -> String {
    let mut announced = json!({
        "handle": session.handle,
        "worker": session.worker,
        "source": session.source,
        "agent": session.agent,
    });
    if let Some(model) = session.model {
        announced["model"] = Value::String(model.to_owned());
    }
    line(&json!({ "id": id, "session": announced }))
}

/// `{"id":N,"ok":…}` plus newline
pub fn ok(id: u64, value: Value) -> String {
    format!("{{\"id\":{id},\"ok\":{value}}}\n")
}

/// `{"id":N|null,"error":{"code":…,"message":…}}` plus newline
pub fn error(id: Option<u64>, code: &str, message: &str) -> String {
    let id = id.map_or("null".to_owned(), |id| id.to_string());
    let error = json!({ "code": code, "message": message });
    format!("{{\"id\":{id},\"error\":{error}}}\n")
}

/// `{"id":N,"action":…,"accepted":true}` for a stored decision.
pub fn accepted(id: u64, action: &str) -> String {
    line(&json!({ "id": id, "action": action, "accepted": true }))
}

/// `{"id":N,"action":…,"error":…}` for a decision matching no pending action.
pub fn rejected(id: u64, action: &str, code: &str, message: &str) -> String {
    let error = json!({ "code": code, "message": message });
    line(&json!({ "id": id, "action": action, "error": error }))
}

/// `{"sessions":[…]}` for a status reply value.
pub fn status_reply(sessions: Vec<Value>) -> Value {
    json!({ "sessions": sessions })
}

/// The terminal `ok` frame of a turn: handle, stop reason, answer text
/// and the measurements of a completed turn when the session kept them.
pub fn turn_reply(
    id: u64,
    handle: Option<&str>,
    stop_reason: &str,
    answer: &str,
    telemetry: Option<&TurnTelemetry>,
) -> String {
    let mut turn = json!({ "stopReason": stop_reason, "answer": answer });
    if let Some(handle) = handle {
        turn["handle"] = Value::String(handle.to_owned());
    }
    if let Some(telemetry) = telemetry {
        turn["turnTelemetry"] = telemetry_value(telemetry);
    }
    line(&json!({ "id": id, "ok": turn }))
}

/// The wire shape of one turn's measurements: a fixed key order, `null`
/// where a reading is unavailable and a measured zero preserved.
pub fn telemetry_value(telemetry: &TurnTelemetry) -> Value {
    json!({
        "spawnMs": telemetry.spawn_ms,
        "firstUpdateMs": telemetry.first_update_ms,
        "turnMs": telemetry.turn_ms,
        "cpuUsec": telemetry.cpu_usec,
        "memoryBytes": telemetry.memory_bytes,
        "usageSource": match telemetry.usage_source {
            UsageSource::AcpContext => "acp_context",
            UsageSource::None => "none",
        },
        "usage": telemetry.usage.as_ref().map(|usage| {
            json!({
                "contextUsed": usage.context_used,
                "contextSize": usage.context_size,
                "cost": usage.cost.as_ref().map(|cost| json!({
                    "amount": cost.amount,
                    "currency": cost.currency,
                })),
            })
        }),
    })
}

fn line(value: &Value) -> String {
    format!("{value}\n")
}

/// Reads newline-delimited frames from a clone of the connection stream. A
/// read timeout keeps the partial line buffered, so a live turn never loses
/// half a frame.
pub struct FrameReader {
    stream: UnixStream,
    buffer: Vec<u8>,
    /// Start offset of unread bytes (`head <= scanned <= buffer.len()`).
    head: usize,
    /// Bytes of `buffer` already searched for a newline.
    scanned: usize,
    /// Bytes of complete frames refused as not UTF-8.
    unread: u64,
}

impl FrameReader {
    pub fn new(stream: &UnixStream) -> io::Result<Self> {
        Ok(Self {
            stream: stream.try_clone()?,
            buffer: Vec::new(),
            head: 0,
            scanned: 0,
            unread: 0,
        })
    }

    /// One JSON object per line. `Ok(None)` ends the connection at EOF; an
    /// expired read timeout is `ErrorKind::TimedOut` with the partial line
    /// kept for the next call; a line longer than `MAX_FRAME` is refused as
    /// soon as it passes `MAX_FRAME`, even before its newline, and nothing
    /// is consumed: `skip_line` drains the rejected line, and a line that is
    /// not UTF-8 is an error, not a frame.
    pub fn read_frame(&mut self) -> io::Result<Option<String>> {
        self.read_frame_until(None)
    }

    /// One JSON object per line with every `read` bounded by `deadline`:
    /// the read timeout is recomputed from the remaining time before each
    /// syscall, so a peer trickling partial frames cannot stretch the wait
    /// past the cutoff. Frame extraction and error categories are the
    /// ones of `read_frame`.
    pub fn read_frame_bounded(&mut self, deadline: Instant) -> io::Result<Option<String>> {
        self.read_frame_until(Some(deadline))
    }

    fn compact(&mut self) {
        if self.head == self.buffer.len() {
            self.buffer.clear();
            self.head = 0;
            self.scanned = 0;
        } else if self.head > 0 && self.head >= self.buffer.len() / 2 {
            let len = self.buffer.len() - self.head;
            self.buffer.copy_within(self.head.., 0);
            self.buffer.truncate(len);
            self.scanned = self.scanned.saturating_sub(self.head);
            self.head = 0;
        }
    }

    fn read_frame_until(&mut self, deadline: Option<Instant>) -> io::Result<Option<String>> {
        loop {
            if let Some(end) = self.newline() {
                let len = end - self.head;
                if len > MAX_FRAME {
                    return Err(io::Error::new(ErrorKind::InvalidInput, "frame too large"));
                }
                let slice = self.buffer[self.head..end].to_vec();
                self.head = end + 1;
                self.scanned = self.head;
                if self.head == self.buffer.len() {
                    self.buffer.clear();
                    self.head = 0;
                    self.scanned = 0;
                }
                let frame_text = match String::from_utf8(slice) {
                    Ok(text) => text,
                    Err(_) => {
                        self.unread += u64::try_from(len + 1).unwrap_or(u64::MAX);
                        return Err(io::Error::new(ErrorKind::InvalidData, "frame is not UTF-8"));
                    }
                };
                return Ok(Some(frame_text));
            }
            self.scanned = self.buffer.len();
            if self.buffer.len() - self.head > MAX_FRAME {
                return Err(io::Error::new(ErrorKind::InvalidInput, "frame too large"));
            }
            self.compact();
            let mut chunk = [0u8; 8192];
            match self.read_chunk(deadline, &mut chunk) {
                Ok(0) => return Ok(None),
                Ok(read) => self.buffer.extend_from_slice(&chunk[..read]),
                Err(error) if Self::expired(&error) => return Err(Self::timed_out()),
                Err(error) => return Err(error),
            }
        }
    }

    /// One `read` of the frame loop. A deadline recomputes the stream's
    /// read timeout from the remaining time before every syscall; `None`
    /// keeps the timeout the stream already has. An interrupted read
    /// retries against the same absolute deadline. Linux treats a zero
    /// SO_RCVTIMEO as no timeout at all, so a spent cutoff ends here.
    fn read_chunk(&mut self, deadline: Option<Instant>, chunk: &mut [u8]) -> io::Result<usize> {
        loop {
            if let Some(deadline) = deadline {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(Self::timed_out());
                }
                self.stream.set_read_timeout(Some(left))?;
            }
            match self.stream.read(chunk) {
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                result => return result,
            }
        }
    }

    /// Discards bytes through the next newline, so a rejected line never
    /// leaks into later reads.
    #[allow(dead_code)]
    pub fn skip_line(&mut self) -> io::Result<()> {
        loop {
            if let Some(end) = self.newline() {
                self.head = end + 1;
                self.scanned = self.head;
                self.compact();
                return Ok(());
            }
            self.scanned = self.buffer.len();
            if self.buffer.len() - self.head > MAX_FRAME {
                self.buffer.clear();
                self.head = 0;
                self.scanned = 0;
            }
            self.compact();
            let mut chunk = [0u8; 8192];
            match self.read_chunk(None, &mut chunk) {
                Ok(0) => {
                    self.buffer.clear();
                    self.head = 0;
                    self.scanned = 0;
                    return Ok(());
                }
                Ok(read) => self.buffer.extend_from_slice(&chunk[..read]),
                Err(error) if Self::expired(&error) => return Err(Self::timed_out()),
                Err(error) => return Err(error),
            }
        }
    }

    /// Bytes the daemon never counted as frames: refused non-UTF-8 frames
    /// plus any partial line buffered at EOF. Reading resets both.
    pub fn uncounted(&mut self) -> usize {
        let uncounted = self.unread as usize + (self.buffer.len() - self.head);
        self.unread = 0;
        self.buffer.clear();
        self.head = 0;
        self.scanned = 0;
        uncounted
    }

    /// The first newline at or after the bytes already scanned, so each
    /// chunk is searched once.
    fn newline(&self) -> Option<usize> {
        self.buffer[self.scanned..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|at| at + self.scanned)
    }

    fn expired(error: &io::Error) -> bool {
        matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
    }

    fn timed_out() -> io::Error {
        io::Error::from(ErrorKind::TimedOut)
    }
}

/// Writes one frame with its newline to the stream.
pub fn write_frame(stream: &UnixStream, frame: &str) -> io::Result<()> {
    let mut stream = stream;
    stream.write_all(frame.as_bytes())
}

/// Failure of a bounded write with whether any byte reached the stream.
pub(crate) struct BoundedWriteError {
    pub(crate) error: io::Error,
    pub(crate) wrote_any: bool,
}

/// Writes one frame with its newline, bounded by `deadline`, and reports
/// whether any byte was written before the failure. The write timeout is
/// recomputed from the remaining time before each `write`, so a peer that
/// stops draining the socket cannot stretch the write past the cutoff. An
/// interrupted write retries with the bytes already sent against the same
/// absolute deadline. A spent cutoff is `ErrorKind::TimedOut`; Linux treats
/// a zero SO_SNDTIMEO as no timeout at all, so it is checked before every
/// syscall.
pub(crate) fn write_frame_bounded_with_progress(
    stream: &UnixStream,
    frame: &str,
    deadline: Instant,
) -> Result<(), BoundedWriteError> {
    let bytes = frame.as_bytes();
    let mut stream = stream;
    let mut written = 0;
    let failed = |error: io::Error, written: usize| BoundedWriteError {
        error,
        wrote_any: written > 0,
    };
    while written < bytes.len() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(failed(io::Error::from(ErrorKind::TimedOut), written));
        }
        if let Err(error) = stream.set_write_timeout(Some(left)) {
            return Err(failed(error, written));
        }
        match stream.write(&bytes[written..]) {
            Ok(0) => {
                return Err(failed(io::Error::from(ErrorKind::WriteZero), written));
            }
            Ok(wrote) => written += wrote,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(failed(error, written)),
        }
    }
    Ok(())
}

/// Writes one frame with its newline, bounded by `deadline`.
pub fn write_frame_bounded(stream: &UnixStream, frame: &str, deadline: Instant) -> io::Result<()> {
    write_frame_bounded_with_progress(stream, frame, deadline).map_err(|failure| failure.error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use std::thread;
    use std::time::Instant;

    #[test]
    fn parse_accepts_the_observation_requests() {
        assert_eq!(
            parse(&json!({"id":11,"op":"snapshot"})),
            Ok(Input::Request(11, Request::Snapshot { cwd: None }))
        );
        assert_eq!(
            parse(&json!({"id":12,"op":"snapshot","cwd":"/ws"})),
            Ok(Input::Request(
                12,
                Request::Snapshot {
                    cwd: Some("/ws".into())
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":13,"op":"snapshot","cwd":null})),
            Ok(Input::Request(13, Request::Snapshot { cwd: None }))
        );
        assert_eq!(
            parse(&json!({"id":14,"op":"observe","cwd":"/ws"})),
            Ok(Input::Request(
                14,
                Request::Observe {
                    cwd: Some("/ws".into())
                }
            ))
        );
        assert_eq!(
            parse(
                &json!({"id":15,"op":"history","cwd":"/ws","source":"peer","agent":"reviewer","controller":"lead","from":1,"to":2,"limit":30})
            ),
            Ok(Input::Request(
                15,
                Request::History {
                    cwd: Some("/ws".into()),
                    workspace: None,
                    source: Some("peer".into()),
                    agent: Some("reviewer".into()),
                    controller: Some("lead".into()),
                    from: Some(1),
                    to: Some(2),
                    cursor: None,
                    limit: Some(30),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":16,"op":"history","cursor":"ab"})),
            Ok(Input::Request(
                16,
                Request::History {
                    cwd: None,
                    workspace: None,
                    source: None,
                    agent: None,
                    controller: None,
                    from: None,
                    to: None,
                    cursor: Some("ab".into()),
                    limit: None,
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":17,"op":"history","workspace":"k","limit":60})),
            Ok(Input::Request(
                17,
                Request::History {
                    cwd: None,
                    workspace: Some("k".into()),
                    source: None,
                    agent: None,
                    controller: None,
                    from: None,
                    to: None,
                    cursor: None,
                    limit: Some(60),
                }
            ))
        );
    }

    #[test]
    fn parse_rejects_bad_observation_requests() {
        for (frame, message) in [
            (
                json!({"id":1,"op":"snapshot","cwd":5}),
                "cwd must be a string",
            ),
            (
                json!({"id":2,"op":"history","source":""}),
                "source must be a non-empty string",
            ),
            (
                json!({"id":3,"op":"history","from":-1}),
                "from must be a non-negative integer",
            ),
            (
                json!({"id":4,"op":"history","limit":1.5}),
                "limit must be a non-negative integer",
            ),
            (
                json!({"id":5,"op":"history","cursor":""}),
                "cursor must be a non-empty string",
            ),
            (
                json!({"id":6,"op":"history","cursor":"ab","from":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":7,"op":"history","cursor":"ab","to":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":8,"op":"history","cursor":"ab","limit":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":10,"op":"history","workspace":""}),
                "workspace must be a non-empty string",
            ),
            (
                json!({"id":11,"op":"history","workspace":5}),
                "workspace must be a non-empty string",
            ),
            (
                json!({"id":12,"op":"history","cwd":"/ws","workspace":"k"}),
                "a history request takes cwd or workspace, not both",
            ),
            (
                json!({"id":13,"op":"history","agent":""}),
                "agent must be a non-empty string",
            ),
            (
                json!({"id":14,"op":"history","controller":7}),
                "controller must be a non-empty string",
            ),
            (
                json!({"id":15,"op":"history","frobnicate":1}),
                "a history request carries an unknown field",
            ),
            (json!({"id":9,"op":"frobnicate"}), OP_MESSAGE),
        ] {
            assert_eq!(parse(&frame), Err(message), "frame {frame}");
        }
    }

    #[test]
    fn parse_accepts_events_requests() {
        assert_eq!(
            parse(&json!({
                "id": 21, "op": "events", "cwd": "/ws", "from": 10, "to": 20,
                "source": "peer", "agent": "reviewer", "controller": "lead",
                "instance": "abc", "worker": 2, "kind": "turn_ended", "limit": 50
            })),
            Ok(Input::Request(
                21,
                Request::Events {
                    cwd: Some("/ws".into()),
                    workspace: None,
                    from: 10,
                    to: Some(20),
                    source: Some("peer".into()),
                    agent: Some("reviewer".into()),
                    controller: Some("lead".into()),
                    instance: Some("abc".into()),
                    worker: Some(2),
                    kind: Some("turn_ended".into()),
                    limit: 50,
                    cursor: None,
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":22,"op":"events","workspace":"k","cursor":"abc-1"})),
            Ok(Input::Request(
                22,
                Request::Events {
                    cwd: None,
                    workspace: Some("k".into()),
                    from: 0,
                    to: None,
                    source: None,
                    agent: None,
                    controller: None,
                    instance: None,
                    worker: None,
                    kind: None,
                    limit: 0,
                    cursor: Some("abc-1".into()),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":23,"op":"events","from":0})),
            Ok(Input::Request(
                23,
                Request::Events {
                    cwd: None,
                    workspace: None,
                    from: 0,
                    to: None,
                    source: None,
                    agent: None,
                    controller: None,
                    instance: None,
                    worker: None,
                    kind: None,
                    limit: 500,
                    cursor: None,
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":24,"op":"events","from":7,"to":7})),
            Ok(Input::Request(
                24,
                Request::Events {
                    cwd: None,
                    workspace: None,
                    from: 7,
                    to: Some(7),
                    source: None,
                    agent: None,
                    controller: None,
                    instance: None,
                    worker: None,
                    kind: None,
                    limit: 500,
                    cursor: None,
                }
            ))
        );
    }

    #[test]
    fn parse_rejects_bad_events_requests() {
        for (frame, message) in [
            (
                json!({"id":1,"op":"events","from":0,"cwd":"/ws","workspace":"k"}),
                "an events request takes cwd or workspace, not both",
            ),
            (
                json!({"id":2,"op":"events","from":0,"frobnicate":1}),
                "an events request carries an unknown field",
            ),
            (
                json!({"id":3,"op":"events"}),
                "an events request needs from",
            ),
            (
                json!({"id":4,"op":"events","from":-1}),
                "an events request needs from",
            ),
            (
                json!({"id":5,"op":"events","from":5,"to":4}),
                "to must not precede from",
            ),
            (
                json!({"id":6,"op":"events","from":0,"to":86_400_001}),
                "an events window spans at most 24 hours",
            ),
            (
                json!({"id":7,"op":"events","from":0,"limit":0}),
                "limit must be between 1 and 2000",
            ),
            (
                json!({"id":8,"op":"events","from":0,"limit":2001}),
                "limit must be between 1 and 2000",
            ),
            (
                json!({"id":9,"op":"events","from":0,"worker":1}),
                "a worker filter requires its instance",
            ),
            (
                json!({"id":10,"op":"events","cursor":"i-1","from":0}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":11,"op":"events","cursor":"i-1","to":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":12,"op":"events","cursor":"i-1","limit":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":13,"op":"events","from":0,"agent":""}),
                "agent must be a non-empty string",
            ),
            (
                json!({"id":14,"op":"events","from":0,"controller":""}),
                "controller must be a non-empty string",
            ),
        ] {
            assert_eq!(parse(&frame), Err(message), "frame {frame}");
        }
    }

    #[test]
    fn window_error_is_the_shared_span_rule() {
        assert_eq!(window_error(5, 4), Some("to must not precede from"));
        assert_eq!(
            window_error(0, 86_400_001),
            Some("an events window spans at most 24 hours")
        );
        assert_eq!(window_error(5, 5), None);
        assert_eq!(window_error(0, 86_400_000), None);
    }

    #[test]
    fn an_omitted_events_limit_serializes_as_the_parse_default() {
        let request = Request::Events {
            cwd: None,
            workspace: None,
            from: 4,
            to: None,
            source: None,
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            limit: 0,
            cursor: None,
        };
        let frame: Value = serde_json::from_str(&request.frame(7)).expect("the frame");
        assert!(frame.get("limit").is_none(), "a zero limit is omitted");
        assert_eq!(
            parse(&frame),
            Ok(Input::Request(
                7,
                Request::Events {
                    cwd: None,
                    workspace: None,
                    from: 4,
                    to: None,
                    source: None,
                    agent: None,
                    controller: None,
                    instance: None,
                    worker: None,
                    kind: None,
                    limit: EVENTS_DEFAULT_LIMIT,
                    cursor: None,
                }
            ))
        );
    }

    #[test]
    fn request_frames_round_trip() {
        let history = Request::History {
            cwd: None,
            workspace: Some("k".into()),
            source: Some("peer".into()),
            agent: Some("reviewer".into()),
            controller: Some("lead".into()),
            from: Some(1),
            to: Some(2),
            cursor: None,
            limit: Some(30),
        };
        assert_round_trip(history, 31);
        let events = Request::Events {
            cwd: Some("/ws".into()),
            workspace: None,
            from: 4,
            to: Some(9),
            source: Some("peer".into()),
            agent: Some("reviewer".into()),
            controller: Some("lead".into()),
            instance: Some("i".into()),
            worker: Some(2),
            kind: Some("turn_ended".into()),
            limit: 7,
            cursor: None,
        };
        assert_round_trip(events, 32);
        let page = Request::Events {
            cwd: None,
            workspace: None,
            from: 0,
            to: None,
            source: Some("peer".into()),
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            limit: 0,
            cursor: Some("i-0123".into()),
        };
        assert_round_trip(page, 33);
        assert_round_trip(
            Request::AnalystHistory {
                cwd: Some("/ws".into()),
                workspace: None,
                source: Some("peer".into()),
                agent: None,
                controller: None,
                from: Some(1),
                to: None,
                cursor: None,
                limit: None,
            },
            34,
        );
        assert_round_trip(Request::AnalystSnapshot { cwd: None }, 35);
    }

    #[test]
    fn cursor_events_frame_omits_explicit_to_and_round_trips() {
        let request = Request::Events {
            cwd: None,
            workspace: Some("k".into()),
            from: 0,
            to: Some(99),
            source: Some("peer".into()),
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            limit: 25,
            cursor: Some("i-0123".into()),
        };
        let frame: Value = serde_json::from_str(&request.frame(36)).unwrap();
        assert_eq!(
            frame,
            json!({"id":36,"op":"events","workspace":"k","source":"peer","cursor":"i-0123"})
        );
        assert_eq!(
            parse(&frame),
            Ok(Input::Request(
                36,
                Request::Events {
                    cwd: None,
                    workspace: Some("k".into()),
                    from: 0,
                    to: None,
                    source: Some("peer".into()),
                    agent: None,
                    controller: None,
                    instance: None,
                    worker: None,
                    kind: None,
                    limit: 0,
                    cursor: Some("i-0123".into()),
                }
            ))
        );
    }

    #[test]
    fn analyst_tags_share_the_history_grammar() {
        assert_eq!(
            parse(&json!({"id":41,"op":"analyst-snapshot"})),
            Ok(Input::Request(41, Request::AnalystSnapshot { cwd: None }))
        );
        assert_eq!(
            parse(&json!({"id":42,"op":"analyst-snapshot","cwd":"/ws"})),
            Ok(Input::Request(
                42,
                Request::AnalystSnapshot {
                    cwd: Some("/ws".into())
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":43,"op":"analyst-history","workspace":"k","limit":5})),
            Ok(Input::Request(
                43,
                Request::AnalystHistory {
                    cwd: None,
                    workspace: Some("k".into()),
                    source: None,
                    agent: None,
                    controller: None,
                    from: None,
                    to: None,
                    cursor: None,
                    limit: Some(5),
                }
            ))
        );
        for (frame, message) in [
            (
                json!({"id":44,"op":"analyst-history","frobnicate":1}),
                "a history request carries an unknown field",
            ),
            (
                json!({"id":45,"op":"analyst-history","agent":""}),
                "agent must be a non-empty string",
            ),
            (
                json!({"id":46,"op":"analyst-history","cursor":"ab","from":1}),
                "a cursor page carries no from, to or limit",
            ),
            (
                json!({"id":47,"op":"analyst-history","cwd":"/a","workspace":"k"}),
                "a history request takes cwd or workspace, not both",
            ),
        ] {
            assert_eq!(parse(&frame), Err(message), "frame {frame}");
        }
    }

    fn assert_round_trip(request: Request, id: u64) {
        let frame = request.frame(id);
        let value: Value = serde_json::from_str(frame.trim_end()).expect("the frame is JSON");
        assert_eq!(parse(&value), Ok(Input::Request(id, request)));
    }

    #[test]
    fn cursor_page_refuses_window_fields() {
        assert_eq!(
            parse(&json!({"id":2,"op":"history","cursor":"ab","to":9})),
            Err("a cursor page carries no from, to or limit")
        );
    }

    #[test]
    fn observation_frame_shape() {
        let frame = observation(3, &json!({"kind":"turn_started","seq":2}));
        assert_eq!(
            frame,
            "{\"id\":3,\"observation\":{\"kind\":\"turn_started\",\"seq\":2}}\n"
        );
    }

    #[test]
    fn uncounted_reports_partial_and_refused_bytes() {
        let (mine, theirs) = UnixStream::pair().expect("a socket pair opens");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let mut writer = theirs;
        writer
            .write_all(b"{\"op\":\"hel")
            .expect("the bytes go out");
        drop(writer);
        assert_eq!(reader.read_frame().expect("eof is not an error"), None);
        assert_eq!(
            reader.uncounted(),
            "{\"op\":\"hel".len(),
            "the partial line stays uncounted"
        );
        assert_eq!(reader.uncounted(), 0);

        let (mine, theirs) = UnixStream::pair().expect("a socket pair opens");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let writer = thread::spawn(move || {
            let mut writer = theirs;
            writer
                .write_all(&vec![b'x'; MAX_FRAME + 1])
                .expect("the bytes go out");
        });
        let error = reader.read_frame().expect_err("the line is refused");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(reader.uncounted(), MAX_FRAME + 1);
        assert_eq!(reader.uncounted(), 0);
        writer.join().expect("the writer finishes");

        let (mine, theirs) = UnixStream::pair().expect("a socket pair opens");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let mut writer = theirs;
        writer.write_all(b"\xff\xfe\n").expect("the bytes go out");
        let error = reader.read_frame().expect_err("the frame is refused");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(reader.uncounted(), 3, "the refused frame counts its bytes");
        assert_eq!(reader.uncounted(), 0);
    }

    #[test]
    fn a_spent_write_cutoff_writes_nothing() {
        let (mine, _theirs) = UnixStream::pair().expect("a socket pair opens");
        let error = write_frame_bounded(&mine, "{\"op\":\"hello\"}\n", Instant::now())
            .expect_err("the cutoff is already spent");
        assert_eq!(error.kind(), ErrorKind::TimedOut);
    }

    #[test]
    fn a_spent_write_cutoff_reports_no_progress() {
        let (mine, _theirs) = UnixStream::pair().expect("a socket pair opens");
        let failure =
            write_frame_bounded_with_progress(&mine, "{\"op\":\"hello\"}\n", Instant::now())
                .expect_err("the cutoff is already spent");
        assert_eq!(failure.error.kind(), ErrorKind::TimedOut);
        assert!(!failure.wrote_any);
    }

    #[test]
    fn a_partial_write_reports_progress() {
        use std::os::fd::AsRawFd;
        let (mine, _theirs) = UnixStream::pair().expect("a socket pair opens");
        let size: libc::c_int = 4096;
        let set = unsafe {
            libc::setsockopt(
                mine.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of_val(&size) as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "the small send buffer is set");
        let frame = "x".repeat(64 * 1024);
        let deadline = Instant::now() + Duration::from_millis(50);
        let failure = write_frame_bounded_with_progress(&mine, &frame, deadline)
            .expect_err("the peer never drains");
        assert!(failure.wrote_any, "the first write sent bytes");
        assert!(
            matches!(
                failure.error.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut
            ),
            "the write stops on the deadline: {:?}",
            failure.error
        );
    }

    /// A partial frame with a spent cutoff: the read refuses at once
    /// with `ErrorKind::TimedOut` and keeps the partial line buffered
    /// for the next call, like an expired stream timeout does.
    #[test]
    fn a_spent_read_cutoff_keeps_the_partial_frame() {
        let (mine, mut theirs) = UnixStream::pair().expect("a socket pair opens");
        theirs
            .write_all(b"{\"op\":\"hel")
            .expect("the partial frame goes out");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let error = reader
            .read_frame_bounded(Instant::now())
            .expect_err("the cutoff is already spent");
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        drop(theirs);
        assert_eq!(reader.read_frame().expect("eof is not an error"), None);
        assert_eq!(
            reader.uncounted(),
            "{\"op\":\"hel".len(),
            "the partial line stays uncounted"
        );
    }

    static SIGNAL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static SIGNAL_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    extern "C" fn count_signal(_: libc::c_int) {
        SIGNAL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    struct SignalGuard {
        signal: libc::c_int,
        previous: libc::sigaction,
    }

    impl SignalGuard {
        fn install(signal: libc::c_int) -> Self {
            SIGNAL_COUNT.store(0, std::sync::atomic::Ordering::SeqCst);
            unsafe {
                let mut action: libc::sigaction = std::mem::zeroed();
                action.sa_sigaction = count_signal as *const () as usize;
                action.sa_flags = 0;
                libc::sigemptyset(&mut action.sa_mask);
                let mut previous: libc::sigaction = std::mem::zeroed();
                assert_eq!(libc::sigaction(signal, &action, &mut previous), 0);
                Self { signal, previous }
            }
        }
    }

    impl Drop for SignalGuard {
        fn drop(&mut self) {
            unsafe {
                assert_eq!(
                    libc::sigaction(self.signal, &self.previous, std::ptr::null_mut()),
                    0
                );
            }
        }
    }

    fn thread_id() -> libc::pid_t {
        unsafe { libc::syscall(libc::SYS_gettid) as libc::pid_t }
    }

    fn wait_until_blocked(tid: libc::pid_t, syscalls: &[libc::c_long]) {
        let path = format!("/proc/self/task/{tid}/syscall");
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let active = std::fs::read_to_string(&path).ok().and_then(|text| {
                text.split_whitespace()
                    .next()
                    .and_then(|number| number.parse::<libc::c_long>().ok())
            });
            if active.is_some_and(|number| syscalls.contains(&number)) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the thread blocks in one of {syscalls:?}"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn interrupt_thread(tid: libc::pid_t, signal: libc::c_int) {
        let sent = unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, signal) };
        assert_eq!(sent, 0, "the signal is delivered");
    }

    #[test]
    fn interrupted_bounded_read_retries_until_the_frame_arrives() {
        let _lock = SIGNAL_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let _guard = SignalGuard::install(libc::SIGUSR1);
        let (mine, mut theirs) = UnixStream::pair().expect("a socket pair opens");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let tid = thread_id();
        let deadline = Instant::now() + Duration::from_secs(5);
        let writer = thread::spawn(move || {
            wait_until_blocked(
                tid,
                &[
                    libc::SYS_read as libc::c_long,
                    libc::SYS_recvfrom as libc::c_long,
                ],
            );
            interrupt_thread(tid, libc::SIGUSR1);
            thread::sleep(Duration::from_millis(20));
            theirs
                .write_all(b"{\"id\":1}\n")
                .expect("the frame goes out");
        });
        let frame = reader.read_frame_bounded(deadline);
        writer.join().expect("the writer finishes");
        assert_eq!(
            frame.expect("the read retries"),
            Some("{\"id\":1}".to_string())
        );
        assert!(SIGNAL_COUNT.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert!(Instant::now() < deadline);
    }

    #[test]
    fn interrupted_skip_line_retries_the_unbounded_read() {
        let _lock = SIGNAL_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let _guard = SignalGuard::install(libc::SIGUSR1);
        let (mine, mut theirs) = UnixStream::pair().expect("a socket pair opens");
        mine.set_read_timeout(Some(Duration::from_secs(5)))
            .expect("the read is bounded");
        let mut reader = FrameReader::new(&mine).expect("the reader opens");
        let tid = thread_id();
        let writer = thread::spawn(move || {
            wait_until_blocked(
                tid,
                &[
                    libc::SYS_read as libc::c_long,
                    libc::SYS_recvfrom as libc::c_long,
                ],
            );
            interrupt_thread(tid, libc::SIGUSR1);
            thread::sleep(Duration::from_millis(20));
            theirs
                .write_all(b"garbage\n{\"id\":2}\n")
                .expect("the bytes go out");
        });
        let skipped = reader.skip_line();
        let frame = reader.read_frame();
        writer.join().expect("the writer finishes");
        skipped.expect("the skip retries");
        assert_eq!(
            frame.expect("the next frame arrives"),
            Some("{\"id\":2}".to_string())
        );
        assert!(SIGNAL_COUNT.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    }

    #[test]
    fn interrupted_bounded_write_retries_without_dropping_bytes() {
        use std::os::fd::AsRawFd;
        let _lock = SIGNAL_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let _guard = SignalGuard::install(libc::SIGUSR1);
        let (mine, mut theirs) = UnixStream::pair().expect("a socket pair opens");
        let size: libc::c_int = 4096;
        let set = unsafe {
            libc::setsockopt(
                mine.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of_val(&size) as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "the small send buffer is set");
        theirs
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("the drain is bounded");
        let frame = "x".repeat(256 * 1024);
        let expected_len = frame.len();
        let tid = thread_id();
        let deadline = Instant::now() + Duration::from_secs(5);
        let reader = thread::spawn(move || {
            wait_until_blocked(
                tid,
                &[
                    libc::SYS_write as libc::c_long,
                    libc::SYS_sendto as libc::c_long,
                ],
            );
            interrupt_thread(tid, libc::SIGUSR1);
            thread::sleep(Duration::from_millis(20));
            let mut received = Vec::new();
            let mut chunk = [0u8; 8192];
            while received.len() < expected_len {
                let read = theirs.read(&mut chunk).expect("the drain reads");
                assert_ne!(read, 0, "the writer sends every byte");
                received.extend_from_slice(&chunk[..read]);
            }
            received
        });
        let written = write_frame_bounded(&mine, &frame, deadline);
        let received = reader.join().expect("the reader finishes");
        written.expect("the write retries");
        assert_eq!(received, frame.as_bytes());
        assert!(SIGNAL_COUNT.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert!(Instant::now() < deadline);
    }

    fn parsed(frame: &str) -> Value {
        serde_json::from_str(frame).expect("frames are JSON")
    }

    #[test]
    fn parse_accepts_hello() {
        assert_eq!(
            parse(&json!({"op":"hello","versions":[1]})),
            Ok(Input::Hello { versions: vec![1] })
        );
        assert_eq!(
            parse(&json!({"op":"hello","versions":[2,3]})),
            Ok(Input::Hello {
                versions: vec![2, 3]
            })
        );
    }

    #[test]
    fn parse_rejects_bad_versions() {
        let message = "versions must be a non-empty array of non-negative integers";
        for frame in [
            json!({"op":"hello"}),
            json!({"op":"hello","versions":[]}),
            json!({"op":"hello","versions":1}),
            json!({"op":"hello","versions":[1,"x"]}),
            json!({"op":"hello","versions":[-1]}),
            json!({"op":"hello","versions":[1.5]}),
        ] {
            assert_eq!(parse(&frame), Err(message), "frame {frame}");
        }
    }

    #[test]
    fn parse_accepts_the_requests() {
        assert_eq!(
            parse(&json!({"id":1,"op":"status","cwd":"/ws"})),
            Ok(Input::Request(
                1,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: None
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"status","cwd":"/ws","handle":"ab"})),
            Ok(Input::Request(
                2,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: Some("ab".into())
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":3,"op":"status","cwd":"/ws","handle":null})),
            Ok(Input::Request(
                3,
                Request::Status {
                    cwd: "/ws".into(),
                    handle: None
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":4,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo"})),
            Ok(Input::Request(
                4,
                Request::Spawn {
                    cwd: "/ws".into(),
                    source: Some("peer".into()),
                    role: None,
                    agent: None,
                    fleet: None,
                    prompt: "echo".into(),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":5,"op":"send","cwd":"/ws","handle":"ab","prompt":"echo"})),
            Ok(Input::Request(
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
            Ok(Input::Request(
                6,
                Request::Close {
                    cwd: "/ws".into(),
                    handle: "ab".into()
                }
            ))
        );
    }

    #[test]
    fn parse_accepts_decisions_cancels_and_claims() {
        assert_eq!(
            parse(&json!({"id":7,"op":"decision","action":"ab","decision":{"option":"allow"}})),
            Ok(Input::Decision {
                id: 7,
                action: "ab".into(),
                decision: Decision::Select("allow".into()),
            })
        );
        assert_eq!(
            parse(&json!({"id":8,"op":"decision","action":"cd","decision":"cancel"})),
            Ok(Input::Decision {
                id: 8,
                action: "cd".into(),
                decision: Decision::Cancel,
            })
        );
        assert_eq!(
            parse(&json!({"id":9,"op":"cancel"})),
            Ok(Input::Cancel { id: 9 })
        );
        assert_eq!(
            parse(&json!({"id":10,"op":"claim","cwd":"/ws","handle":"ab"})),
            Ok(Input::Claim {
                id: 10,
                cwd: "/ws".into(),
                handle: "ab".into(),
            })
        );
    }

    #[test]
    fn parse_rejects_invalid_frames() {
        for frame in [json!("frame"), json!(5), json!([1]), json!(null)] {
            assert_eq!(
                parse(&frame),
                Err("request must be a JSON object"),
                "frame {frame}"
            );
        }
        let id_message = "id must be a non-negative integer";
        for frame in [
            json!({"op":"status","cwd":"/ws"}),
            json!({"id":"1","op":"status","cwd":"/ws"}),
            json!({"id":-1,"op":"status","cwd":"/ws"}),
            json!({"id":1.5,"op":"status","cwd":"/ws"}),
        ] {
            assert_eq!(parse(&frame), Err(id_message), "frame {frame}");
        }
        for frame in [
            json!({"id":1}),
            json!({"id":1,"op":"destroy","cwd":"/ws"}),
            json!({"id":1,"op":7,"cwd":"/ws"}),
        ] {
            assert_eq!(parse(&frame), Err(OP_MESSAGE), "frame {frame}");
        }
        assert_eq!(
            parse(&json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer"})),
            Err("prompt must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"send","cwd":"/ws","prompt":"echo"})),
            Err("handle must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"spawn","cwd":"/ws","prompt":"echo"})),
            Err("source is required unless agent is set")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"status","cwd":"/ws","handle":7})),
            Err("handle must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"claim","cwd":"/ws"})),
            Err("handle must be a string")
        );
        assert_eq!(
            parse(&json!({"id":1,"op":"claim","handle":"ab"})),
            Err("cwd must be a string")
        );
    }

    #[test]
    fn parse_rejects_bad_decisions() {
        let action_message = "action must be a non-empty string";
        for frame in [
            json!({"id":1,"op":"decision","decision":"cancel"}),
            json!({"id":1,"op":"decision","action":"","decision":"cancel"}),
            json!({"id":1,"op":"decision","action":7,"decision":"cancel"}),
        ] {
            assert_eq!(parse(&frame), Err(action_message), "frame {frame}");
        }
        for frame in [
            json!({"id":1,"op":"decision","action":"ab"}),
            json!({"id":1,"op":"decision","action":"ab","decision":"nope"}),
            json!({"id":1,"op":"decision","action":"ab","decision":5}),
            json!({"id":1,"op":"decision","action":"ab","decision":{}}),
            json!({"id":1,"op":"decision","action":"ab","decision":{"choice":"allow"}}),
            json!({"id":1,"op":"decision","action":"ab","decision":{"option":7}}),
            json!({"id":1,"op":"decision","action":"ab","decision":{"option":"allow","extra":true}}),
        ] {
            assert_eq!(parse(&frame), Err(DECISION_MESSAGE), "frame {frame}");
        }
    }

    #[test]
    fn known_operations_reject_one_unknown_field() {
        let cases = [
            (
                json!({"op":"hello","versions":[1]}),
                "a hello request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"status","cwd":"/ws"}),
                "a status request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer","prompt":"hi"}),
                "a spawn request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"send","cwd":"/ws","handle":"h","prompt":"hi"}),
                "a send request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"close","cwd":"/ws","handle":"h"}),
                "a close request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"agents"}),
                "an agents request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"snapshot"}),
                "a snapshot request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"analyst-snapshot"}),
                "an analyst-snapshot request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"observe"}),
                "an observe request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"interrupt","worker":1}),
                "an interrupt request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"kill","worker":1}),
                "a kill request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"message","worker":1,"prompt":"hi"}),
                "a message request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"decision","action":"ab","decision":{"option":"allow"}}),
                "a decision request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"cancel"}),
                "a cancel request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"claim","cwd":"/ws","handle":"h"}),
                "a claim request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"history"}),
                "a history request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"analyst-history"}),
                "a history request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"events","from":0}),
                "an events request carries an unknown field",
            ),
            (json!({"id":1,"op":"reload"}), "reload accepts no arguments"),
            (
                json!({"id":1,"op":"peers"}),
                "a peers request carries an unknown field",
            ),
            (
                json!({"id":1,"op":"peer-send","peer":"p","prompt":"hi"}),
                "a peer-send request carries an unknown field",
            ),
        ];
        for (frame, message) in cases {
            assert!(parse(&frame).is_ok(), "valid frame rejected: {frame}");
            let mut bad = frame;
            bad["extra"] = json!(true);
            assert_eq!(parse(&bad), Err(message), "frame {bad}");
        }
    }

    #[test]
    fn hello_frames_match_the_wire() {
        assert_eq!(REVISION, 1);
        assert!(!BUILD.is_empty());
        assert_eq!(parsed(&hello(&[1])), json!({"op":"hello","versions":[1]}));
        assert!(hello(&[1]).ends_with('\n'));
        assert_eq!(
            parsed(&hello_reply(REVISION, true, true, true, true, true)),
            json!({"ok":{"revision":1,"build":BUILD,"spawnRole":true,"workerControl":true,"spawnAgent":true,"fleets":true,"earlyHandle":true}})
        );
        assert_eq!(
            parsed(&hello_reply(REVISION, false, false, false, false, false)),
            json!({"ok":{"revision":1,"build":BUILD}})
        );
        assert_eq!(
            parsed(&hello_reply(REVISION, true, true, false, false, false)),
            json!({"ok":{"revision":1,"build":BUILD,"spawnRole":true,"workerControl":true}})
        );
        assert_eq!(
            parsed(&hello_reply(REVISION, false, false, false, true, true)),
            json!({"ok":{"revision":1,"build":BUILD,"fleets":true,"earlyHandle":true}})
        );
    }

    #[test]
    fn session_frame_matches_the_wire() {
        let plain = session::acp::SessionStarted {
            handle: "h1",
            worker: 3,
            source: "peer",
            agent: None,
            model: None,
        };
        assert_eq!(
            session_frame(7, &plain),
            "{\"id\":7,\"session\":{\"handle\":\"h1\",\"worker\":3,\"source\":\"peer\",\"agent\":null}}\n"
        );
        assert_eq!(
            parse_session(&parsed(&session_frame(7, &plain))),
            Some(("h1".to_owned(), 3, "peer".to_owned(), None, None))
        );
        let named = session::acp::SessionStarted {
            handle: "h1",
            worker: 3,
            source: "peer",
            agent: Some("probe"),
            model: Some("m"),
        };
        assert_eq!(
            session_frame(7, &named),
            "{\"id\":7,\"session\":{\"handle\":\"h1\",\"worker\":3,\"source\":\"peer\",\"agent\":\"probe\",\"model\":\"m\"}}\n"
        );
        assert_eq!(
            parse_session(&parsed(&session_frame(7, &named))),
            Some((
                "h1".to_owned(),
                3,
                "peer".to_owned(),
                Some("probe".to_owned()),
                Some("m".to_owned())
            ))
        );
        for frame in [
            json!({"id":7,"session":{"handle":"h1","worker":"3","source":"peer","agent":null}}),
            json!({"id":7,"session":{"worker":3,"source":"peer","agent":null}}),
            json!({"id":7,"session":{"handle":"h1","worker":3,"source":"peer","agent":3}}),
        ] {
            assert_eq!(parse_session(&frame), None, "frame {frame}");
        }
    }

    #[test]
    fn agent_requests_round_trip_the_wire() {
        assert_eq!(
            parse(&json!({"id":7,"op":"agents"})),
            Ok(Input::Request(7, Request::Agents { fleet: None }))
        );
        assert_eq!(
            parsed(&Request::Agents { fleet: None }.frame(7)),
            json!({"id":7,"op":"agents"})
        );
        assert_eq!(
            parse(&json!({"id":7,"op":"agents","fleet":"review"})),
            Ok(Input::Request(
                7,
                Request::Agents {
                    fleet: Some("review".into())
                }
            ))
        );
        assert_eq!(
            parsed(
                &Request::Agents {
                    fleet: Some("review".into())
                }
                .frame(7)
            ),
            json!({"id":7,"op":"agents","fleet":"review"})
        );
        assert_eq!(
            parse(&json!({"id":8,"op":"spawn","cwd":"/ws","agent":"probe","prompt":"echo"})),
            Ok(Input::Request(
                8,
                Request::Spawn {
                    cwd: "/ws".into(),
                    source: None,
                    role: None,
                    agent: Some("probe".into()),
                    fleet: None,
                    prompt: "echo".into(),
                }
            ))
        );
        assert_eq!(
            parse(
                &json!({"id":8,"op":"spawn","cwd":"/ws","source":"peer","agent":"probe","prompt":"echo"})
            ),
            Ok(Input::Request(
                8,
                Request::Spawn {
                    cwd: "/ws".into(),
                    source: Some("peer".into()),
                    role: None,
                    agent: Some("probe".into()),
                    fleet: None,
                    prompt: "echo".into(),
                }
            ))
        );
        let agent = Request::Spawn {
            cwd: "/ws".into(),
            source: None,
            role: None,
            agent: Some("probe".into()),
            fleet: None,
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&agent.frame(8)),
            json!({"id":8,"op":"spawn","cwd":"/ws","agent":"probe","prompt":"echo"})
        );
        let pinned = Request::Spawn {
            cwd: "/ws".into(),
            source: Some("peer".into()),
            role: None,
            agent: Some("probe".into()),
            fleet: None,
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&pinned.frame(8)),
            json!({"id":8,"op":"spawn","cwd":"/ws","source":"peer","agent":"probe","prompt":"echo"})
        );
        let scoped = Request::Spawn {
            cwd: "/ws".into(),
            source: Some("peer".into()),
            role: None,
            agent: Some("probe".into()),
            fleet: Some("review".into()),
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&scoped.frame(8)),
            json!({"id":8,"op":"spawn","cwd":"/ws","source":"peer","agent":"probe","fleet":"review","prompt":"echo"})
        );
        assert_eq!(
            parse(
                &json!({"id":8,"op":"spawn","cwd":"/ws","agent":"probe","fleet":"review","prompt":"echo"})
            ),
            Ok(Input::Request(
                8,
                Request::Spawn {
                    cwd: "/ws".into(),
                    source: None,
                    role: None,
                    agent: Some("probe".into()),
                    fleet: Some("review".into()),
                    prompt: "echo".into(),
                }
            ))
        );
    }

    #[test]
    fn parse_rejects_bad_agent_fields() {
        let cases = [
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","prompt":"echo"}),
                "source is required unless agent is set",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":null,"prompt":"echo"}),
                "source is required unless agent is set",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"","prompt":"echo"}),
                "source must be a non-empty string unless agent is set",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":7,"prompt":"echo"}),
                "source must be a non-empty string unless agent is set",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","agent":"","prompt":"echo"}),
                "agent must be a non-empty string",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","agent":7,"prompt":"echo"}),
                "agent must be a non-empty string",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","agent":"probe","role":"z-architect","prompt":"echo"}),
                "role and agent exclude each other",
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo","fleet":7}),
                FLEET_MESSAGE,
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo","fleet":""}),
                FLEET_MESSAGE,
            ),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo","fleet":"Bad_Name"}),
                FLEET_MESSAGE,
            ),
            (json!({"id":1,"op":"agents","fleet":"nope!"}), FLEET_MESSAGE),
            (
                json!({"id":1,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo","fleet":null}),
                FLEET_MESSAGE,
            ),
            (json!({"id":1,"op":"agents","fleet":null}), FLEET_MESSAGE),
        ];
        for (frame, message) in cases {
            assert_eq!(parse(&frame), Err(message), "frame {frame}");
        }
    }

    #[test]
    fn repeated_key_reports_repeated_or_malformed_text() {
        assert!(repeated_key(
            r#"{"id":1,"op":"spawn","agent":"a","agent":"b"}"#
        ));
        assert!(repeated_key(r#"{"op":"spawn","cwd":{"a":1,"a":2}}"#));
        assert!(repeated_key(r#"{"op":"spawn","list":[{},{"a":1,"a":2}]}"#));
        assert!(!repeated_key(r#"{"id":1,"op":"spawn","agent":"a"}"#));
        assert!(!repeated_key(r#"{"id":1,"list":[{"a":1},{"a":2}]}"#));
        assert!(repeated_key("{not json"));
        assert!(repeated_key(""));
    }

    #[test]
    fn repeated_key_decodes_escaped_keys() {
        assert!(!repeated_key(
            r#"{"id":1,"op":"spawn","so\u0075rce":"peer","prompt":"p"}"#
        ));
        assert!(repeated_key(r#"{"op":"spawn","\u006fp":"agents"}"#));
    }

    #[test]
    fn repeated_key_at_scopes_to_selected_subtree() {
        let nested = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"\u0061rguments":{"nested":[{"\u0061":1,"a":2}]}}}"#;
        assert!(repeated_key_at(nested, &["params", "arguments"]));

        let metadata = r#"{"jsonrpc":"2.0","jsonrpc":"2.0","id":1,"id":2,"params":{"name":"acp_spawn","name":"mesh_send","arguments":{"prompt":"x","nested":[{"a":1},{"a":2}]}}}"#;
        assert!(!repeated_key_at(metadata, &["params", "arguments"]));
        assert!(repeated_key(metadata));
    }

    #[test]
    fn control_requests_round_trip_the_wire() {
        for (frame, request) in [
            (
                json!({"id":2,"op":"interrupt","worker":3}),
                Request::Interrupt {
                    cwd: None,
                    worker: 3,
                },
            ),
            (
                json!({"id":2,"op":"interrupt","cwd":"/ws","worker":3}),
                Request::Interrupt {
                    cwd: Some("/ws".into()),
                    worker: 3,
                },
            ),
            (
                json!({"id":2,"op":"kill","cwd":"/ws","worker":4}),
                Request::Kill {
                    cwd: Some("/ws".into()),
                    worker: 4,
                },
            ),
            (
                json!({"id":2,"op":"message","worker":5,"prompt":"echo"}),
                Request::Message {
                    cwd: None,
                    worker: 5,
                    prompt: "echo".into(),
                },
            ),
        ] {
            assert_eq!(
                parse(&frame),
                Ok(Input::Request(2, request)),
                "frame {frame}"
            );
        }
        assert_eq!(
            parse(&json!({"id":2,"op":"interrupt","worker":0})),
            Err(WORKER_MESSAGE)
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"kill","worker":-1})),
            Err(WORKER_MESSAGE)
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"message","worker":5,"prompt":" "})),
            Ok(Input::Request(
                2,
                Request::Message {
                    cwd: None,
                    worker: 5,
                    prompt: " ".into(),
                }
            ))
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"message","worker":5})),
            Err("prompt must be a string")
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"message","worker":5,"prompt":""})),
            Err("prompt must be a non-empty string")
        );
        assert_eq!(
            parse(&json!({"id":2,"op":"interrupt","cwd":7,"worker":5})),
            Err("cwd must be a string")
        );
        let message = Request::Message {
            cwd: Some("/ws".into()),
            worker: 5,
            prompt: "notify".into(),
        };
        assert_eq!(
            parsed(&message.frame(9)),
            json!({"id":9,"op":"message","worker":5,"prompt":"notify","cwd":"/ws"})
        );
        let interrupt = Request::Interrupt {
            cwd: None,
            worker: 6,
        };
        assert_eq!(
            parsed(&interrupt.frame(9)),
            json!({"id":9,"op":"interrupt","worker":6})
        );
        let kill = Request::Kill {
            cwd: None,
            worker: 7,
        };
        assert_eq!(
            parsed(&kill.frame(9)),
            json!({"id":9,"op":"kill","worker":7})
        );
    }

    #[test]
    fn request_frames_carry_operation_ids() {
        let status = Request::Status {
            cwd: "/ws".into(),
            handle: None,
        };
        assert_eq!(
            parsed(&status.frame(3)),
            json!({"id":3,"op":"status","cwd":"/ws"})
        );
        assert!(!status.frame(3).contains("handle"));
        let status = Request::Status {
            cwd: "/ws".into(),
            handle: Some("ab".into()),
        };
        assert_eq!(
            parsed(&status.frame(1)),
            json!({"id":1,"op":"status","cwd":"/ws","handle":"ab"})
        );
        let spawn = Request::Spawn {
            cwd: "/ws".into(),
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&spawn.frame(4)),
            json!({"id":4,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo"})
        );
        assert!(!spawn.frame(4).contains("fleet"));
        let role = Request::Spawn {
            cwd: "/ws".into(),
            source: Some("peer".into()),
            role: Some("z-architect".into()),
            agent: None,
            fleet: None,
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&role.frame(4)),
            json!({"id":4,"op":"spawn","cwd":"/ws","source":"peer","prompt":"echo","role":"z-architect"})
        );
        let send = Request::Send {
            cwd: "/ws".into(),
            handle: "ab".into(),
            prompt: "echo".into(),
        };
        assert_eq!(
            parsed(&send.frame(5)),
            json!({"id":5,"op":"send","cwd":"/ws","handle":"ab","prompt":"echo"})
        );
        let close = Request::Close {
            cwd: "/ws".into(),
            handle: "ab".into(),
        };
        assert_eq!(
            parsed(&close.frame(6)),
            json!({"id":6,"op":"close","cwd":"/ws","handle":"ab"})
        );
    }

    #[test]
    fn decision_cancel_and_claim_frames_match_the_wire() {
        assert_eq!(
            parsed(&decision_frame(7, "ab", &Decision::Select("allow".into()))),
            json!({"id":7,"op":"decision","action":"ab","decision":{"option":"allow"}})
        );
        assert_eq!(
            parsed(&decision_frame(8, "cd", &Decision::Cancel)),
            json!({"id":8,"op":"decision","action":"cd","decision":"cancel"})
        );
        assert_eq!(parsed(&cancel_frame(9)), json!({"id":9,"op":"cancel"}));
        assert_eq!(
            parsed(&claim_frame(10, "/ws", "ab")),
            json!({"id":10,"op":"claim","cwd":"/ws","handle":"ab"})
        );
    }

    #[test]
    fn update_frames_map_session_updates() {
        assert_eq!(update(1, &Update::Message { text: "hi".into() }), None);
        assert_eq!(
            parsed(&update(2, &Update::Thought { text: "hi".into() }).unwrap()),
            json!({"id":2,"update":{"kind":"thought","text":"hi"}})
        );
        let flood = Update::Thought {
            text: "t".repeat(300),
        };
        let Value::Object(frame) = parsed(&update(3, &flood).unwrap()) else {
            panic!("update frames are objects");
        };
        let text = frame["update"]["text"].as_str().unwrap();
        assert_eq!(text.chars().count(), UPDATE_TEXT_CUT);
        let tool = Update::ToolCall {
            id: "call_2".into(),
            title: Some("Run tests".into()),
            kind: Some("tool_call".into()),
            status: Some("completed".into()),
        };
        assert_eq!(
            parsed(&update(4, &tool).unwrap()),
            json!({"id":4,"update":{"kind":"tool_call","toolCallId":"call_2","title":"Run tests","status":"completed"}})
        );
        let bare = Update::ToolCall {
            id: "c".into(),
            title: None,
            kind: None,
            status: None,
        };
        assert_eq!(
            parsed(&update(5, &bare).unwrap()),
            json!({"id":5,"update":{"kind":"tool_call","toolCallId":"c","title":null,"status":null}})
        );
        assert_eq!(
            parsed(
                &update(
                    6,
                    &Update::Other {
                        kind: "user_message_chunk".into()
                    }
                )
                .unwrap()
            ),
            json!({"id":6,"update":{"kind":"other","name":"user_message_chunk"}})
        );
    }

    fn sample_permission() -> (Permission, Value) {
        let permission = Permission::new(
            "call_2".into(),
            "Run tests".into(),
            vec![
                PermissionOption {
                    id: "allow".into(),
                    name: "Allow".into(),
                    kind: "allow_once".into(),
                },
                PermissionOption {
                    id: "reject".into(),
                    name: "Reject".into(),
                    kind: "reject_once".into(),
                },
            ],
        );
        let frame = json!({
            "id": 7,
            "permission": {
                "action": "ab",
                "toolCallId": "call_2",
                "title": "Run tests",
                "options": [
                    {"id":"allow","name":"Allow","kind":"allow_once"},
                    {"id":"reject","name":"Reject","kind":"reject_once"},
                ],
                "expiresInMs": 300000,
            },
        });
        (permission, frame)
    }

    #[test]
    fn permission_frames_carry_the_pending_action() {
        let (request, frame) = sample_permission();
        let wire = permission(7, "ab", &request, Duration::from_millis(300_000));
        assert_eq!(parsed(&wire), frame);
        assert!(wire.ends_with('\n'));
    }

    #[test]
    fn parse_permission_round_trips_the_frame() {
        let (request, frame) = sample_permission();
        let (action, parsed_request, expires_in) = parse_permission(&frame).unwrap();
        assert_eq!(action, "ab");
        assert_eq!(parsed_request, request);
        assert_eq!(expires_in, Duration::from_millis(300_000));
    }

    #[test]
    fn parse_permission_needs_a_complete_frame() {
        let (_, frame) = sample_permission();
        for field in ["action", "toolCallId", "title", "options", "expiresInMs"] {
            let mut broken = frame.clone();
            broken["permission"].as_object_mut().unwrap().remove(field);
            assert_eq!(parse_permission(&broken), None, "missing {field}");
        }
        let mut broken = frame.clone();
        broken["permission"]["options"][0]
            .as_object_mut()
            .unwrap()
            .remove("name");
        assert_eq!(parse_permission(&broken), None);
        assert_eq!(parse_permission(&json!({"permission":{}})), None);
    }

    #[test]
    fn replies_match_the_wire() {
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
        assert_eq!(
            parsed(&accepted(5, "ab")),
            json!({"id":5,"action":"ab","accepted":true})
        );
        assert_eq!(
            parsed(&rejected(
                5,
                "ab",
                "unknown_action",
                "no pending action ab on operation 5"
            )),
            json!({"id":5,"action":"ab","error":{"code":"unknown_action","message":"no pending action ab on operation 5"}})
        );
        assert_eq!(
            parsed(&turn_reply(4, Some("cd"), "end_turn", "out", None)),
            json!({"id":4,"ok":{"handle":"cd","stopReason":"end_turn","answer":"out"}})
        );
        assert_eq!(
            parsed(&turn_reply(5, None, "cancelled", "", None)),
            json!({"id":5,"ok":{"stopReason":"cancelled","answer":""}})
        );
        assert_eq!(
            status_reply(vec![json!({"source":"peer","state":"idle"})]),
            json!({"sessions":[{"source":"peer","state":"idle"}]})
        );
    }

    #[test]
    fn turn_telemetry_keeps_the_wire_shape() {
        use session::acp::{Cost, TurnUsage};
        let measured = TurnTelemetry {
            spawn_ms: Some(12),
            first_update_ms: None,
            turn_ms: 0,
            cpu_usec: Some(0),
            memory_bytes: None,
            usage_source: UsageSource::AcpContext,
            usage: Some(TurnUsage {
                context_used: 10,
                context_size: 100,
                cost: Some(Cost {
                    amount: serde_json::Number::from_f64(1.5).expect("a finite amount"),
                    currency: "USD".to_owned(),
                }),
            }),
        };
        let reply = turn_reply(4, Some("cd"), "end_turn", "out", Some(&measured));
        assert_eq!(
            reply.trim_end(),
            "{\"id\":4,\"ok\":{\"stopReason\":\"end_turn\",\"answer\":\"out\",\"handle\":\"cd\",\
             \"turnTelemetry\":{\"spawnMs\":12,\"firstUpdateMs\":null,\"turnMs\":0,\
             \"cpuUsec\":0,\"memoryBytes\":null,\"usageSource\":\"acp_context\",\
             \"usage\":{\"contextUsed\":10,\"contextSize\":100,\
             \"cost\":{\"amount\":1.5,\"currency\":\"USD\"}}}}}"
        );
        let reply_value = parsed(&reply);
        let turn = reply_value["ok"].as_object().expect("the turn object");
        assert_eq!(
            turn.keys().map(String::as_str).collect::<Vec<_>>(),
            ["stopReason", "answer", "handle", "turnTelemetry"]
        );
        let telemetry = turn["turnTelemetry"].as_object().expect("the measurements");
        assert_eq!(
            telemetry.keys().map(String::as_str).collect::<Vec<_>>(),
            [
                "spawnMs",
                "firstUpdateMs",
                "turnMs",
                "cpuUsec",
                "memoryBytes",
                "usageSource",
                "usage"
            ]
        );
        assert_eq!(
            telemetry["usage"]
                .as_object()
                .expect("the usage object")
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["contextUsed", "contextSize", "cost"]
        );

        let none = TurnTelemetry {
            spawn_ms: None,
            first_update_ms: None,
            turn_ms: 5,
            cpu_usec: None,
            memory_bytes: None,
            usage_source: UsageSource::None,
            usage: None,
        };
        assert_eq!(
            turn_reply(6, None, "cancelled", "", Some(&none)).trim_end(),
            "{\"id\":6,\"ok\":{\"stopReason\":\"cancelled\",\"answer\":\"\",\
             \"turnTelemetry\":{\"spawnMs\":null,\"firstUpdateMs\":null,\"turnMs\":5,\
             \"cpuUsec\":null,\"memoryBytes\":null,\"usageSource\":\"none\",\"usage\":null}}}"
        );
    }

    #[test]
    fn idle_read_times_out() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        let start = Instant::now();
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert!(start.elapsed() >= Duration::from_millis(200));
        drop(theirs);
    }

    #[test]
    fn closed_connection_ends_without_a_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        drop(theirs);
        let mut reader = FrameReader::new(&mine).unwrap();
        assert_eq!(reader.read_frame().unwrap(), None);
    }

    #[test]
    fn frame_then_idle_read_times_out() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        theirs.write_all(b"{\"id\":1}\n").unwrap();
        assert_eq!(reader.read_frame().unwrap(), Some("{\"id\":1}".to_string()));
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
    }

    #[test]
    fn partial_line_survives_a_timeout() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        theirs.write_all(b"hel").unwrap();
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        theirs.write_all(b"lo\n").unwrap();
        assert_eq!(reader.read_frame().unwrap(), Some("hello".to_string()));
    }

    #[test]
    fn oversize_line_is_refused_before_its_newline() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut outgoing = theirs.try_clone().unwrap();
        let writer = thread::spawn(move || outgoing.write_all(&vec![b'a'; MAX_FRAME + 1]));
        let mut reader = FrameReader::new(&mine).unwrap();
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "frame too large");
        writer.join().unwrap().unwrap();
        theirs.write_all(b"\n{\"id\":1}\n").unwrap();
        reader.skip_line().unwrap();
        assert_eq!(reader.read_frame().unwrap(), Some("{\"id\":1}".to_string()));
        drop(theirs);
        assert_eq!(reader.read_frame().unwrap(), None);
    }

    #[test]
    fn frame_of_exactly_max_frame_is_accepted() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        let mut line = vec![b'a'; MAX_FRAME];
        line.push(b'\n');
        let writer = thread::spawn(move || theirs.write_all(&line));
        let mut reader = FrameReader::new(&mine).unwrap();
        let frame = reader.read_frame().unwrap().unwrap();
        assert_eq!(frame.len(), MAX_FRAME);
        assert!(frame.bytes().all(|byte| byte == b'a'));
        writer.join().unwrap().unwrap();
        assert_eq!(reader.read_frame().unwrap(), None);
    }

    #[test]
    fn oversize_line_refusal_leaves_the_next_frame_after_skip_line() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut payload = vec![b'a'; MAX_FRAME + 1];
        payload.push(b'\n');
        payload.extend_from_slice(b"{\"id\":1}\n");
        let mut outgoing = theirs.try_clone().unwrap();
        let writer = thread::spawn(move || outgoing.write_all(&payload));
        let mut reader = FrameReader::new(&mine).unwrap();
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "frame too large");
        reader.skip_line().unwrap();
        writer.join().unwrap().unwrap();
        assert_eq!(reader.read_frame().unwrap(), Some("{\"id\":1}".to_string()));
        drop(theirs);
        assert_eq!(reader.read_frame().unwrap(), None);
    }

    #[test]
    fn invalid_utf8_frame_is_refused() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(b"\xff\n").unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        let error = reader.read_frame().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "frame is not UTF-8");
    }

    #[test]
    fn skip_line_discards_through_the_newline() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        theirs.write_all(b"not a frame\n{\"id\":1}\n").unwrap();
        reader.skip_line().unwrap();
        assert_eq!(reader.read_frame().unwrap(), Some("{\"id\":1}".to_string()));
        drop(theirs);
        reader.skip_line().unwrap();
    }

    #[test]
    fn write_frame_sends_one_parseable_line() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        write_frame(&theirs, &hello(&[1])).unwrap();
        let mut reader = FrameReader::new(&mine).unwrap();
        let frame = reader.read_frame().unwrap().unwrap();
        assert_eq!(
            parse(&serde_json::from_str::<Value>(&frame).unwrap()),
            Ok(Input::Hello { versions: vec![1] })
        );
    }
}

#[cfg(test)]
mod properties {
    use super::*;
    use ephyra::{Config, Source, check};
    use std::io::Write;

    fn text(g: &mut Source) -> String {
        const CHARS: &[char] = &[
            'a', 'b', 'Z', '0', ' ', '"', '\\', '\n', '\t', '/', '{', '}', ':', ',', '#', 'é',
            '😀', '\u{2028}',
        ];
        let len: usize = g.int(0..=10);
        (0..len).map(|_| *g.pick(CHARS)).collect()
    }

    /// 0 to 40 replies: an id over the whole range and a payload with
    /// control characters, quotes, non-ASCII and a short array.
    fn replies(g: &mut Source) -> Vec<(u64, Value)> {
        let count: usize = g.int(0..=40);
        (0..count)
            .map(|_| {
                let items: usize = g.int(0..=4);
                let payload = json!({
                    "text": text(g),
                    "items": (0..items).map(|_| g.int(-1000i64..=1000)).collect::<Vec<_>>(),
                });
                (g.int(0..=u64::MAX), payload)
            })
            .collect()
    }

    /// Every reply written as one line comes back as the same value, in
    /// order, and the stream ends exactly after the last one.
    #[test]
    fn progress_opt_out_validates_types_and_operations() {
        let spawn = json!({"id": 1, "op": "spawn", "cwd": "/w", "source": "peer", "prompt": "hi"});
        assert!(parse_with_progress(&spawn).unwrap().1);
        let mut spawn_false = spawn.clone();
        spawn_false["progress"] = json!(false);
        assert!(!parse_with_progress(&spawn_false).unwrap().1);
        let mut spawn_true = spawn.clone();
        spawn_true["progress"] = json!(true);
        assert!(parse_with_progress(&spawn_true).unwrap().1);
        let mut spawn_bad = spawn;
        spawn_bad["progress"] = json!("no");
        assert!(parse_with_progress(&spawn_bad).is_err());

        let send_false = json!({"id": 2, "op": "send", "cwd": "/w", "handle": "h", "prompt": "hi", "progress": false});
        assert!(!parse_with_progress(&send_false).unwrap().1);
        let status_bad = json!({"id": 3, "op": "status", "cwd": "/w", "progress": false});
        assert!(parse_with_progress(&status_bad).is_err());

        // frame_with_progress omits progress unless false on Spawn/Send.
        let req_spawn = Request::Spawn {
            cwd: "/w".into(),
            source: Some("peer".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "hi".into(),
        };
        let encoded_false: Value =
            serde_json::from_str(&req_spawn.frame_with_progress(1, false)).unwrap();
        assert_eq!(encoded_false["progress"], json!(false));
        let encoded_true: Value =
            serde_json::from_str(&req_spawn.frame_with_progress(1, true)).unwrap();
        assert!(encoded_true.get("progress").is_none());
        let req_status = Request::Status {
            cwd: "/w".into(),
            handle: None,
        };
        let encoded_status: Value =
            serde_json::from_str(&req_status.frame_with_progress(2, false)).unwrap();
        assert!(encoded_status.get("progress").is_none());
        // Escaped op name still decodes as spawn and trips repeated_key.
        let escaped = r#"{"id":1,"\u006fp":"\u0073pawn","cwd":"/w","source":"peer","prompt":"a","prompt":"b"}"#;
        let val: Value = serde_json::from_str(escaped).unwrap();
        assert!(matches!(
            parse(&val),
            Ok(Input::Request(_, Request::Spawn { .. }))
        ));
        assert!(repeated_key(escaped));
    }

    #[test]
    fn written_frames_read_back_as_the_same_replies() {
        let report = check(&Config::default().tests(200), replies, |replies| {
            let (mut writer, reader) = UnixStream::pair().expect("socket pair");
            for (id, payload) in &replies {
                let frame = ok(*id, payload.clone());
                assert!(
                    !frame.trim_end_matches('\n').contains('\n'),
                    "a frame must be one line"
                );
                writer.write_all(frame.as_bytes()).expect("frame written");
            }
            drop(writer);
            let mut reader = FrameReader::new(&reader).expect("reader");
            for (id, payload) in &replies {
                let frame = reader
                    .read_frame()
                    .expect("frame read")
                    .expect("frame before EOF");
                let back: Value = serde_json::from_str(&frame).expect("frame parses");
                assert_eq!(back, json!({ "id": id, "ok": payload }));
            }
            assert_eq!(reader.read_frame().expect("EOF read"), None);
        });
        report.assert_passed();
    }

    #[test]
    fn peers_and_peer_send_round_trip_and_reject_invalid_fields() {
        let peers = Request::Peers {
            cwd: Some("/ws".into()),
            fleet: None,
        };
        let encoded: Value = serde_json::from_str(&peers.frame(11)).unwrap();
        assert_eq!(encoded, json!({"id": 11, "op": "peers", "cwd": "/ws"}));
        assert_eq!(parse(&encoded), Ok(Input::Request(11, peers)));
        let peers_fleet = Request::Peers {
            cwd: Some("/ws".into()),
            fleet: Some("agy".into()),
        };
        let encoded_fleet: Value = serde_json::from_str(&peers_fleet.frame(15)).unwrap();
        assert_eq!(
            encoded_fleet,
            json!({"id": 15, "op": "peers", "cwd": "/ws", "fleet": "agy"})
        );
        assert_eq!(parse(&encoded_fleet), Ok(Input::Request(15, peers_fleet)));
        assert_eq!(
            parse(&json!({"id": 12, "op": "peers"})),
            Ok(Input::Request(
                12,
                Request::Peers {
                    cwd: None,
                    fleet: None
                }
            ))
        );
        for bad in [
            json!({"id": 1, "op": "peers", "extra": true}),
            json!({"id": 1, "op": "peers", "cwd": 5}),
            json!({"id": 1, "op": "peers", "fleet": "Bad_Fleet"}),
            json!({"id": 1, "op": "peers", "progress": false}),
        ] {
            assert!(parse(&bad).is_err(), "bad frame accepted: {bad}");
        }

        let send = Request::PeerSend {
            cwd: Some("/ws".into()),
            fleet: None,
            peer: "p-abc".into(),
            prompt: "hello".into(),
            wait_seconds: Some(0),
        };
        let encoded: Value = serde_json::from_str(&send.frame(13)).unwrap();
        assert_eq!(
            encoded,
            json!({"id": 13, "op": "peer-send", "cwd": "/ws", "peer": "p-abc", "prompt": "hello", "waitSeconds": 0})
        );
        assert_eq!(parse(&encoded), Ok(Input::Request(13, send)));
        let send_fleet = Request::PeerSend {
            cwd: Some("/ws".into()),
            fleet: Some("agy".into()),
            peer: "p-abc".into(),
            prompt: "hello".into(),
            wait_seconds: None,
        };
        let encoded_send_fleet: Value = serde_json::from_str(&send_fleet.frame(16)).unwrap();
        assert_eq!(
            encoded_send_fleet,
            json!({"id": 16, "op": "peer-send", "cwd": "/ws", "fleet": "agy", "peer": "p-abc", "prompt": "hello"})
        );
        assert_eq!(
            parse(&encoded_send_fleet),
            Ok(Input::Request(16, send_fleet))
        );
        assert_eq!(
            parse(
                &json!({"id": 14, "op": "peer-send", "peer": "p-1", "prompt": "hi", "waitSeconds": 1800})
            ),
            Ok(Input::Request(
                14,
                Request::PeerSend {
                    cwd: None,
                    fleet: None,
                    peer: "p-1".into(),
                    prompt: "hi".into(),
                    wait_seconds: Some(1800),
                }
            ))
        );
        for bad in [
            json!({"id": 1, "op": "peer-send", "prompt": "hi"}),
            json!({"id": 1, "op": "peer-send", "peer": "", "prompt": "hi"}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": ""}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "fleet": "Bad_Fleet"}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "waitSeconds": -1}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "waitSeconds": 1801}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "waitSeconds": "5"}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "waitSeconds": true}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "extra": 1}),
            json!({"id": 1, "op": "peer-send", "peer": "p-1", "prompt": "hi", "progress": false}),
        ] {
            assert!(parse(&bad).is_err(), "bad frame accepted: {bad}");
        }

        let caps_on: Value = serde_json::from_str(&hello_reply_capabilities(
            REVISION, false, false, false, false, false, false, true,
        ))
        .unwrap();
        assert_eq!(caps_on["ok"]["peerMessaging"], json!(true));
        let caps_off: Value = serde_json::from_str(&hello_reply_capabilities(
            REVISION, false, false, false, false, false, false, false,
        ))
        .unwrap();
        assert!(caps_off["ok"].get("peerMessaging").is_none());
        let fleet_on: Value = serde_json::from_str(&hello_reply_fleet_mesh(
            REVISION, false, false, false, false, false, false, true, true,
        ))
        .unwrap();
        assert_eq!(fleet_on["ok"]["peerMessaging"], json!(true));
        assert_eq!(fleet_on["ok"]["fleetMesh"], json!(true));
        assert!(caps_on["ok"].get("fleetMesh").is_none());
        assert!(caps_off["ok"].get("fleetMesh").is_none());
    }
}
