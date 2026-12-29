use std::{
    sync::{Arc, PoisonError, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};

use crate::{
    client::{self, CallError, Frame},
    ipc::Request,
};

use super::elicitation::{conclude, drive, finish_live, register_live};
use super::protocol::{McpError, envelope, reply};
use super::tools::{Tool, find_tool};
use super::{
    CLOSED_MESSAGE, Drive, INVALID_CATALOG_MESSAGE, MAX_INFLIGHT, Outcome, Retry, Server, Site,
    TIMEOUT_MESSAGE, charge_inflight, connected, daemon_code, daemon_message, elicitation_capable,
    fingerprint, io_code, is_modern, retry_decision, retry_outcome, tool_error, tool_failure,
    tool_success,
};

/// Per-request context of one tool call.
pub(super) struct CallContext {
    pub(super) modern: bool,
    pub(super) elicitation: bool,
    pub(super) progress_token: Option<Value>,
    pub(super) answers: Option<Value>,
}

/// Releases one reserved inflight slot when its worker ends, unwinds,
/// or fails to start.
pub(super) struct InflightGuard(pub(super) Arc<Server>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Reserves one inflight slot or refuses with the capacity error.
pub(super) fn reserve_inflight(server: &Arc<Server>) -> Result<InflightGuard, McpError> {
    if server.inflight.load(Ordering::Acquire) >= MAX_INFLIGHT {
        return Err(McpError {
            code: 100,
            message: "too many in-flight requests".to_owned(),
            data: None,
        });
    }
    Ok(charge_inflight(server))
}

/// Runs one bounded worker; the reservation releases the slot when the
/// worker ends, unwinds, or cannot start.
pub(super) fn spawn_bounded<F>(server: &Arc<Server>, work: F) -> Outcome
where
    F: FnOnce(Arc<Server>) + Send + 'static,
{
    let reservation = match reserve_inflight(server) {
        Ok(reservation) => reservation,
        Err(error) => return Outcome::Error(error),
    };
    let worker = Arc::clone(server);
    match thread::Builder::new().spawn(move || {
        let _reservation = reservation;
        work(worker);
    }) {
        Ok(_) => Outcome::Deferred,
        Err(error) => Outcome::Error(McpError {
            code: -32603,
            message: format!("cannot start a worker thread: {error}"),
            data: None,
        }),
    }
}

pub(super) fn tool_call(server: &Arc<Server>, id: &Value, params: &Value) {
    let modern = is_modern(params);
    let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
        return tool_error(server, id, &McpError::invalid_params("name is required"));
    };
    let arguments = match params.get("arguments") {
        None => Map::new(),
        Some(Value::Object(arguments)) => arguments.clone(),
        Some(_) => {
            return tool_error(
                server,
                id,
                &McpError::invalid_params("arguments must be an object"),
            );
        }
    };
    let Some(tool) = find_tool(tool_name) else {
        return tool_error(
            server,
            id,
            &McpError::invalid_params(format!("Unknown tool: {tool_name}")),
        );
    };
    if let Err(message) = validate_arguments(tool, &arguments) {
        return tool_failure(server, id, modern, "invalid_arguments", &message);
    }
    if params
        .get("requestState")
        .is_some_and(|state| !state.is_string())
    {
        return tool_error(
            server,
            id,
            &McpError::invalid_params("requestState must be a string"),
        );
    }
    if matches!(
        tool.name,
        "acp_close" | "acp_status" | "acp_agents" | "mesh_peers" | "mesh_send"
    ) && params.get("requestState").is_some()
    {
        return tool_error(
            server,
            id,
            &McpError::invalid_params(format!("requestState is not valid for {}", tool.name)),
        );
    }
    // The catalog call carries only the fleet scope, so it answers
    // without a workspace; every other tool resolves the site first.
    if tool.name == "acp_agents" {
        return simple_call(
            server,
            id,
            modern,
            Request::Agents {
                fleet: server.fleet.clone(),
            },
            Some(agents_result),
        );
    }
    let site = match &server.workspace {
        Ok(dir) => {
            let Some(text) = dir.to_str() else {
                return tool_failure(
                    server,
                    id,
                    modern,
                    "invalid_workspace",
                    crate::cli::CWD_UTF8_ERROR,
                );
            };
            Site {
                text: text.to_owned(),
                path: dir.clone(),
            }
        }
        Err(message) => {
            return tool_failure(server, id, modern, "invalid_workspace", message);
        }
    };
    // A handle the host names now is the host's responsibility, even if
    // this call fails: the bridge never closes it behind the host's back.
    if let Some(handle) = arguments.get("handle").and_then(Value::as_str) {
        let _ = server
            .provisional
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(handle);
    }
    let context = CallContext {
        modern,
        elicitation: elicitation_capable(server, params, modern),
        progress_token: params
            .get("_meta")
            .and_then(|meta| meta.get("progressToken"))
            .filter(|token| token.is_string() || token.is_number())
            .cloned(),
        answers: params.get("inputResponses").cloned(),
    };
    let state = params.get("requestState").and_then(Value::as_str);
    match (tool.name, state) {
        ("acp_spawn" | "acp_send", Some(state)) => {
            retry_call(server, id, tool, &arguments, state, context, &site)
        }
        ("acp_spawn", None) => turn_call(
            server,
            id,
            tool,
            &arguments,
            context,
            &site,
            Request::Spawn {
                cwd: site.text.clone(),
                source: arguments
                    .get("source")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                role: arguments
                    .get("role")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                agent: arguments
                    .get("agent")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                fleet: server.fleet.clone(),
                prompt: arguments["prompt"].as_str().expect("validated").to_owned(),
            },
        ),
        ("acp_send", None) => turn_call(
            server,
            id,
            tool,
            &arguments,
            context,
            &site,
            Request::Send {
                cwd: site.text.clone(),
                handle: arguments["handle"].as_str().expect("validated").to_owned(),
                prompt: arguments["prompt"].as_str().expect("validated").to_owned(),
            },
        ),
        ("acp_close", None) => simple_call(
            server,
            id,
            modern,
            Request::Close {
                cwd: site.text.clone(),
                handle: arguments["handle"].as_str().expect("validated").to_owned(),
            },
            None,
        ),
        ("acp_status", None) => simple_call(
            server,
            id,
            modern,
            Request::Status {
                cwd: site.text.clone(),
                handle: arguments
                    .get("handle")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            },
            None,
        ),
        ("mesh_peers", None) => simple_call(
            server,
            id,
            modern,
            Request::Peers {
                cwd: Some(site.text.clone()),
                fleet: server.fleet.clone(),
            },
            None,
        ),
        ("mesh_send", None) => mesh_send_call(server, id, modern, &site, &arguments),
        _ => unreachable!("validated tool and request state"),
    }
}

/// Schema validation of one call's arguments; failures are tool
/// execution errors, not protocol errors.
pub(super) fn validate_arguments(
    tool: &Tool,
    arguments: &Map<String, Value>,
) -> Result<(), String> {
    if tool.name == "mesh_send" {
        for key in arguments.keys() {
            if !tool.fields.contains(&key.as_str()) {
                return Err(format!("mesh_send: unknown argument `{key}`"));
            }
        }
        for required in ["peer", "prompt"] {
            match arguments.get(required).and_then(Value::as_str) {
                Some(text) if !text.is_empty() => {}
                _ => {
                    return Err(format!(
                        "mesh_send: `{required}` must be a non-empty string"
                    ));
                }
            }
        }
        if let Some(wait) = arguments.get("waitSeconds")
            && !wait.is_null()
        {
            let valid = wait
                .as_u64()
                .is_some_and(|secs| secs <= crate::ipc::PEER_SEND_MAX_WAIT_SECS);
            if !valid {
                return Err(format!(
                    "mesh_send: `waitSeconds` must be an integer between 0 and {}",
                    crate::ipc::PEER_SEND_MAX_WAIT_SECS
                ));
            }
        }
        return Ok(());
    }
    for field in tool.fields {
        match arguments.get(*field) {
            None => {
                if tool.required.contains(field) {
                    return Err(format!("{}: `{field}` is required", tool.name));
                }
            }
            Some(value) => {
                if value.as_str().is_none_or(str::is_empty) {
                    return Err(format!(
                        "{}: `{field}` must be a non-empty string",
                        tool.name
                    ));
                }
            }
        }
    }
    for key in arguments.keys() {
        if !tool.fields.contains(&key.as_str()) {
            return Err(format!("{}: unknown argument `{key}`", tool.name));
        }
    }
    if tool.name == "acp_spawn" {
        let agent = arguments.contains_key("agent");
        if !arguments.contains_key("source") && !agent {
            return Err("acp_spawn: `source` or `agent` is required".to_owned());
        }
        if agent && arguments.contains_key("role") {
            return Err("acp_spawn: `role` and `agent` exclude each other".to_owned());
        }
    }
    Ok(())
}

fn mesh_send_call(
    server: &Arc<Server>,
    id: &Value,
    modern: bool,
    site: &Site,
    arguments: &Map<String, Value>,
) {
    let peer = arguments["peer"].as_str().expect("validated").to_owned();
    let prompt = arguments["prompt"].as_str().expect("validated").to_owned();
    let wait_seconds = arguments.get("waitSeconds").and_then(Value::as_u64);
    let client = match connected(server) {
        Ok(client) => client,
        Err(message) => {
            return tool_failure(server, id, modern, "daemon_unavailable", &message);
        }
    };
    let op = match client.peer_send_for_fleet(
        Some(&site.text),
        server.fleet.as_deref(),
        &peer,
        &prompt,
        wait_seconds,
    ) {
        Ok(op) => Arc::new(op),
        Err(failure) => {
            return tool_failure(
                server,
                id,
                modern,
                &daemon_code(&failure),
                &daemon_message(&failure),
            );
        }
    };
    let (key, gate) = register_live(server, &op, id);
    let wait = wait_seconds.unwrap_or(crate::daemon::omp_mesh::DEFAULT_WAIT_SECS);
    let end = Instant::now() + Duration::from_secs(wait.saturating_add(60));
    let outcome = loop {
        let now = Instant::now();
        if now >= end {
            break Drive::Fault {
                code: "daemon_timeout".to_owned(),
                message: TIMEOUT_MESSAGE.to_owned(),
            };
        }
        match op.next(end - now) {
            Ok(Some(Frame::Ok(value))) => break Drive::Ok(value),
            Ok(Some(Frame::Error { code, message })) => break Drive::Fault { code, message },
            Ok(Some(_)) => {}
            Ok(None) => {
                break Drive::Fault {
                    code: "daemon_timeout".to_owned(),
                    message: TIMEOUT_MESSAGE.to_owned(),
                };
            }
            Err(failure) => {
                break Drive::Fault {
                    code: daemon_code(&failure),
                    message: daemon_message(&failure),
                };
            }
        }
    };
    let cancelled = finish_live(server, key);
    server
        .cancelled
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&id.to_string());
    if cancelled || gate.cancelled.load(Ordering::Acquire) {
        return;
    }
    match outcome {
        Drive::Ok(value) => {
            let is_error = !matches!(
                value.get("outcome").and_then(Value::as_str),
                Some("replied" | "no_reply")
            );
            reply(
                server,
                &json!({"jsonrpc": "2.0", "id": id, "result": envelope(&server.identity, modern, &value, is_error)}),
            );
        }
        Drive::Fault { code, message } => tool_failure(server, id, modern, &code, &message),
        Drive::InputRequired(_) => unreachable!("mesh_send never emits input_required"),
    }
}

pub(super) fn simple_call(
    server: &Arc<Server>,
    id: &Value,
    modern: bool,
    request: Request,
    shape: Option<fn(&Value) -> Option<Value>>,
) {
    let client = match connected(server) {
        Ok(client) => client,
        Err(message) => return tool_failure(server, id, modern, "daemon_unavailable", &message),
    };
    match client.call(request, client::CALL) {
        Ok(ok) => {
            let shaped = match shape {
                // A shaper that rejects the daemon reply leaks none of
                // it: the failure message is a fixed string.
                Some(shape) => match shape(&ok) {
                    Some(shaped) => shaped,
                    None => {
                        return tool_failure(
                            server,
                            id,
                            modern,
                            "invalid_catalog",
                            INVALID_CATALOG_MESSAGE,
                        );
                    }
                },
                None => ok,
            };
            tool_success(server, id, modern, &shaped)
        }
        Err(CallError::Fault { code, message }) => {
            tool_failure(server, id, modern, &code, &message)
        }
        Err(CallError::Timeout) => {
            tool_failure(server, id, modern, "daemon_timeout", TIMEOUT_MESSAGE)
        }
        Err(CallError::Closed) => {
            tool_failure(server, id, modern, "daemon_unavailable", CLOSED_MESSAGE)
        }
        Err(CallError::Io(error)) => {
            tool_failure(server, id, modern, io_code(&error), &error.to_string())
        }
    }
}

pub(super) fn agents_result(catalog: &Value) -> Option<Value> {
    let agents = catalog.get("agents").and_then(Value::as_array)?;
    let sources = catalog.get("sources").and_then(Value::as_array)?;
    let agents = agents
        .iter()
        .map(|agent| {
            json!({
                "name": agent.get("name").and_then(Value::as_str),
                "description": agent.get("description").and_then(Value::as_str),
                "state": crate::cli::agent_state(agent),
                "readOnly": agent.get("readOnly").and_then(Value::as_bool),
                "bindings": agent
                    .get("binds")
                    .and_then(Value::as_array)
                    .map(|binds| {
                        binds
                            .iter()
                            .filter_map(|binding| {
                                binding
                                    .get("source")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned)
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default(),
            })
        })
        .collect::<Vec<_>>();
    let sources = sources.iter().filter_map(Value::as_str).collect::<Vec<_>>();
    // Only typed public scalars cross the projection; a reply of an
    // unexpected shape crosses as nothing.
    Some(json!({ "agents": agents, "sources": sources }))
}

#[allow(clippy::too_many_arguments)]
fn turn_call(
    server: &Arc<Server>,
    id: &Value,
    tool: &'static Tool,
    arguments: &Map<String, Value>,
    context: CallContext,
    site: &Site,
    request: Request,
) {
    let client = match connected(server) {
        Ok(client) => client,
        Err(message) => {
            return tool_failure(server, id, context.modern, "daemon_unavailable", &message);
        }
    };
    let op = match client.request_with_progress(request, context.progress_token.is_some()) {
        Ok(op) => Arc::new(op),
        Err(failure) => {
            return tool_failure(
                server,
                id,
                context.modern,
                &daemon_code(&failure),
                &daemon_message(&failure),
            );
        }
    };
    let (key, gate) = register_live(server, &op, id);
    let outcome = drive(server, &op, &client, &context, tool.name, arguments, &gate);
    conclude(server, id, key, tool, outcome, &context, site, client);
}

pub(super) fn retry_call(
    server: &Arc<Server>,
    id: &Value,
    tool: &'static Tool,
    arguments: &Map<String, Value>,
    state: &str,
    context: CallContext,
    site: &Site,
) {
    if !context.modern || !context.elicitation {
        return tool_failure(
            server,
            id,
            context.modern,
            "elicitation_unsupported",
            "requestState requires a modern client with form elicitation",
        );
    }
    let fingerprint_value = fingerprint(tool.name, arguments);
    let taken = {
        let mut continuations = server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        retry_outcome(
            &mut continuations,
            state,
            &fingerprint_value,
            Instant::now(),
        )
    };
    let (op, client, action, choices, fallback) = match taken {
        Retry::Take {
            op,
            client,
            action,
            choices,
            fallback,
        } => (op, client, action, choices, fallback),
        Retry::Consumed => {
            return tool_failure(
                server,
                id,
                context.modern,
                "consumed_decision",
                "the request state was already used",
            );
        }
        Retry::Expired => {
            return tool_failure(
                server,
                id,
                context.modern,
                "expired_decision",
                "the request state expired",
            );
        }
        Retry::Unknown => {
            return tool_failure(
                server,
                id,
                context.modern,
                "unknown_decision",
                "unknown or foreign request state",
            );
        }
        Retry::Mismatch => {
            return tool_error(
                server,
                id,
                &McpError::invalid_params("requestState does not belong to these arguments"),
            );
        }
    };
    // Registration precedes the decision, and the gate keeps the
    // decision frame behind any cancellation the bridge records.
    let decision = retry_decision(context.answers.as_ref(), &choices, &fallback);
    let (key, gate) = register_live(server, &op, id);
    let submitted = gate
        .decide(&op, &action, &decision)
        .map_err(|failure| (daemon_code(&failure), daemon_message(&failure)));
    // A rejection means the daemon no longer holds the action; nothing
    // re-grants it, so driving on can only end in the daemon's decline.
    let outcome = match submitted {
        Err((code, message)) => Drive::Fault { code, message },
        Ok(()) => drive(server, &op, &client, &context, tool.name, arguments, &gate),
    };
    conclude(server, id, key, tool, outcome, &context, site, client);
}
