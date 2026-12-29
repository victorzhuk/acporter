use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};

use crate::client::CallError;
use crate::ipc::Request;

use super::protocol::McpError;
use super::{Server, connected_until};

/// Budget of the catalog round trip that fills the spawn description.
/// One absolute cutoff covers the connection, the request write and the
/// reply wait.
const DISCOVERY: Duration = Duration::from_secs(2);

/// Character budget of the spawn tool description.
pub(super) const DESCRIPTION_LIMIT: usize = 6_000;

/// The spawn description before the catalog fills it; also the fallback
/// when the daemon is unreachable.
pub(crate) const SPAWN_BASE: &str = "Start a session in the current workspace and run the first prompt. Pass agent (a catalog role; source is then optional and picks one of its bindings) or source (a raw ACP source profile, optionally with role). Keep the returned {handle, stopReason, answer} for acp_send and acp_close. role selects one source-advertised role or model by exact name and never an approval or sandbox mode. Sessions close after 15 idle minutes.";

/// The MCP surface: tool order and schemas are part of the contract.
pub(super) struct Tool {
    pub(super) name: &'static str,
    title: &'static str,
    description: &'static str,
    pub(super) fields: &'static [&'static str],
    pub(super) required: &'static [&'static str],
    read_only: bool,
}

pub(super) const TOOLS: &[Tool] = &[
    Tool {
        name: "acp_spawn",
        title: "Spawn ACP session",
        description: super::SPAWN_BASE,
        fields: &["source", "prompt", "role", "agent"],
        required: &["prompt"],
        read_only: false,
    },
    Tool {
        name: "acp_send",
        title: "Send ACP prompt",
        description: "Run one follow-up prompt on an existing session and return {stopReason, answer}.",
        fields: &["handle", "prompt"],
        required: &["handle", "prompt"],
        read_only: false,
    },
    Tool {
        name: "acp_close",
        title: "Close ACP session",
        description: "Close a session and stop its worker.",
        fields: &["handle"],
        required: &["handle"],
        read_only: false,
    },
    Tool {
        name: "acp_status",
        title: "ACP session status",
        description: "List sessions in the current workspace with source, state, model, memory and CPU. With a handle, report that session only.",
        fields: &["handle"],
        required: &[],
        read_only: true,
    },
];

const AGENTS_TOOL: Tool = Tool {
    name: "acp_agents",
    title: "ACP agent catalog",
    description: "List the agents this workspace may use with name, description, state, readOnly and binding sources.",
    fields: &[],
    required: &[],
    read_only: true,
};

const MESH_PEERS_DESCRIPTION: &str = "List live OMP sessions in the current workspace from the local OMP agent mesh. Peers are external sessions not owned by acporter; acporter cannot spawn, close, interrupt, or approve them.";
const MESH_SEND_DESCRIPTION: &str = "Send one message to the main agent of an external live OMP session in the current workspace and wait for a delivery receipt and optional correlated reply. Peers are external sessions not owned by acporter. Each message is sent at most once and never retried automatically. Delivery is unconfirmed: the peer may have received this message; repeating it could duplicate work.";

const MESH_PEERS_TOOL: Tool = Tool {
    name: "mesh_peers",
    title: "List OMP mesh peers",
    description: MESH_PEERS_DESCRIPTION,
    fields: &[],
    required: &[],
    read_only: true,
};

const MESH_SEND_TOOL: Tool = Tool {
    name: "mesh_send",
    title: "Send OMP mesh message",
    description: MESH_SEND_DESCRIPTION,
    fields: &["peer", "prompt", "waitSeconds"],
    required: &["peer", "prompt"],
    read_only: false,
};

pub(super) fn find_tool(name: &str) -> Option<&'static Tool> {
    TOOLS
        .iter()
        .chain([&AGENTS_TOOL, &MESH_PEERS_TOOL, &MESH_SEND_TOOL])
        .find(|tool| tool.name == name)
}

pub(super) fn mesh_send_tool_entry() -> Value {
    json!({
        "name": MESH_SEND_TOOL.name,
        "title": MESH_SEND_TOOL.title,
        "description": MESH_SEND_TOOL.description,
        "inputSchema": {
            "type": "object",
            "properties": {
                "peer": {"type": "string"},
                "prompt": {"type": "string"},
                "waitSeconds": {"type": ["integer", "null"], "minimum": 0, "maximum": crate::ipc::PEER_SEND_MAX_WAIT_SECS},
            },
            "required": ["peer", "prompt"],
            "additionalProperties": false,
        },
    })
}

fn tools_value() -> Value {
    Value::Array(TOOLS.iter().map(tool_entry).collect())
}

/// The static tool list with the spawn description substituted. A
/// catalog-backed listing appends the read-only agents tool.
pub(super) fn tools_with_spawn(description: &str, catalog: bool) -> Value {
    let mut tools = tools_value();
    let entry = tools
        .as_array_mut()
        .expect("the tool list is an array")
        .iter_mut()
        .find(|entry| entry["name"] == "acp_spawn");
    if let Some(entry) = entry {
        entry["description"] = Value::String(description.to_owned());
    }
    if catalog {
        tools
            .as_array_mut()
            .expect("the tool list is an array")
            .push(tool_entry(&AGENTS_TOOL));
    }
    tools
}

/// The spawn description: one line per eligible agent in reply order,
/// then the sources. Over the character budget, whole agent lines leave
/// from the end and an omission line counts them; a source list that
/// still does not fit keeps the complete names that fit in reply order
/// and counts the omitted ones. Without eligible agents the description
/// keeps the sources only.
pub(super) fn spawn_description(catalog: Option<&Value>) -> String {
    let Some(catalog) = catalog else {
        return SPAWN_BASE.to_owned();
    };
    let lines: Vec<String> = catalog
        .get("agents")
        .and_then(Value::as_array)
        .map(|agents| {
            agents
                .iter()
                .filter(|agent| agent.get("eligible").and_then(Value::as_bool) == Some(true))
                .filter_map(|agent| {
                    let name = agent.get("name").and_then(Value::as_str)?;
                    let description = agent.get("description").and_then(Value::as_str)?;
                    Some(format!("  {name}: {description}"))
                })
                .collect()
        })
        .unwrap_or_default();
    let sources: Vec<&str> = catalog
        .get("sources")
        .and_then(Value::as_array)
        .map(|sources| sources.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let header = if lines.is_empty() {
        SPAWN_BASE.to_owned()
    } else {
        format!("{SPAWN_BASE}\n\nAgents:\n")
    };
    let sources_prefix = if lines.is_empty() {
        "\n\nSources: "
    } else {
        "\nSources: "
    };
    let joined = sources.join(", ");
    let mut omission = String::new();
    for kept in (0..=lines.len()).rev() {
        let dropped = lines.len() - kept;
        omission = if dropped > 0 {
            format!("  (+{dropped} agents omitted)\n")
        } else {
            String::new()
        };
        let mut body = String::new();
        for line in &lines[..kept] {
            body.push_str(line);
            body.push('\n');
        }
        let text = format!("{header}{body}{omission}{sources_prefix}{joined}");
        if text.chars().count() <= DESCRIPTION_LIMIT {
            return text;
        }
    }
    // No candidate fits with the whole source list, so the complete
    // names that fit stay, in reply order, and the suffix counts the
    // rest.
    let prefix = format!("{header}{omission}{sources_prefix}");
    if let Some(text) = trimmed_sources(&prefix, &sources) {
        return text;
    }
    // Even zero names with the suffix exceed the budget, so the sources
    // segment goes entirely.
    format!("{header}{omission}")
}

/// The source footer with the complete names that fit, in reply order,
/// and the exact count of the omitted ones. `None` when even zero names
/// with the suffix exceed the budget.
fn trimmed_sources(prefix: &str, sources: &[&str]) -> Option<String> {
    let mut kept: Vec<&str> = Vec::new();
    for &source in sources {
        kept.push(source);
        let omitted = sources.len() - kept.len();
        if source_footer(prefix, &kept, omitted).chars().count() > DESCRIPTION_LIMIT {
            kept.pop();
        }
    }
    let omitted = sources.len() - kept.len();
    let text = source_footer(prefix, &kept, omitted);
    (text.chars().count() <= DESCRIPTION_LIMIT).then_some(text)
}

fn source_footer(prefix: &str, kept: &[&str], omitted: usize) -> String {
    let names = kept.join(", ");
    if omitted == 0 {
        format!("{prefix}{names}")
    } else {
        format!("{prefix}{names} (+{omitted} sources omitted)")
    }
}

fn tool_entry(tool: &Tool) -> Value {
    let properties = tool
        .fields
        .iter()
        .map(|field| (field.to_string(), json!({"type": "string"})))
        .collect::<Map<String, Value>>();
    let mut entry = json!({
        "name": tool.name,
        "title": tool.title,
        "description": tool.description,
        "inputSchema": {
            "type": "object",
            "properties": Value::Object(properties),
            "required": tool.required,
            "additionalProperties": false,
        },
    });
    if tool.read_only {
        entry["annotations"] = json!({"readOnlyHint": true});
    }
    entry
}

/// The `tools/list` envelope. The listing follows the agent catalog, so
/// the modern shape caches privately; the static `server/discover`
/// result keeps its public scope.
pub(crate) fn tools_list_result(modern: bool, tools: &Value) -> Value {
    if modern {
        json!({
            "resultType": "complete",
            "tools": tools,
            "ttlMs": 3_600_000i64,
            "cacheScope": "private",
        })
    } else {
        json!({"tools": tools})
    }
}

/// One bounded catalog round trip for the spawn description, scoped to
/// the launch fleet when one was given. The connection gets the
/// discovery budget; the request write and the reply share one absolute
/// cutoff, so the whole attempt ends there. On a scoped bridge a daemon
/// fault answers this one discovery as a JSON-RPC error; a bare bridge
/// keeps the static base description on every failure, faults included,
/// like a daemon without catalog or fleet support. A scoped bridge
/// never falls back to an unscoped request.
pub(super) fn discovered_tools(server: &Arc<Server>) -> Result<Value, McpError> {
    let deadline = Instant::now() + DISCOVERY;
    let listing = connected_until(server, deadline).ok().map(|client| {
        let peer_messaging = client.peer_messaging();
        let fleet_mesh = client.fleet_mesh();
        let catalog = client.call_bounded(
            Request::Agents {
                fleet: server.fleet.clone(),
            },
            deadline,
        );
        (peer_messaging, fleet_mesh, catalog)
    });
    match listing {
        Some((hello_peer_messaging, fleet_mesh, Ok(catalog))) => {
            let wire_allows = match &server.fleet {
                Some(_) => fleet_mesh && catalog.get("mesh") == Some(&Value::Bool(true)),
                None => hello_peer_messaging || fleet_mesh,
            };
            let live_enabled = match catalog.get("peerMessaging") {
                Some(value) => value == &Value::Bool(true),
                None => !fleet_mesh && server.fleet.is_none() && hello_peer_messaging,
            };
            let scope = catalog.get("meshScope").and_then(Value::as_str);
            let mut tools = tools_with_spawn(&spawn_description(Some(&catalog)), true);
            if live_enabled && wire_allows {
                let arr = tools.as_array_mut().expect("the tool list is an array");
                arr.push(mesh_peers_tool_entry(scope));
                arr.push(mesh_send_tool_entry_for(scope));
            }
            Ok(tools)
        }
        Some((_, _, Err(CallError::Fault { code, message }))) if server.fleet.is_some() => {
            Err(McpError {
                code: -32603,
                message: format!("{code}: {message}"),
                data: Some(json!({"code": code})),
            })
        }
        _ => Ok(tools_with_spawn(&spawn_description(None), false)),
    }
}

fn mesh_scope_phrase(scope: Option<&str>) -> &'static str {
    if scope == Some("subtree") {
        "the current workspace and its subdirectories"
    } else {
        "the current workspace"
    }
}

fn mesh_peers_tool_entry(scope: Option<&str>) -> Value {
    let mut entry = tool_entry(&MESH_PEERS_TOOL);
    entry["description"] = Value::String(format!(
        "List live OMP sessions in {} from the local OMP agent mesh. Peers are external sessions not owned by acporter; acporter cannot spawn, close, interrupt, or approve them.",
        mesh_scope_phrase(scope)
    ));
    entry
}

fn mesh_send_tool_entry_for(scope: Option<&str>) -> Value {
    let mut entry = mesh_send_tool_entry();
    entry["description"] = Value::String(format!(
        "Send one message to the main agent of an external live OMP session in {} and wait for a delivery receipt and optional correlated reply. Peers are external sessions not owned by acporter. Each message is sent at most once and never retried automatically. Delivery is unconfirmed: the peer may have received this message; repeating it could duplicate work.",
        mesh_scope_phrase(scope)
    ));
    entry
}
