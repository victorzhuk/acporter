//! MCP stdio bridge: JSON-RPC 2.0 over newline-delimited stdin and stdout,
//! delegating ACP turns to the daemon through the shared client. Legacy
//! 2025-11-25 clients get one handshake and inline permission elicitation;
//! modern 2026-07-28 clients are detected per request and suspend pending
//! permissions as input-required continuations.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    env,
    ffi::{OsStr, OsString},
    io::{self, BufRead, Write},
    path::PathBuf,
    process,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};
use session::{
    acp::{Decision, Permission, PermissionOption},
    random_hex,
    registry::valid_fleet_name,
};

use crate::{
    client::{self, CallError, Client, Failure, Frame, Op},
    endpoint, help,
    ipc::{self, Request},
};

/// One inbound JSON-RPC line; longer lines are refused without parsing.
const MAX_LINE: usize = 1 << 20;

/// Bound of concurrent tool calls; past this the call is refused with
/// code 100 instead of queueing without end.
const MAX_INFLIGHT: usize = 64;

/// Budget of the catalog round trip that fills the spawn description.
/// One absolute cutoff covers the connection, the request write and the
/// reply wait.
const DISCOVERY: Duration = Duration::from_secs(2);

/// Character budget of the spawn tool description.
const DESCRIPTION_LIMIT: usize = 6_000;

/// The spawn description before the catalog fills it; also the fallback
/// when the daemon is unreachable.
pub(crate) const SPAWN_BASE: &str = "Start a session in the current workspace and run the first prompt. Pass agent (a catalog role; source is then optional and picks one of its bindings) or source (a raw ACP source profile, optionally with role). Keep the returned {handle, stopReason, answer} for acp_send and acp_close. role selects one source-advertised role or model by exact name and never an approval or sandbox mode. Sessions close after 15 idle minutes.";

/// Bound of suspended permission continuations; past this a fresh
/// permission is declined instead of deferred, so nothing is granted
/// without a tracked continuation.
const PENDING_CAP: usize = 256;

/// The largest encoded JSON-RPC id accepted and echoed, inside the
/// fixed IPC page reserve so a bounded error still fits one frame.
const ID_LIMIT: usize = ipc::PAGE_RESERVE;

/// Bound of consumed and expired request-state tombstones, evicting the
/// oldest first.
const TOMBSTONE_CAP: usize = 1024;

/// Bound of published, unreferenced handles tracked for what the host
/// may name; past this the oldest record is dropped without closing it.
const PROVISIONAL_CAP: usize = 256;

/// Retention of a published, unreferenced handle. Past this the record is
/// dropped; the daemon idle cleanup remains the fallback.
const PROVISIONAL_TTL: Duration = Duration::from_secs(15 * 60);

/// Budget of the stdin sweep that cancels and closes on disconnect.
const SWEEP: Duration = Duration::from_secs(30);

/// Upper bound of one control-frame write, matching the client write
/// timeout.
const WRITE: Duration = Duration::from_secs(10);

/// Slice of the elicitation wait, so terminal frames stay visible.
const POLL: Duration = Duration::from_millis(50);

/// The legacy protocol this bridge speaks after `initialize`.
const PROTOCOL: &str = "2025-11-25";

/// Legacy protocol revisions this bridge negotiates by echoing the
/// client's requested revision.
const SUPPORTED_LEGACY: &[&str] = &[PROTOCOL, "2025-06-18"];

/// The modern protocol this bridge speaks without a handshake.
const MODERN: &str = "2026-07-28";

const MODERN_META: &str = "io.modelcontextprotocol/protocolVersion";
const CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const SERVER_INFO_META: &str = "io.modelcontextprotocol/serverInfo";

const INSTRUCTIONS: &str = "Each tool call delegates one turn to a local ACP source in this workspace. Results are JSON text: acp_spawn returns handle, stopReason and answer; pass the handle to acp_send or acp_close. Sessions close after 15 idle minutes.";

const TIMEOUT_MESSAGE: &str = "the daemon did not answer in time";
const CLOSED_MESSAGE: &str = "the daemon closed the connection";
const INVALID_CATALOG_MESSAGE: &str = "the daemon catalog answer has an unexpected shape";

/// The MCP surface: tool order and schemas are part of the contract.
struct Tool {
    name: &'static str,
    title: &'static str,
    description: &'static str,
    fields: &'static [&'static str],
    required: &'static [&'static str],
    read_only: bool,
}

const TOOLS: &[Tool] = &[
    Tool {
        name: "acp_spawn",
        title: "Spawn ACP session",
        description: SPAWN_BASE,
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

fn find_tool(name: &str) -> Option<&'static Tool> {
    TOOLS
        .iter()
        .chain([&AGENTS_TOOL, &MESH_PEERS_TOOL, &MESH_SEND_TOOL])
        .find(|tool| tool.name == name)
}

fn mesh_send_tool_entry() -> Value {
    json!({
        "name": MESH_SEND_TOOL.name,
        "title": MESH_SEND_TOOL.title,
        "description": MESH_SEND_TOOL.description,
        "inputSchema": {
            "type": "object",
            "properties": {
                "peer": {"type": "string"},
                "prompt": {"type": "string"},
                "waitSeconds": {"type": ["integer", "null"], "minimum": 0, "maximum": 1800},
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
fn tools_with_spawn(description: &str, catalog: bool) -> Value {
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
fn spawn_description(catalog: Option<&Value>) -> String {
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

/// The protocol identity one bridge serves: its server name and the
/// instructions line both revisions present to clients.
pub(crate) struct Identity {
    pub(crate) name: &'static str,
    pub(crate) instructions: &'static str,
}

impl Identity {
    /// The serverInfo value of this identity.
    pub(crate) fn server_info(&self) -> Value {
        json!({"name": self.name, "version": crate::ipc::BUILD})
    }
}

/// The identity of the session bridge.
const IDENTITY: Identity = Identity {
    name: "acporter",
    instructions: INSTRUCTIONS,
};

/// The modern `server/discover` result for one identity: the public
/// cache scope, since the result does not depend on any client state.
pub(crate) fn discover_result(identity: &Identity) -> Value {
    let mut meta = Map::new();
    meta.insert(SERVER_INFO_META.to_string(), identity.server_info());
    json!({
        "resultType": "complete",
        "supportedVersions": [MODERN],
        "capabilities": {"tools": {}},
        "_meta": Value::Object(meta),
        "instructions": identity.instructions,
        "ttlMs": 3_600_000i64,
        "cacheScope": "public",
    })
}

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

/// Whether a JSON-RPC id is a string or an integral signed/unsigned number.
fn is_valid_id(value: &Value) -> bool {
    match value {
        Value::String(_) => true,
        Value::Number(number) => number.is_i64() || number.is_u64(),
        _ => false,
    }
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

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum LegacyState {
    #[default]
    Fresh,
    Initializing,
    Ready,
}

#[derive(Default)]
pub(crate) struct Legacy {
    pub(crate) state: LegacyState,
    pub(crate) elicitation: bool,
}

/// The legacy `initialize` decision, pure so the error table is
/// testable. `capabilities` carries the client capabilities the caller
/// serves elicitation with; the envelope carries `identity`.
pub(crate) fn legacy_initialize(
    legacy: &mut Legacy,
    identity: &Identity,
    capabilities: &Value,
    params: &Value,
) -> Result<Value, McpError> {
    let Some(requested) = params.get("protocolVersion").and_then(Value::as_str) else {
        return Err(McpError::invalid_params("protocolVersion must be a string"));
    };
    if legacy.state != LegacyState::Fresh {
        return Err(McpError {
            code: -32600,
            message: "Invalid Request: already initialized".to_owned(),
            data: None,
        });
    }
    legacy.state = LegacyState::Initializing;
    legacy.elicitation = capabilities
        .get("elicitation")
        .is_some_and(form_elicitation);
    let negotiated = SUPPORTED_LEGACY
        .iter()
        .copied()
        .find(|&version| version == requested)
        .unwrap_or(PROTOCOL);
    Ok(json!({
        "protocolVersion": negotiated,
        "capabilities": {"tools": {}},
        "serverInfo": identity.server_info(),
        "instructions": identity.instructions,
    }))
}

/// One tool call waiting for its terminal frame, with the JSON-RPC id
/// that cancels it. The key is a bridge-lifetime serial, not the daemon
/// operation id, so a reconnect cannot route a cancellation into a new
/// operation that reused the id.
struct LiveOp {
    op: Arc<Op>,
    gate: Arc<Gate>,
    mcp_id: Option<Value>,
}

/// Publish cancellation under the live registry lock, then serialize
/// the cancel frame with any decision already in progress.
#[derive(Default)]
struct Gate {
    cancelled: AtomicBool,
    writer: Mutex<()>,
}

impl Gate {
    fn decide(&self, op: &Op, action: &str, decision: &Decision) -> Result<(), Failure> {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        if self.cancelled.load(Ordering::Acquire) {
            return Ok(());
        }
        op.decide(action, decision)
    }
}

/// A permission deferred as `input_required`, retryable through its
/// request state. The op stays inside the record so the retry drives the
/// same turn instead of starting a second one.
struct Pending {
    op: Arc<Op>,
    client: Arc<Client>,
    action: String,
    fingerprint: String,
    expires: Instant,
    choices: Vec<(String, String)>,
    fallback: Decision,
}

/// Bounded set of retired string keys: used request states and
/// cancelled request ids. The oldest entry is evicted so a hostile host
/// cannot grow it without end.
#[derive(Default)]
struct Tombstones {
    set: HashSet<Arc<str>>,
    order: VecDeque<Arc<str>>,
}

impl Tombstones {
    fn insert(&mut self, state: Arc<str>) {
        if self.set.contains(&*state) {
            return;
        }
        if self.set.len() >= TOMBSTONE_CAP
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&*oldest);
        }
        self.set.insert(Arc::clone(&state));
        self.order.push_back(state);
    }

    fn contains(&self, state: &str) -> bool {
        self.set.contains(state)
    }

    fn remove(&mut self, state: &str) -> bool {
        if !self.set.remove(state) {
            return false;
        }
        if let Some(index) = self.order.iter().position(|entry| &**entry == state) {
            self.order.remove(index);
        }
        true
    }
}

/// One spawned handle the bridge still tracks until the host names it or
/// the retention ends.
struct ProvisionalEntry {
    workspace: PathBuf,
    /// When the published reply reached stdout; `None` while the claim
    /// or announcement is still in progress.
    published: Option<Instant>,
}

impl ProvisionalEntry {
    fn expires(&self) -> Option<Instant> {
        self.published.map(|at| at + PROVISIONAL_TTL)
    }
}

/// Spawned handles the host has not named yet. An in-progress claim stays
/// until its announcement succeeds or disconnect cleanup drains it; those
/// records are bounded by the `MAX_INFLIGHT` workers. Published records
/// are capped and expire without closing their sessions.
#[derive(Default)]
struct Provisional {
    entries: HashMap<String, ProvisionalEntry>,
    /// Published handles in publication order, for oldest-first eviction.
    order: VecDeque<String>,
}

impl Provisional {
    fn register(&mut self, handle: String, workspace: PathBuf) {
        let replaced = self.entries.insert(
            handle.clone(),
            ProvisionalEntry {
                workspace,
                published: None,
            },
        );
        if replaced.is_some()
            && let Some(index) = self.order.iter().position(|entry| entry == &handle)
        {
            self.order.remove(index);
        }
    }

    fn remove(&mut self, handle: &str) -> Option<ProvisionalEntry> {
        let entry = self.entries.remove(handle)?;
        if entry.published.is_some()
            && let Some(index) = self.order.iter().position(|entry| entry == handle)
        {
            self.order.remove(index);
        }
        Some(entry)
    }

    /// Marks a claimed handle published at `now` and drops the oldest
    /// published record past the cap. Dropping a record never closes its
    /// session; the daemon idle cleanup remains the fallback.
    fn publish(&mut self, handle: &str, now: Instant) -> bool {
        let Some(entry) = self.entries.get_mut(handle) else {
            return false;
        };
        if entry.published.is_some() {
            return false;
        }
        entry.published = Some(now);
        self.order.push_back(handle.to_owned());
        while self.order.len() > PROVISIONAL_CAP {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            let _ = self.entries.remove(&oldest);
        }
        true
    }

    /// Drops published records whose retention ended at `now` and returns
    /// the earliest remaining deadline for the sweeper.
    fn sweep(&mut self, now: Instant) -> Option<Instant> {
        let expired: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.expires().is_some_and(|at| now >= at))
            .map(|(handle, _)| handle.clone())
            .collect();
        for handle in expired {
            let _ = self.remove(&handle);
        }
        self.entries
            .values()
            .filter_map(ProvisionalEntry::expires)
            .min()
    }

    /// Takes every record shutdown should close: in-progress claims and
    /// unexpired published handles. Expired published records are dropped
    /// without closing them.
    fn drain(&mut self, now: Instant) -> Vec<(String, PathBuf)> {
        let _ = self.sweep(now);
        self.order.clear();
        self.entries
            .drain()
            .map(|(handle, entry)| (handle, entry.workspace))
            .collect()
    }
}

#[derive(Default)]
struct Continuations {
    pending: HashMap<String, Pending>,
    consumed: Tombstones,
    expired: Tombstones,
    stopped: bool,
}

/// Outcome of presenting a request state to the continuation table.
enum Retry {
    Consumed,
    Expired,
    Unknown,
    Mismatch,
    Take {
        op: Arc<Op>,
        client: Arc<Client>,
        action: String,
        choices: Vec<(String, String)>,
        fallback: Decision,
    },
}

/// The continuation table with an injected clock. Consumed and expired
/// tombstones outlive the operation they named, so a replay after the
/// terminal frame still answers `consumed_decision` or `expired_decision`
/// instead of silently retrying.
fn retry_outcome(
    continuations: &mut Continuations,
    state: &str,
    fingerprint: &str,
    now: Instant,
) -> Retry {
    sweep_expired(continuations, now);
    if continuations.consumed.contains(state) {
        return Retry::Consumed;
    }
    if continuations.expired.contains(state) {
        return Retry::Expired;
    }
    let Some(pending) = continuations.pending.get(state) else {
        return Retry::Unknown;
    };
    if now >= pending.expires {
        drop(continuations.pending.remove(state));
        continuations.expired.insert(Arc::from(state));
        return Retry::Expired;
    }
    if pending.fingerprint != fingerprint {
        return Retry::Mismatch;
    }
    let pending = continuations
        .pending
        .remove(state)
        .expect("the state is still pending");
    continuations.consumed.insert(Arc::from(state));
    Retry::Take {
        op: pending.op,
        client: pending.client,
        action: pending.action,
        choices: pending.choices,
        fallback: pending.fallback,
    }
}

fn sweep_expired(continuations: &mut Continuations, now: Instant) {
    let expired: Vec<String> = continuations
        .pending
        .iter()
        .filter(|(_, pending)| now >= pending.expires)
        .map(|(state, _)| state.clone())
        .collect();
    for state in expired {
        if let Some(pending) = continuations.pending.remove(&state) {
            drop(pending);
            continuations.expired.insert(state.into());
        }
    }
}

/// Per-request context of one tool call.
struct CallContext {
    modern: bool,
    elicitation: bool,
    progress_token: Option<Value>,
    answers: Option<Value>,
}

/// The workspace as a path and its wire form.
struct Site {
    path: PathBuf,
    text: String,
}

#[derive(Default)]
struct ClientSlot {
    client: Option<Arc<Client>>,
    connecting: bool,
}

struct ConnectGuard<'a> {
    slot: &'a Mutex<ClientSlot>,
    cv: &'a Condvar,
}

impl Drop for ConnectGuard<'_> {
    fn drop(&mut self) {
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connecting = false;
        self.cv.notify_all();
    }
}

/// Releases one reserved inflight slot when its worker ends, unwinds,
/// or fails to start.
struct InflightGuard(Arc<Server>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Server {
    workspace: Result<PathBuf, String>,
    socket: PathBuf,
    /// The launch `--fleet` scope of this bridge, if any. The name is
    /// not checked against the daemon at startup; every scoped request
    /// carries it and reports its own refusal.
    fleet: Option<String>,
    identity: Identity,
    client: Mutex<ClientSlot>,
    client_cv: Condvar,
    out: mpsc::SyncSender<Output>,
    cancel: mpsc::Sender<CancelJob>,
    inflight: AtomicUsize,
    next_live: AtomicU64,
    next_elicitation: AtomicU64,
    live: Mutex<HashMap<u64, LiveOp>>,
    continuations: Mutex<Continuations>,
    continuations_cv: Condvar,
    sweeper: Mutex<Option<thread::JoinHandle<()>>>,
    /// JSON-RPC ids cancelled before their operation registered, keyed
    /// by the compact JSON of the id; bounded and evicted like
    /// tombstones, so a late registration still loses its reply.
    cancelled: Mutex<Tombstones>,
    /// Spawned handles the host has not named yet: in-progress claims and
    /// published handles under their retained cap and retention.
    provisional: Mutex<Provisional>,
    legacy: Mutex<Legacy>,
    elicitations: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    disconnected: AtomicBool,
}

/// The launch flags of the bridge: only `--fleet NAME` is known, one
/// flag with exactly one value; anything else is a usage error before
/// any connection. The name is not checked against the daemon here, so
/// an unknown fleet surfaces on the calls that carry it.
fn fleet_arg(args: &[OsString]) -> Result<Option<String>, (i32, String)> {
    let usage = || (2, help::usage_error("stdio-bridge"));
    match args {
        [] => Ok(None),
        [flag, value] if flag.as_os_str() == OsStr::new("--fleet") => {
            let name = value.to_str().ok_or_else(usage)?;
            if valid_fleet_name(name) {
                Ok(Some(name.to_owned()))
            } else {
                Err(usage())
            }
        }
        _ => Err(usage()),
    }
}

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let fleet = fleet_arg(args)?;
    let workspace = match env::current_dir() {
        Ok(dir) => Ok(dir),
        Err(error) => Err(format!("cannot read the working directory: {error}")),
    };
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let out =
        stdout_writer().map_err(|error| (1, format!("cannot start the stdout writer: {error}")))?;
    let cancel = spawn_cancel_worker()
        .map_err(|error| (1, format!("cannot start the cancel worker: {error}")))?;
    let server = Arc::new(Server {
        workspace,
        socket,
        fleet,
        identity: IDENTITY,
        client: Mutex::new(ClientSlot::default()),
        client_cv: Condvar::new(),
        out,
        cancel,
        inflight: AtomicUsize::new(0),
        next_live: AtomicU64::new(0),
        next_elicitation: AtomicU64::new(0),
        live: Mutex::new(HashMap::new()),
        continuations: Mutex::new(Continuations::default()),
        continuations_cv: Condvar::new(),
        sweeper: Mutex::new(None),
        cancelled: Mutex::new(Tombstones::default()),
        provisional: Mutex::new(Provisional::default()),
        legacy: Mutex::new(Legacy::default()),
        elicitations: Mutex::new(HashMap::new()),
        disconnected: AtomicBool::new(false),
    });
    spawn_sweeper(&server)
        .map_err(|error| (1, format!("cannot start the continuation sweeper: {error}")))?;
    serve(&server)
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
                return decode_line(bytes);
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
    decode_line(bytes)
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

/// Reads stdin until EOF; every tool call runs on its own thread. The
/// process ends through `fail_disconnect`, never by returning.
fn serve(server: &Arc<Server>) -> ! {
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    loop {
        match read_line(&mut reader) {
            Inbound::Eof => fail_disconnect(server, 0),
            Inbound::Rejected => {
                let error = McpError {
                    code: -32600,
                    message: "Invalid Request: message too large or not UTF-8".to_owned(),
                    data: None,
                };
                if !emit(server, &error.reply(&Value::Null)) {
                    fail_disconnect(server, 1);
                }
            }
            Inbound::Text(text) => handle_text(server, &text),
        }
    }
}

fn handle_text(server: &Arc<Server>, text: &str) {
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

/// Whether an id exceeds the encoded size budget. A string's raw byte
/// length is checked before serialization, so a hostile id never
/// allocates a second huge string.
fn oversized(id: &Value) -> bool {
    match id {
        Value::String(text) => {
            if text.len() > ID_LIMIT {
                return true;
            }
            serde_json::to_string(text).is_ok_and(|encoded| encoded.len() > ID_LIMIT)
        }
        Value::Number(number) => number.to_string().len() > ID_LIMIT,
        _ => false,
    }
}

/// Whether a `tools/call` for `acp_spawn` or `mesh_send` repeats a key
/// under `params.arguments` in its raw text. The daemon closes a
/// connection on such a frame, so the caller needs the refusal here.
fn spawn_arguments_repeat(params: &Value, text: &str) -> bool {
    let tool = params.get("name").and_then(Value::as_str);
    matches!(tool, Some("acp_spawn" | "mesh_send"))
        && ipc::repeated_key_at(text, &["params", "arguments"])
}

/// One JSON-RPC result or error, or a reply the tool-call thread owns.
enum Outcome {
    Result(Value),
    Error(McpError),
    Deferred,
}

/// Whether the request params carry the modern protocol marker.
pub(crate) fn is_modern(params: &Value) -> bool {
    params
        .get("_meta")
        .and_then(Value::as_object)
        .is_some_and(|meta| meta.contains_key(MODERN_META))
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

fn modern_request(
    server: &Arc<Server>,
    id: &Value,
    method: &str,
    params: &Value,
    text: &str,
) -> Outcome {
    if let Err(error) = modern_guard(params) {
        return Outcome::Error(error);
    }
    match method {
        "ping" => Outcome::Result(json!({"resultType": "complete"})),
        "server/discover" => Outcome::Result(discover_result(&server.identity)),
        "tools/list" => {
            if params.get("cursor").is_some() {
                return Outcome::Error(McpError::invalid_params("cursor is not supported"));
            }
            start_discovery(server, id.clone(), true)
        }
        "tools/call" => tool_call_request(server, id, params, true, text),
        other => Outcome::Error(McpError::method_not_found(format!(
            "Method not found: {other}; this server supports {MODERN} without a handshake"
        ))),
    }
}

fn legacy_request(
    server: &Arc<Server>,
    id: &Value,
    method: &str,
    params: &Value,
    text: &str,
) -> Outcome {
    match method {
        "initialize" => {
            let mut legacy = server.legacy.lock().unwrap_or_else(PoisonError::into_inner);
            let capabilities = params
                .get("capabilities")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match legacy_initialize(&mut legacy, &server.identity, &capabilities, params) {
                Ok(result) => Outcome::Result(result),
                Err(error) => Outcome::Error(error),
            }
        }
        "ping" => Outcome::Result(json!({})),
        "tools/list" => {
            if !ready(server) {
                return Outcome::Error(not_initialized());
            }
            if params.get("cursor").is_some() {
                return Outcome::Error(McpError::invalid_params("cursor is not supported"));
            }
            start_discovery(server, id.clone(), false)
        }
        "tools/call" => {
            if !ready(server) {
                return Outcome::Error(not_initialized());
            }
            tool_call_request(server, id, params, false, text)
        }
        other => Outcome::Error(McpError::method_not_found(format!(
            "Method not found: {other}"
        ))),
    }
}

/// The shared `tools/call` branch, reached after the envelope check and
/// the modern guard or legacy readiness. A repeated argument refuses
/// the call with the correlated tool failure shape.
fn tool_call_request(
    server: &Arc<Server>,
    id: &Value,
    params: &Value,
    modern: bool,
    text: &str,
) -> Outcome {
    if spawn_arguments_repeat(params, text) {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("acp_spawn");
        tool_failure(
            server,
            id,
            modern,
            "invalid_arguments",
            &format!("{name}: an argument repeats"),
        );
        return Outcome::Deferred;
    }
    start_tool_call(server, id.clone(), params.clone())
}

fn ready(server: &Server) -> bool {
    server
        .legacy
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .state
        == LegacyState::Ready
}

fn not_initialized() -> McpError {
    McpError {
        code: -32000,
        message: "Server not initialized".to_owned(),
        data: None,
    }
}

fn handle_notification(server: &Arc<Server>, method: &str, params: &Value) {
    match method {
        "notifications/initialized" => {
            let mut legacy = server.legacy.lock().unwrap_or_else(PoisonError::into_inner);
            if legacy.state == LegacyState::Initializing {
                legacy.state = LegacyState::Ready;
            }
        }
        "notifications/cancelled" => {
            let Some(request_id) = params.get("requestId") else {
                return;
            };
            if !is_valid_id(request_id) || oversized(request_id) {
                return;
            }
            let stopped = {
                let live = server.live.lock().unwrap_or_else(PoisonError::into_inner);
                server
                    .cancelled
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(request_id.to_string().into());
                live.values()
                    .find(|live| live.mcp_id.as_ref() == Some(request_id))
                    .filter(|live| !live.gate.cancelled.swap(true, Ordering::AcqRel))
                    .map(|live| {
                        let reservation = charge_inflight(server);
                        (Arc::clone(&live.op), Arc::clone(&live.gate), reservation)
                    })
            };
            let Some((op, gate, reservation)) = stopped else {
                return;
            };
            let retired = retire_continuations(server, &op);
            offload_cancel(server, op, gate, reservation, retired);
        }
        _ => {}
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

/// Charges one inflight slot without refusing at the admission bound: a
/// cancellation that already targeted a live worker is admitted past
/// `MAX_INFLIGHT` so no cancel is dropped, and each live worker adds at
/// most one such charge.
fn charge_inflight(server: &Arc<Server>) -> InflightGuard {
    server.inflight.fetch_add(1, Ordering::AcqRel);
    InflightGuard(Arc::clone(server))
}

/// Reserves one inflight slot or refuses with the capacity error.
fn reserve_inflight(server: &Arc<Server>) -> Result<InflightGuard, McpError> {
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
fn spawn_bounded<F>(server: &Arc<Server>, work: F) -> Outcome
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

/// Bounds concurrent tool calls and hands each one its own thread; the
/// thread owns the JSON-RPC reply.
fn start_tool_call(server: &Arc<Server>, id: Value, params: Value) -> Outcome {
    spawn_bounded(server, move |worker| {
        tool_call(&worker, &id, &params);
    })
}

/// Runs `tools/list` on its own thread under the same inflight bound as
/// the tool calls; the thread owns the JSON-RPC reply.
fn start_discovery(server: &Arc<Server>, id: Value, modern: bool) -> Outcome {
    spawn_bounded(server, move |worker| {
        let message = match discovered_tools(&worker) {
            Ok(tools) => json!({
                "jsonrpc": "2.0", "id": id,
                "result": tools_list_result(modern, &tools),
            }),
            Err(error) => error.reply(&id),
        };
        reply(&worker, &message);
    })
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
fn discovered_tools(server: &Arc<Server>) -> Result<Value, McpError> {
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

fn tool_call(server: &Arc<Server>, id: &Value, params: &Value) {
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
fn validate_arguments(tool: &Tool, arguments: &Map<String, Value>) -> Result<(), String> {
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
                .is_some_and(|secs| secs <= crate::daemon::omp_mesh::MAX_WAIT_SECS);
            if !valid {
                return Err(
                    "mesh_send: `waitSeconds` must be an integer between 0 and 1800".to_owned(),
                );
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

/// Whether a client `elicitation` capability declares form mode: an
/// empty object is form-only, a capability naming url mode without form
/// is url-only and cannot answer the form schema this bridge sends.
fn form_elicitation(capability: &Value) -> bool {
    let Some(object) = capability.as_object() else {
        return false;
    };
    if object.is_empty() {
        return true;
    }
    if object.contains_key("url") {
        return object.contains_key("form");
    }
    true
}

fn elicitation_capable(server: &Arc<Server>, params: &Value, modern: bool) -> bool {
    if modern {
        return params
            .get("_meta")
            .and_then(|meta| meta.get(CLIENT_CAPABILITIES))
            .and_then(|caps| caps.get("elicitation"))
            .is_some_and(form_elicitation);
    }
    server
        .legacy
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .elicitation
}

fn tool_error(server: &Arc<Server>, id: &Value, error: &McpError) {
    reply(server, &error.reply(id));
}

fn tool_failure(server: &Arc<Server>, id: &Value, modern: bool, code: &str, message: &str) {
    let value = json!({"code": code, "message": message});
    reply(
        server,
        &json!({"jsonrpc": "2.0", "id": id, "result": envelope(&server.identity, modern, &value, true)}),
    );
}

fn tool_success(server: &Arc<Server>, id: &Value, modern: bool, ok: &Value) {
    reply(
        server,
        &json!({"jsonrpc": "2.0", "id": id, "result": envelope(&server.identity, modern, ok, false)}),
    );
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

fn simple_call(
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

fn agents_result(catalog: &Value) -> Option<Value> {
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

fn retry_call(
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

/// The decision a retry submits. Anything other than a listed choice
/// keeps the non-permissive fallback.
fn retry_decision(
    answers: Option<&Value>,
    choices: &[(String, String)],
    fallback: &Decision,
) -> Decision {
    match answers.and_then(|answers| answers.get("permission")) {
        Some(answer) => decision_from_answer(answer, choices, fallback),
        None => fallback.clone(),
    }
}

fn register_live(server: &Arc<Server>, op: &Arc<Op>, id: &Value) -> (u64, Arc<Gate>) {
    let key = server.next_live.fetch_add(1, Ordering::Relaxed) + 1;
    let gate = Arc::new(Gate::default());
    let cancelled = {
        let mut live = server.live.lock().unwrap_or_else(PoisonError::into_inner);
        let cancelled = server
            .cancelled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id.to_string());
        gate.cancelled.store(cancelled, Ordering::Release);
        live.insert(
            key,
            LiveOp {
                op: Arc::clone(op),
                gate: Arc::clone(&gate),
                mcp_id: Some(id.clone()),
            },
        );
        cancelled
    };
    if cancelled {
        // The cancellation arrived before registration; the reply is
        // lost and the turn stops here.
        stop_turn(server, op, &gate);
    }
    (key, gate)
}

/// Removes the live entry and reports whether the host cancelled the
/// JSON-RPC request; a cancelled call loses its reply.
fn finish_live(server: &Arc<Server>, key: u64) -> bool {
    match server
        .live
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&key)
    {
        Some(live) => live.gate.cancelled.load(Ordering::Acquire),
        None => false,
    }
}

/// Writes the cancel frame under the gate so a decision submitted after
/// this call observes the cancellation.
fn write_cancel(op: &Arc<Op>, gate: &Gate) {
    let _writer = gate.writer.lock().unwrap_or_else(PoisonError::into_inner);
    if let Err(failure) = cancel_frame(|deadline| op.cancel_bounded(deadline)) {
        eprintln!("acporter: cancel frame not delivered: {failure}");
    }
}

/// Writes the cancel frame with half the write budget, then retries once
/// under the original deadline only when the first attempt timed out
/// without touching the socket.
fn cancel_frame<F>(mut write: F) -> Result<(), Failure>
where
    F: FnMut(Instant) -> Result<(), Failure>,
{
    let full = Instant::now() + WRITE;
    match write(full - WRITE / 2) {
        Ok(()) => Ok(()),
        Err(Failure::Io(error)) if error.kind() == io::ErrorKind::TimedOut => write(full),
        Err(failure) => Err(failure),
    }
}

/// Retires every continuation record that would still drive `op`: a
/// stopped request neither keeps live state nor grants a decision after
/// the fact. The removed records are returned so their drops can happen
/// outside the table lock.
fn retire_continuations(server: &Arc<Server>, op: &Arc<Op>) -> Vec<Pending> {
    let mut continuations = server
        .continuations
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let stopped: Vec<String> = continuations
        .pending
        .iter()
        .filter(|(_, pending)| Arc::ptr_eq(&pending.op, op))
        .map(|(state, _)| state.clone())
        .collect();
    let mut retired = Vec::with_capacity(stopped.len());
    for state in stopped {
        if let Some(pending) = continuations.pending.remove(&state) {
            retired.push(pending);
            continuations.consumed.insert(state.into());
        }
    }
    retired
}

struct CancelJob {
    op: Arc<Op>,
    gate: Arc<Gate>,
    reservation: InflightGuard,
    retired: Vec<Pending>,
}

/// Starts the worker that performs the blocking part of every
/// cancellation off the stdin reader: waits for any decision in
/// progress, writes the cancel frame, and drops the retired continuation
/// records, which may hold the last client. The channel is logically
/// bounded by the inflight charge invariant: tool admission stops at
/// `MAX_INFLIGHT`, and each deduplicated live worker adds at most one
/// cancellation charge, so no more than twice that many jobs are ever
/// outstanding.
fn spawn_cancel_worker() -> io::Result<mpsc::Sender<CancelJob>> {
    let (sender, receiver) = mpsc::channel::<CancelJob>();
    thread::Builder::new().spawn(move || {
        for job in receiver {
            let CancelJob {
                op,
                gate,
                reservation,
                retired,
            } = job;
            let _reservation = reservation;
            write_cancel(&op, &gate);
            drop(retired);
        }
    })?;
    Ok(sender)
}

/// Queues one owned cancellation job for the worker. The caller already
/// retired the continuation records and charged the inflight slot, so
/// this never blocks or touches the wire on the stdin reader.
fn offload_cancel(
    server: &Server,
    op: Arc<Op>,
    gate: Arc<Gate>,
    reservation: InflightGuard,
    retired: Vec<Pending>,
) {
    let _ = server.cancel.send(CancelJob {
        op,
        gate,
        reservation,
        retired,
    });
}

/// Cancels the turn on the daemon and retires every continuation record
/// that would still drive it: a stopped request neither keeps live
/// state nor grants a decision after the fact. The cancel frame goes
/// out under the gate, so a decision submitted after this call observes
/// the cancellation.
fn stop_turn(server: &Arc<Server>, op: &Arc<Op>, gate: &Gate) {
    write_cancel(op, gate);
    drop(retire_continuations(server, op));
}

#[allow(clippy::too_many_arguments)]
fn conclude(
    server: &Arc<Server>,
    id: &Value,
    key: u64,
    tool: &'static Tool,
    outcome: Drive,
    context: &CallContext,
    site: &Site,
    client: Arc<Client>,
) {
    let cancelled = finish_live(server, key);
    server
        .cancelled
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&id.to_string());
    if cancelled {
        // The host cancelled this request; it gets no reply and no
        // continuation record survives to grant anything later.
        return;
    }
    match outcome {
        Drive::Ok(value) => {
            if tool.name == "acp_spawn" {
                claim_spawn(server, id, client, &value, site, context.modern);
            } else {
                tool_success(server, id, context.modern, &value);
            }
        }
        Drive::Fault { code, message } => tool_failure(server, id, context.modern, &code, &message),
        Drive::InputRequired(result) => {
            reply(
                server,
                &json!({"jsonrpc": "2.0", "id": id, "result": result}),
            );
        }
    }
}

/// Takes ownership of a spawned session for the host. Provisional
/// ownership is registered before the claim, so a disconnect always
/// sees the handle, and the claim uses the client that carried the
/// turn. A claim that lands after disconnect cleanup closes what it
/// revived and follows the shutdown: the host never sees a session the
/// bridge cannot vouch for.
fn claim_spawn(
    server: &Arc<Server>,
    id: &Value,
    client: Arc<Client>,
    value: &Value,
    site: &Site,
    modern: bool,
) {
    let Some(handle) = value
        .get("handle")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        tool_success(server, id, modern, value);
        return;
    };
    server
        .provisional
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .register(handle.clone(), site.path.clone());
    if let Err(error) = client.claim(&site.text, &handle) {
        close_failed_claim(server, &site.text, &handle, &client);
        tool_failure(server, id, modern, "claim_failed", &error.to_string());
        return;
    }
    if server.disconnected.load(Ordering::Acquire) {
        // Disconnect cleanup ran while the claim was in flight and may
        // have missed this handle; close it here without waiting.
        let _ = client.call(
            Request::Close {
                cwd: site.text.clone(),
                handle,
            },
            client::CALL,
        );
        fail_disconnect(server, 1);
    }
    tool_success(server, id, modern, value);
    // The handle reached the host only when `tool_success` returns; a
    // failed stdout write already handed the record to disconnect cleanup.
    let published = server
        .provisional
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .publish(&handle, Instant::now());
    if published {
        notify_sweeper(server);
    }
}

/// Closes a handle whose claim failed while its record stays
/// registered. The record is removed only when the daemon confirms the
/// close or reports `unknown_handle`; otherwise it is retained under
/// the published cap and retention so a failing cleanup stays bounded.
fn close_failed_claim(server: &Server, workspace: &str, handle: &str, original: &Arc<Client>) {
    let end = Instant::now() + client::CALL;
    if close_claimed(server, workspace, handle, original, end) {
        let _ = server
            .provisional
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(handle);
        return;
    }
    let published = server
        .provisional
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .publish(handle, Instant::now());
    if published {
        notify_sweeper(server);
    }
}

/// One bounded close for a handle whose claim failed. It reuses the
/// original connection while alive, opens a fresh one through
/// `connected_until` otherwise, and allows one reconnect when the close
/// itself loses the connection.
fn close_claimed(
    server: &Server,
    workspace: &str,
    handle: &str,
    original: &Arc<Client>,
    end: Instant,
) -> bool {
    let mut client = if original.is_alive() {
        Arc::clone(original)
    } else {
        let Ok(client) = connected_until(server, end) else {
            return false;
        };
        client
    };
    let mut reconnected = false;
    loop {
        match client.call_bounded(
            Request::Close {
                cwd: workspace.to_owned(),
                handle: handle.to_owned(),
            },
            end,
        ) {
            Ok(_) => return true,
            Err(CallError::Fault { code, .. }) => return code == "unknown_handle",
            Err(CallError::Timeout) => return false,
            Err(CallError::Closed | CallError::Io(_)) => {
                if reconnected || Instant::now() >= end {
                    return false;
                }
                reconnected = true;
                match connected_until(server, end) {
                    Ok(fresh) => client = fresh,
                    Err(_) => return false,
                }
            }
        }
    }
}

enum Drive {
    Ok(Value),
    Fault { code: String, message: String },
    InputRequired(Value),
}

enum PermissionStep {
    Continue,
    InputRequired(Value),
    Terminal(Frame),
    Fault { code: String, message: String },
}

fn drive(
    server: &Arc<Server>,
    op: &Arc<Op>,
    client: &Arc<Client>,
    context: &CallContext,
    tool_name: &'static str,
    arguments: &Map<String, Value>,
    gate: &Gate,
) -> Drive {
    let end = Instant::now() + client::TURN;
    let mut inbox: VecDeque<Frame> = VecDeque::new();
    let mut progress = 0u64;
    loop {
        let frame = match inbox.pop_front() {
            Some(frame) => frame,
            None => {
                let now = Instant::now();
                if now >= end {
                    return Drive::Fault {
                        code: "daemon_timeout".to_owned(),
                        message: TIMEOUT_MESSAGE.to_owned(),
                    };
                }
                match op.next(end - now) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => continue,
                    Err(failure) => {
                        return Drive::Fault {
                            code: daemon_code(&failure),
                            message: daemon_message(&failure),
                        };
                    }
                }
            }
        };
        match frame {
            Frame::Update(update) => {
                progress += 1;
                if !gate.cancelled.load(Ordering::Acquire) {
                    emit_progress(server, context, progress, &update);
                }
            }
            Frame::Permission {
                action,
                request,
                expires_in,
            } => {
                let step = if !context.elicitation {
                    match gate.decide(op, &action, &request.decline()) {
                        Ok(()) => PermissionStep::Continue,
                        Err(failure) => PermissionStep::Fault {
                            code: daemon_code(&failure),
                            message: daemon_message(&failure),
                        },
                    }
                } else if context.modern {
                    let _writer = gate.writer.lock().unwrap_or_else(PoisonError::into_inner);
                    if gate.cancelled.load(Ordering::Acquire) {
                        continue;
                    }
                    input_required(
                        server, op, client, gate, &action, tool_name, arguments, &request,
                        expires_in,
                    )
                } else {
                    legacy_elicitation(server, op, &action, &request, expires_in, &mut inbox, gate)
                };
                match step {
                    PermissionStep::Continue => {}
                    PermissionStep::InputRequired(result) => {
                        return Drive::InputRequired(result);
                    }
                    PermissionStep::Terminal(frame) => return terminal(frame),
                    PermissionStep::Fault { code, message } => {
                        return Drive::Fault { code, message };
                    }
                }
            }
            // A decision acceptance is bookkeeping; a rejection means the
            // daemon no longer holds the action and has declined or will
            // decline at its deadline, so nothing is granted either way.
            // A session frame only announces a spawn; its terminal reply
            // carries the handle.
            Frame::Started { .. }
            | Frame::Accepted(_)
            | Frame::Rejected { .. }
            | Frame::Observation(_) => {}
            Frame::Ok(value) => return Drive::Ok(value),
            Frame::Error { code, message } => return Drive::Fault { code, message },
        }
    }
}

fn terminal(frame: Frame) -> Drive {
    match frame {
        Frame::Ok(value) => Drive::Ok(value),
        Frame::Error { code, message } => Drive::Fault { code, message },
        _ => unreachable!("only terminal frames are passed here"),
    }
}

/// Defers one permission as `input_required`. Without capacity or a
/// request state the permission is declined: a deferred decision is a
/// tracked resource, never an implied grant.
#[allow(clippy::too_many_arguments)]
fn input_required(
    server: &Arc<Server>,
    op: &Arc<Op>,
    client: &Arc<Client>,
    gate: &Gate,
    action: &str,
    tool_name: &'static str,
    arguments: &Map<String, Value>,
    request: &Permission,
    expires_in: Duration,
) -> PermissionStep {
    let fallback = request.decline();
    let Some(state) = random_hex(32) else {
        let _ = op.decide(action, &fallback);
        return PermissionStep::Continue;
    };
    let choices: Vec<(String, String)> = labels(&request.options)
        .into_iter()
        .zip(request.options.iter().map(|option| option.id.clone()))
        .collect();
    {
        let mut continuations = server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if gate.cancelled.load(Ordering::Acquire) {
            return PermissionStep::Continue;
        }
        sweep_expired(&mut continuations, Instant::now());
        if continuations.pending.len() >= PENDING_CAP {
            drop(continuations);
            let _ = op.decide(action, &fallback);
            return PermissionStep::Continue;
        }
        continuations.pending.insert(
            state.clone(),
            Pending {
                op: Arc::clone(op),
                client: Arc::clone(client),
                action: action.to_owned(),
                fingerprint: fingerprint(tool_name, arguments),
                expires: Instant::now() + expires_in,
                choices,
                fallback: fallback.clone(),
            },
        );
        server.continuations_cv.notify_one();
    }
    let mut params = Map::new();
    params.insert(
        "message".to_owned(),
        json!(format!("{}: choose a permission option", request.title)),
    );
    params.insert(
        "requestedSchema".to_owned(),
        requested_schema(&labels(&request.options)),
    );
    PermissionStep::InputRequired(json!({
        "resultType": "input_required",
        "inputRequests": {
            "permission": {"method": "elicitation/create", "params": Value::Object(params)},
        },
        "requestState": state,
    }))
}

/// Asks on the legacy elicitation channel and waits for the answer,
/// watching the operation for a terminal frame so a cancelled turn never
/// blocks on a host that stopped reading.
fn legacy_elicitation(
    server: &Arc<Server>,
    op: &Arc<Op>,
    action: &str,
    request: &Permission,
    expires_in: Duration,
    inbox: &mut VecDeque<Frame>,
    gate: &Gate,
) -> PermissionStep {
    let schema_labels = labels(&request.options);
    let choices: Vec<(String, String)> = schema_labels
        .iter()
        .cloned()
        .zip(request.options.iter().map(|option| option.id.clone()))
        .collect();
    let fallback = request.decline();
    let serial = server.next_elicitation.fetch_add(1, Ordering::Relaxed) + 1;
    let elicitation_id = format!("acporter-{serial}");
    let (sender, receiver) = mpsc::channel::<Value>();
    server
        .elicitations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(elicitation_id.clone(), sender);
    let message = json!({
        "jsonrpc": "2.0",
        "id": elicitation_id,
        "method": "elicitation/create",
        "params": {
            "message": format!("{}: choose a permission option", request.title),
            "requestedSchema": requested_schema(&schema_labels),
        },
    });
    if !emit(server, &message) {
        server
            .elicitations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&elicitation_id);
        fail_disconnect(server, 1);
    }
    enum Waited {
        Decision(Decision),
        Terminal(Frame),
        Lost(Failure),
    }
    let end = Instant::now() + expires_in;
    let waited = loop {
        match receiver.recv_timeout(POLL) {
            Ok(response) => {
                break Waited::Decision(decision_from_response(&response, &choices, &fallback));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break Waited::Decision(fallback.clone()),
        }
        match op.next(Duration::ZERO) {
            Ok(Some(frame @ (Frame::Ok(_) | Frame::Error { .. }))) => {
                break Waited::Terminal(frame);
            }
            Ok(Some(frame)) => inbox.push_back(frame),
            Ok(None) => {}
            Err(failure) => break Waited::Lost(failure),
        }
        if Instant::now() >= end {
            break Waited::Decision(fallback.clone());
        }
    };
    server
        .elicitations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&elicitation_id);
    match waited {
        Waited::Decision(decision) => {
            if let Err(failure) = gate.decide(op, action, &decision) {
                PermissionStep::Fault {
                    code: daemon_code(&failure),
                    message: daemon_message(&failure),
                }
            } else {
                PermissionStep::Continue
            }
        }
        Waited::Terminal(frame) => PermissionStep::Terminal(frame),
        Waited::Lost(failure) => PermissionStep::Fault {
            code: daemon_code(&failure),
            message: daemon_message(&failure),
        },
    }
}

fn requested_schema(labels: &[String]) -> Value {
    json!({
        "type": "object",
        "properties": {
            "choice": {"type": "string", "title": "Permission choice", "enum": labels},
        },
        "required": ["choice"],
    })
}

/// Option labels for the elicitation enum: plain names while they are
/// distinct, disambiguated with kind and position otherwise.
fn labels(options: &[PermissionOption]) -> Vec<String> {
    let distinct = options
        .iter()
        .map(|option| &option.name)
        .collect::<HashSet<_>>()
        .len()
        == options.len();
    options
        .iter()
        .enumerate()
        .map(|(index, option)| {
            if distinct {
                option.name.clone()
            } else {
                format!("{} ({}) #{}", option.name, option.kind, index + 1)
            }
        })
        .collect()
}

/// Maps an elicitation answer to a decision. Anything that is not an
/// explicit accept of a listed choice declines.
fn decision_from_answer(
    answer: &Value,
    choices: &[(String, String)],
    fallback: &Decision,
) -> Decision {
    match answer.get("action").and_then(Value::as_str) {
        Some("accept") => match answer
            .get("content")
            .and_then(|content| content.get("choice"))
            .and_then(Value::as_str)
            .and_then(|choice| choices.iter().find(|(label, _)| label.as_str() == choice))
        {
            Some((_, option_id)) => Decision::Select(option_id.clone()),
            None => fallback.clone(),
        },
        Some("decline") => fallback.clone(),
        Some("cancel") => Decision::Cancel,
        _ => fallback.clone(),
    }
}

fn decision_from_response(
    response: &Value,
    choices: &[(String, String)],
    fallback: &Decision,
) -> Decision {
    match response.get("result") {
        Some(result) if result.is_object() => decision_from_answer(result, choices, fallback),
        _ => fallback.clone(),
    }
}

fn fingerprint(tool: &str, arguments: &Map<String, Value>) -> String {
    serde_json::to_string(&json!({
        "name": tool,
        "arguments": BTreeMap::from_iter(arguments.iter()),
    }))
    .expect("fingerprints are valid JSON")
}

fn progress_text(update: &Value) -> Option<String> {
    match update.get("kind").and_then(Value::as_str)? {
        "thought" => Some(
            update
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        ),
        "tool_call" => {
            let label = update
                .get("title")
                .and_then(Value::as_str)
                .or_else(|| update.get("toolCallId").and_then(Value::as_str))
                .unwrap_or_default();
            Some(match update.get("status").and_then(Value::as_str) {
                Some(status) => format!("{label} {status}"),
                None => label.to_owned(),
            })
        }
        "other" => update
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned),
        _ => None,
    }
}

fn emit_progress(server: &Arc<Server>, context: &CallContext, progress: u64, update: &Value) {
    let Some(token) = &context.progress_token else {
        return;
    };
    let Some(text) = progress_text(update) else {
        return;
    };
    let message = json!({
        "jsonrpc": "2.0",
        "method": "notifications/progress",
        "params": {"progressToken": token, "progress": progress, "message": text},
    });
    if !emit(server, &message) {
        fail_disconnect(server, 1);
    }
}

fn capability_code(capability: client::UnsupportedCapability) -> &'static str {
    match capability {
        client::UnsupportedCapability::SpawnRole => "role_unsupported",
        client::UnsupportedCapability::SpawnAgent => "agent_unsupported",
        client::UnsupportedCapability::Fleets => "fleets_unsupported",
        client::UnsupportedCapability::WorkerControl => "worker_control_unsupported",
        client::UnsupportedCapability::PeerMessaging | client::UnsupportedCapability::FleetMesh => {
            "mesh_unavailable"
        }
    }
}

fn io_code(error: &io::Error) -> &'static str {
    error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<client::UnsupportedCapability>())
        .map_or("daemon_unavailable", |capability| {
            capability_code(*capability)
        })
}

fn daemon_code(failure: &Failure) -> String {
    match failure {
        Failure::Closed => "daemon_unavailable".to_owned(),
        Failure::Io(error) => io_code(error).to_owned(),
    }
}

fn daemon_message(failure: &Failure) -> String {
    match failure {
        Failure::Closed => CLOSED_MESSAGE.to_owned(),
        Failure::Io(error) => error.to_string(),
    }
}

/// The live client, reconnecting after a daemon restart. Nothing in
/// flight is ever resubmitted to the fresh connection.
fn connected(server: &Server) -> Result<Arc<Client>, String> {
    connected_until(server, Instant::now() + client::CALL)
}

/// A concurrent handshake may supply this connection. Waiting for it
/// consumes the same deadline as opening a connection ourselves.
fn connected_until(server: &Server, deadline: Instant) -> Result<Arc<Client>, String> {
    let mut slot = server.client.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        if let Some(client) = slot.client.as_ref().filter(|client| client.is_alive()) {
            return Ok(Arc::clone(client));
        }
        if !slot.connecting {
            slot.connecting = true;
            break;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TIMEOUT_MESSAGE.to_owned());
        }
        slot = server
            .client_cv
            .wait_timeout(slot, remaining)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
    }
    drop(slot);
    let _guard = ConnectGuard {
        slot: &server.client,
        cv: &server.client_cv,
    };
    let client = Arc::new(
        Client::connect_bounded(&server.socket, deadline).map_err(|error| error.to_string())?,
    );
    server
        .client
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .client = Some(Arc::clone(&client));
    Ok(client)
}

struct Output {
    line: String,
    sent: mpsc::Sender<bool>,
}

// A host can keep the pipe open without reading. Only the writer may
// block in stdout, so disconnect cleanup can still finish.
fn stdout_writer() -> Result<mpsc::SyncSender<Output>, io::Error> {
    let (sender, receiver) = mpsc::sync_channel::<Output>(MAX_INFLIGHT + 1);
    thread::Builder::new().spawn(move || {
        for output in receiver {
            let mut out = io::stdout().lock();
            let written = out
                .write_all(output.line.as_bytes())
                .and_then(|()| out.flush())
                .is_ok();
            if output.sent.send(written).is_err() || !written {
                break;
            }
        }
    })?;
    Ok(sender)
}

fn emit(server: &Server, message: &Value) -> bool {
    if server.disconnected.load(Ordering::Acquire) {
        return true;
    }
    let mut line = serde_json::to_string(message).expect("messages are valid JSON");
    line.push('\n');
    let (sent, result) = mpsc::channel();
    server.out.try_send(Output { line, sent }).is_ok()
        && result.recv_timeout(WRITE).unwrap_or(false)
}

fn reply(server: &Server, message: &Value) {
    if !emit(server, message) {
        fail_disconnect(server, 1);
    }
}

/// Tears the bridge down after stdin EOF or a failed stdout write: marks
/// the server disconnected, cancels every live and continuation
/// operation and closes tracked handles the host never named (in-progress
/// claims and unexpired published handles), all inside one `SWEEP` budget,
/// then exits. Handles dropped by eviction, retention, or the cutoff remain
/// subject to the daemon's idle timeout.
fn fail_disconnect(server: &Server, code: i32) -> ! {
    if server.disconnected.swap(true, Ordering::AcqRel) {
        // The first arriving failure performs the cleanup and exits.
        loop {
            thread::park();
        }
    }
    let end = Instant::now() + SWEEP;
    let mut ops: Vec<Arc<Op>> = server
        .live
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .map(|live| Arc::clone(&live.op))
        .collect();
    ops.extend(
        server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .values()
            .map(|pending| Arc::clone(&pending.op)),
    );
    for op in ops {
        let now = Instant::now();
        if now >= end {
            break;
        }
        let _ = op.cancel_bounded(end.min(now + WRITE));
    }
    close_provisional(server, end);
    shutdown_sweeper(server);
    process::exit(code);
}

fn shutdown_sweeper(server: &Server) {
    {
        let mut continuations = server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        continuations.stopped = true;
        server.continuations_cv.notify_all();
    }
    let handle = server
        .sweeper
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some(handle) = handle {
        let _ = handle.join();
    }
}

fn close_provisional(server: &Server, end: Instant) {
    let handles: Vec<(String, PathBuf)> = server
        .provisional
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .drain(Instant::now());
    for (handle, workspace) in handles {
        if Instant::now() >= end {
            break;
        }
        let Ok(client) = connected_until(server, end) else {
            break;
        };
        let _ = client.call_bounded(
            Request::Close {
                cwd: workspace.to_string_lossy().into_owned(),
                handle,
            },
            end,
        );
    }
}

/// Wakes the sweeper after a new provisional deadline is recorded. The
/// continuations lock is taken so a publish racing the sweeper's deadline
/// read cannot lose its wakeup, and only after the provisional lock is
/// released.
fn notify_sweeper(server: &Server) {
    let _guard = server
        .continuations
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    server.continuations_cv.notify_one();
}

/// Retires expired continuation and provisional records while the bridge
/// is idle: parks indefinitely when neither table has a pending deadline
/// and wakes on insertion (including earlier deadlines) or explicit
/// shutdown.
fn spawn_sweeper(server: &Arc<Server>) -> io::Result<()> {
    let handle = thread::Builder::new().spawn({
        let server = Arc::clone(server);
        move || {
            let mut continuations = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if continuations.stopped {
                    return;
                }
                let now = Instant::now();
                sweep_expired(&mut continuations, now);
                let continuation_deadline = continuations
                    .pending
                    .values()
                    .map(|pending| pending.expires)
                    .min();
                // The provisional lock is taken under the continuations
                // lock; publishers release it before taking the
                // continuations lock in `notify_sweeper`, so no cycle
                // exists and no wakeup is lost.
                let provisional_deadline = {
                    let mut provisional = server
                        .provisional
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    provisional.sweep(now)
                };
                let earliest = match (continuation_deadline, provisional_deadline) {
                    (Some(left), Some(right)) => Some(left.min(right)),
                    (left, right) => left.or(right),
                };
                continuations = match earliest {
                    None => server
                        .continuations_cv
                        .wait(continuations)
                        .unwrap_or_else(PoisonError::into_inner),
                    Some(at) => {
                        let wait = at.saturating_duration_since(Instant::now());
                        if wait.is_zero() {
                            continuations
                        } else {
                            server
                                .continuations_cv
                                .wait_timeout(continuations, wait)
                                .unwrap_or_else(PoisonError::into_inner)
                                .0
                        }
                    }
                };
            }
        }
    })?;
    *server
        .sweeper
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(handle);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Cursor, Read as _};
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::net::{UnixListener, UnixStream};

    fn request(method: &str, params: Value) -> Value {
        json!({"jsonrpc": "2.0", "id": "r", "method": method, "params": params})
    }

    fn response(id: Value, result: Value) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "result": result})
    }

    fn option(id: &str, name: &str, kind: &str) -> PermissionOption {
        PermissionOption {
            id: id.to_owned(),
            name: name.to_owned(),
            kind: kind.to_owned(),
        }
    }

    fn permission(options: Vec<PermissionOption>) -> Permission {
        Permission::new("call_2".to_owned(), "Run tests".to_owned(), options)
    }

    fn spawn_tool() -> &'static Tool {
        find_tool("acp_spawn").expect("the spawn tool exists")
    }

    #[test]
    fn the_spawn_description_carries_neither_binding_key() {
        let catalog = json!({
            "agents": [
                {
                    "name": "probe",
                    "description": "De",
                    "eligible": true,
                    "binds": [{
                        "source": "peer",
                        "set": [],
                        "body": "/tmp/injected-body.md",
                        "env": ["PROBE_A", "PROBE_B"]
                    }]
                },
                {"name": "plain", "description": "Plain", "eligible": true, "binds": []}
            ],
            "sources": ["peer"]
        });
        let description = spawn_description(Some(&catalog));
        assert!(description.contains("probe: De"), "{description}");
        assert!(
            !description.contains("body")
                && !description.contains("env")
                && !description.contains("/tmp/injected-body.md")
                && !description.contains("PROBE_A"),
            "{description}"
        );
        assert_eq!(spawn_description(None), SPAWN_BASE);
    }

    #[test]
    fn classification_sorts_the_envelope() {
        let parsed = classify(&request("ping", json!({})));
        let Parsed::Request { id, method, params } = parsed else {
            panic!("a request is classified as a request");
        };
        assert_eq!(id, json!("r"));
        assert_eq!(method, "ping");
        assert_eq!(params, json!({}));

        let Parsed::Notification { method, params } =
            classify(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
        else {
            panic!("a method without id is a notification");
        };
        assert_eq!(method, "notifications/initialized");
        assert_eq!(params, json!({}));

        let Parsed::Response { id, .. } = classify(&response(json!("r"), json!({}))) else {
            panic!("a result is classified as a response");
        };
        assert_eq!(id, json!("r"));

        let Parsed::Response { .. } = classify(&json!(
            {"jsonrpc": "2.0", "id": 7, "error": {"code": -1, "message": "x"}}
        )) else {
            panic!("an error reply is classified as a response");
        };

        for numeric in [json!(-1), json!(0), json!(u64::MAX)] {
            let Parsed::Request { id, .. } =
                classify(&json!({"jsonrpc": "2.0", "id": numeric, "method": "ping"}))
            else {
                panic!("an integral id {numeric} is classified as a request");
            };
            assert_eq!(id, numeric);
        }

        let Parsed::Invalid { id } = classify(&json!({
            "jsonrpc": "2.0",
            "id": "r",
            "result": {},
            "error": {"code": -1, "message": "x"},
        })) else {
            panic!("a response with both result and error is invalid");
        };
        assert_eq!(id, json!("r"));

        for (message, expected_id) in [
            (json!([1]), Value::Null),
            (json!({"method": "ping"}), Value::Null),
            (
                json!({"jsonrpc": "1.0", "id": "r", "method": "ping"}),
                json!("r"),
            ),
            (
                json!({"jsonrpc": "2.0", "id": null, "method": "ping"}),
                Value::Null,
            ),
            (
                json!({"jsonrpc": "2.0", "id": "r", "method": "ping", "params": 5}),
                json!("r"),
            ),
            (
                json!({"jsonrpc": "2.0", "id": true, "method": "ping"}),
                Value::Null,
            ),
            (
                json!({"jsonrpc": "2.0", "id": 1.5, "method": "ping"}),
                Value::Null,
            ),
            (
                json!({"jsonrpc": "2.0", "id": 1.5, "result": {}}),
                Value::Null,
            ),
            (json!({"jsonrpc": "2.0", "id": "r"}), json!("r")),
        ] {
            let Parsed::Invalid { id } = classify(&message) else {
                panic!("{message} is invalid");
            };
            assert_eq!(id, expected_id, "id recovery for {message}");
        }
    }

    #[test]
    fn modern_requests_name_capabilities_and_version() {
        let error = modern_guard(&json!({"_meta": {MODERN_META: MODERN}}))
            .expect_err("capabilities are required");
        assert_eq!(error.code, -32602);
        assert_eq!(
            error.message,
            "_meta.io.modelcontextprotocol/clientCapabilities is required"
        );

        let error = modern_guard(&json!({
            "_meta": {MODERN_META: "1999-01-01", CLIENT_CAPABILITIES: {}}
        }))
        .expect_err("only the supported version passes");
        assert_eq!(error.code, -32022);
        assert_eq!(error.message, "Unsupported protocol version");
        assert_eq!(
            error.data,
            Some(json!({"supported": [MODERN], "requested": "1999-01-01"}))
        );

        modern_guard(&json!({
            "_meta": {MODERN_META: MODERN, CLIENT_CAPABILITIES: {"roots": {}}}
        }))
        .expect("the supported version with capabilities passes");
    }

    #[test]
    fn modern_discovery_and_tools_shapes() {
        let server = test_server();
        let meta = json!({"_meta": {MODERN_META: MODERN, CLIENT_CAPABILITIES: {}}});
        let Outcome::Result(discover) =
            modern_request(&server, &json!("d"), "server/discover", &meta, "")
        else {
            panic!("discovery answers");
        };
        assert_eq!(discover["resultType"], "complete");
        assert_eq!(discover["supportedVersions"], json!([MODERN]));
        assert_eq!(discover["capabilities"]["tools"], json!({}));
        assert_eq!(discover["cacheScope"], "public");
        assert_eq!(discover["ttlMs"], 3_600_000i64);
        assert_eq!(
            discover["_meta"][SERVER_INFO_META],
            json!({"name": "acporter", "version": crate::ipc::BUILD})
        );
        assert_eq!(discover["instructions"], INSTRUCTIONS);

        let tools = tools_list_result(true, &discovered_tools(&server).expect("the listing"));
        assert_eq!(tools["resultType"], "complete");
        assert_eq!(tools["ttlMs"], 3_600_000i64);
        let entries = tools["tools"].as_array().expect("the tools array");
        let names: Vec<&str> = entries
            .iter()
            .map(|tool| tool["name"].as_str().expect("the name"))
            .collect();
        assert_eq!(names, ["acp_spawn", "acp_send", "acp_close", "acp_status"]);
        for tool in entries {
            assert_eq!(tool["inputSchema"]["additionalProperties"], false);
            assert_eq!(tool["inputSchema"]["type"], "object");
        }

        let Outcome::Result(ping) = modern_request(&server, &json!("p"), "ping", &meta, "") else {
            panic!("ping answers");
        };
        assert_eq!(ping, json!({"resultType": "complete"}));

        let Outcome::Error(error) = modern_request(&server, &json!("i"), "initialize", &meta, "")
        else {
            panic!("modern initialize is refused");
        };
        assert_eq!(error.code, -32601);
        assert!(
            error.message.contains(MODERN),
            "the refusal names the supported version: {}",
            error.message
        );

        let Outcome::Error(error) = modern_request(&server, &json!("x"), "nope/method", &meta, "")
        else {
            panic!("unknown methods are refused");
        };
        assert_eq!(error.code, -32601);

        let Outcome::Error(error) = modern_request(
            &server,
            &json!("c"),
            "tools/list",
            &json!({
                "_meta": {MODERN_META: MODERN, CLIENT_CAPABILITIES: {}},
                "cursor": "more",
            }),
            "",
        ) else {
            panic!("cursors are refused");
        };
        assert_eq!(error.code, -32602);
    }

    #[test]
    fn legacy_handshake_table() {
        let mut legacy = Legacy::default();
        let error = legacy_initialize(
            &mut legacy,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": 1}),
        )
        .expect_err("string");
        assert_eq!(error.code, -32602);

        let init = legacy_initialize(
            &mut legacy,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": PROTOCOL}),
        )
        .expect("the first initialize passes");
        assert_eq!(init["protocolVersion"], PROTOCOL);
        assert_eq!(init["capabilities"]["tools"], json!({}));
        assert_eq!(init["serverInfo"]["name"], "acporter");
        assert_eq!(init["instructions"], INSTRUCTIONS);
        assert!(!legacy.elicitation, "no elicitation was negotiated");

        let error = legacy_initialize(
            &mut legacy,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": PROTOCOL}),
        )
        .expect_err("the second initialize fails");
        assert_eq!(error.code, -32600);
        assert_eq!(error.message, "Invalid Request: already initialized");

        let mut eliciting = Legacy::default();
        legacy_initialize(
            &mut eliciting,
            &IDENTITY,
            &json!({"elicitation": {}}),
            &json!({"protocolVersion": PROTOCOL}),
        )
        .expect("the first initialize passes");
        assert!(eliciting.elicitation, "elicitation is negotiated");

        let mut url_only = Legacy::default();
        legacy_initialize(
            &mut url_only,
            &IDENTITY,
            &json!({"elicitation": {"url": {}}}),
            &json!({"protocolVersion": PROTOCOL}),
        )
        .expect("the first initialize passes");
        assert!(
            !url_only.elicitation,
            "url-only capability is not form mode"
        );
    }

    #[test]
    fn legacy_handshake_negotiates_supported_protocol_versions() {
        let mut legacy = Legacy::default();
        let init = legacy_initialize(
            &mut legacy,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": "2025-06-18"}),
        )
        .expect("2025-06-18 is supported");
        assert_eq!(init["protocolVersion"], "2025-06-18");

        let mut latest = Legacy::default();
        let init = legacy_initialize(
            &mut latest,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": PROTOCOL}),
        )
        .expect("2025-11-25 is supported");
        assert_eq!(init["protocolVersion"], PROTOCOL);

        let mut unknown = Legacy::default();
        let init = legacy_initialize(
            &mut unknown,
            &IDENTITY,
            &json!({}),
            &json!({"protocolVersion": "2024-11-05"}),
        )
        .expect("unknown version falls back to latest supported");
        assert_eq!(init["protocolVersion"], PROTOCOL);
    }

    #[test]
    fn legacy_gates_requests_on_the_handshake() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-legacy-gate.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        let Outcome::Error(error) =
            legacy_request(&server, &json!("l"), "tools/list", &json!({}), "")
        else {
            panic!("tools/list is refused before initialize");
        };
        assert_eq!(error.code, -32000);
        assert_eq!(error.message, "Server not initialized");

        let Outcome::Result(_) = legacy_request(&server, &json!("p"), "ping", &json!({}), "")
        else {
            panic!("ping answers at any time");
        };

        legacy_request(
            &server,
            &json!("i"),
            "initialize",
            &json!({"protocolVersion": PROTOCOL}),
            "",
        );
        let Outcome::Error(error) = legacy_request(
            &server,
            &json!("c"),
            "tools/call",
            &json!({
                "name": "acp_status", "arguments": {}
            }),
            "",
        ) else {
            panic!("tools/call waits for notifications/initialized");
        };
        assert_eq!(error.code, -32000);

        handle_notification(&server, "notifications/initialized", &json!({}));
        let Outcome::Error(error) = legacy_request(
            &server,
            &json!("c"),
            "tools/list",
            &json!({"cursor": "more"}),
            "",
        ) else {
            panic!("legacy tools/list refuses a cursor");
        };
        assert_eq!(error.code, -32602);
        assert_eq!(error.message, "cursor is not supported");

        let Outcome::Deferred = legacy_request(&server, &json!("ok"), "tools/list", &json!({}), "")
        else {
            panic!("legacy tools/list without a cursor starts discovery");
        };
        let listed = tools_list_result(false, &discovered_tools(&server).expect("the listing"));
        assert_eq!(
            listed["tools"].as_array().expect("tools").len(),
            TOOLS.len()
        );

        let Outcome::Error(error) =
            legacy_request(&server, &json!("b"), "bogus/method", &json!({}), "")
        else {
            panic!("unknown methods are refused");
        };
        assert_eq!(error.code, -32601);

        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["id"], json!("ok"));
        assert_eq!(
            replies[0]["result"]["tools"]
                .as_array()
                .expect("tools")
                .len(),
            TOOLS.len()
        );
    }

    #[test]
    fn tool_arguments_are_validated() {
        let spawn = spawn_tool();
        let error = validate_arguments(spawn, &Map::new()).expect_err("prompt is required");
        assert_eq!(error, "acp_spawn: `prompt` is required");

        let error = validate_arguments(
            spawn,
            &json!({"source": "", "prompt": "x"})
                .as_object()
                .expect("object")
                .clone(),
        )
        .expect_err("empty source");
        assert_eq!(error, "acp_spawn: `source` must be a non-empty string");

        let error = validate_arguments(
            spawn,
            &json!({"source": 5, "prompt": "x"})
                .as_object()
                .expect("object")
                .clone(),
        )
        .expect_err("numeric source");
        assert_eq!(error, "acp_spawn: `source` must be a non-empty string");

        let error = validate_arguments(
            spawn,
            &json!({"source": "peer", "prompt": "x", "x": 1})
                .as_object()
                .expect("object")
                .clone(),
        )
        .expect_err("unknown key");
        assert_eq!(error, "acp_spawn: unknown argument `x`");

        validate_arguments(
            spawn,
            &json!({"source": "peer", "prompt": "x"})
                .as_object()
                .expect("object")
                .clone(),
        )
        .expect("valid spawn arguments");

        let status = find_tool("acp_status").expect("the status tool exists");
        validate_arguments(status, &Map::new()).expect("status without a handle");
        validate_arguments(
            status,
            &json!({"handle": "ab"}).as_object().expect("object").clone(),
        )
        .expect("status with a handle");
        let error = validate_arguments(
            status,
            &json!({"handle": ""}).as_object().expect("object").clone(),
        )
        .expect_err("empty optional handle");
        assert_eq!(error, "acp_status: `handle` must be a non-empty string");
    }

    #[test]
    fn acp_spawn_requires_source_or_agent_and_refuses_role_with_agent() {
        let spawn = spawn_tool();
        let arguments = |value: Value| value.as_object().expect("object").clone();

        let error = validate_arguments(spawn, &arguments(json!({"prompt": "x"})))
            .expect_err("source or agent is required");
        assert_eq!(error, "acp_spawn: `source` or `agent` is required");

        validate_arguments(spawn, &arguments(json!({"source": "peer", "prompt": "x"})))
            .expect("a source spawn validates");
        validate_arguments(spawn, &arguments(json!({"agent": "review", "prompt": "x"})))
            .expect("an agent spawn validates");
        validate_arguments(
            spawn,
            &arguments(json!({"agent": "review", "source": "peer", "prompt": "x"})),
        )
        .expect("a pinned agent spawn validates");

        let error = validate_arguments(
            spawn,
            &arguments(json!({"agent": "review", "role": "r", "prompt": "x"})),
        )
        .expect_err("role and agent exclude each other");
        assert_eq!(error, "acp_spawn: `role` and `agent` exclude each other");
    }

    #[test]
    fn acp_spawn_refuses_body_and_env_arguments() {
        let spawn = spawn_tool();
        let arguments = |value: Value| value.as_object().expect("object").clone();

        let error = validate_arguments(
            spawn,
            &arguments(json!({"source": "peer", "prompt": "x", "body": "/tmp/probe.md"})),
        )
        .expect_err("a body argument is refused");
        assert_eq!(error, "acp_spawn: unknown argument `body`");

        let error = validate_arguments(
            spawn,
            &arguments(json!({"source": "peer", "prompt": "x", "env": {"A": "b"}})),
        )
        .expect_err("an env argument is refused");
        assert_eq!(error, "acp_spawn: unknown argument `env`");
    }

    /// One catalog agent row with the keys the daemon writes.
    fn catalog_agent(name: &str, description: &str, eligible: bool) -> Value {
        json!({
            "name": name,
            "description": description,
            "disabled": false,
            "readOnly": false,
            "eligible": eligible,
            "binds": [{"source": "peer", "set": [{"id": "role", "value": "z-x"}]}],
        })
    }

    #[test]
    fn spawn_description_lists_eligible_agents_and_sources() {
        let catalog = json!({
            "agents": [
                catalog_agent("probe", "Probes bundles", true),
                catalog_agent("sleeper", "Disabled example.", false),
                catalog_agent("review", "Reviews a change.", true),
            ],
            "sources": ["agy", "peer"],
        });
        assert_eq!(
            spawn_description(Some(&catalog)),
            format!(
                "{SPAWN_BASE}\n\nAgents:\n  probe: Probes bundles\n  \
                 review: Reviews a change.\n\nSources: agy, peer"
            )
        );
    }

    #[test]
    fn spawn_description_without_eligible_agents_keeps_sources() {
        let catalog = json!({
            "agents": [catalog_agent("sleeper", "Disabled example.", false)],
            "sources": ["peer"],
        });
        assert_eq!(
            spawn_description(Some(&catalog)),
            format!("{SPAWN_BASE}\n\nSources: peer")
        );
    }

    #[test]
    fn spawn_description_falls_back_to_the_base() {
        assert_eq!(spawn_description(None), SPAWN_BASE);
    }

    #[test]
    fn spawn_description_keeps_complete_lines_and_counts_the_rest() {
        let lines: Vec<String> = (0..7)
            .map(|index| format!("  agent-{index}: {}", "é".repeat(1024)))
            .collect();
        let agents: Vec<Value> = (0..7)
            .map(|index| catalog_agent(&format!("agent-{index}"), &"é".repeat(1024), true))
            .collect();
        let catalog = json!({"agents": agents, "sources": ["peer"]});
        let description = spawn_description(Some(&catalog));

        // The kept count recomputed from the limit, the way the function
        // drops whole lines from the end.
        let footer = "\nSources: peer";
        let kept = (0..=lines.len())
            .rev()
            .find(|kept| {
                let omission = if *kept == lines.len() {
                    String::new()
                } else {
                    format!("  (+{} agents omitted)\n", lines.len() - kept)
                };
                let mut body = String::new();
                for line in &lines[..*kept] {
                    body.push_str(line);
                    body.push('\n');
                }
                format!("{SPAWN_BASE}\n\nAgents:\n{body}{omission}{footer}")
                    .chars()
                    .count()
                    <= DESCRIPTION_LIMIT
            })
            .expect("the smallest candidate still fits the limit");
        let dropped = lines.len() - kept;

        assert!(
            description.contains(&format!("  (+{dropped} agents omitted)\n")),
            "the exact omission line: {description}"
        );
        assert_eq!(
            description.matches(" agents omitted)").count(),
            1,
            "one omission line: {description}"
        );
        assert!(
            description.chars().count() <= DESCRIPTION_LIMIT,
            "{} characters",
            description.chars().count()
        );
        let listed = description
            .lines()
            .filter(|line| line.starts_with("  agent-"))
            .count();
        assert_eq!(listed, kept, "whole lines only: {description}");
        assert_eq!(kept + dropped, 7, "every agent is listed or counted");
        for line in description
            .lines()
            .filter(|line| line.starts_with("  agent-"))
        {
            let (_, tail) = line.split_once(": ").expect("the separator");
            assert_eq!(tail.chars().count(), 1024, "complete lines only");
        }
    }

    #[test]
    fn spawn_description_keeps_fitting_sources_after_an_oversized_one() {
        let catalog = json!({
            "agents": [catalog_agent("probe", "Probes bundles", true)],
            "sources": ["x".repeat(6_500), "alpha", "beta"],
        });
        assert_eq!(
            spawn_description(Some(&catalog)),
            format!(
                "{SPAWN_BASE}\n\nAgents:\n  (+1 agents omitted)\n\nSources: \
                 alpha, beta (+1 sources omitted)"
            )
        );
    }

    #[test]
    fn spawn_description_trims_sources_without_eligible_agents() {
        let catalog = json!({
            "agents": [catalog_agent("sleeper", "Disabled example.", false)],
            "sources": ["y".repeat(6_500), "a"],
        });
        assert_eq!(
            spawn_description(Some(&catalog)),
            format!("{SPAWN_BASE}\n\nSources: a (+1 sources omitted)")
        );
    }

    #[test]
    fn fleet_flag_parses_the_launch_name() {
        let usage = || (2, help::usage_error("stdio-bridge"));
        assert_eq!(fleet_arg(&[]), Ok(None));
        assert_eq!(
            fleet_arg(&["--fleet".into(), "review".into()]),
            Ok(Some("review".to_owned()))
        );

        assert_eq!(fleet_arg(&["--fleet".into()]), Err(usage()));
        assert_eq!(
            fleet_arg(&["--fleet".into(), "Bad_Name".into()]),
            Err(usage())
        );
        assert_eq!(
            fleet_arg(&["--fleet".into(), "review".into(), "extra".into()]),
            Err(usage())
        );
        assert_eq!(fleet_arg(&["--fleet=review".into()]), Err(usage()));
        assert_eq!(fleet_arg(&["host".into()]), Err(usage()));

        let raw = OsStr::from_bytes(b"\xff").to_owned();
        assert_eq!(fleet_arg(&["--fleet".into(), raw]), Err(usage()));
    }

    #[test]
    fn tools_list_is_never_publicly_cacheable() {
        let server = test_server();
        let tools = discovered_tools(&server).expect("the listing falls back");
        let modern = tools_list_result(true, &tools);
        assert_eq!(modern["resultType"], "complete");
        assert_eq!(modern["cacheScope"], "private");
        assert_eq!(modern["ttlMs"], 3_600_000i64);
        assert_eq!(modern["tools"], tools);
        assert_eq!(tools_list_result(false, &tools), json!({"tools": tools}));
    }

    #[test]
    fn closing_a_provisional_handle_shares_the_handshake_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let server = test_server_at(socket, None);
        server
            .provisional
            .lock()
            .unwrap()
            .register("pending".into(), dir.path().into());
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            thread::sleep(Duration::from_millis(400));
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let hello = json!({"ok": {"revision": ipc::REVISION, "build": "test"}});
            writeln!(stream, "{hello}").unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            line.clear();
            reader.read_line(&mut line).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["op"], "close");
            let _ = reader.read_line(&mut line);
        });
        let start = Instant::now();
        close_provisional(&server, start + Duration::from_millis(700));
        let elapsed = start.elapsed();
        drop(server);
        peer.join().unwrap();
        assert!(elapsed < Duration::from_millis(950), "{elapsed:?}");
    }

    #[test]
    fn a_poisoned_client_slot_still_connects() {
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
            Vec::new(),
        );
        let server = test_server_at(socket, None);
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = server.client.lock().expect("the client slot");
            panic!("poison the client slot");
        }));
        assert!(poisoned.is_err(), "the client slot is poisoned");
        let client = connected_until(&server, Instant::now() + client::CALL)
            .expect("the poisoned slot still opens a connection");
        assert!(client.is_alive(), "the recovered connection is live");
        let slot = server.client.lock().unwrap_or_else(PoisonError::into_inner);
        assert!(slot.client.is_some(), "the slot holds the connection");
        assert!(!slot.connecting, "the connect guard released the slot");
        drop(slot);
        drop(client);
        drop(server);
        drop(dir);
        peer.join().expect("the peer thread");
    }

    #[test]
    fn a_failed_claim_closes_the_handle_and_reports_claim_failed() {
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
            vec![
                Box::new(|frame| {
                    assert_eq!(frame["op"], "claim");
                    assert_eq!(frame["cwd"], json!("/tmp"));
                    assert_eq!(frame["handle"], json!("h-1"));
                    let id = frame["id"].as_u64().expect("the claim id");
                    ipc::error(Some(id), "claim_refused", "the daemon refused the claim")
                }),
                Box::new(|frame| {
                    assert_eq!(frame["op"], "close");
                    assert_eq!(frame["cwd"], json!("/tmp"));
                    assert_eq!(frame["handle"], json!("h-1"));
                    let id = frame["id"].as_u64().expect("the close id");
                    ipc::ok(id, json!({}))
                }),
            ],
        );
        let (server, replies) = capture_server_at(socket, None, Ok(PathBuf::from("/tmp")));
        let client =
            Arc::new(Client::connect(&server.socket, client::CALL).expect("the client connects"));
        let site = Site {
            path: PathBuf::from("/tmp"),
            text: "/tmp".to_owned(),
        };
        claim_spawn(
            &server,
            &json!("c"),
            Arc::clone(&client),
            &json!({"handle": "h-1"}),
            &site,
            true,
        );
        assert!(
            server
                .provisional
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entries
                .is_empty(),
            "the failed claim leaves no provisional entry"
        );
        drop(client);
        drop(server);
        drop(dir);
        let replies = replies.join().expect("the capture thread");
        peer.join().expect("the peer thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["result"]["isError"], json!(true));
        let content = &replies[0]["result"]["structuredContent"];
        assert_eq!(content["code"], json!("claim_failed"));
        assert_eq!(content["message"], json!("the daemon refused the claim"));
    }

    #[test]
    fn a_dropped_claim_reply_closes_the_handle_on_a_fresh_connection_before_the_error_reply() {
        const TIMEOUT: Duration = Duration::from_secs(5);
        fn read_frame(stream: &UnixStream) -> Value {
            let mut line = Vec::new();
            BufReader::new(stream)
                .read_until(b'\n', &mut line)
                .expect("a frame arrives");
            serde_json::from_slice(&line).expect("the frame parses")
        }
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let peer_closed = Arc::clone(&closed);
        let peer = thread::spawn(move || {
            let hello = ipc::hello_reply(ipc::REVISION, false, false, false, false, false);
            {
                let (mut stream, _) = listener.accept().expect("the first connection");
                stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                stream.set_write_timeout(Some(TIMEOUT)).unwrap();
                assert_eq!(read_frame(&stream)["op"], "hello");
                stream.write_all(hello.as_bytes()).unwrap();
                let claim = read_frame(&stream);
                assert_eq!(claim["op"], "claim");
                assert_eq!(claim["cwd"], json!("/tmp"));
                assert_eq!(claim["handle"], json!("h-drop"));
            }
            let (mut stream, _) = listener.accept().expect("the second connection");
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            assert_eq!(read_frame(&stream)["op"], "hello");
            stream.write_all(hello.as_bytes()).unwrap();
            let close = read_frame(&stream);
            assert_eq!(close["op"], "close");
            assert_eq!(close["cwd"], json!("/tmp"));
            assert_eq!(close["handle"], json!("h-drop"));
            let id = close["id"].as_u64().expect("the close id");
            peer_closed.store(true, Ordering::Release);
            stream.write_all(ipc::ok(id, json!({})).as_bytes()).unwrap();
            let mut junk = [0u8; 1024];
            loop {
                match (&stream).read(&mut junk) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        let (server, replies) = capture_server_at(socket, None, Ok(PathBuf::from("/tmp")));
        let client =
            Arc::new(Client::connect(&server.socket, client::CALL).expect("the client connects"));
        let site = Site {
            path: PathBuf::from("/tmp"),
            text: "/tmp".to_owned(),
        };
        claim_spawn(
            &server,
            &json!("c"),
            Arc::clone(&client),
            &json!({"handle": "h-drop"}),
            &site,
            true,
        );
        assert!(
            closed.load(Ordering::Acquire),
            "the close reached the fresh connection before the error reply"
        );
        assert!(
            server
                .provisional
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entries
                .is_empty(),
            "the confirmed close removes the provisional entry"
        );
        drop(client);
        drop(server);
        drop(dir);
        let replies = replies.join().expect("the capture thread");
        peer.join().expect("the peer thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["result"]["isError"], json!(true));
        let content = &replies[0]["result"]["structuredContent"];
        assert_eq!(content["code"], json!("claim_failed"));
    }

    #[test]
    fn provisional_capacity_and_retention_drop_records_without_closing_handles() {
        let base = Instant::now();
        let mut provisional = Provisional::default();

        // Positive control: an in-progress claim has no published
        // deadline and is not evicted by the published cap.
        provisional.register("active".into(), PathBuf::from("/tmp/active"));
        assert_eq!(provisional.sweep(base), None);

        for index in 0..PROVISIONAL_CAP {
            let handle = format!("h-{index}");
            provisional.register(handle.clone(), PathBuf::from("/tmp"));
            assert!(provisional.publish(&handle, base + Duration::from_millis(index as u64)));
        }
        assert_eq!(provisional.order.len(), PROVISIONAL_CAP);
        assert!(
            provisional.entries.contains_key("h-0"),
            "the oldest published handle stays under the cap"
        );
        assert_eq!(
            provisional.sweep(base + Duration::from_secs(1)),
            Some(base + PROVISIONAL_TTL)
        );

        // One more publication evicts the oldest published record and
        // leaves the in-progress claim untouched.
        let published_at = base + Duration::from_secs(1);
        provisional.register("h-new".into(), PathBuf::from("/tmp"));
        assert!(provisional.publish("h-new", published_at));
        assert_eq!(provisional.order.len(), PROVISIONAL_CAP);
        assert!(!provisional.entries.contains_key("h-0"));
        assert!(provisional.entries.contains_key("h-1"));
        assert!(provisional.entries.contains_key("h-new"));
        assert!(provisional.entries.contains_key("active"));

        // Host adoption removes the published record before expiry.
        let mut adopted = Provisional::default();
        adopted.register("h-host".into(), PathBuf::from("/tmp"));
        assert!(adopted.publish("h-host", base));
        assert!(adopted.remove("h-host").is_some());
        assert!(adopted.entries.is_empty());
        assert!(adopted.order.is_empty());

        // Positive control just before retention: the oldest record is
        // held; at its deadline only the published record expires.
        let first_deadline = base + Duration::from_millis(1) + PROVISIONAL_TTL;
        assert_eq!(
            provisional.sweep(first_deadline - Duration::from_nanos(1)),
            Some(first_deadline)
        );
        assert!(provisional.entries.contains_key("h-1"));
        assert_eq!(
            provisional.sweep(first_deadline),
            Some(base + Duration::from_millis(2) + PROVISIONAL_TTL)
        );
        assert!(!provisional.entries.contains_key("h-1"));
        assert!(provisional.entries.contains_key("active"));

        let new_deadline = published_at + PROVISIONAL_TTL;
        assert_eq!(
            provisional.sweep(new_deadline - Duration::from_nanos(1)),
            Some(new_deadline)
        );
        assert!(provisional.entries.contains_key("h-new"));
        assert_eq!(provisional.sweep(new_deadline), None);
        assert!(!provisional.entries.contains_key("h-new"));
        assert!(provisional.entries.contains_key("active"));

        // Shutdown drains in-progress claims and unexpired published
        // records, but drops an expired published handle without closing.
        let mut closing = Provisional::default();
        let later = base + 2 * PROVISIONAL_TTL;
        closing.register("active".into(), PathBuf::from("/tmp/active"));
        closing.register("stale".into(), PathBuf::from("/tmp/stale"));
        assert!(closing.publish("stale", base));
        closing.register("live".into(), PathBuf::from("/tmp/live"));
        assert!(closing.publish("live", later));
        let drained = closing.drain(later + Duration::from_secs(1));
        assert!(!drained.iter().any(|(handle, _)| handle == "stale"));
        assert!(drained.iter().any(|(handle, _)| handle == "live"));
        assert!(drained.iter().any(|(handle, _)| handle == "active"));
        assert!(closing.entries.is_empty());
    }

    #[test]
    fn a_catalog_fault_keeps_the_bare_bridge_base_tools() {
        let (socket, dir, peer) = faulting_peer();
        let server = test_server_at(socket, None);
        let tools = discovered_tools(&server).expect("the fault keeps the base listing");
        let entries = tools.as_array().expect("the tools array");
        let names: Vec<&str> = entries
            .iter()
            .map(|tool| tool["name"].as_str().expect("the name"))
            .collect();
        assert_eq!(names, ["acp_spawn", "acp_send", "acp_close", "acp_status"]);
        let spawn = entries
            .iter()
            .find(|tool| tool["name"] == "acp_spawn")
            .expect("the spawn tool");
        assert_eq!(spawn["description"], json!(SPAWN_BASE));
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn a_catalog_backed_list_carries_the_read_only_agents_tool() {
        let listed = tools_with_spawn("d", true);
        let names: Vec<&str> = listed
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
        let agents = listed
            .as_array()
            .expect("the tools array")
            .last()
            .expect("the agents tool");
        assert_eq!(agents["annotations"], json!({"readOnlyHint": true}));
        assert_eq!(agents["inputSchema"]["properties"], json!({}));
        assert_eq!(agents["inputSchema"]["required"], json!([]));
        assert_eq!(agents["inputSchema"]["additionalProperties"], false);

        let listed = tools_with_spawn("d", false);
        let names: Vec<&str> = listed
            .as_array()
            .expect("the tools array")
            .iter()
            .map(|tool| tool["name"].as_str().expect("the name"))
            .collect();
        assert_eq!(names, ["acp_spawn", "acp_send", "acp_close", "acp_status"]);

        let catalog = json!({
            "agents": [catalog_agent("probe", "Probes bundles", true)],
            "sources": ["peer"],
        });
        let (socket, dir, peer) = agents_peer(None, move |id| crate::ipc::ok(id, catalog));
        let server = test_server_at(socket, None);
        let listed = discovered_tools(&server).expect("the catalog-backed listing");
        let names: Vec<&str> = listed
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
        drop((server, dir));
        peer.join().expect("the peer thread");

        let listed = discovered_tools(&test_server()).expect("the fallback listing");
        let names: Vec<&str> = listed
            .as_array()
            .expect("the tools array")
            .iter()
            .map(|tool| tool["name"].as_str().expect("the name"))
            .collect();
        assert_eq!(names, ["acp_spawn", "acp_send", "acp_close", "acp_status"]);
    }

    #[test]
    fn acp_agents_asks_the_daemon_for_the_bridge_fleet() {
        let catalog = json!({"agents": [], "sources": []});
        let (socket, dir, peer) =
            agents_peer(Some("review"), move |id| crate::ipc::ok(id, catalog));
        let server = test_server_at(socket, Some("review".to_owned()));
        tool_call(
            &server,
            &json!("f"),
            &json!({"name": "acp_agents", "arguments": {}}),
        );
        drop((server, dir));
        peer.join().expect("the peer thread");

        let (socket, dir, peer) = agents_peer(None, |id| {
            crate::ipc::ok(id, json!({"agents": [], "sources": []}))
        });
        let server = test_server_at(socket, None);
        tool_call(
            &server,
            &json!("u"),
            &json!({"name": "acp_agents", "arguments": {}}),
        );
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn agents_result_keeps_binding_keys_out_and_ranks_states() {
        let catalog = json!({
            "agents": [
                {
                    "name": "alpha",
                    "description": "First.",
                    "disabled": true,
                    "readOnly": false,
                    "eligible": true,
                    "binds": [{
                        "source": "codex",
                        "set": [{"id": "role", "value": "v"}],
                        "body": "/tmp/alpha-body.md",
                        "env": ["ALPHA_ENV"],
                    }],
                },
                {"name": "beta", "description": "Second.", "eligible": false},
                {"name": "gamma", "description": "Third.", "readOnly": true},
                {"name": "delta", "description": "Fourth."},
            ],
            "sources": ["peer", "codex"],
        });
        let result = agents_result(&catalog).expect("the catalog projects");
        assert_eq!(
            result,
            json!({
                "agents": [
                    {
                        "name": "alpha",
                        "description": "First.",
                        "state": "disabled",
                        "readOnly": false,
                        "bindings": ["codex"],
                    },
                    {
                        "name": "beta",
                        "description": "Second.",
                        "state": "unavailable",
                        "readOnly": null,
                        "bindings": [],
                    },
                    {
                        "name": "gamma",
                        "description": "Third.",
                        "state": "read-only",
                        "readOnly": true,
                        "bindings": [],
                    },
                    {
                        "name": "delta",
                        "description": "Fourth.",
                        "state": "enabled",
                        "readOnly": null,
                        "bindings": [],
                    },
                ],
                "sources": ["peer", "codex"],
            })
        );
        let text = serde_json::to_string(&result).expect("the result is valid JSON");
        for key in ["set", "body", "env", "value", "binds", "eligible"] {
            assert!(!text.contains(key), "`{key}` leaked: {text}");
        }

        assert!(agents_result(&json!({"agents": "not-an-array"})).is_none());
        assert!(agents_result(&json!({"agents": [], "sources": "not-an-array"})).is_none());
        assert!(agents_result(&json!({"sources": ["peer"]})).is_none());
    }

    #[test]
    fn agents_result_copies_typed_scalars_only() {
        let catalog = json!({
            "agents": [{
                "name": {"z-mark": "m1"},
                "description": {"z-mark": "m2"},
                "readOnly": {"z-mark": "m3"},
                "state": "z-state",
                "eligible": false,
            }],
            "sources": ["peer", {"z-mark": "m4"}, 7],
        });
        let result = agents_result(&catalog).expect("the catalog projects");
        assert_eq!(
            result,
            json!({
                "agents": [{
                    "name": null,
                    "description": null,
                    "state": "unavailable",
                    "readOnly": null,
                    "bindings": [],
                }],
                "sources": ["peer"],
            })
        );
        let text = serde_json::to_string(&result).expect("the result is valid JSON");
        for marker in ["z-mark", "m1", "m2", "m3", "m4", "z-state"] {
            assert!(!text.contains(marker), "`{marker}` leaked: {text}");
        }
    }

    #[test]
    fn agents_result_keeps_string_binding_sources_only() {
        let catalog = json!({
            "agents": [{
                "name": "alpha",
                "description": "First.",
                "binds": [
                    {"source": "peer"},
                    {"source": {"z-mark": "m"}},
                    {"body": "/tmp/alpha-body.md"},
                ],
            }],
            "sources": ["peer"],
        });
        let result = agents_result(&catalog).expect("the catalog projects");
        assert_eq!(
            result,
            json!({
                "agents": [{
                    "name": "alpha",
                    "description": "First.",
                    "state": "enabled",
                    "readOnly": null,
                    "bindings": ["peer"],
                }],
                "sources": ["peer"],
            })
        );
        let text = serde_json::to_string(&result).expect("the result is valid JSON");
        for marker in ["z-mark", "body", "/tmp"] {
            assert!(!text.contains(marker), "`{marker}` leaked: {text}");
        }
    }

    #[test]
    fn acp_agents_takes_no_arguments() {
        let agents = find_tool("acp_agents").expect("the agents tool exists");
        validate_arguments(agents, &Map::new()).expect("the catalog tool takes no arguments");
        let error = validate_arguments(
            agents,
            &json!({"source": "peer"})
                .as_object()
                .expect("object")
                .clone(),
        )
        .expect_err("any argument is unknown");
        assert_eq!(error, "acp_agents: unknown argument `source`");
    }

    #[test]
    fn acp_agents_survives_a_daemon_fault() {
        let (socket, dir, peer) = agents_peer(None, |id| {
            crate::ipc::error(Some(id), "unknown_fleet", "the fleet ghost is unknown")
        });
        let server = test_server_at(socket, None);
        // `Server` writes to stdout, so the fault reply shape is asserted
        // by the bridge scenario with the ghost fleet.
        tool_call(
            &server,
            &json!("x"),
            &json!({"name": "acp_agents", "arguments": {}}),
        );
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn mesh_tools_fail_locally_without_a_workspace() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-missing-workspace.sock"),
            Some("review".to_owned()),
            Err("cannot read the working directory: gone".to_owned()),
        );
        tool_call(
            &server,
            &json!("p"),
            &json!({"name": "mesh_peers", "arguments": {}}),
        );
        tool_call(
            &server,
            &json!("s"),
            &json!({
                "name": "mesh_send",
                "arguments": {"peer": "p-1", "prompt": "hi"},
            }),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 2);
        for reply in &replies {
            assert_eq!(reply["result"]["isError"], json!(true));
            let content = &reply["result"]["structuredContent"];
            assert_eq!(content["code"], json!("invalid_workspace"));
            assert_eq!(
                content["message"],
                json!("cannot read the working directory: gone")
            );
        }
    }

    #[test]
    fn non_utf8_mesh_workspace_rejects_mesh_tools() {
        let raw = PathBuf::from(OsStr::from_bytes(b"/tmp/acporter-\xff-workspace"));
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-invalid-utf8.sock"),
            Some("review".to_owned()),
            Ok(raw),
        );
        tool_call(
            &server,
            &json!("p"),
            &json!({"name": "mesh_peers", "arguments": {}}),
        );
        tool_call(
            &server,
            &json!("s"),
            &json!({
                "name": "mesh_send",
                "arguments": {"peer": "p-1", "prompt": "hi"},
            }),
        );
        tool_call(
            &server,
            &json!("spawn"),
            &json!({
                "name": "acp_spawn",
                "arguments": {"source": "codex", "prompt": "hi"},
            }),
        );
        tool_call(
            &server,
            &json!("send"),
            &json!({
                "name": "acp_send",
                "arguments": {"handle": "h-1", "prompt": "hi"},
            }),
        );
        tool_call(
            &server,
            &json!("close"),
            &json!({
                "name": "acp_close",
                "arguments": {"handle": "h-1"},
            }),
        );
        tool_call(
            &server,
            &json!("status"),
            &json!({"name": "acp_status", "arguments": {}}),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 6);
        for reply in &replies {
            assert_eq!(reply["result"]["isError"], json!(true));
            let content = &reply["result"]["structuredContent"];
            assert_eq!(content["code"], json!("invalid_workspace"));
            assert_eq!(
                content["message"],
                json!("the working directory is not valid UTF-8")
            );
        }
    }

    #[test]
    fn mesh_tools_report_a_daemon_outage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("absent.sock");
        let (server, replies) =
            capture_server_at(socket, Some("review".to_owned()), Ok(PathBuf::from("/tmp")));
        tool_call(
            &server,
            &json!("p"),
            &json!({"name": "mesh_peers", "arguments": {}}),
        );
        tool_call(
            &server,
            &json!("s"),
            &json!({
                "name": "mesh_send",
                "arguments": {"peer": "p-1", "prompt": "hi"},
            }),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 2);
        for reply in &replies {
            assert_eq!(reply["result"]["isError"], json!(true));
            assert_eq!(
                reply["result"]["structuredContent"]["code"],
                json!("daemon_unavailable")
            );
        }
        drop(dir);
    }

    #[test]
    fn mesh_send_accepts_null_wait_and_flags_outcomes() {
        let schema = mesh_send_tool_entry();
        assert_eq!(
            schema["inputSchema"]["properties"]["waitSeconds"]["type"],
            json!(["integer", "null"])
        );
        let mesh_send = find_tool("mesh_send").expect("the mesh send tool exists");
        let arguments = |value: Value| value.as_object().expect("object").clone();
        validate_arguments(
            mesh_send,
            &arguments(json!({"peer": "p", "prompt": "hi", "waitSeconds": null})),
        )
        .expect("explicit null is omitted");
        validate_arguments(
            mesh_send,
            &arguments(json!({"peer": "p", "prompt": "hi", "waitSeconds": 0})),
        )
        .expect("the zero limit validates");
        validate_arguments(
            mesh_send,
            &arguments(json!({"peer": "p", "prompt": "hi", "waitSeconds": 1800})),
        )
        .expect("the upper limit validates");
        for bad in [json!(-1), json!(1801), json!("5"), json!(true)] {
            validate_arguments(
                mesh_send,
                &arguments(json!({"peer": "p", "prompt": "hi", "waitSeconds": bad})),
            )
            .expect_err("out of range or non-integer waits fail");
        }

        let cases = [
            (
                json!({"peer": "p-1", "prompt": "hi", "waitSeconds": null}),
                None,
                json!({"outcome": "replied", "reply": "ok", "truncated": false}),
                false,
            ),
            (
                json!({"peer": "p-2", "prompt": "hi", "waitSeconds": 0}),
                Some(0),
                json!({"outcome": "no_reply", "reason": "admitted"}),
                false,
            ),
            (
                json!({"peer": "p-3", "prompt": "hi"}),
                None,
                json!({"outcome": "rejected", "reason": "forbidden", "detail": "no"}),
                true,
            ),
            (
                json!({"peer": "p-4", "prompt": "hi"}),
                None,
                json!({"outcome": "unconfirmed", "reason": "closed", "warning": "w"}),
                true,
            ),
            (
                json!({"peer": "p-5", "prompt": "hi"}),
                None,
                json!({}),
                true,
            ),
            (
                json!({"peer": "p-6", "prompt": "hi"}),
                None,
                json!({"outcome": 5}),
                true,
            ),
            (
                json!({"peer": "p-7", "prompt": "hi"}),
                None,
                json!({"outcome": "future_kind"}),
                true,
            ),
        ];
        let mut answers: Vec<Box<dyn FnOnce(Value) -> String + Send>> = Vec::new();
        for (_, wait, outcome, _) in &cases {
            let outcome = outcome.clone();
            let wait = *wait;
            answers.push(Box::new(move |frame| {
                assert_eq!(frame["op"], "peer-send");
                match wait {
                    Some(secs) => assert_eq!(frame["waitSeconds"], json!(secs)),
                    None => assert!(
                        frame.get("waitSeconds").is_none(),
                        "an omitted wait is not on the wire: {frame}"
                    ),
                }
                crate::ipc::ok(frame["id"].as_u64().expect("id"), outcome)
            }));
        }
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_capabilities(
                ipc::REVISION,
                false,
                false,
                false,
                false,
                false,
                false,
                true,
            ),
            answers,
        );
        let (server, replies) = capture_server_at(socket, None, Ok(PathBuf::from("/tmp")));
        for (index, (arguments, _, _, _)) in cases.iter().enumerate() {
            tool_call(
                &server,
                &json!(index),
                &json!({"name": "mesh_send", "arguments": arguments}),
            );
        }
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), cases.len());
        for (reply, (_, _, outcome, is_error)) in replies.iter().zip(&cases) {
            assert_eq!(reply["result"]["isError"], json!(*is_error), "{reply}");
            assert_eq!(
                reply["result"]["structuredContent"], *outcome,
                "the returned value is preserved: {reply}"
            );
        }
        drop(dir);
        peer.join().expect("the peer thread");
    }

    #[test]
    fn discovery_follows_live_catalog_peer_messaging() {
        let enabled = json!({
            "agents": [],
            "sources": [],
            "peerMessaging": true,
            "mesh": true,
            "meshScope": "subtree",
        });
        let disabled = json!({"agents": [], "sources": []});
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_fleet_mesh(
                ipc::REVISION,
                false,
                false,
                true,
                true,
                false,
                false,
                false,
                true,
            ),
            vec![
                Box::new(move |frame| {
                    assert_eq!(frame["op"], "agents");
                    assert_eq!(frame["fleet"], json!("review"));
                    crate::ipc::ok(frame["id"].as_u64().expect("id"), enabled)
                }),
                Box::new(move |frame| {
                    assert_eq!(frame["op"], "agents");
                    assert_eq!(frame["fleet"], json!("review"));
                    crate::ipc::ok(frame["id"].as_u64().expect("id"), disabled)
                }),
            ],
        );
        let server = test_server_at(socket, Some("review".to_owned()));
        let listed = discovered_tools(&server).expect("the enabled listing");
        let entries = listed.as_array().expect("the tools array");
        let names: Vec<&str> = entries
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
                "acp_agents",
                "mesh_peers",
                "mesh_send"
            ]
        );
        for name in ["mesh_peers", "mesh_send"] {
            let tool = entries
                .iter()
                .find(|tool| tool["name"] == name)
                .expect("the mesh tool");
            assert!(
                tool["description"]
                    .as_str()
                    .expect("the description")
                    .contains("the current workspace and its subdirectories"),
                "{tool}"
            );
        }
        let listed = discovered_tools(&server).expect("the disabled listing");
        let names: Vec<&str> = listed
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
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn legacy_unscoped_discovery_falls_back_to_hello_peer_messaging() {
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_capabilities(
                ipc::REVISION,
                false,
                false,
                true,
                false,
                false,
                false,
                true,
            ),
            vec![
                Box::new(|frame| {
                    assert_eq!(frame["op"], "agents");
                    assert!(frame.get("fleet").is_none());
                    crate::ipc::ok(
                        frame["id"].as_u64().expect("id"),
                        json!({"agents": [], "sources": []}),
                    )
                }),
                Box::new(|frame| {
                    assert_eq!(frame["op"], "agents");
                    assert!(frame.get("fleet").is_none());
                    crate::ipc::ok(
                        frame["id"].as_u64().expect("id"),
                        json!({"agents": [], "sources": [], "peerMessaging": false}),
                    )
                }),
                Box::new(|frame| {
                    assert_eq!(frame["op"], "agents");
                    assert!(frame.get("fleet").is_none());
                    crate::ipc::ok(
                        frame["id"].as_u64().expect("id"),
                        json!({"agents": [], "sources": [], "peerMessaging": "true"}),
                    )
                }),
            ],
        );
        let server = test_server_at(socket, None);
        fn tool_names(tools: &Value) -> Vec<&str> {
            tools
                .as_array()
                .expect("the tools array")
                .iter()
                .map(|tool| tool["name"].as_str().expect("the name"))
                .collect()
        }
        let listed = discovered_tools(&server).expect("the legacy fallback listing");
        assert_eq!(
            tool_names(&listed),
            [
                "acp_spawn",
                "acp_send",
                "acp_close",
                "acp_status",
                "acp_agents",
                "mesh_peers",
                "mesh_send"
            ]
        );
        for listed in [
            discovered_tools(&server).expect("the explicit false listing"),
            discovered_tools(&server).expect("the malformed listing"),
        ] {
            assert_eq!(
                tool_names(&listed),
                [
                    "acp_spawn",
                    "acp_send",
                    "acp_close",
                    "acp_status",
                    "acp_agents"
                ]
            );
        }
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn legacy_hello_without_wire_capabilities_never_exposes_mesh_tools() {
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_capabilities(
                ipc::REVISION,
                false,
                false,
                true,
                false,
                false,
                false,
                false,
            ),
            vec![Box::new(|frame| {
                assert_eq!(frame["op"], "agents");
                assert!(frame.get("fleet").is_none());
                crate::ipc::ok(
                    frame["id"].as_u64().expect("id"),
                    json!({"agents": [], "sources": [], "peerMessaging": true}),
                )
            })],
        );
        let server = test_server_at(socket, None);
        let listed = discovered_tools(&server).expect("the listing");
        let names: Vec<&str> = listed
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
        drop((server, dir));
        peer.join().expect("the peer thread");
    }

    #[test]
    fn legacy_hello_capability_refusals_map_to_mcp_codes() {
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
            vec![],
        );
        let (server, replies) =
            capture_server_at(socket, Some("review".to_owned()), Ok(PathBuf::from("/tmp")));
        let calls = [
            (
                json!({
                    "name": "acp_spawn",
                    "arguments": {"source": "peer", "role": "r", "prompt": "hi"},
                }),
                "role_unsupported",
                "the connected daemon does not support role selection; upgrade the daemon to spawn with a role",
            ),
            (
                json!({
                    "name": "acp_spawn",
                    "arguments": {"agent": "review", "prompt": "hi"},
                }),
                "agent_unsupported",
                "the connected daemon does not support the agent catalog; upgrade the daemon to use agents",
            ),
            (
                json!({
                    "name": "acp_spawn",
                    "arguments": {"source": "peer", "prompt": "hi"},
                }),
                "fleets_unsupported",
                "the connected daemon does not support fleets; upgrade the daemon to use --fleet",
            ),
            (
                json!({"name": "mesh_peers", "arguments": {}}),
                "mesh_unavailable",
                "the connected daemon does not support peer messaging; enable [backends.omp-mesh] or upgrade the daemon",
            ),
            (
                json!({
                    "name": "mesh_send",
                    "arguments": {"peer": "p-1", "prompt": "hi"},
                }),
                "mesh_unavailable",
                "the connected daemon does not support peer messaging; enable [backends.omp-mesh] or upgrade the daemon",
            ),
        ];
        for (index, (params, _, _)) in calls.iter().enumerate() {
            tool_call(&server, &json!(index), params);
        }
        simple_call(
            &server,
            &json!("worker"),
            false,
            Request::Interrupt {
                cwd: Some("/tmp".to_owned()),
                worker: 7,
            },
            None,
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), calls.len() + 1);
        for (reply, (params, code, message)) in replies.iter().zip(calls) {
            assert_eq!(
                reply["result"]["isError"],
                json!(true),
                "{params} -> {reply}"
            );
            let content = &reply["result"]["structuredContent"];
            assert_eq!(content["code"], json!(code), "{params} -> {reply}");
            assert_eq!(content["message"], json!(message), "{params} -> {reply}");
        }
        let worker = replies.last().expect("the worker refusal");
        assert_eq!(worker["result"]["isError"], json!(true), "{worker}");
        let content = &worker["result"]["structuredContent"];
        assert_eq!(
            content["code"],
            json!("worker_control_unsupported"),
            "{worker}"
        );
        assert_eq!(
            content["message"],
            json!(
                "the connected daemon does not support worker control; upgrade the daemon to control workers"
            ),
            "{worker}"
        );
        drop(dir);
        peer.join().expect("the peer thread");

        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_capabilities(
                ipc::REVISION,
                false,
                false,
                false,
                false,
                false,
                false,
                true,
            ),
            vec![],
        );
        let (server, replies) =
            capture_server_at(socket, Some("review".to_owned()), Ok(PathBuf::from("/tmp")));
        tool_call(
            &server,
            &json!("f"),
            &json!({"name": "mesh_peers", "arguments": {}}),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["result"]["isError"], json!(true));
        let content = &replies[0]["result"]["structuredContent"];
        assert_eq!(content["code"], json!("mesh_unavailable"));
        assert_eq!(
            content["message"],
            json!(
                "the connected daemon does not support fleet-scoped mesh peer operations; upgrade the daemon to use --fleet with mesh"
            )
        );
        drop(dir);
        peer.join().expect("the peer thread");
    }

    #[test]
    fn non_mesh_fleet_hides_and_refuses_mesh_tools() {
        let catalog = json!({"agents": [], "sources": [], "peerMessaging": true});
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply_fleet_mesh(
                ipc::REVISION,
                false,
                false,
                true,
                true,
                false,
                false,
                true,
                true,
            ),
            vec![
                Box::new(move |frame| {
                    assert_eq!(frame["op"], "agents");
                    assert_eq!(frame["fleet"], json!("review"));
                    crate::ipc::ok(frame["id"].as_u64().expect("id"), catalog)
                }),
                Box::new(|frame| {
                    assert_eq!(frame["op"], "peers");
                    assert_eq!(frame["fleet"], json!("review"));
                    assert_eq!(frame["cwd"], json!("/tmp"));
                    crate::ipc::error(
                        frame["id"].as_u64(),
                        "mesh_forbidden",
                        "mesh tools are unavailable on this fleet",
                    )
                }),
                Box::new(|frame| {
                    assert_eq!(frame["op"], "peer-send");
                    assert_eq!(frame["fleet"], json!("review"));
                    assert_eq!(frame["cwd"], json!("/tmp"));
                    assert_eq!(frame["peer"], json!("p-1"));
                    assert_eq!(frame["prompt"], json!("hi"));
                    crate::ipc::error(
                        frame["id"].as_u64(),
                        "mesh_forbidden",
                        "mesh tools are unavailable on this fleet",
                    )
                }),
            ],
        );
        let (server, replies) =
            capture_server_at(socket, Some("review".to_owned()), Ok(PathBuf::from("/tmp")));
        let listed = discovered_tools(&server).expect("the non-mesh listing");
        let names: Vec<&str> = listed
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
        tool_call(
            &server,
            &json!("p"),
            &json!({"name": "mesh_peers", "arguments": {}}),
        );
        tool_call(
            &server,
            &json!("s"),
            &json!({
                "name": "mesh_send",
                "arguments": {"peer": "p-1", "prompt": "hi"},
            }),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 2);
        for reply in &replies {
            assert_eq!(reply["result"]["isError"], json!(true));
            assert_eq!(
                reply["result"]["structuredContent"]["code"],
                json!("mesh_forbidden")
            );
            assert_eq!(
                reply["result"]["structuredContent"]["message"],
                json!("mesh tools are unavailable on this fleet")
            );
        }
        drop(dir);
        peer.join().expect("the peer thread");
    }

    #[test]
    fn labels_disambiguate_only_duplicates() {
        let distinct = labels(&[
            option("allow", "Allow", "allow_once"),
            option("reject", "Reject", "reject_once"),
        ]);
        assert_eq!(distinct, ["Allow", "Reject"]);

        let duplicated = labels(&[
            option("a", "Allow", "allow_once"),
            option("b", "Allow", "allow_always"),
        ]);
        assert_eq!(
            duplicated,
            ["Allow (allow_once) #1", "Allow (allow_always) #2"]
        );
    }

    #[test]
    fn elicitation_answers_map_closed() {
        let request = permission(vec![
            option("allow", "Allow", "allow_once"),
            option("reject", "Reject", "reject_once"),
        ]);
        let fallback = request.decline();
        assert_eq!(fallback, Decision::Select("reject".to_owned()));
        let choices = vec![
            ("Allow".to_owned(), "allow".to_owned()),
            ("Reject".to_owned(), "reject".to_owned()),
        ];

        let accept = json!({"action": "accept", "content": {"choice": "Allow"}});
        assert_eq!(
            decision_from_answer(&accept, &choices, &fallback),
            Decision::Select("allow".to_owned())
        );
        let unknown = json!({"action": "accept", "content": {"choice": "Maybe"}});
        assert_eq!(
            decision_from_answer(&unknown, &choices, &fallback),
            fallback
        );
        let missing = json!({"action": "accept"});
        assert_eq!(
            decision_from_answer(&missing, &choices, &fallback),
            fallback
        );
        let decline = json!({"action": "decline"});
        assert_eq!(
            decision_from_answer(&decline, &choices, &fallback),
            fallback
        );
        let cancel = json!({"action": "cancel"});
        assert_eq!(
            decision_from_answer(&cancel, &choices, &fallback),
            Decision::Cancel
        );
        let nonsense = json!({"action": "hover"});
        assert_eq!(
            decision_from_answer(&nonsense, &choices, &fallback),
            fallback
        );

        let good = response(json!("acporter-1"), accept);
        assert_eq!(
            decision_from_response(&good, &choices, &fallback),
            Decision::Select("allow".to_owned())
        );
        let bad =
            json!({"jsonrpc": "2.0", "id": "acporter-1", "error": {"code": -1, "message": "x"}});
        assert_eq!(decision_from_response(&bad, &choices, &fallback), fallback);
    }

    fn pending_table(offset_secs: i64) -> (Arc<Client>, Continuations, String, String) {
        let permission = permission(vec![option("reject", "Reject", "reject_once")]);
        let (client, op) = test_op();
        let client = Arc::new(client);
        let expires = if offset_secs >= 0 {
            Instant::now() + Duration::from_secs(offset_secs.unsigned_abs())
        } else {
            Instant::now() - Duration::from_secs(offset_secs.unsigned_abs())
        };
        let pending = Pending {
            op,
            client: Arc::clone(&client),
            action: "abc123".to_owned(),
            fingerprint: "{\"name\":\"acp_spawn\",\"arguments\":{\"prompt\":\"permission\",\"source\":\"peer\"}}"
                .to_owned(),
            expires,
            choices: Vec::new(),
            fallback: permission.decline(),
        };
        let state = "deadbeef".to_owned();
        let mut continuations = Continuations::default();
        continuations.pending.insert(state.clone(), pending);
        let fingerprint = continuations.pending[&state].fingerprint.clone();
        (client, continuations, state, fingerprint)
    }

    #[test]
    fn continuation_table_is_atomic_and_bounded() {
        let now = Instant::now();
        let (_client, continuations, state, fingerprint) = pending_table(60);
        let mut continuations = continuations;

        match retry_outcome(&mut continuations, &state, &fingerprint, now) {
            Retry::Take { action, .. } => assert_eq!(action, "abc123"),
            _ => panic!("a live state is taken"),
        }
        assert_eq!(continuations.pending.len(), 0);
        assert!(
            matches!(
                retry_outcome(&mut continuations, &state, &fingerprint, now),
                Retry::Consumed
            ),
            "the second replay is consumed"
        );
        assert!(
            matches!(
                retry_outcome(&mut continuations, &state, "{\"name\":\"acp_spawn\"}", now),
                Retry::Consumed
            ),
            "consumed wins over a mismatch"
        );

        let (_client, continuations, state, fingerprint) = pending_table(60);
        let mut continuations = continuations;
        assert!(
            matches!(
                retry_outcome(&mut continuations, &state, "{\"name\":\"acp_send\"}", now),
                Retry::Mismatch
            ),
            "a different tool mismatches"
        );
        assert_eq!(continuations.pending.len(), 1, "the record stays");
        assert!(
            matches!(
                retry_outcome(&mut continuations, "other", &fingerprint, now),
                Retry::Unknown
            ),
            "foreign states are unknown"
        );

        let (_client, continuations, state, fingerprint) = pending_table(0);
        let mut continuations = continuations;
        assert!(
            matches!(
                retry_outcome(
                    &mut continuations,
                    &state,
                    &fingerprint,
                    now + Duration::from_secs(1)
                ),
                Retry::Expired
            ),
            "a past deadline expires"
        );
        assert!(
            matches!(
                retry_outcome(&mut continuations, &state, &fingerprint, now),
                Retry::Expired
            ),
            "the expired tombstone answers again"
        );

        let (_client, continuations, state, fingerprint) = pending_table(-1);
        let mut continuations = continuations;
        sweep_expired(&mut continuations, now);
        assert_eq!(continuations.pending.len(), 0, "the sweep drains");
        assert!(
            matches!(
                retry_outcome(&mut continuations, &state, &fingerprint, now),
                Retry::Expired
            ),
            "the sweep leaves a tombstone"
        );

        let mut continuations = Continuations::default();
        for index in 0..=TOMBSTONE_CAP {
            continuations.consumed.insert(format!("{index:04}").into());
        }
        assert_eq!(continuations.consumed.set.len(), TOMBSTONE_CAP);
        assert!(
            !continuations.consumed.contains("0000"),
            "the oldest tombstone is evicted"
        );
        assert!(
            continuations
                .consumed
                .contains(&format!("{TOMBSTONE_CAP:04}"))
        );
    }

    #[test]
    fn progress_text_follows_the_update_kind() {
        assert_eq!(
            progress_text(&json!({"kind": "thought", "text": "thinking"})),
            Some("thinking".to_owned())
        );
        assert_eq!(
            progress_text(&json!({
                "kind": "tool_call",
                "toolCallId": "call_1",
                "title": "Run tests",
                "status": "completed",
            })),
            Some("Run tests completed".to_owned())
        );
        assert_eq!(
            progress_text(&json!({"kind": "tool_call", "toolCallId": "call_1"})),
            Some("call_1".to_owned())
        );
        assert_eq!(
            progress_text(&json!({"kind": "other", "name": "plan_update"})),
            Some("plan_update".to_owned())
        );
        assert_eq!(progress_text(&json!({"kind": "other"})), None);
    }

    #[test]
    fn line_reading_bounds_and_splits() {
        let mut reader = Cursor::new(b"{}\n[1]\nno newline end".to_vec());
        assert_eq!(read_line(&mut reader), Inbound::Text("{}".to_owned()));
        assert_eq!(read_line(&mut reader), Inbound::Text("[1]".to_owned()));
        assert_eq!(
            read_line(&mut reader),
            Inbound::Text("no newline end".to_owned())
        );
        assert_eq!(read_line(&mut reader), Inbound::Eof);

        let long = vec![b'x'; MAX_LINE + 2];
        let mut reader = Cursor::new(long);
        assert_eq!(read_line(&mut reader), Inbound::Rejected);
        assert_eq!(read_line(&mut reader), Inbound::Eof);

        let mut reader = Cursor::new(vec![0xff, 0xfe, b'\n']);
        assert_eq!(read_line(&mut reader), Inbound::Rejected);
    }

    /// A reader that hands out at most `cap` bytes per `fill_buf`, so
    /// lines arrive in many chunks like a real pipe.
    struct Chunked<'a> {
        data: &'a [u8],
        cursor: usize,
        cap: usize,
    }

    impl<'a> Chunked<'a> {
        fn new(data: &'a [u8], cap: usize) -> Self {
            Self {
                data,
                cursor: 0,
                cap,
            }
        }
    }

    impl std::io::Read for Chunked<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let end = (self.cursor + self.cap)
                .min(self.data.len())
                .min(self.cursor + buf.len());
            let taken = end - self.cursor;
            buf[..taken].copy_from_slice(&self.data[self.cursor..end]);
            self.cursor = end;
            Ok(taken)
        }
    }

    impl std::io::BufRead for Chunked<'_> {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            let end = (self.cursor + self.cap).min(self.data.len());
            Ok(&self.data[self.cursor..end])
        }

        fn consume(&mut self, amount: usize) {
            self.cursor = (self.cursor + amount).min(self.data.len());
        }
    }

    /// A `BufRead` that fails chosen `fill_buf` calls with `Interrupted`,
    /// leaving the underlying cursor untouched.
    struct Interrupting<'a> {
        inner: Chunked<'a>,
        calls: usize,
        at: [usize; 2],
    }

    impl<'a> Interrupting<'a> {
        fn new(inner: Chunked<'a>, at: [usize; 2]) -> Self {
            Self {
                inner,
                calls: 0,
                at,
            }
        }
    }

    impl std::io::Read for Interrupting<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }

    impl std::io::BufRead for Interrupting<'_> {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            self.calls += 1;
            if self.at.contains(&self.calls) {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "interrupted"));
            }
            self.inner.fill_buf()
        }

        fn consume(&mut self, amount: usize) {
            self.inner.consume(amount);
        }
    }

    #[test]
    fn oversized_line_resyncs_to_the_next_message() {
        let mut data = vec![b'x'; MAX_LINE + 5];
        data.push(b'\n');
        data.extend_from_slice(b"{\"jsonrpc\": \"2.0\"}\n");
        let mut reader = Chunked::new(&data, 4096);
        assert_eq!(read_line(&mut reader), Inbound::Rejected);
        assert_eq!(
            read_line(&mut reader),
            Inbound::Text("{\"jsonrpc\": \"2.0\"}".to_owned())
        );
        assert_eq!(read_line(&mut reader), Inbound::Eof);

        // One `Interrupted` before the first read and one while discarding
        // the overflow must keep chunk alignment intact.
        let cap = 4096;
        let mut data = vec![b'x'; MAX_LINE + cap];
        data.push(b'\n');
        data.extend_from_slice(b"{\"jsonrpc\": \"2.0\"}\n");
        let discard_call = 2 + MAX_LINE / cap + 1;
        let mut reader = Interrupting::new(Chunked::new(&data, cap), [1, discard_call]);
        assert_eq!(read_line(&mut reader), Inbound::Rejected);
        assert_eq!(
            read_line(&mut reader),
            Inbound::Text("{\"jsonrpc\": \"2.0\"}".to_owned())
        );
        assert_eq!(read_line(&mut reader), Inbound::Eof);

        let mut boundary = vec![b'y'; MAX_LINE];
        boundary.push(b'\n');
        let mut reader = Chunked::new(&boundary, 8192);
        assert_eq!(
            read_line(&mut reader),
            Inbound::Text("y".repeat(MAX_LINE)),
            "a line of exactly the budget stays"
        );
    }

    #[test]
    fn elicitation_capability_declares_form_mode() {
        assert!(form_elicitation(&json!({})));
        assert!(form_elicitation(&json!({"form": {}})));
        assert!(form_elicitation(&json!({"roots": {}})));
        assert!(!form_elicitation(&json!({"url": {}})));
        assert!(form_elicitation(&json!({"url": {}, "form": {}})));
        assert!(!form_elicitation(&Value::Null));
        assert!(!form_elicitation(&json!("form")));
    }

    #[test]
    fn idle_expiry_retires_pending_records() {
        let server = test_server();
        spawn_sweeper(&server).unwrap();
        let (client, op) = test_op();
        let client = Arc::new(client);
        server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .insert(
                "idlestate".to_owned(),
                Pending {
                    op,
                    client: Arc::clone(&client),
                    action: "abc123".to_owned(),
                    fingerprint: "f".to_owned(),
                    expires: Instant::now() + Duration::from_millis(300),
                    choices: Vec::new(),
                    fallback: Decision::Cancel,
                },
            );
        server.continuations_cv.notify_one();
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            let continuations = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if continuations.pending.is_empty() && continuations.expired.contains("idlestate") {
                break;
            }
            assert!(
                Instant::now() < end,
                "the idle sweeper never retired the record"
            );
            drop(continuations);
            thread::sleep(Duration::from_millis(50));
        }
        shutdown_sweeper(&server);
    }

    #[test]
    fn sweeper_wakes_on_earlier_deadline_and_shuts_down_cleanly() {
        let server = test_server();
        spawn_sweeper(&server).unwrap();
        let (client, op) = test_op();
        let client = Arc::new(client);
        {
            let mut cont = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            cont.pending.insert(
                "late".to_owned(),
                Pending {
                    op: Arc::clone(&op),
                    client: Arc::clone(&client),
                    action: "late".to_owned(),
                    fingerprint: "f".to_owned(),
                    expires: Instant::now() + Duration::from_secs(60),
                    choices: Vec::new(),
                    fallback: Decision::Cancel,
                },
            );
            server.continuations_cv.notify_one();
        }
        thread::sleep(Duration::from_millis(20));
        {
            let mut cont = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            cont.pending.insert(
                "soon".to_owned(),
                Pending {
                    op: Arc::clone(&op),
                    client: Arc::clone(&client),
                    action: "soon".to_owned(),
                    fingerprint: "f".to_owned(),
                    expires: Instant::now() + Duration::from_millis(60),
                    choices: Vec::new(),
                    fallback: Decision::Cancel,
                },
            );
            server.continuations_cv.notify_one();
        }
        let end = Instant::now() + Duration::from_secs(2);
        loop {
            let cont = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if cont.expired.contains("soon") {
                assert!(cont.pending.contains_key("late"));
                break;
            }
            assert!(
                Instant::now() < end,
                "earlier deadline did not wake sweeper"
            );
            drop(cont);
            thread::sleep(Duration::from_millis(10));
        }
        // Resolving "late" prevents a second decision at expiry.
        {
            let mut cont = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(matches!(
                retry_outcome(&mut cont, "late", "f", Instant::now()),
                Retry::Take { .. }
            ));
            sweep_expired(&mut cont, Instant::now() + Duration::from_secs(120));
            assert!(!cont.expired.contains("late"));
            assert!(cont.consumed.contains("late"));
        }
        let stop_start = Instant::now();
        shutdown_sweeper(&server);
        assert!(stop_start.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn duplicate_cancellations_are_bounded() {
        let mut retired = Tombstones::default();
        for _ in 0..=TOMBSTONE_CAP {
            retired.insert("turn".into());
        }
        assert_eq!(retired.order.len(), 1);
        assert!(retired.remove("turn"));
        assert!(retired.order.is_empty());
    }

    #[test]
    fn oversized_ids_are_neither_echoed_nor_stored() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-oversized-id.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        let large = "x".repeat(ID_LIMIT + 1);
        handle_text(
            &server,
            &json!({
                "jsonrpc": "2.0",
                "id": large.as_str(),
                "method": "ping",
            })
            .to_string(),
        );
        handle_notification(
            &server,
            "notifications/cancelled",
            &json!({"requestId": large.as_str()}),
        );
        for request_id in [
            json!(null),
            json!(true),
            json!(1.5),
            json!([]),
            json!({"id": 1}),
        ] {
            handle_notification(
                &server,
                "notifications/cancelled",
                &json!({"requestId": request_id}),
            );
        }
        handle_text(
            &server,
            &json!({
                "jsonrpc": "2.0",
                "id": large.as_str(),
                "result": {},
            })
            .to_string(),
        );
        assert!(
            server
                .cancelled
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .set
                .is_empty(),
            "oversized or non-id cancellations leave no state"
        );
        let boundary = "x".repeat(ID_LIMIT - 2);
        handle_text(
            &server,
            &json!({
                "jsonrpc": "2.0",
                "id": boundary.as_str(),
                "method": "ping",
            })
            .to_string(),
        );
        handle_notification(
            &server,
            "notifications/cancelled",
            &json!({"requestId": boundary.as_str()}),
        );
        {
            let cancelled = server
                .cancelled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert_eq!(
                cancelled.set.len(),
                1,
                "the in-bound cancellation is stored"
            );
            assert!(cancelled.contains(&format!("\"{boundary}\"")));
        }
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 2);
        assert_eq!(replies[0]["id"], Value::Null);
        assert_eq!(replies[0]["error"]["code"], json!(-32600));
        assert_eq!(replies[1]["id"].as_str(), Some(boundary.as_str()));
        assert_eq!(replies[1]["result"], json!({}));
    }

    #[test]
    fn a_blocked_decision_does_not_hold_the_live_registry_during_cancellation() {
        let server = test_server();
        let (_client, op) = test_op();
        let (key, gate) = register_live(&server, &op, &json!("request"));
        let writer = gate.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let (returned, cancel_returned) = mpsc::channel();
        let cancel = thread::spawn({
            let server = Arc::clone(&server);
            move || {
                handle_notification(
                    &server,
                    "notifications/cancelled",
                    &json!({"requestId": "request"}),
                );
                let _ = returned.send(());
            }
        });
        cancel_returned
            .recv_timeout(Duration::from_secs(2))
            .expect("cancellation returned while the gate was held");
        cancel.join().expect("the cancellation thread");
        assert!(
            gate.cancelled.load(Ordering::Acquire),
            "the live gate is cancelled"
        );
        assert!(
            server.live.try_lock().is_ok(),
            "the live registry stays free during cancellation"
        );
        assert_eq!(
            server.inflight.load(Ordering::Acquire),
            1,
            "the blocked cancel worker holds its admission charge"
        );
        assert!(finish_live(&server, key));
        drop(writer);
        let end = Instant::now() + Duration::from_secs(2);
        while server.inflight.load(Ordering::Acquire) != 0 {
            assert!(Instant::now() < end, "the cancel worker did not finish");
            thread::yield_now();
        }
    }

    #[test]
    fn cancelled_turns_retire_their_continuations() {
        let server = test_server();
        let (client, op) = test_op();
        let client = Arc::new(client);
        let suspend = |state: &str| {
            server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pending
                .insert(
                    state.to_owned(),
                    Pending {
                        op: Arc::clone(&op),
                        client: Arc::clone(&client),
                        action: "abc123".to_owned(),
                        fingerprint: "f".to_owned(),
                        expires: Instant::now() + Duration::from_secs(60),
                        choices: Vec::new(),
                        fallback: Decision::Cancel,
                    },
                );
        };

        suspend("live-stop");
        let (key, gate) = register_live(&server, &op, &json!("t9"));
        let writer = gate.writer.lock().unwrap_or_else(PoisonError::into_inner);
        handle_notification(
            &server,
            "notifications/cancelled",
            &json!({"requestId": "t9"}),
        );
        assert!(
            server.live.lock().unwrap_or_else(PoisonError::into_inner)[&key]
                .gate
                .cancelled
                .load(Ordering::Acquire),
            "the live entry is cancelled"
        );
        {
            let continuations = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(
                continuations.pending.is_empty(),
                "the stopped record is retired before the cancel worker runs"
            );
            assert!(
                continuations.consumed.contains("live-stop"),
                "a retry after cancellation cannot grant"
            );
        }
        assert!(matches!(
            retry_outcome(
                &mut server
                    .continuations
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                "live-stop",
                "f",
                Instant::now()
            ),
            Retry::Consumed
        ));
        drop(writer);

        suspend("pre-reg");
        handle_notification(
            &server,
            "notifications/cancelled",
            &json!({"requestId": "t10"}),
        );
        let (key, _) = register_live(&server, &op, &json!("t10"));
        assert!(
            server.live.lock().unwrap_or_else(PoisonError::into_inner)[&key]
                .gate
                .cancelled
                .load(Ordering::Acquire),
            "a cancellation before registration still lands"
        );
        let continuations = server
            .continuations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert!(
            continuations.pending.is_empty(),
            "the pre-registration record is retired"
        );
        assert!(continuations.consumed.contains("pre-reg"));
    }

    #[test]
    fn cancellation_writes_the_cancel_frame_off_the_reader_thread() {
        let (frame_tx, frame_rx) = mpsc::channel();
        let (socket, dir, peer) = scripted_peer(
            ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
            vec![
                Box::new(|frame| {
                    assert_eq!(frame["op"], "status", "the turn is submitted first");
                    String::new()
                }),
                Box::new(move |frame| {
                    let _ = frame_tx.send(frame);
                    String::new()
                }),
            ],
        );
        let server = test_server_at(socket, None);
        let client = Client::connect(&server.socket, client::CALL).expect("the client connects");
        let op = Arc::new(
            client
                .request(Request::Status {
                    cwd: "/".to_owned(),
                    handle: None,
                })
                .expect("the status request goes out"),
        );
        let op_id = op.id();
        let (key, gate) = register_live(&server, &op, &json!("cancel-me"));
        handle_notification(
            &server,
            "notifications/cancelled",
            &json!({"requestId": "cancel-me"}),
        );
        assert!(gate.cancelled.load(Ordering::Acquire));
        assert!(finish_live(&server, key));
        let frame = frame_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the cancel frame reaches the daemon");
        assert_eq!(frame["op"], json!("cancel"));
        assert_eq!(frame["id"], json!(op_id));
        drop(client);
        drop(server);
        drop(dir);
        peer.join().expect("the peer thread");
    }

    #[test]
    fn a_cancel_timeout_retries_once_under_the_full_deadline() {
        let mut deadlines = Vec::new();
        let outcome = cancel_frame(|deadline| {
            deadlines.push(deadline);
            if deadlines.len() == 1 {
                Err(Failure::Io(io::Error::from(io::ErrorKind::TimedOut)))
            } else {
                Ok(())
            }
        });
        assert!(outcome.is_ok());
        assert_eq!(deadlines.len(), 2);
        assert_eq!(deadlines[1] - deadlines[0], WRITE / 2);
    }

    #[test]
    fn a_cancel_retry_after_a_severed_partial_write_reports_closed() {
        let mut attempts = 0;
        let outcome = cancel_frame(|_| {
            attempts += 1;
            if attempts == 1 {
                Err(Failure::Io(io::Error::from(io::ErrorKind::TimedOut)))
            } else {
                Err(Failure::Closed)
            }
        });
        assert!(matches!(outcome, Err(Failure::Closed)));
        assert_eq!(attempts, 2);
    }

    #[test]
    fn a_cancel_does_not_retry_a_non_timeout_failure() {
        let mut attempts = 0;
        let outcome = cancel_frame(|_| {
            attempts += 1;
            Err(Failure::Io(io::Error::from(io::ErrorKind::BrokenPipe)))
        });
        assert!(
            matches!(outcome, Err(Failure::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe)
        );
        assert_eq!(attempts, 1);
    }

    #[test]
    fn retry_decisions_require_modern_form_elicitation() {
        let choices = vec![
            ("Allow".to_owned(), "allow".to_owned()),
            ("Reject".to_owned(), "reject".to_owned()),
        ];
        let accept = json!({"permission": {"action": "accept", "content": {"choice": "Allow"}}});
        let fallback = Decision::Cancel;

        assert_eq!(
            retry_decision(Some(&accept), &choices, &fallback),
            Decision::Select("allow".to_owned())
        );
        assert_eq!(retry_decision(None, &choices, &fallback), fallback);
        assert_eq!(
            retry_decision(Some(&json!({"action": "decline"})), &choices, &fallback),
            fallback
        );
        assert_eq!(
            retry_decision(
                Some(&json!({"action": "accept", "content": {"choice": "Maybe"}})),
                &choices,
                &fallback
            ),
            fallback
        );
        assert_eq!(
            retry_decision(Some(&json!({"action": "cancel"})), &choices, &fallback),
            Decision::Cancel
        );

        let (client, op) = test_op();
        let client = Arc::new(client);
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-retry-eligibility.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        let tool = spawn_tool();
        let arguments = json!({"source": "peer", "prompt": "permission"})
            .as_object()
            .expect("object")
            .clone();
        let state = "deadbeef";
        let pending = Pending {
            op,
            client: Arc::clone(&client),
            action: "abc123".to_owned(),
            fingerprint: fingerprint(tool.name, &arguments),
            expires: Instant::now() + Duration::from_secs(60),
            choices: choices.clone(),
            fallback: fallback.clone(),
        };
        server
            .continuations
            .lock()
            .unwrap()
            .pending
            .insert(state.to_owned(), pending);
        let site = Site {
            path: PathBuf::from("/tmp"),
            text: "/tmp".to_owned(),
        };
        let context = |modern: bool, elicitation: bool, answers: Option<Value>| CallContext {
            modern,
            elicitation,
            progress_token: None,
            answers,
        };
        retry_call(
            &server,
            &json!("legacy"),
            tool,
            &arguments,
            state,
            context(false, false, None),
            &site,
        );
        retry_call(
            &server,
            &json!("no-elicitation"),
            tool,
            &arguments,
            state,
            context(true, false, Some(accept.clone())),
            &site,
        );
        assert!(
            server
                .continuations
                .lock()
                .unwrap()
                .pending
                .contains_key(state),
            "an ineligible retry keeps the continuation"
        );
        retry_call(
            &server,
            &json!("eligible"),
            tool,
            &arguments,
            state,
            context(true, true, Some(accept)),
            &site,
        );
        {
            let continuations = server
                .continuations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert!(!continuations.pending.contains_key(state));
            assert!(continuations.consumed.contains(state));
        }
        drop(client);
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 3);
        assert_eq!(replies[0]["id"], json!("legacy"));
        assert_eq!(replies[0]["result"]["isError"], json!(true));
        assert_eq!(
            replies[0]["result"]["structuredContent"]["code"],
            json!("elicitation_unsupported")
        );
        assert!(replies[0]["result"].get("resultType").is_none());
        assert_eq!(replies[1]["id"], json!("no-elicitation"));
        assert_eq!(replies[1]["result"]["isError"], json!(true));
        assert_eq!(
            replies[1]["result"]["structuredContent"]["code"],
            json!("elicitation_unsupported")
        );
        assert_eq!(replies[1]["result"]["resultType"], json!("complete"));
    }

    #[test]
    fn a_poisoned_continuation_table_still_answers_retries() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-poisoned-continuations.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = server.continuations.lock().expect("the continuation table");
            panic!("poison the continuation table");
        }));
        assert!(poisoned.is_err(), "the continuation table is poisoned");
        spawn_sweeper(&server).expect("the sweeper starts on a poisoned table");
        let tool = spawn_tool();
        let arguments = json!({"source": "peer", "prompt": "permission"})
            .as_object()
            .expect("object")
            .clone();
        let site = Site {
            path: PathBuf::from("/tmp"),
            text: "/tmp".to_owned(),
        };
        retry_call(
            &server,
            &json!("r"),
            tool,
            &arguments,
            "unknown-state",
            CallContext {
                modern: true,
                elicitation: true,
                progress_token: None,
                answers: None,
            },
            &site,
        );
        shutdown_sweeper(&server);
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["id"], json!("r"));
        assert_eq!(
            replies[0]["result"]["structuredContent"]["code"],
            json!("unknown_decision")
        );
    }

    /// A real operation over a throwaway daemon peer: the continuation
    /// table stores `Arc<Op>`, and the handshake is the only way to make
    /// one.
    fn test_op() -> (Client, Arc<Op>) {
        const TIMEOUT: Duration = Duration::from_secs(5);
        let dir = tempfile::tempdir().expect("the temp directory");
        let path = dir.path().join("client.sock");
        let listener = UnixListener::bind(&path).expect("the listener binds");
        thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = dir.keep();
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("the write timeout");
            stream
                .write_all(
                    format!(
                        "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
                        crate::ipc::REVISION
                    )
                    .as_bytes(),
                )
                .expect("the hello reply");
            stream
                .set_read_timeout(Some(TIMEOUT))
                .expect("the read timeout");
            let mut junk = [0u8; 1024];
            loop {
                match (&stream).read(&mut junk) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        let client = Client::connect(&path, TIMEOUT).expect("the client connects");
        let op = client
            .request(Request::Status {
                cwd: "/".to_owned(),
                handle: None,
            })
            .expect("the request goes out");
        (client, Arc::new(op))
    }

    /// A daemon peer over a throwaway socket that reads the client hello,
    /// advertises catalog support, refuses the unscoped agents request
    /// with a fault frame and keeps the connection open until the caller
    /// drops the client. Returns the socket path, the retained directory
    /// and the peer thread so the test can join it.
    fn faulting_peer() -> (PathBuf, tempfile::TempDir, thread::JoinHandle<()>) {
        const TIMEOUT: Duration = Duration::from_secs(5);
        let dir = tempfile::tempdir().expect("the temp directory");
        let path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&path).expect("the listener binds");
        let peer = thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            stream
                .set_read_timeout(Some(TIMEOUT))
                .expect("the read timeout");
            let mut line = Vec::new();
            BufReader::new(&stream)
                .read_until(b'\n', &mut line)
                .expect("the client hello arrives");
            let hello: Value = serde_json::from_slice(&line).expect("the client hello parses");
            assert_eq!(hello["op"], "hello", "the peer reads the hello first");
            let versions = hello["versions"].as_array().expect("the hello versions");
            assert!(
                versions.contains(&json!(crate::ipc::REVISION)),
                "the hello shares the IPC revision"
            );
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("the write timeout");
            stream
                .write_all(
                    format!(
                        "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true}}}}\n",
                        crate::ipc::REVISION
                    )
                    .as_bytes(),
                )
                .expect("the hello reply");
            let mut line = Vec::new();
            BufReader::new(&stream)
                .read_until(b'\n', &mut line)
                .expect("the catalog request arrives");
            let frame: Value = serde_json::from_slice(&line).expect("the request frame parses");
            assert_eq!(frame["op"], "agents", "the bridge lists the catalog");
            assert!(
                frame.get("fleet").is_none(),
                "the bare bridge sends no fleet"
            );
            let id = frame["id"].as_u64().expect("the operation id");
            stream
                .write_all(
                    crate::ipc::error(Some(id), "busy", "too many operations on this connection")
                        .as_bytes(),
                )
                .expect("the fault reply");
            let mut junk = [0u8; 1024];
            loop {
                match (&stream).read(&mut junk) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        (path, dir, peer)
    }

    /// A daemon peer over a throwaway socket that completes the hello
    /// handshake, answers each scripted request in order, and keeps the
    /// connection open until the caller drops the client.
    fn scripted_peer(
        hello: String,
        answers: Vec<Box<dyn FnOnce(Value) -> String + Send>>,
    ) -> (PathBuf, tempfile::TempDir, thread::JoinHandle<()>) {
        const TIMEOUT: Duration = Duration::from_secs(5);
        let dir = tempfile::tempdir().expect("the temp directory");
        let path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&path).expect("the listener binds");
        let peer = thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            stream
                .set_read_timeout(Some(TIMEOUT))
                .expect("the read timeout");
            let mut line = Vec::new();
            BufReader::new(&stream)
                .read_until(b'\n', &mut line)
                .expect("the client hello arrives");
            let frame: Value = serde_json::from_slice(&line).expect("the client hello parses");
            assert_eq!(frame["op"], "hello", "the peer reads the hello first");
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("the write timeout");
            stream.write_all(hello.as_bytes()).expect("the hello reply");
            for answer in answers {
                let mut line = Vec::new();
                BufReader::new(&stream)
                    .read_until(b'\n', &mut line)
                    .expect("the request arrives");
                let frame: Value = serde_json::from_slice(&line).expect("the request frame parses");
                stream
                    .write_all(answer(frame).as_bytes())
                    .expect("the reply");
            }
            let mut junk = [0u8; 1024];
            loop {
                match (&stream).read(&mut junk) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        (path, dir, peer)
    }

    /// A daemon peer over a throwaway socket that reads the client hello,
    /// advertises catalog support (and fleet support when a fleet is
    /// expected), asserts the one `agents` frame against `fleet`, answers
    /// with `answer` and keeps the connection open until the caller drops
    /// the client. Returns the socket path, the retained directory and
    /// the peer thread so the test can join it.
    fn agents_peer(
        fleet: Option<&'static str>,
        answer: impl FnOnce(u64) -> String + Send + 'static,
    ) -> (PathBuf, tempfile::TempDir, thread::JoinHandle<()>) {
        let hello = ipc::hello_reply_fleet_mesh(
            ipc::REVISION,
            false,
            false,
            true,
            fleet.is_some(),
            false,
            false,
            false,
            false,
        );
        scripted_peer(
            hello,
            vec![Box::new(move |frame| {
                assert_eq!(frame["op"], "agents", "the bridge asks for the catalog");
                match fleet {
                    Some(name) => {
                        assert_eq!(frame["fleet"], json!(name), "the bridge scopes the fleet")
                    }
                    None => assert!(
                        frame.get("fleet").is_none(),
                        "the bare bridge sends no fleet"
                    ),
                }
                let id = frame["id"].as_u64().expect("the operation id");
                answer(id)
            })],
        )
    }

    /// A server for the pure request tables; nothing here touches the
    /// socket and the tests never write to its stdout.
    fn test_server() -> Arc<Server> {
        test_server_at(PathBuf::from("/tmp/acporter-test.sock"), None)
    }

    /// A server aimed at an arbitrary socket with an arbitrary launch
    /// fleet; the caller scripts the peer.
    fn test_server_at(socket: PathBuf, fleet: Option<String>) -> Arc<Server> {
        test_server_with(
            socket,
            fleet,
            Ok(PathBuf::from("/tmp")),
            stdout_writer().unwrap(),
        )
    }

    fn capture_server_at(
        socket: PathBuf,
        fleet: Option<String>,
        workspace: Result<PathBuf, String>,
    ) -> (Arc<Server>, thread::JoinHandle<Vec<Value>>) {
        let (out, receiver) = mpsc::sync_channel::<Output>(MAX_INFLIGHT + 1);
        let replies = thread::spawn(move || {
            receiver
                .into_iter()
                .map(|output| {
                    let _ = output.sent.send(true);
                    serde_json::from_str(&output.line).expect("a bridge reply line")
                })
                .collect::<Vec<Value>>()
        });
        (test_server_with(socket, fleet, workspace, out), replies)
    }

    fn test_server_with(
        socket: PathBuf,
        fleet: Option<String>,
        workspace: Result<PathBuf, String>,
        out: mpsc::SyncSender<Output>,
    ) -> Arc<Server> {
        Arc::new(Server {
            workspace,
            socket,
            fleet,
            identity: IDENTITY,
            client: Mutex::new(ClientSlot::default()),
            client_cv: Condvar::new(),
            out,
            cancel: spawn_cancel_worker().expect("the cancel worker starts"),
            inflight: AtomicUsize::new(0),
            next_live: AtomicU64::new(0),
            next_elicitation: AtomicU64::new(0),
            live: Mutex::new(HashMap::new()),
            continuations: Mutex::new(Continuations::default()),
            continuations_cv: Condvar::new(),
            sweeper: Mutex::new(None),
            cancelled: Mutex::new(Tombstones::default()),
            provisional: Mutex::new(Provisional::default()),
            legacy: Mutex::new(Legacy::default()),
            elicitations: Mutex::new(HashMap::new()),
            disconnected: AtomicBool::new(false),
        })
    }

    #[test]
    fn a_captured_inflight_reservation_releases_when_the_worker_never_runs() {
        let server = test_server_at(PathBuf::from("/tmp/acporter-test.sock"), None);
        let reservation = reserve_inflight(&server).expect("a slot is free");
        assert_eq!(server.inflight.load(Ordering::Acquire), 1);
        let worker = move || {
            let _reservation = reservation;
        };
        drop(worker);
        assert_eq!(server.inflight.load(Ordering::Acquire), 0);
    }

    #[test]
    fn spawn_arguments_repeat_catches_escaped_names_and_nested_duplicates() {
        let escaped = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"acp_\u0073pawn","arguments":{"meta":{"a":1,"\u0061":2}}}}"#;
        let msg: Value = serde_json::from_str(escaped).unwrap();
        assert!(spawn_arguments_repeat(&msg["params"], escaped));

        let mesh = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mesh_send","arguments":{"peer":"p","peer":"q"}}}"#;
        let mesh_msg: Value = serde_json::from_str(mesh).unwrap();
        assert!(spawn_arguments_repeat(&mesh_msg["params"], mesh));

        let unrelated = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"acp_send","arguments":{"prompt":"acp_spawn","a":1,"a":2}}}"#;
        let unrelated_msg: Value = serde_json::from_str(unrelated).unwrap();
        assert!(!spawn_arguments_repeat(&unrelated_msg["params"], unrelated));

        let metadata = r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"_meta":{"a":1,"a":2},"name":"acp_spawn","arguments":{"prompt":"p"}}}"#;
        let metadata_msg: Value = serde_json::from_str(metadata).unwrap();
        assert!(!spawn_arguments_repeat(&metadata_msg["params"], metadata));
    }

    #[test]
    fn repeated_arguments_wait_for_envelope_guards_and_readiness() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-repeated-arguments.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        handle_text(
            &server,
            r#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"acp_spawn","arguments":{"prompt":"p","prompt":"q"}}}"#,
        );
        handle_text(
            &server,
            r#"{"jsonrpc":"1.0","id":"bad","method":"tools/call","params":{"name":"acp_spawn","arguments":{"prompt":"p","prompt":"q"}}}"#,
        );
        handle_text(
            &server,
            r#"{"jsonrpc":"2.0","id":"legacy","method":"tools/call","params":{"name":"acp_spawn","arguments":{"prompt":"p","prompt":"q"}}}"#,
        );
        handle_text(
            &server,
            &format!(
                r#"{{"jsonrpc":"2.0","id":"modern-missing","method":"tools/call","params":{{"_meta":{{"{MODERN_META}":"{MODERN}"}},"name":"acp_spawn","arguments":{{"prompt":"p","prompt":"q"}}}}}}"#
            ),
        );
        handle_text(
            &server,
            &format!(
                r#"{{"jsonrpc":"2.0","id":"modern","method":"tools/call","params":{{"_meta":{{"{MODERN_META}":"1999-01-01","{CLIENT_CAPABILITIES}":{{}}}},"name":"acp_spawn","arguments":{{"prompt":"p","prompt":"q"}}}}}}"#
            ),
        );
        handle_text(
            &server,
            &json!({
                "jsonrpc": "2.0",
                "id": "init",
                "method": "initialize",
                "params": {"protocolVersion": PROTOCOL},
            })
            .to_string(),
        );
        handle_text(
            &server,
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
        );
        handle_text(
            &server,
            r#"{"jsonrpc":"2.0","id":"ready","method":"tools/call","params":{"name":"acp_spawn","arguments":{"prompt":"p","prompt":"q"}}}"#,
        );
        handle_text(
            &server,
            &format!(
                r#"{{"jsonrpc":"2.0","id":"modern-ready","method":"tools/call","params":{{"_meta":{{"{MODERN_META}":"{MODERN}","{CLIENT_CAPABILITIES}":{{}}}},"name":"mesh_send","arguments":{{"peer":"p","peer":"q"}}}}}}"#
            ),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 7, "the two notifications give no reply");
        assert_eq!(replies[0]["id"], json!("bad"));
        assert_eq!(replies[0]["error"]["code"], json!(-32600));
        assert_eq!(replies[1]["id"], json!("legacy"));
        assert_eq!(replies[1]["error"]["code"], json!(-32000));
        assert_eq!(replies[2]["id"], json!("modern-missing"));
        assert_eq!(replies[2]["error"]["code"], json!(-32602));
        assert_eq!(replies[3]["id"], json!("modern"));
        assert_eq!(replies[3]["error"]["code"], json!(-32022));
        assert_eq!(replies[4]["id"], json!("init"));
        assert!(replies[4]["result"].is_object());
        for (reply, id, message, modern) in [
            (
                &replies[5],
                "ready",
                "acp_spawn: an argument repeats",
                false,
            ),
            (
                &replies[6],
                "modern-ready",
                "mesh_send: an argument repeats",
                true,
            ),
        ] {
            assert_eq!(reply["id"], json!(id));
            assert_eq!(reply["result"]["isError"], json!(true));
            assert_eq!(
                reply["result"]["structuredContent"],
                json!({"code": "invalid_arguments", "message": message})
            );
            assert_eq!(reply["result"].get("resultType").is_some(), modern);
        }
    }

    #[test]
    fn repeated_arguments_ignore_unrelated_metadata_duplicates() {
        let (server, replies) = capture_server_at(
            PathBuf::from("/tmp/acporter-repeated-metadata.sock"),
            None,
            Ok(PathBuf::from("/tmp")),
        );
        handle_text(
            &server,
            &format!(
                r#"{{"jsonrpc":"2.0","id":"meta","method":"tools/call","params":{{"_meta":{{"{MODERN_META}":"{MODERN}","{CLIENT_CAPABILITIES}":{{}},"progressToken":1,"progressToken":2}},"name":"acp_spawn","arguments":{{"prompt":"p"}}}}}}"#
            ),
        );
        drop(server);
        let replies = replies.join().expect("the capture thread");
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0]["id"], json!("meta"));
        assert_eq!(replies[0]["result"]["isError"], json!(true));
        assert_eq!(
            replies[0]["result"]["structuredContent"],
            json!({
                "code": "invalid_arguments",
                "message": "acp_spawn: `source` or `agent` is required",
            })
        );
    }
}
