use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};
use session::{
    acp::{Decision, Permission},
    random_hex,
};

use crate::{
    client::{self, Client, Failure, Frame, Op},
    ipc::Request,
};

use super::dispatch::CallContext;
use super::protocol::{emit, reply};
use super::tools::Tool;
use super::{
    Drive, LiveOp, PENDING_CAP, POLL, PROVISIONAL_CAP, PROVISIONAL_TTL, PermissionStep, Server,
    Site, TIMEOUT_MESSAGE, TOMBSTONE_CAP, close_failed_claim, daemon_code, daemon_message,
    decision_from_response, emit_progress, fail_disconnect, fingerprint, labels, notify_sweeper,
    requested_schema, stop_turn, terminal, tool_failure, tool_success,
};

/// Publish cancellation under the live registry lock, then serialize
/// the cancel frame with any decision already in progress.
#[derive(Default)]
pub(super) struct Gate {
    pub(super) cancelled: AtomicBool,
    pub(super) writer: Mutex<()>,
}

impl Gate {
    pub(super) fn decide(&self, op: &Op, action: &str, decision: &Decision) -> Result<(), Failure> {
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
pub(super) struct Pending {
    pub(super) op: Arc<Op>,
    pub(super) client: Arc<Client>,
    pub(super) action: String,
    pub(super) fingerprint: String,
    pub(super) expires: Instant,
    pub(super) choices: Vec<(String, String)>,
    pub(super) fallback: Decision,
}

/// Bounded set of retired string keys: used request states and
/// cancelled request ids. The oldest entry is evicted so a hostile host
/// cannot grow it without end.
#[derive(Default)]
pub(super) struct Tombstones {
    pub(super) set: HashSet<Arc<str>>,
    pub(super) order: VecDeque<Arc<str>>,
}

impl Tombstones {
    pub(super) fn insert(&mut self, state: Arc<str>) {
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

    pub(super) fn contains(&self, state: &str) -> bool {
        self.set.contains(state)
    }

    pub(super) fn remove(&mut self, state: &str) -> bool {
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
pub(super) struct ProvisionalEntry {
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
pub(super) struct Provisional {
    pub(super) entries: HashMap<String, ProvisionalEntry>,
    /// Published handles in publication order, for oldest-first eviction.
    pub(super) order: VecDeque<String>,
}

impl Provisional {
    pub(super) fn register(&mut self, handle: String, workspace: PathBuf) {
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

    pub(super) fn remove(&mut self, handle: &str) -> Option<ProvisionalEntry> {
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
    pub(super) fn publish(&mut self, handle: &str, now: Instant) -> bool {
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
    pub(super) fn sweep(&mut self, now: Instant) -> Option<Instant> {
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
    pub(super) fn drain(&mut self, now: Instant) -> Vec<(String, PathBuf)> {
        let _ = self.sweep(now);
        self.order.clear();
        self.entries
            .drain()
            .map(|(handle, entry)| (handle, entry.workspace))
            .collect()
    }
}

#[derive(Default)]
pub(super) struct Continuations {
    pub(super) pending: HashMap<String, Pending>,
    pub(super) consumed: Tombstones,
    pub(super) expired: Tombstones,
    pub(super) stopped: bool,
}

pub(super) fn register_live(server: &Arc<Server>, op: &Arc<Op>, id: &Value) -> (u64, Arc<Gate>) {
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
pub(super) fn finish_live(server: &Arc<Server>, key: u64) -> bool {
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

#[allow(clippy::too_many_arguments)]
pub(super) fn conclude(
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
pub(super) fn claim_spawn(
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

pub(super) fn drive(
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
        super::sweep_expired(&mut continuations, Instant::now());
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

/// Maps an elicitation answer to a decision. Anything that is not an
/// explicit accept of a listed choice declines.
pub(super) fn decision_from_answer(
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
