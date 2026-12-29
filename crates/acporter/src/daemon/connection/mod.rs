//! Per-connection IPC framing, admission, operation dispatch, permission
//! routing, and trailing thought coalescing.

mod mesh;
mod query;
mod thought;
mod turn;
mod wire;

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::json;
use session::acp::Decision;
#[cfg(test)]
use session::acp::Update;
use session::supervisor::{Fault, Spawn, TurnTelemetry, TurnToken, canonical_workspace};

use crate::ipc::{self, FrameReader, Input, Request};
#[cfg(test)]
use crate::telemetry::history;
use crate::telemetry::{Collector, Link, Operation, Rejection, Scope, Traffic, Way};

use super::acp::IpcSink;
use super::omp_mesh::{self, DEFAULT_WAIT_SECS, MeshCancel};
use super::{LiveConfig, Shared, lock};

use mesh::{FleetMesh, MeshSlot, resolve_fleet_mesh};
use query::{EventsRead, HistoryRead};
pub(super) use thought::{ThoughtFlusher, flush_thought_now, push_thought, route_update};
use thought::{ThoughtSlot, finish_thought};
#[cfg(test)]
use thought::{
    finish_thought_with, flush_thought_due_locked, flush_thought_if_due_with,
    flush_thought_now_with, push_thought_snapshot, push_thought_with,
};
use wire::{
    WriteMode, counted_write, counted_write_with, counts_backpressure, parse_line, report_out,
    send_nonblocking, write_failure_is_fatal,
};

/// Operations one connection may keep in flight.
const MAX_IN_FLIGHT: usize = 64;
/// Trailing coalesce window for rapid `Update::Thought` bursts.
const THOUGHT_COALESCE: Duration = Duration::from_millis(150);
/// Retry delay for a due thought flush while the connection writer is busy.
const THOUGHT_RETRY: Duration = Duration::from_millis(20);
/// Absolute deadline of the initial hello frame.
const HELLO_DEADLINE: Duration = Duration::from_secs(5);
/// Short absolute cutoff for `EINTR` retries on the nonblocking timer path.
const NONBLOCKING_EINTR_CUTOFF: Duration = Duration::from_millis(50);

/// The telemetry class of one frame: which scope and operation its
/// lengths count.
pub(super) enum Class {
    Handshake,
    Observation,
    Unclassified,
    Workload {
        op: Operation,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    },
}

/// One accepted connection: the reader thread owns it, operation threads
/// share it. Dropping the last arc releases the connection budget.
pub(super) struct Connection {
    pub(super) id: u64,
    pub(super) shared: Arc<Shared>,
    stream: UnixStream,
    writer: Mutex<UnixStream>,
    pub(super) dead: AtomicBool,
    nested: bool,
    /// The parent host the connecting process belongs to, resolved once at
    /// accept time for the board's grouping; `None` is unattributed.
    controller: Option<String>,
    caller_pid: Option<libc::pid_t>,
    ops: Arc<Mutex<HashMap<u64, Arc<Op>>>>,
    _guard: Guard,
}

struct Guard(Arc<AtomicUsize>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Removes one reserved operation id when its worker ends, unwinds, or
/// fails to spawn.
struct OpRegistration {
    ops: Arc<Mutex<HashMap<u64, Arc<Op>>>>,
    id: u64,
}

impl Drop for OpRegistration {
    fn drop(&mut self) {
        lock(&self.ops).remove(&self.id);
    }
}

/// Ends one observation subscription when its worker ends, unwinds, or
/// fails to spawn.
struct SubscriberGuard {
    collector: Arc<Collector>,
    id: u64,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.collector.unsubscribe(self.id);
    }
}

/// The correlated work of one operation id.
pub(super) struct Op {
    pub(super) kind: Kind,
    workspace: PathBuf,
    key: Option<String>,
    pub(super) labels: Mutex<(Option<String>, Option<String>, Option<String>)>,
    /// The operation's cancellation token: the supervisor refuses its
    /// admission or ends exactly its own turn, so a cancel of one
    /// operation never lands on another.
    token: Arc<TurnToken>,
    pub(super) abort: AtomicBool,
    pub(super) action: Mutex<Option<Pending>>,
    pub(super) action_cv: Condvar,
    thought: Arc<ThoughtSlot>,
}

pub(super) enum Kind {
    Spawn {
        spawn: Spawn,
        prompt: String,
        controller: Option<String>,
    },
    Send {
        handle: String,
        prompt: String,
    },
    Close {
        handle: String,
    },
    Observe,
    Read,
    Peers,
    PeerSend {
        peer: String,
        prompt: String,
        wait_secs: u64,
        cancel: Arc<MeshCancel>,
    },
}

/// The pending permission of one operation: the action id the client answers,
/// and the decision that closes it. Every exit path of the sink stores its
/// outcome here, so a late decision is refused instead of lost.
pub(super) struct Pending {
    pub(super) id: String,
    pub(super) decision: Option<Decision>,
}

impl Op {
    fn new(
        kind: Kind,
        workspace: PathBuf,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
    ) -> Op {
        Op {
            kind,
            workspace,
            key,
            labels: Mutex::new((source, agent, controller)),
            token: Arc::new(TurnToken::new()),
            abort: AtomicBool::new(false),
            action: Mutex::new(None),
            action_cv: Condvar::new(),
            thought: ThoughtSlot::new(),
        }
    }

    fn cancel_thought(&self) {
        let mut slot = lock(&self.thought.buf);
        slot.live = false;
        slot.buf.clear();
        slot.buf_chars = 0;
        slot.deadline = None;
    }

    fn wake_action(&self) {
        let _pending = lock(&self.action);
        self.action_cv.notify_all();
    }

    /// The class the operation's frames count under.
    pub(super) fn class(&self) -> Class {
        let op = match &self.kind {
            Kind::Spawn { .. } => Operation::Spawn,
            Kind::Send { .. } => Operation::Send,
            Kind::Close { .. } => Operation::Close,
            Kind::Observe | Kind::Read => return Class::Observation,
            Kind::Peers | Kind::PeerSend { .. } => return Class::Unclassified,
        };
        let (source, agent, controller) = lock(&self.labels).clone();
        Class::Workload {
            op,
            key: self.key.clone(),
            source,
            agent,
            controller,
        }
    }
}

/// The terminal outcome of one operation thread.
enum Terminal {
    Turn {
        handle: Option<String>,
        stop_reason: String,
        answer: String,
        telemetry: Option<TurnTelemetry>,
    },
    Closed,
    Fault(Fault),
}

impl Connection {
    pub(super) fn new(
        id: u64,
        shared: Arc<Shared>,
        stream: UnixStream,
        writer: UnixStream,
        nested: bool,
        controller: Option<String>,
        caller_pid: Option<libc::pid_t>,
    ) -> Arc<Self> {
        let connections = Arc::clone(&shared.connections);
        Arc::new(Self {
            id,
            shared,
            stream,
            writer: Mutex::new(writer),
            dead: AtomicBool::new(false),
            nested,
            controller,
            caller_pid,
            ops: Arc::new(Mutex::new(HashMap::new())),
            _guard: Guard(connections),
        })
    }

    /// Serializes one frame behind the write timeout and counts its
    /// lengths under the frame class. Any failure kills the connection, so
    /// a stalled reader of the client never wedges a turn.
    pub(super) fn write(&self, frame: &str, class: Class) -> io::Result<()> {
        if self.dead.load(Ordering::Acquire) {
            return Err(io::Error::from(ErrorKind::BrokenPipe));
        }
        let mut writer = lock(&self.writer);
        self.write_locked(&mut writer, frame, class, WriteMode::Blocking)
    }

    /// Writes one frame while the caller already holds `Connection::writer`,
    /// counting its lengths and severing the connection on any failure except
    /// a nonblocking zero-byte `WouldBlock`.
    fn write_locked(
        &self,
        writer: &mut UnixStream,
        frame: &str,
        class: Class,
        mode: WriteMode,
    ) -> io::Result<()> {
        if self.dead.load(Ordering::Acquire) {
            return Err(io::Error::from(ErrorKind::BrokenPipe));
        }
        if self.shared.backends.is_stopping() {
            self.kill();
            return Err(io::Error::from(ErrorKind::BrokenPipe));
        }
        let backpressure = || {
            if counts_backpressure(&class) {
                self.shared.collector.backpressure(Link::Ipc);
            }
        };
        let (written, result) = match mode {
            WriteMode::Blocking => counted_write(frame.as_bytes(), writer, &backpressure),
            WriteMode::Nonblocking => counted_write_with(
                frame.as_bytes(),
                |chunk| send_nonblocking(writer, chunk),
                Some(Instant::now() + NONBLOCKING_EINTR_CUTOFF),
                &backpressure,
            ),
        };
        report_out(&self.shared.collector, &class, written, result.is_ok());
        if let Err(error) = &result
            && write_failure_is_fatal(mode, written, error)
        {
            self.kill();
        }
        result
    }

    pub(super) fn kill(&self) {
        self.dead.store(true, Ordering::Release);
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    fn refuse(&self, message: &str, class: Class) {
        let _ = self.write(&ipc::error(None, "invalid_request", message), class);
        self.kill();
    }

    /// Reads frames, routes them, and ends the connection with a sweep of its
    /// in-flight operations and unclaimed spawn results.
    pub(super) fn serve(self: Arc<Self>) {
        let mut reader = match FrameReader::new(&self.stream) {
            Ok(reader) => reader,
            Err(_) => return self.end(),
        };
        let request_timeout = match self.stream.read_timeout() {
            Ok(timeout) => timeout,
            Err(_) => return self.end(),
        };
        match reader.read_frame_bounded(Instant::now() + HELLO_DEADLINE) {
            Ok(Some(line)) => match parse_line(&line) {
                Ok((Input::Hello { versions }, _)) if versions.contains(&ipc::REVISION) => {
                    let peer_messaging = self.shared.live().peer_messaging;
                    if self
                        .write(
                            &ipc::hello_reply_fleet_mesh(
                                ipc::REVISION,
                                true,
                                true,
                                true,
                                true,
                                true,
                                true,
                                peer_messaging,
                                true,
                            ),
                            Class::Handshake,
                        )
                        .is_err()
                    {
                        return self.end();
                    }
                }
                Ok((Input::Hello { .. }, _)) => {
                    let _ = self.write(
                        &ipc::error(
                            None,
                            "unsupported_version",
                            "no shared IPC version; the daemon supports 1",
                        ),
                        Class::Handshake,
                    );
                    self.kill();
                    return self.end();
                }
                Ok(_) => {
                    self.refuse("the first frame must be a hello", Class::Handshake);
                    return self.end();
                }
                Err(message) => {
                    self.refuse(message, Class::Handshake);
                    return self.end();
                }
            },
            Ok(None) => {
                self.count_uncounted(&mut reader);
                return self.end();
            }
            Err(error) => {
                self.count_uncounted(&mut reader);
                self.refuse(&error.to_string(), Class::Handshake);
                return self.end();
            }
        }
        if self.stream.set_read_timeout(request_timeout).is_err() {
            self.count_uncounted(&mut reader);
            return self.end();
        }
        loop {
            let line = match reader.read_frame() {
                Ok(Some(line)) => line,
                Ok(None) => {
                    self.count_uncounted(&mut reader);
                    return self.end();
                }
                // A live turn keeps the connection open past the idle timeout.
                Err(error) if error.kind() == ErrorKind::TimedOut => {
                    if lock(&self.ops).is_empty() {
                        self.count_uncounted(&mut reader);
                        return self.end();
                    }
                    continue;
                }
                Err(error) => {
                    self.count_uncounted(&mut reader);
                    self.refuse(&error.to_string(), Class::Unclassified);
                    return self.end();
                }
            };
            if self.dead.load(Ordering::Acquire) || self.shared.backends.is_stopping() {
                return self.end();
            }
            let bytes = (line.len() + 1) as u64;
            match parse_line(&line) {
                Ok((Input::Request(id, request), progress)) => {
                    let canonical = request_canonical_cwd(&request);
                    self.count_request(&request, canonical.as_deref(), bytes);
                    self.request(id, request, canonical, progress);
                }
                Ok((
                    Input::Decision {
                        id,
                        action,
                        decision,
                    },
                    _,
                )) => {
                    let class = self.op_class_of(id).unwrap_or(Class::Unclassified);
                    self.count_class(&class, bytes);
                    self.decision(id, &action, decision);
                }
                Ok((Input::Cancel { id }, _)) => {
                    let class = self.op_class_of(id).unwrap_or(Class::Unclassified);
                    self.count_class(&class, bytes);
                    self.cancel(id);
                }
                Ok((Input::Claim { id, cwd, handle }, _)) => {
                    let canonical = canonical_workspace(Path::new(&cwd)).ok();
                    let class = Class::Workload {
                        op: Operation::Claim,
                        key: self.workspace_key_canonical(canonical.as_deref()),
                        source: None,
                        agent: None,
                        controller: None,
                    };
                    self.count_class(&class, bytes);
                    self.claim(
                        id,
                        cwd.as_str(),
                        canonical.as_deref(),
                        handle.as_str(),
                        class,
                    );
                }
                Ok((Input::Hello { .. }, _)) => {
                    self.count_unclassified(bytes);
                    self.refuse("the hello must be the first frame", Class::Unclassified);
                    return self.end();
                }
                Err(message) => {
                    self.count_unclassified(bytes);
                    self.refuse(message, Class::Unclassified);
                    return self.end();
                }
            }
        }
    }

    fn count_uncounted(&self, reader: &mut FrameReader) {
        let bytes = reader.uncounted() as u64;
        if bytes > 0 {
            self.shared.collector.traffic(
                Link::Ipc,
                Way::In,
                Operation::Unclassified,
                None,
                None,
                None,
                None,
                Traffic { bytes, frames: 0 },
            );
        }
    }

    fn count_unclassified(&self, bytes: u64) {
        self.shared.collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Unclassified,
            None,
            None,
            None,
            None,
            Traffic { bytes, frames: 1 },
        );
    }

    fn count_class(&self, class: &Class, bytes: u64) {
        match class {
            Class::Handshake | Class::Observation => {}
            Class::Unclassified => self.count_unclassified(bytes),
            Class::Workload {
                op,
                key,
                source,
                agent,
                controller,
            } => self.shared.collector.traffic(
                Link::Ipc,
                Way::In,
                *op,
                key.as_deref(),
                source.as_deref(),
                agent.as_deref(),
                controller.as_deref(),
                Traffic { bytes, frames: 1 },
            ),
        }
    }

    fn resolved_session_labels(
        &self,
        handle: &str,
        workspace: &Path,
        canonical: Option<&Path>,
    ) -> (Option<String>, Option<String>, Option<String>) {
        self.shared
            .backends
            .acp
            .session_labels(handle, workspace, canonical)
    }

    fn workspace_key_canonical(&self, canonical: Option<&Path>) -> Option<String> {
        canonical.map(|path| match self.shared.collector.scope_canonical(path) {
            Scope::Workspace { key, .. } => key,
            Scope::Daemon => unreachable!(),
        })
    }

    fn resolve_worker_class(
        &self,
        op: Operation,
        worker: u64,
        cwd: Option<&str>,
    ) -> (Result<(String, PathBuf), Fault>, Class) {
        let resolved = self
            .shared
            .backends
            .acp
            .worker_session(worker, cwd.map(Path::new));
        let class = match &resolved {
            Ok((handle, workspace)) => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, workspace, Some(workspace));
                Class::Workload {
                    op,
                    key: self.workspace_key_canonical(Some(workspace)),
                    source,
                    agent,
                    controller,
                }
            }
            Err(_) => Class::Workload {
                op,
                key: self.workspace_key_of(cwd),
                source: None,
                agent: None,
                controller: None,
            },
        };
        (resolved, class)
    }

    /// Inbound lengths of one request; the read operations count nothing.
    /// Worker labels are resolved before accounting so `Close`/`Kill` retain
    /// their session identity even after the worker exits.
    fn count_request(&self, request: &Request, canonical: Option<&Path>, bytes: u64) {
        match request {
            Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Events { .. }
            | Request::Observe { .. }
            | Request::Agents { .. }
            | Request::Reload => {}
            Request::Status { .. } => {
                let class = Class::Workload {
                    op: Operation::Status,
                    key: self.workspace_key_canonical(canonical),
                    source: None,
                    agent: None,
                    controller: None,
                };
                self.count_class(&class, bytes);
            }
            Request::Spawn { source, agent, .. } => {
                let class = Class::Workload {
                    op: Operation::Spawn,
                    key: self.workspace_key_canonical(canonical),
                    source: source
                        .as_deref()
                        .and_then(|source| self.known_source(source)),
                    agent: agent.clone(),
                    controller: self.controller.clone(),
                };
                self.count_class(&class, bytes);
            }
            Request::Send { cwd, handle, .. } => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, Path::new(cwd), canonical);
                let class = Class::Workload {
                    op: Operation::Send,
                    key: self.workspace_key_canonical(canonical),
                    source,
                    agent,
                    controller,
                };
                self.count_class(&class, bytes);
            }
            Request::Close { cwd, handle } => {
                let (source, agent, controller) =
                    self.resolved_session_labels(handle, Path::new(cwd), canonical);
                let class = Class::Workload {
                    op: Operation::Close,
                    key: self.workspace_key_canonical(canonical),
                    source,
                    agent,
                    controller,
                };
                self.count_class(&class, bytes);
            }
            Request::Interrupt { cwd, worker } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Interrupt, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
            Request::Kill { cwd, worker } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Close, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
            Request::Message { cwd, worker, .. } => {
                let (_, class) =
                    self.resolve_worker_class(Operation::Send, *worker, cwd.as_deref());
                self.count_class(&class, bytes);
            }
            Request::Peers { .. } | Request::PeerSend { .. } => {
                self.count_unclassified(bytes);
            }
        }
    }

    fn workspace_key_of(&self, cwd: Option<&str>) -> Option<String> {
        match self.shared.collector.scope(cwd) {
            Ok(Scope::Workspace { key, .. }) => Some(key),
            _ => None,
        }
    }

    pub(super) fn known_source(&self, source: &str) -> Option<String> {
        self.shared
            .live()
            .known_sources
            .contains(source)
            .then(|| source.to_owned())
    }

    fn op_class_of(&self, id: u64) -> Option<Class> {
        lock(&self.ops).get(&id).map(|op| op.class())
    }

    /// Authorization gate for broker-owned workers. `Some` carries the exact
    /// error code and message to reply with; `None` lets the request pass.
    /// Handle-addressed operations stay allowed: the handle is the capability.
    fn nested_denial(nested: bool, request: &Request) -> Option<(&'static str, &'static str)> {
        if !nested {
            return None;
        }
        match request {
            Request::Spawn { .. } => Some((
                "nested_spawn",
                "a process inside a broker-owned worker cannot start a session",
            )),
            Request::Interrupt { .. }
            | Request::Kill { .. }
            | Request::Message { .. }
            | Request::Reload
            | Request::Peers { .. }
            | Request::PeerSend { .. } => Some((
                "nested_control",
                "a process inside a broker-owned worker cannot control a session",
            )),
            Request::Status { .. }
            | Request::Send { .. }
            | Request::Close { .. }
            | Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Events { .. }
            | Request::Observe { .. }
            | Request::Agents { .. } => None,
        }
    }

    fn request(
        self: &Arc<Self>,
        id: u64,
        request: Request,
        canonical: Option<PathBuf>,
        progress: bool,
    ) {
        let refusal_class = match &request {
            Request::Agents { .. }
            | Request::Observe { .. }
            | Request::Events { .. }
            | Request::History { .. }
            | Request::AnalystHistory { .. }
            | Request::Snapshot { .. }
            | Request::AnalystSnapshot { .. } => Class::Observation,
            _ => Class::Unclassified,
        };
        if self.duplicate(id, refusal_class) {
            return;
        }
        if let Some((code, text)) = Connection::nested_denial(self.nested, &request) {
            let _ = self.write(&ipc::error(Some(id), code, text), Class::Unclassified);
            return;
        }
        // A kill reaches `open` as a `Kind::Close` but tears the session
        // down and runs no turn, so the window is decided by the request
        // kind: only a send, a close by handle, or a message by worker id
        // meets it.
        let check_busy_window = matches!(
            &request,
            Request::Send { .. } | Request::Close { .. } | Request::Message { .. }
        );
        let (kind, workspace, handle, key, source, agent, controller) = match request {
            Request::Agents { fleet } => {
                let live = self.shared.live();
                let reply = match fleet.as_deref() {
                    None => live.catalog.clone(),
                    Some(name) => match live.fleets.get(name) {
                        Some(catalog) => catalog.clone(),
                        None => {
                            let _ = self.write(
                                &ipc::error(
                                    Some(id),
                                    "unknown_fleet",
                                    "no configured fleet matches this name",
                                ),
                                Class::Observation,
                            );
                            return;
                        }
                    },
                };
                let _ = self.write(&ipc::ok(id, reply), Class::Observation);
                return;
            }
            Request::Reload => {
                self.spawn_read(id, move |connection| {
                    let reply = match connection.shared.reload() {
                        Ok(summary) => ipc::ok(id, summary),
                        Err(error) => ipc::error(Some(id), "reload_failed", &error),
                    };
                    let _ = connection.write(&reply, Class::Observation);
                });
                return;
            }
            Request::Peers { cwd, fleet } => {
                let resolved = match resolve_fleet_mesh(self, fleet.as_deref(), cwd.as_deref()) {
                    Ok(resolved) => resolved,
                    Err((code, message)) => {
                        let _ =
                            self.write(&ipc::error(Some(id), code, &message), Class::Unclassified);
                        return;
                    }
                };
                let FleetMesh {
                    mesh,
                    mesh_scope,
                    scope,
                    ..
                } = resolved;
                let Some(slot) = self.acquire_mesh_slot() else {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "busy",
                            "mesh request capacity reached (32 in flight)",
                        ),
                        Class::Unclassified,
                    );
                    return;
                };
                let Some(op) = self.open(
                    id,
                    Kind::Peers,
                    scope.clone().unwrap_or_default(),
                    None,
                    None,
                    None,
                    None,
                    None,
                    false,
                ) else {
                    return;
                };
                self.spawn_operation(id, op, move |connection, _op| {
                    let _slot = slot;
                    let reply = match mesh.peers(scope.as_deref(), mesh_scope) {
                        Ok(peers) => {
                            let frame = ipc::ok(id, json!({ "peers": peers }));
                            if frame.len() - 1 > ipc::MAX_FRAME {
                                ipc::error(
                                    Some(id),
                                    "response_too_large",
                                    "the peer list exceeds the IPC frame limit",
                                )
                            } else {
                                frame
                            }
                        }
                        Err(err) => ipc::error(Some(id), err.code, &err.message),
                    };
                    let _ = connection.write(&reply, Class::Unclassified);
                });
                return;
            }
            Request::PeerSend {
                cwd,
                fleet,
                peer,
                prompt,
                wait_seconds,
            } => {
                let resolved = match resolve_fleet_mesh(self, fleet.as_deref(), cwd.as_deref()) {
                    Ok(resolved) => resolved,
                    Err((code, message)) => {
                        let _ =
                            self.write(&ipc::error(Some(id), code, &message), Class::Unclassified);
                        return;
                    }
                };
                let FleetMesh {
                    live,
                    mesh,
                    mesh_scope,
                    scope,
                } = resolved;
                if let Some(limit) = live.limits.max_prompt_bytes
                    && prompt.len() > limit
                {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "prompt_too_large",
                            &format!("prompt exceeds the {limit}-byte limit"),
                        ),
                        Class::Unclassified,
                    );
                    return;
                }
                let Some(slot) = self.acquire_mesh_slot() else {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "busy",
                            "mesh request capacity reached (32 in flight)",
                        ),
                        Class::Unclassified,
                    );
                    return;
                };
                let cancel = MeshCancel::new();
                let Some(op) = self.open(
                    id,
                    Kind::PeerSend {
                        peer,
                        prompt,
                        wait_secs: wait_seconds.unwrap_or(DEFAULT_WAIT_SECS),
                        cancel,
                    },
                    scope.clone().unwrap_or_default(),
                    None,
                    None,
                    None,
                    None,
                    None,
                    false,
                ) else {
                    return;
                };
                self.spawn_operation(id, op, move |connection, op| {
                    let _slot = slot;
                    let Kind::PeerSend {
                        peer,
                        prompt,
                        wait_secs,
                        cancel,
                    } = &op.kind
                    else {
                        return;
                    };
                    let reply = match mesh.send(
                        scope.as_deref(),
                        mesh_scope,
                        connection.caller_pid,
                        peer,
                        prompt,
                        *wait_secs,
                        Arc::clone(cancel),
                    ) {
                        Ok(outcome) => ipc::ok(id, outcome.to_value()),
                        Err(err) => ipc::error(Some(id), err.code, &err.message),
                    };
                    let _ = connection.write(&reply, Class::Unclassified);
                });
                return;
            }
            Request::Snapshot { cwd } => {
                self.reply_snapshot(id, cwd.as_deref(), false);
                return;
            }
            Request::AnalystSnapshot { cwd } => {
                self.reply_snapshot(id, cwd.as_deref(), true);
                return;
            }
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
            } => {
                let read = HistoryRead::new(
                    cwd, workspace, source, agent, controller, from, to, cursor, limit, false,
                );
                self.spawn_read(id, move |connection| connection.reply_history(id, read));
                return;
            }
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
            } => {
                let read = HistoryRead::new(
                    cwd, workspace, source, agent, controller, from, to, cursor, limit, true,
                );
                self.spawn_read(id, move |connection| connection.reply_history(id, read));
                return;
            }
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
                let read = EventsRead {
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
                };
                self.spawn_read(id, move |connection| connection.reply_events(id, read));
                return;
            }
            Request::Observe { cwd } => {
                let scope = match self.shared.collector.scope(cwd.as_deref()) {
                    Ok(scope) => scope,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                };
                let key = match &scope {
                    Scope::Workspace { key, .. } => Some(key.clone()),
                    Scope::Daemon => None,
                };
                let (subscriber, receiver) = match self.shared.collector.subscribe(key) {
                    Ok(paired) => paired,
                    Err(()) => {
                        let _ = self.write(
                            &ipc::error(Some(id), "busy", "too many observers"),
                            Class::Observation,
                        );
                        return;
                    }
                };
                let subscriber = SubscriberGuard {
                    collector: Arc::clone(&self.shared.collector),
                    id: subscriber,
                };
                let workspace = cwd.map(PathBuf::from).unwrap_or_default();
                let Some(op) = self.open(
                    id,
                    Kind::Observe,
                    workspace,
                    None,
                    None,
                    None,
                    None,
                    None,
                    false,
                ) else {
                    return;
                };
                self.spawn_operation(id, op, move |connection, op| {
                    connection.observe(id, op, subscriber, receiver);
                });
                return;
            }
            Request::Status { cwd, handle } => {
                let class = Class::Workload {
                    op: Operation::Status,
                    key: self.workspace_key_canonical(canonical.as_deref()),
                    source: None,
                    agent: None,
                    controller: None,
                };
                let target = canonical.as_deref().unwrap_or_else(|| Path::new(&cwd));
                let reply = match self.shared.backends.acp.status(target, handle.as_deref()) {
                    Ok(entries) => ipc::ok(id, ipc::status_reply(entries)),
                    Err(fault) => fault_frame(id, &fault),
                };
                let _ = self.write(&reply, class);
                return;
            }
            Request::Interrupt { cwd, worker } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Interrupt, worker, cwd.as_deref());
                let reply = match resolved {
                    Ok((handle, workspace)) => {
                        match self.shared.backends.acp.cancel(&handle, &workspace) {
                            Ok(()) => ipc::ok(id, json!({})),
                            Err(fault) => fault_frame(id, &fault),
                        }
                    }
                    Err(fault) => fault_frame(id, &fault),
                };
                let _ = self.write(&reply, class);
                return;
            }
            Request::Kill { cwd, worker } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Close, worker, cwd.as_deref());
                let (handle, workspace) = match resolved {
                    Ok(resolved) => resolved,
                    Err(fault) => {
                        let _ = self.write(&fault_frame(id, &fault), class);
                        return;
                    }
                };
                let Class::Workload {
                    key,
                    source,
                    agent,
                    controller,
                    ..
                } = class
                else {
                    unreachable!()
                };
                (
                    Kind::Close {
                        handle: handle.clone(),
                    },
                    workspace,
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Message {
                cwd,
                worker,
                prompt,
            } => {
                let (resolved, class) =
                    self.resolve_worker_class(Operation::Send, worker, cwd.as_deref());
                let (handle, workspace) = match resolved {
                    Ok(resolved) => resolved,
                    Err(fault) => {
                        let _ = self.write(&fault_frame(id, &fault), class);
                        return;
                    }
                };
                let Class::Workload {
                    key,
                    source,
                    agent,
                    controller,
                    ..
                } = class
                else {
                    unreachable!()
                };
                (
                    Kind::Send {
                        handle: handle.clone(),
                        prompt,
                    },
                    workspace,
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Spawn {
                cwd,
                source,
                role,
                agent,
                fleet,
                prompt,
            } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let spawn = match agent.clone() {
                    Some(name) => Spawn::Agent {
                        name,
                        source,
                        fleet,
                    },
                    None => Spawn::Source {
                        source: source.expect("the frame parse requires a source without an agent"),
                        role,
                        fleet,
                    },
                };
                let known = spawn.source().and_then(|source| self.known_source(source));
                (
                    Kind::Spawn {
                        spawn,
                        prompt,
                        controller: self.controller.clone(),
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    None,
                    key,
                    known,
                    agent,
                    self.controller.clone(),
                )
            }
            Request::Send {
                cwd,
                handle,
                prompt,
            } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let (source, agent, controller) =
                    self.resolved_session_labels(&handle, Path::new(&cwd), canonical.as_deref());
                (
                    Kind::Send {
                        handle: handle.clone(),
                        prompt,
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
            Request::Close { cwd, handle } => {
                let key = self.workspace_key_canonical(canonical.as_deref());
                let (source, agent, controller) =
                    self.resolved_session_labels(&handle, Path::new(&cwd), canonical.as_deref());
                (
                    Kind::Close {
                        handle: handle.clone(),
                    },
                    canonical.unwrap_or_else(|| PathBuf::from(cwd)),
                    Some(handle),
                    key,
                    source,
                    agent,
                    controller,
                )
            }
        };
        let Some(op) = self.open(
            id,
            kind,
            workspace,
            key,
            source,
            agent,
            controller,
            handle.as_deref(),
            check_busy_window,
        ) else {
            return;
        };
        self.spawn_operation(id, op, move |connection, op| {
            if let Some(handle) = handle
                && let Err(fault) = connection.shared.backends.acp.adopt(
                    &connection,
                    &handle,
                    &op.workspace,
                    check_busy_window,
                )
            {
                let _ = connection.write(&fault_frame(id, &fault), op.class());
                return;
            }
            connection.operate(id, op, progress);
        });
    }

    fn acquire_mesh_slot(self: &Arc<Self>) -> Option<MeshSlot> {
        let shared = Arc::clone(&self.shared);
        let mut current = shared.mesh_slots.load(std::sync::atomic::Ordering::Acquire);
        loop {
            if current >= MAX_MESH_IN_FLIGHT {
                return None;
            }
            match shared.mesh_slots.compare_exchange_weak(
                current,
                current + 1,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return Some(MeshSlot { shared }),
                Err(actual) => current = actual,
            }
        }
    }

    /// Runs one admitted operation on a worker thread. The registration
    /// guard moves into the closure before the spawn, so a failed spawn and
    /// a worker unwind both roll back the reserved id before any busy reply.
    fn spawn_operation<F>(self: &Arc<Self>, id: u64, op: Arc<Op>, work: F)
    where
        F: FnOnce(Arc<Connection>, Arc<Op>) + Send + 'static,
    {
        let class = op.class();
        let connection = Arc::clone(self);
        let registration = OpRegistration {
            ops: Arc::clone(&self.ops),
            id,
        };
        let spawned = thread::Builder::new().spawn(move || {
            let _registration = registration;
            work(connection, op);
        });
        if spawned.is_err() {
            let _ = self.write(
                &ipc::error(
                    Some(id),
                    "busy",
                    "the daemon cannot start an operation thread",
                ),
                class,
            );
        }
    }

    /// Runs one observation read on a worker thread within the shared
    /// observation budget. Reads are one-shot and not cancellable.
    fn spawn_read<F>(self: &Arc<Self>, id: u64, work: F)
    where
        F: FnOnce(Arc<Connection>) + Send + 'static,
    {
        let Some(op) = self.open(
            id,
            Kind::Read,
            PathBuf::new(),
            None,
            None,
            None,
            None,
            None,
            false,
        ) else {
            return;
        };
        self.spawn_operation(id, op, move |connection, _op| work(connection));
    }

    /// Admit an operation within the per-connection budget.
    #[allow(clippy::too_many_arguments)]
    fn open(
        &self,
        id: u64,
        kind: Kind,
        workspace: PathBuf,
        key: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        handle: Option<&str>,
        check_busy_window: bool,
    ) -> Option<Arc<Op>> {
        // A refused observe or read counts like every other observation reply.
        let refusal_class = if matches!(kind, Kind::Observe | Kind::Read) {
            Class::Observation
        } else {
            Class::Unclassified
        };
        {
            let ops = lock(&self.ops);
            if ops.len() >= MAX_IN_FLIGHT {
                drop(ops);
                if !matches!(kind, Kind::Observe | Kind::Read) {
                    self.shared.collector.rejection(Rejection::InFlight);
                }
                let _ = self.write(
                    &ipc::error(Some(id), "busy", "too many operations on this connection"),
                    refusal_class,
                );
                return None;
            }
        }
        // Before dispatch: reject a tombstoned handle, and an announced one
        // for a request that meets the spawn window, before reserving a
        // thread. The worker adopts the handle under the same gate.
        let op = Arc::new(Op::new(kind, workspace, key, source, agent, controller));
        if let Some(handle) = handle
            && let Err(fault) = self
                .shared
                .backends
                .acp
                .check_adoption(handle, check_busy_window)
        {
            let _ = self.write(&fault_frame(id, &fault), op.class());
            return None;
        }
        lock(&self.ops).insert(id, Arc::clone(&op));
        Some(op)
    }

    fn duplicate(&self, id: u64, class: Class) -> bool {
        if lock(&self.ops).contains_key(&id) {
            self.refuse(&format!("id {id} is already in use"), class);
            return true;
        }
        false
    }

    /// Ends the connection: marks it dead so no stranded operation can
    /// publish an unclaimed result, aborts its queued spawns and sends, and
    /// closes every spawn result the client never claimed.
    fn end(self: &Arc<Self>) {
        self.kill();
        let ops: Vec<Arc<Op>> = lock(&self.ops).drain().map(|(_, op)| op).collect();
        for op in ops {
            op.cancel_thought();
            match &op.kind {
                Kind::Spawn { .. } | Kind::Send { .. } | Kind::Observe => {
                    op.abort.store(true, Ordering::Release);
                    op.wake_action();
                }
                Kind::PeerSend { cancel, .. } => {
                    op.abort.store(true, Ordering::Release);
                    cancel.cancel();
                }
                Kind::Close { .. } | Kind::Peers | Kind::Read => {}
            }
        }
        self.shared.backends.acp.drop_connection(self.id);
    }
}

/// Unix milliseconds of the request time; the default end of a first
/// events window.
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|span| span.as_secs() * 1000 + u64::from(span.subsec_millis()))
        .unwrap_or(0)
}

fn request_canonical_cwd(request: &Request) -> Option<PathBuf> {
    let cwd = match request {
        Request::Status { cwd, .. }
        | Request::Spawn { cwd, .. }
        | Request::Send { cwd, .. }
        | Request::Close { cwd, .. } => cwd,
        _ => return None,
    };
    canonical_workspace(Path::new(cwd)).ok()
}

const MAX_MESH_IN_FLIGHT: usize = 32;

fn invalid_workspace(id: u64) -> String {
    ipc::error(
        Some(id),
        "invalid_workspace",
        "the workspace must be an existing directory named by an absolute path",
    )
}

/// A history request named a workspace key the daemon does not know.
fn unknown_workspace(id: u64) -> String {
    ipc::error(
        Some(id),
        "invalid_workspace",
        "the workspace must name a known workspace key",
    )
}

fn rejected_action(id: u64, action: &str) -> String {
    ipc::rejected(
        id,
        action,
        "unknown_action",
        &format!("no pending action {action} on operation {id}"),
    )
}

fn fault_frame(id: u64, fault: &Fault) -> String {
    ipc::error(Some(id), fault.code(), &fault.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use session::supervisor::Limits;
    use std::collections::BTreeSet;
    use std::io::Read as _;
    use std::time::Instant;

    #[test]
    fn write_counts_partial_bytes_without_a_frame() {
        let collector = Collector::start(
            session::registry::Telemetry::default(),
            Limits::default(),
            history::History::spawn(None, 0),
            BTreeSet::new(),
            None,
            0,
            session::supervisor::IdentityApproval::default(),
        )
        .expect("the collector starts");
        let (mut mine, theirs) = UnixStream::pair().expect("a socket pair opens");
        mine.set_write_timeout(Some(Duration::from_secs(5)))
            .expect("the write timeout is set");
        let reader = thread::spawn(move || {
            let mut stream = theirs;
            let mut chunk = [0u8; 5];
            let _ = stream.read_exact(&mut chunk);
            thread::sleep(Duration::from_millis(100));
            drop(stream);
        });
        // Larger than the socket buffer, so the write blocks partway.
        let frame = "x".repeat(1 << 19);
        let class = Class::Workload {
            op: Operation::Spawn,
            key: None,
            source: None,
            agent: None,
            controller: None,
        };
        let (written, result) = counted_write(frame.as_bytes(), &mut mine, &|| {});
        assert!(result.is_err(), "the reader closing breaks the write");
        assert!(written > 0);
        assert!(written < frame.len(), "only partial bytes are counted");
        let _ = reader.join();
        // The connection reports exactly these lengths, once, without a frame.
        report_out(&collector, &class, written, false);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(written));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(0));
        report_out(&collector, &class, written, false);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(
            snapshot["traffic"]["ipc"]["out"]["bytes"],
            json!(written * 2),
            "every report adds its bytes"
        );
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(0));
    }

    #[test]
    fn refusals_count_unclassified_only() {
        let collector = Collector::start(
            session::registry::Telemetry::default(),
            Limits::default(),
            history::History::spawn(None, 0),
            BTreeSet::new(),
            None,
            0,
            session::supervisor::IdentityApproval::default(),
        )
        .expect("the collector starts");
        // Initial hello failures stay handshake, and every observation
        // reply, a refusal included, counts nothing.
        for silent in [Class::Handshake, Class::Observation] {
            report_out(&collector, &silent, 40, true);
            let snapshot = collector.snapshot(&Scope::Daemon);
            assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(0));
        }
        // A mid-connection refusal counts in the daemon scope, bytes and
        // one frame, and a later observation refusal adds nothing.
        report_out(&collector, &Class::Unclassified, 40, true);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(40));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(1));
        report_out(&collector, &Class::Observation, 40, true);
        let snapshot = collector.snapshot(&Scope::Daemon);
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(40));
        assert_eq!(snapshot["traffic"]["ipc"]["out"]["frames"], json!(1));
        assert!(counts_backpressure(&Class::Workload {
            op: Operation::Spawn,
            key: None,
            source: None,
            agent: None,
            controller: None,
        }));
        assert!(counts_backpressure(&Class::Unclassified));
        assert!(!counts_backpressure(&Class::Handshake));
        assert!(!counts_backpressure(&Class::Observation));
    }

    #[test]
    fn failed_spawn_and_worker_unwind_roll_back_the_reserved_operation() {
        let ops: Arc<Mutex<HashMap<u64, Arc<Op>>>> = Arc::new(Mutex::new(HashMap::new()));
        let op = Arc::new(Op::new(
            Kind::Peers,
            PathBuf::from("."),
            None,
            None,
            None,
            None,
        ));

        lock(&ops).insert(41, Arc::clone(&op));
        let registration = OpRegistration {
            ops: Arc::clone(&ops),
            id: 41,
        };
        let worker = move || {
            let _registration = registration;
        };
        drop(worker);
        assert!(
            lock(&ops).is_empty(),
            "a failed spawn removes the reserved id"
        );
        assert_eq!(Arc::strong_count(&op), 1);

        lock(&ops).insert(42, Arc::clone(&op));
        let registration = OpRegistration {
            ops: Arc::clone(&ops),
            id: 42,
        };
        let panicked = thread::spawn(move || {
            let _registration = registration;
            panic!("worker unwinds");
        })
        .join();
        assert!(panicked.is_err());
        assert!(lock(&ops).is_empty(), "an unwind removes the reserved id");
    }

    #[test]
    fn decision_closes_one_pending_action() {
        let mut pending = Some(Pending {
            id: "abc".into(),
            decision: None,
        });
        let accepted = decision(&mut pending, "abc", Decision::Select("allow".into()));
        assert_eq!(accepted, ipc::accepted(3, "abc"));
        let late = decision(&mut pending, "abc", Decision::Cancel);
        assert_eq!(late, rejected_action(3, "abc"));
        let foreign = decision(&mut pending, "xyz", Decision::Cancel);
        assert_eq!(foreign, rejected_action(3, "xyz"));
        let empty = decision(&mut None, "abc", Decision::Cancel);
        assert_eq!(empty, rejected_action(3, "abc"));
    }

    /// The decision gate shared by the reader: a decision is accepted only
    /// while the matching action is still open.
    fn decision(pending: &mut Option<Pending>, action: &str, decision: Decision) -> String {
        match pending.as_mut() {
            Some(slot) if slot.id == action && slot.decision.is_none() => {
                slot.decision = Some(decision);
                ipc::accepted(3, action)
            }
            _ => rejected_action(3, action),
        }
    }

    #[test]
    fn nested_spawn_keeps_its_denial_code() {
        let request = Request::Spawn {
            cwd: ".".into(),
            source: Some("codex".into()),
            role: None,
            agent: None,
            fleet: None,
            prompt: "reply ok".into(),
        };
        assert_eq!(
            Connection::nested_denial(true, &request),
            Some((
                "nested_spawn",
                "a process inside a broker-owned worker cannot start a session",
            ))
        );
    }

    #[test]
    fn nested_controls_are_denied_with_nested_control() {
        let controls = [
            Request::Interrupt {
                cwd: None,
                worker: 3,
            },
            Request::Kill {
                cwd: None,
                worker: 4,
            },
            Request::Message {
                cwd: None,
                worker: 5,
                prompt: "reply ok".into(),
            },
        ];
        for request in &controls {
            assert_eq!(
                Connection::nested_denial(true, request),
                Some((
                    "nested_control",
                    "a process inside a broker-owned worker cannot control a session",
                )),
                "variant {request:?}"
            );
        }
    }

    #[test]
    fn parent_connections_allow_every_operation() {
        let requests = [
            Request::Spawn {
                cwd: ".".into(),
                source: Some("codex".into()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "reply ok".into(),
            },
            Request::Agents { fleet: None },
            Request::Interrupt {
                cwd: None,
                worker: 3,
            },
            Request::Kill {
                cwd: None,
                worker: 4,
            },
            Request::Message {
                cwd: None,
                worker: 5,
                prompt: "reply ok".into(),
            },
            Request::Status {
                cwd: ".".into(),
                handle: None,
            },
            Request::Send {
                cwd: ".".into(),
                handle: "h".into(),
                prompt: "reply ok".into(),
            },
            Request::Close {
                cwd: ".".into(),
                handle: "h".into(),
            },
        ];
        for request in &requests {
            assert_eq!(Connection::nested_denial(false, request), None);
        }
    }

    #[test]
    fn handle_addressed_operations_stay_allowed_when_nested() {
        let requests = [
            Request::Status {
                cwd: ".".into(),
                handle: None,
            },
            Request::Agents { fleet: None },
            Request::Send {
                cwd: ".".into(),
                handle: "h".into(),
                prompt: "reply ok".into(),
            },
            Request::Close {
                cwd: ".".into(),
                handle: "h".into(),
            },
        ];
        for request in &requests {
            assert_eq!(Connection::nested_denial(true, request), None);
        }
    }

    #[test]
    fn progress_opt_out_suppresses_all_update_kinds() {
        let mut thoughts = 0;
        let mut others = 0;
        let updates = [
            Update::Thought {
                text: "thinking".into(),
            },
            Update::ToolCall {
                id: "c1".into(),
                title: Some("read".into()),
                kind: None,
                status: Some("in_progress".into()),
            },
            Update::Other {
                kind: "plan".into(),
            },
            Update::Message {
                text: "answer".into(),
            },
        ];
        for update in updates {
            route_update(false, update, |_| thoughts += 1, |_| others += 1);
        }
        assert_eq!((thoughts, others), (0, 0));

        route_update(
            true,
            Update::Thought { text: "a".into() },
            |_| thoughts += 1,
            |_| others += 1,
        );
        route_update(
            true,
            Update::Other {
                kind: "plan".into(),
            },
            |_| thoughts += 1,
            |_| others += 1,
        );
        route_update(
            true,
            Update::Message {
                text: "answer".into(),
            },
            |_| thoughts += 1,
            |_| others += 1,
        );
        assert_eq!((thoughts, others), (1, 1));
    }

    #[test]
    fn thought_leading_edge_coalesces_two_chunks_and_flushes_after_pause() {
        let flusher = ThoughtFlusher::start().expect("start thought flusher");
        let slot = ThoughtSlot::new();
        let emitted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let start = Instant::now();

        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            "first",
            start,
            |text| lock(&emitted).push(text.to_owned()),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push(text.to_owned());
                    });
                }
            },
        );
        assert_eq!(*lock(&emitted), vec!["first".to_owned()]);

        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            "second",
            start + Duration::from_millis(5),
            |text| lock(&emitted).push(text.to_owned()),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push(text.to_owned());
                    });
                }
            },
        );
        assert_eq!(*lock(&emitted), vec!["first".to_owned()]);

        let wait_until = Instant::now() + Duration::from_millis(500);
        while lock(&emitted).len() < 2 && Instant::now() < wait_until {
            thread::sleep(Duration::from_millis(10));
        }
        flusher.stop();
        assert_eq!(
            *lock(&emitted),
            vec!["first".to_owned(), "second".to_owned()]
        );
    }

    #[test]
    fn thought_multibyte_split_sync_flush_cancel_and_id_reuse() {
        let flusher = ThoughtFlusher::start().expect("start thought flusher");
        let emitted: Arc<Mutex<Vec<(u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let t0 = Instant::now();

        let slot = ThoughtSlot::new();
        let chunk_a = "é".repeat(200);
        let chunk_b = "é".repeat(100);
        push_thought_with(
            &flusher,
            &slot,
            "lead",
            t0,
            |text| lock(&emitted).push((1, text.to_owned())),
            || {},
        );
        let emitted_timer = Arc::clone(&emitted);
        let weak_slot = Arc::downgrade(&slot);
        push_thought_with(
            &flusher,
            &slot,
            &chunk_a,
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((1, text.to_owned())),
            move || {
                if let Some(slot) = weak_slot.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_timer).push((1, text.to_owned()));
                    });
                }
            },
        );
        push_thought_with(
            &flusher,
            &slot,
            &chunk_b,
            t0 + Duration::from_millis(10),
            |text| lock(&emitted).push((1, text.to_owned())),
            || {},
        );
        flush_thought_now_with(&slot, t0 + Duration::from_millis(15), |text| {
            lock(&emitted).push((1, text.to_owned()));
        });
        assert_eq!(
            *lock(&emitted),
            vec![
                (1, "lead".to_owned()),
                (1, chunk_a.clone()),
                (1, chunk_b.clone()),
            ]
        );
        assert!(
            lock(&emitted)
                .iter()
                .all(|(_, s)| s.chars().count() <= ipc::UPDATE_TEXT_CUT)
        );

        let cancelled = ThoughtSlot::new();
        let emitted_cancel = Arc::clone(&emitted);
        let weak_cancel = Arc::downgrade(&cancelled);
        push_thought_with(
            &flusher,
            &cancelled,
            "ok",
            t0,
            |text| lock(&emitted).push((2, text.to_owned())),
            || {},
        );
        push_thought_with(
            &flusher,
            &cancelled,
            "drop-me",
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((2, text.to_owned())),
            move || {
                if let Some(slot) = weak_cancel.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_cancel).push((2, text.to_owned()));
                    });
                }
            },
        );
        finish_thought_with(&cancelled, false, t0 + Duration::from_millis(10), |text| {
            lock(&emitted).push((2, text.to_owned()));
        });

        let old_id7 = ThoughtSlot::new();
        let emitted_old = Arc::clone(&emitted);
        let weak_old = Arc::downgrade(&old_id7);
        push_thought_with(
            &flusher,
            &old_id7,
            "old-lead",
            t0,
            |text| lock(&emitted).push((7, text.to_owned())),
            || {},
        );
        push_thought_with(
            &flusher,
            &old_id7,
            "old-tail",
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push((7, text.to_owned())),
            move || {
                if let Some(slot) = weak_old.upgrade() {
                    flush_thought_if_due_with(&slot, Instant::now(), |text| {
                        lock(&emitted_old).push((7, text.to_owned()));
                    });
                }
            },
        );
        finish_thought_with(&old_id7, true, t0 + Duration::from_millis(10), |text| {
            lock(&emitted).push((7, text.to_owned()));
        });
        let new_id7 = ThoughtSlot::new();
        push_thought_with(
            &flusher,
            &new_id7,
            "new-lead",
            t0 + Duration::from_millis(11),
            |text| lock(&emitted).push((7, text.to_owned())),
            || {},
        );

        thread::sleep(Duration::from_millis(220));
        flusher.stop();
        assert_eq!(
            *lock(&emitted),
            vec![
                (1, "lead".to_owned()),
                (1, chunk_a),
                (1, chunk_b),
                (2, "ok".to_owned()),
                (7, "old-lead".to_owned()),
                (7, "old-tail".to_owned()),
                (7, "new-lead".to_owned()),
            ]
        );
    }

    #[test]
    fn thought_flush_releases_buffer_for_sibling_progress() {
        let flusher = Arc::new(ThoughtFlusher::start().expect("start thought flusher"));
        let slot = Arc::new(ThoughtSlot::new());
        let emitted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let t0 = Instant::now();
        push_thought_with(
            &flusher,
            &slot,
            "lead",
            t0,
            |text| lock(&emitted).push(text.to_owned()),
            || {},
        );
        push_thought_with(
            &flusher,
            &slot,
            "trail",
            t0 + Duration::from_millis(5),
            |text| lock(&emitted).push(text.to_owned()),
            || {},
        );
        let due = t0 + Duration::from_millis(5) + THOUGHT_COALESCE + Duration::from_millis(1);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let flush_slot = Arc::clone(&slot);
        let flush_emitted = Arc::clone(&emitted);
        let blocked = thread::spawn(move || {
            flush_thought_if_due_with(&flush_slot, due, |text| {
                entered_tx.send(()).expect("entered");
                release_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("release");
                lock(&flush_emitted).push(text.to_owned());
            });
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("flush reaches I/O");
        assert_eq!(*lock(&emitted), vec!["lead".to_owned()]);

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let sibling_flusher = Arc::clone(&flusher);
        let sibling_slot = Arc::clone(&slot);
        let sibling_emitted = Arc::clone(&emitted);
        thread::spawn(move || {
            push_thought_with(
                &sibling_flusher,
                &sibling_slot,
                "sibling",
                due,
                |text| lock(&sibling_emitted).push(text.to_owned()),
                || {},
            );
            done_tx.send(()).expect("done");
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("sibling push progresses while thought I/O is blocked");
        release_tx.send(()).expect("release flush");
        blocked.join().expect("blocked flush ends");
        assert_eq!(*lock(&emitted), vec!["lead".to_owned(), "trail".to_owned()]);
        assert_eq!(lock(&slot.buf).buf, "sibling");
        flush_thought_now_with(&slot, due + Duration::from_millis(1), |text| {
            lock(&emitted).push(text.to_owned());
        });
        assert_eq!(
            *lock(&emitted),
            vec!["lead".to_owned(), "trail".to_owned(), "sibling".to_owned(),]
        );
        flusher.stop();
    }

    #[test]
    fn thought_timer_defers_while_writer_occupied() {
        let slot = ThoughtSlot::new();
        let emitted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let t0 = Instant::now();
        assert!(
            push_thought_snapshot(&slot, "lead", t0, |text| {
                lock(&emitted).push(text.to_owned());
            })
            .is_none()
        );
        let deadline =
            push_thought_snapshot(&slot, "trail", t0 + Duration::from_millis(5), |text| {
                lock(&emitted).push(text.to_owned());
            })
            .expect("trail schedules");
        let due = deadline + Duration::from_millis(1);
        let writer = Mutex::new(());
        let guard = writer.lock().expect("writer guard");
        let retry_at = flush_thought_due_locked(&slot, &writer, deadline, due, |_, text| {
            lock(&emitted).push(text.to_owned());
        });
        assert_eq!(retry_at, Some(due + THOUGHT_RETRY));
        assert_eq!(*lock(&emitted), vec!["lead".to_owned()]);
        assert_eq!(lock(&slot.buf).buf, "trail");
        let retry_next =
            flush_thought_due_locked(&slot, &writer, deadline, due + THOUGHT_RETRY, |_, text| {
                lock(&emitted).push(text.to_owned());
            });
        assert_eq!(retry_next, Some(due + THOUGHT_RETRY + THOUGHT_RETRY));
        assert_eq!(lock(&slot.buf).buf, "trail");
        drop(guard);
        let done = flush_thought_due_locked(
            &slot,
            &writer,
            deadline,
            due + THOUGHT_RETRY + Duration::from_millis(1),
            |_, text| {
                lock(&emitted).push(text.to_owned());
            },
        );
        assert_eq!(done, None);
        assert_eq!(*lock(&emitted), vec!["lead".to_owned(), "trail".to_owned()]);
        assert!(lock(&slot.buf).buf.is_empty());
        assert!(lock(&slot.buf).deadline.is_none());

        let later = push_thought_snapshot(
            &slot,
            "later",
            due + THOUGHT_RETRY + Duration::from_millis(2),
            |text| lock(&emitted).push(text.to_owned()),
        )
        .expect("later schedules");
        assert_ne!(later, deadline);
        let later_due = later + Duration::from_millis(1);
        let guard = writer.lock().expect("writer guard");
        let stale_retry =
            flush_thought_due_locked(&slot, &writer, deadline, later_due, |_, text| {
                lock(&emitted).push(text.to_owned());
            });
        assert_eq!(stale_retry, None, "a stale token reschedules nothing");
        assert_eq!(lock(&slot.buf).buf, "later");
        assert_eq!(lock(&slot.buf).deadline, Some(later));
        drop(guard);
        let stale_done =
            flush_thought_due_locked(&slot, &writer, deadline, later_due, |_, text| {
                lock(&emitted).push(text.to_owned());
            });
        assert_eq!(stale_done, None, "a stale token takes nothing");
        assert_eq!(lock(&slot.buf).buf, "later");
        assert_eq!(lock(&slot.buf).deadline, Some(later));
        let fresh = flush_thought_due_locked(&slot, &writer, later, later_due, |_, text| {
            lock(&emitted).push(text.to_owned());
        });
        assert_eq!(fresh, None);
        assert!(lock(&slot.buf).buf.is_empty());
        assert!(lock(&slot.buf).deadline.is_none());
        assert_eq!(
            *lock(&emitted),
            vec!["lead".to_owned(), "trail".to_owned(), "later".to_owned()]
        );
    }

    #[test]
    fn cancel_thought_does_not_wait_for_writer() {
        let op = Arc::new(Op::new(
            Kind::Observe,
            PathBuf::from("."),
            None,
            None,
            None,
            None,
        ));
        let emitted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let t0 = Instant::now();
        let _ = push_thought_snapshot(&op.thought, "lead", t0, |text| {
            lock(&emitted).push(text.to_owned());
        });
        let deadline = push_thought_snapshot(
            &op.thought,
            "trail",
            t0 + Duration::from_millis(5),
            |text| {
                lock(&emitted).push(text.to_owned());
            },
        )
        .expect("trail schedules");
        let writer = Mutex::new(());
        let guard = writer.lock().expect("writer guard");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let cancel_op = Arc::clone(&op);
        let cancel = thread::spawn(move || {
            cancel_op.cancel_thought();
            done_tx.send(()).expect("cancelled");
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("cancel does not wait for the writer");
        cancel.join().expect("cancel thread ends");
        {
            let slot = lock(&op.thought.buf);
            assert!(!slot.live);
            assert!(slot.buf.is_empty());
            assert!(slot.deadline.is_none());
        }
        drop(guard);
        let result = flush_thought_due_locked(
            &op.thought,
            &writer,
            deadline,
            deadline + Duration::from_millis(1),
            |_, text| {
                lock(&emitted).push(text.to_owned());
            },
        );
        assert_eq!(result, None);
        assert_eq!(*lock(&emitted), vec!["lead".to_owned()]);
    }

    #[test]
    fn counted_write_retries_interrupted_and_counts_backpressure() {
        let mut attempts = 0;
        let mut seen = Vec::new();
        let backpressure = AtomicUsize::new(0);
        let (written, result) = counted_write_with(
            b"abcdef",
            |bytes| {
                seen.push(bytes.len());
                let result = match attempts {
                    0 => Err(io::Error::from(ErrorKind::Interrupted)),
                    1 => Ok(3),
                    _ => Err(io::Error::from(ErrorKind::WouldBlock)),
                };
                attempts += 1;
                result
            },
            None,
            &|| {
                backpressure.fetch_add(1, Ordering::AcqRel);
            },
        );
        assert_eq!(written, 3);
        let error = result.expect_err("partial send fails");
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert!(
            write_failure_is_fatal(WriteMode::Nonblocking, written, &error),
            "partial framing failure severs the connection"
        );
        assert_eq!(seen, vec![6, 6, 3]);
        assert_eq!(attempts, 3);
        assert_eq!(backpressure.load(Ordering::Acquire), 1);

        let (written, result) = counted_write_with(
            b"frame",
            |_| Err(io::Error::from(ErrorKind::WouldBlock)),
            None,
            &|| {},
        );
        assert_eq!(written, 0);
        let error = result.expect_err("full socket refuses");
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert!(
            !write_failure_is_fatal(WriteMode::Nonblocking, written, &error),
            "a zero-byte nonblocking refusal is recoverable"
        );
        assert!(
            write_failure_is_fatal(WriteMode::Blocking, written, &error),
            "a blocking refusal severs the connection"
        );
        let fatal = io::Error::from(ErrorKind::BrokenPipe);
        assert!(
            write_failure_is_fatal(WriteMode::Nonblocking, 0, &fatal),
            "fatal socket errors sever the connection"
        );
    }

    #[test]
    fn nonblocking_send_returns_would_block_without_waiting() {
        let (mine, _theirs) = UnixStream::pair().expect("a socket pair opens");
        let chunk = [b'x'; 4096];
        let mut filled = false;
        for _ in 0..4096 {
            match send_nonblocking(&mine, &chunk) {
                Ok(0) => panic!("send wrote zero bytes"),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    filled = true;
                    break;
                }
                Err(error) => panic!("filling the socket failed: {error}"),
            }
        }
        assert!(filled, "the nonblocking send fills the socket");
        let start = Instant::now();
        let backpressure = AtomicUsize::new(0);
        let (written, result) = counted_write_with(
            b"frame",
            |bytes| send_nonblocking(&mine, bytes),
            Some(Instant::now() + NONBLOCKING_EINTR_CUTOFF),
            &|| {
                backpressure.fetch_add(1, Ordering::AcqRel);
            },
        );
        assert_eq!(written, 0);
        let error = result.expect_err("full socket refuses");
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert!(!write_failure_is_fatal(
            WriteMode::Nonblocking,
            written,
            &error
        ));
        assert_eq!(backpressure.load(Ordering::Acquire), 1);
        assert!(start.elapsed() < Duration::from_millis(200));
    }

    #[test]
    fn parse_line_rejects_escaped_spawn_and_nested_duplicates() {
        let escaped_dup = r#"{"id":1,"\u006fp":"\u0073pawn","cwd":"/tmp","source":"peer","prompt":"hi","prompt":"dup"}"#;
        assert_eq!(parse_line(escaped_dup), Err("a spawn field repeats"));

        let nested_dup = r#"{"id":2,"op":"\u0073pawn","cwd":"/tmp","source":"peer","prompt":"hi","extra":{"a":1,"a":2}}"#;
        assert_eq!(parse_line(nested_dup), Err("a spawn field repeats"));

        let hello_dup = r#"{"op":"hello","versions":[1],"versions":[1]}"#;
        assert_eq!(parse_line(hello_dup), Err("a field repeats"));

        let decision_nested_dup = r#"{"id":5,"op":"decision","action":"ab","decision":{"option":"allow","option":"deny"}}"#;
        assert_eq!(parse_line(decision_nested_dup), Err("a field repeats"));

        let non_spawn_progress =
            r#"{"id":3,"op":"send","cwd":"/tmp","handle":"h1","prompt":"hi","progress":false}"#;
        let (input, progress) = parse_line(non_spawn_progress).expect("send with progress=false");
        assert!(!progress);
        assert!(matches!(input, Input::Request(3, Request::Send { .. })));

        let status_with_progress = r#"{"id":4,"op":"status","cwd":"/tmp","progress":false}"#;
        assert!(parse_line(status_with_progress).is_err());
    }
}
