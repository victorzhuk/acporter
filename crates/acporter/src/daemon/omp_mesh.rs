//! Opt-in OMP agent mesh backend: passive, on-demand client for the local
//! OMP daemon's `agents` room (control protocol 1, mesh protocol 3).

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use session::peer;
use session::random_hex;
use session::supervisor::canonical_workspace;

use crate::board::clean;
use crate::ipc::{self, FrameReader};
use crate::telemetry::{fnv1a, workspace_key, workspace_label};

const OMP_CONTROL_PROTOCOL: u64 = 1;
const OMP_MESH_PROTOCOL: u64 = 3;
const JOIN_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const FAIL_COOLDOWN: Duration = Duration::from_secs(1);
const IDLE_LEAVE: Duration = Duration::from_secs(60);
const RECEIPT_DEADLINE: Duration = Duration::from_secs(40);
pub(crate) const DEFAULT_WAIT_SECS: u64 = 120;
pub(crate) const MAX_WAIT_SECS: u64 = 1800;
const MAX_PENDING: usize = 32;
const MAX_REPLY_BYTES: usize = 128 * 1024;
const MAX_TOKEN_BYTES: usize = 4096;
const TITLE_MAX_CHARS: usize = 120;
const DETAIL_MAX_CHARS: usize = 256;
const CONNECT_TICK: Duration = Duration::from_millis(25);
const REF_PREFIX: &[u8] = b"omp-mesh-peer:";

pub(crate) const UNCONFIRMED_WARNING: &str = "Delivery is unconfirmed: the peer may have received this message; repeating it could duplicate work.";

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Debug)]
pub(crate) struct MeshError {
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

impl MeshError {
    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            code: "mesh_unavailable",
            message: message.into(),
        }
    }

    fn untrusted(message: impl Into<String>) -> Self {
        Self {
            code: "mesh_untrusted",
            message: message.into(),
        }
    }

    fn incompatible(message: impl Into<String>) -> Self {
        Self {
            code: "mesh_incompatible",
            message: message.into(),
        }
    }

    fn busy() -> Self {
        Self {
            code: "busy",
            message: "peer message capacity reached (32 pending)".to_owned(),
        }
    }

    fn unknown_peer() -> Self {
        Self {
            code: "unknown_peer",
            message: "no live peer matches this reference in scope".to_owned(),
        }
    }

    fn self_peer() -> Self {
        Self {
            code: "self_peer",
            message: "cannot message the caller's own OMP session".to_owned(),
        }
    }

    fn cancelled() -> Self {
        Self {
            code: "cancelled",
            message: "peer message cancelled before dispatch".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CloseReason {
    Disabled,
    Disconnected,
}

impl CloseReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Disconnected => "disconnected",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SendOutcome {
    Replied {
        reply: String,
        truncated: bool,
    },
    NoReply {
        reason: &'static str,
    },
    Rejected {
        reason: &'static str,
        detail: String,
    },
    Unconfirmed {
        reason: &'static str,
    },
}

impl SendOutcome {
    pub(crate) fn to_value(&self) -> Value {
        match self {
            Self::Replied { reply, truncated } => json!({
                "outcome": "replied",
                "reply": reply,
                "truncated": truncated,
            }),
            Self::NoReply { reason } => json!({
                "outcome": "no_reply",
                "reason": reason,
            }),
            Self::Rejected { reason, detail } => json!({
                "outcome": "rejected",
                "reason": reason,
                "detail": detail,
            }),
            Self::Unconfirmed { reason } => json!({
                "outcome": "unconfirmed",
                "reason": reason,
                "warning": UNCONFIRMED_WARNING,
            }),
        }
    }
}

#[derive(Clone, Debug)]
struct RosterEntry {
    pid: u32,
    session_id: Option<String>,
    workspace: PathBuf,
    workspace_key: String,
    workspace_label: String,
    status: String,
    title: Option<String>,
    last_activity: Option<u64>,
    subagents: Option<u64>,
    peer_ref: Option<String>,
}

impl RosterEntry {
    fn to_public_value(&self) -> Value {
        json!({
            "peer": self.peer_ref,
            "status": self.status,
            "workspaceKey": self.workspace_key,
            "workspaceLabel": self.workspace_label,
            "title": self.title,
            "lastActivity": self.last_activity,
            "subagents": self.subagents,
        })
    }
}

enum SlotEvent {
    Admitted,
    Settled(SendOutcome),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Sending,
    Admitted,
}

struct PendingEntry {
    epoch: u64,
    target_pid: u32,
    send_id: String,
    wait_secs: u64,
    phase: Phase,
    tx: Sender<SlotEvent>,
}

struct ActiveLink {
    epoch: u64,
    ctrl_stream: UnixStream,
    room_stream: UnixStream,
    writer: Mutex<UnixStream>,
    reader_handle: Mutex<Option<JoinHandle<()>>>,
}

impl ActiveLink {
    fn shutdown_sockets(&self) {
        let _ = self.room_stream.shutdown(Shutdown::Both);
        let _ = self.ctrl_stream.shutdown(Shutdown::Both);
    }

    fn join_reader(&self) {
        if let Some(handle) = lock(&self.reader_handle).take() {
            let _ = handle.join();
        }
    }
}

struct MeshState {
    closed: bool,
    next_gen: u64,
    link: Option<Arc<ActiveLink>>,
    joining: bool,
    last_failure: Option<(Instant, MeshError)>,
    active_ops: usize,
    last_op_at: Instant,
    roster_ready: bool,
    roster: Vec<RosterEntry>,
    ref_map: HashMap<String, u32>,
    pending: HashMap<String, PendingEntry>,
    pending_by_id: HashMap<String, String>,
}

enum CancelState {
    Prepared,
    CancelledBeforeSend,
    Committed {
        mesh: Weak<OmpMesh>,
        sender: String,
        epoch: u64,
    },
}

/// Cancellation handle shared between the connection reader and one in-flight
/// `peer-send` operation.
pub(crate) struct MeshCancel {
    state: Mutex<CancelState>,
}

impl MeshCancel {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CancelState::Prepared),
        })
    }

    fn is_cancelled(&self) -> bool {
        matches!(*lock(&self.state), CancelState::CancelledBeforeSend)
    }

    /// Commits this send right before writing the first byte. Returns `false`
    /// if cancellation already won before dispatch.
    fn commit(&self, mesh: &Arc<OmpMesh>, sender: &str, epoch: u64) -> bool {
        let mut state = lock(&self.state);
        match *state {
            CancelState::Prepared => {
                *state = CancelState::Committed {
                    mesh: Arc::downgrade(mesh),
                    sender: sender.to_owned(),
                    epoch,
                };
                true
            }
            CancelState::CancelledBeforeSend => false,
            CancelState::Committed { .. } => true,
        }
    }

    pub(crate) fn cancel(&self) {
        let target = {
            let mut state = lock(&self.state);
            match std::mem::replace(&mut *state, CancelState::CancelledBeforeSend) {
                CancelState::Prepared | CancelState::CancelledBeforeSend => None,
                CancelState::Committed {
                    mesh,
                    sender,
                    epoch,
                } => {
                    *state = CancelState::Committed {
                        mesh: mesh.clone(),
                        sender: sender.clone(),
                        epoch,
                    };
                    Some((mesh, sender, epoch))
                }
            }
        };
        if let Some((mesh, sender, epoch)) = target
            && let Some(mesh) = mesh.upgrade()
        {
            mesh.cancel_pending(epoch, &sender);
        }
    }
}

struct ActiveOpGuard {
    mesh: Arc<OmpMesh>,
}

impl Drop for ActiveOpGuard {
    fn drop(&mut self) {
        let mut state = lock(&self.mesh.state);
        state.active_ops = state.active_ops.saturating_sub(1);
        state.last_op_at = Instant::now();
    }
}

pub(crate) struct OmpMesh {
    configured_dir: Option<PathBuf>,
    uid: u32,
    idle_leave: Duration,
    receipt_deadline: Duration,
    state: Mutex<MeshState>,
    cv: Condvar,
}

impl OmpMesh {
    pub(crate) fn new(configured_dir: Option<PathBuf>, uid: u32) -> Arc<Self> {
        Self::with_timeouts(configured_dir, uid, IDLE_LEAVE, RECEIPT_DEADLINE)
    }

    pub(crate) fn with_timeouts(
        configured_dir: Option<PathBuf>,
        uid: u32,
        idle_leave: Duration,
        receipt_deadline: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            configured_dir,
            uid,
            idle_leave,
            receipt_deadline,
            state: Mutex::new(MeshState {
                closed: false,
                next_gen: 0,
                link: None,
                joining: false,
                last_failure: None,
                active_ops: 0,
                last_op_at: Instant::now(),
                roster_ready: false,
                roster: Vec::new(),
                ref_map: HashMap::new(),
                pending: HashMap::new(),
                pending_by_id: HashMap::new(),
            }),
            cv: Condvar::new(),
        })
    }

    pub(crate) fn configured_dir(&self) -> Option<&Path> {
        self.configured_dir.as_deref()
    }

    pub(crate) fn peers(self: &Arc<Self>, scope: Option<&Path>) -> Result<Vec<Value>, MeshError> {
        let _guard = self.enter_op()?;
        self.ensure_joined()?;
        let scope_key = scope.map(workspace_key);
        let state = lock(&self.state);
        if state.closed {
            return Err(MeshError::unavailable("OMP mesh backend is disabled"));
        }
        let mut records: Vec<(String, String, String, String, Value)> = state
            .roster
            .iter()
            .filter(|entry| {
                scope_key
                    .as_deref()
                    .is_none_or(|key| entry.workspace_key == key)
            })
            .map(|entry| {
                (
                    entry.workspace_label.clone(),
                    entry.workspace_key.clone(),
                    entry.title.clone().unwrap_or_default(),
                    entry.peer_ref.clone().unwrap_or_default(),
                    entry.to_public_value(),
                )
            })
            .collect();
        records.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then(a.1.cmp(&b.1))
                .then(a.2.cmp(&b.2))
                .then(a.3.cmp(&b.3))
        });
        Ok(records.into_iter().map(|r| r.4).collect())
    }

    pub(crate) fn send(
        self: &Arc<Self>,
        scope: Option<&Path>,
        caller_pid: Option<libc::pid_t>,
        peer_ref: &str,
        prompt: &str,
        wait_secs: u64,
        cancel: Arc<MeshCancel>,
    ) -> Result<SendOutcome, MeshError> {
        let _guard = self.enter_op()?;
        if cancel.is_cancelled() {
            return Err(MeshError::cancelled());
        }
        {
            let state = lock(&self.state);
            if state.pending.len() >= MAX_PENDING {
                return Err(MeshError::busy());
            }
        }
        let link = self.ensure_joined()?;
        if cancel.is_cancelled() {
            return Err(MeshError::cancelled());
        }
        let scope_key = scope.map(workspace_key);
        let (tx, rx) = mpsc::channel();
        let sender = format!(
            "r-{}",
            random_hex(16).ok_or_else(|| MeshError::unavailable("cannot generate sender id"))?
        );
        let send_id = format!(
            "s-{}",
            random_hex(16).ok_or_else(|| MeshError::unavailable("cannot generate send id"))?
        );
        let epoch = link.epoch;

        let target_pid = {
            let mut state = lock(&self.state);
            if state.closed {
                return Err(MeshError::unavailable("OMP mesh backend is disabled"));
            }
            if state
                .link
                .as_ref()
                .is_none_or(|active| active.epoch != epoch)
            {
                return Err(MeshError::unavailable("OMP mesh link closed before send"));
            }
            if state.pending.len() >= MAX_PENDING {
                return Err(MeshError::busy());
            }
            let Some(&pid) = state.ref_map.get(peer_ref) else {
                return Err(MeshError::unknown_peer());
            };
            let matches_scope = scope_key.as_deref().is_none_or(|key| {
                state
                    .roster
                    .iter()
                    .any(|entry| entry.pid == pid && entry.workspace_key == key)
            });
            if !matches_scope {
                return Err(MeshError::unknown_peer());
            }
            if let Some(caller) = caller_pid
                && peer::is_ancestor(caller, pid as libc::pid_t)
            {
                return Err(MeshError::self_peer());
            }
            state.pending_by_id.insert(send_id.clone(), sender.clone());
            state.pending.insert(
                sender.clone(),
                PendingEntry {
                    epoch,
                    target_pid: pid,
                    send_id: send_id.clone(),
                    wait_secs,
                    phase: Phase::Sending,
                    tx,
                },
            );
            pid
        };

        let frame = format!(
            "{}\n",
            json!({
                "t": "send",
                "id": send_id,
                "toPid": target_pid,
                "to": "Main",
                "from": sender,
                "body": prompt,
            })
        );
        let write_result = {
            let mut writer = lock(&link.writer);
            if !cancel.commit(self, &sender, epoch) {
                drop(writer);
                self.remove_pending_before_send(epoch, &sender);
                return Err(MeshError::cancelled());
            }
            write_frame_timeout(&mut writer, frame.as_bytes(), WRITE_TIMEOUT)
        };
        if write_result.is_err() {
            self.retire_link(epoch, CloseReason::Disconnected);
            return Ok(drain_settled_or(
                &rx,
                SendOutcome::Unconfirmed {
                    reason: CloseReason::Disconnected.as_str(),
                },
            ));
        }

        let mut deadline = Instant::now() + self.receipt_deadline;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(remaining) {
                Ok(SlotEvent::Admitted) => {
                    deadline = Instant::now() + Duration::from_secs(wait_secs);
                }
                Ok(SlotEvent::Settled(outcome)) => return Ok(outcome),
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(outcome) = self.timeout_pending(epoch, &sender) {
                        return Ok(outcome);
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Ok(SendOutcome::Unconfirmed {
                        reason: CloseReason::Disconnected.as_str(),
                    });
                }
            }
        }
    }

    pub(crate) fn expire_idle(self: &Arc<Self>) {
        let to_close = {
            let state = lock(&self.state);
            let Some(link) = state.link.as_ref() else {
                return;
            };
            if state.active_ops == 0
                && state.pending.is_empty()
                && state.last_op_at.elapsed() >= self.idle_leave
            {
                Some(link.epoch)
            } else {
                None
            }
        };
        if let Some(epoch) = to_close {
            self.retire_link(epoch, CloseReason::Disconnected);
        }
    }

    pub(crate) fn close(&self, reason: CloseReason) {
        let retired = {
            let mut state = lock(&self.state);
            state.closed = true;
            let link = state.link.take();
            if link.is_some() {
                state.roster_ready = false;
                state.roster.clear();
                state.ref_map.clear();
                settle_all(&mut state, reason.as_str());
            }
            self.cv.notify_all();
            link
        };
        if let Some(link) = retired {
            link.shutdown_sockets();
            link.join_reader();
        }
    }

    fn enter_op(self: &Arc<Self>) -> Result<ActiveOpGuard, MeshError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(MeshError::unavailable("OMP mesh backend is disabled"));
        }
        state.active_ops += 1;
        state.last_op_at = Instant::now();
        Ok(ActiveOpGuard {
            mesh: Arc::clone(self),
        })
    }

    fn ensure_joined(self: &Arc<Self>) -> Result<Arc<ActiveLink>, MeshError> {
        let deadline = Instant::now() + JOIN_TIMEOUT;
        let epoch = {
            let mut state = lock(&self.state);
            loop {
                if state.closed {
                    return Err(MeshError::unavailable("OMP mesh backend is disabled"));
                }
                if let Some(link) = &state.link {
                    if state.roster_ready {
                        return Ok(Arc::clone(link));
                    }
                } else if !state.joining {
                    if let Some((at, err)) = &state.last_failure
                        && at.elapsed() < FAIL_COOLDOWN
                    {
                        return Err(err.clone());
                    }
                    state.joining = true;
                    state.next_gen += 1;
                    break state.next_gen;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(MeshError::unavailable("timed out joining OMP daemon"));
                }
                state = self
                    .cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        };

        let result = self.open_and_attach(epoch, deadline);
        let (link, room_reader) = match result {
            Ok(pair) => pair,
            Err(err) => {
                let mut state = lock(&self.state);
                state.joining = false;
                state.last_failure = Some((Instant::now(), err.clone()));
                self.cv.notify_all();
                return Err(err);
            }
        };

        {
            let mut state = lock(&self.state);
            if state.closed {
                state.joining = false;
                self.cv.notify_all();
                drop(state);
                link.shutdown_sockets();
                return Err(MeshError::unavailable("OMP mesh backend is disabled"));
            }
            state.link = Some(Arc::clone(&link));
            state.roster_ready = false;
            state.roster.clear();
            state.ref_map.clear();
            state.joining = false;
            state.last_failure = None;
            state.last_op_at = Instant::now();
            let mesh_weak = Arc::downgrade(self);
            let link_for_reader = Arc::clone(&link);
            match thread::Builder::new()
                .name("omp-mesh-reader".to_owned())
                .spawn(move || reader_loop(mesh_weak, link_for_reader, room_reader))
            {
                Ok(handle) => {
                    *lock(&link.reader_handle) = Some(handle);
                    self.cv.notify_all();
                }
                Err(e) => {
                    state.link = None;
                    let err = MeshError::unavailable(format!("cannot spawn mesh reader: {e}"));
                    state.last_failure = Some((Instant::now(), err.clone()));
                    self.cv.notify_all();
                    drop(state);
                    link.shutdown_sockets();
                    return Err(err);
                }
            }
        }

        let mut state = lock(&self.state);
        while !state.roster_ready {
            if state.closed {
                return Err(MeshError::unavailable("OMP mesh backend is disabled"));
            }
            if state
                .link
                .as_ref()
                .is_none_or(|active| active.epoch != epoch)
            {
                let err = MeshError::unavailable("OMP mesh link closed during join");
                state.last_failure = Some((Instant::now(), err.clone()));
                return Err(err);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let err = MeshError::unavailable("timed out waiting for OMP roster");
                state.last_failure = Some((Instant::now(), err.clone()));
                drop(state);
                self.retire_link(epoch, CloseReason::Disconnected);
                return Err(err);
            }
            state = self
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        Ok(link)
    }

    fn open_and_attach(
        self: &Arc<Self>,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(Arc<ActiveLink>, FrameReader), MeshError> {
        let dir = resolve_daemon_dir(self.configured_dir.as_deref(), |name| {
            std::env::var_os(name)
        })?;
        let token = verify_and_read_token(&dir, self.uid)?;
        let sock_path = dir.join("daemon.sock");
        verify_socket_path(&sock_path, self.uid)?;

        let ctrl_stream = connect_trusted(&sock_path, self.uid, deadline)?;
        let mut ctrl_reader = FrameReader::new(&ctrl_stream)
            .map_err(|e| MeshError::unavailable(format!("cannot read OMP control socket: {e}")))?;
        send_hello(&ctrl_stream, &token, deadline)?;
        let welcome = read_welcome(&mut ctrl_reader, deadline)?;
        verify_versions(&welcome)?;

        let open_frame = format!(
            "{}\n",
            json!({
                "id": "1",
                "op": "open",
                "kind": "agents",
                "scope": { "kind": "global" },
                "key": "room",
                "label": "agent mesh",
            })
        );
        ipc::write_frame_bounded(&ctrl_stream, &open_frame, deadline)
            .map_err(|e| MeshError::unavailable(format!("cannot open OMP agents room: {e}")))?;
        let open_reply = read_json_bounded(&mut ctrl_reader, deadline)?;
        if open_reply.get("id").and_then(Value::as_str) != Some("1")
            || open_reply.get("ok").and_then(Value::as_bool) != Some(true)
        {
            return Err(MeshError::unavailable("OMP daemon refused room open"));
        }
        let unit_id = open_reply
            .pointer("/result/unit/id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| MeshError::unavailable("OMP open reply omitted unit id"))?
            .to_owned();

        let room_stream = connect_trusted(&sock_path, self.uid, deadline)?;
        let mut room_reader = FrameReader::new(&room_stream)
            .map_err(|e| MeshError::unavailable(format!("cannot read OMP room socket: {e}")))?;
        send_hello(&room_stream, &token, deadline)?;
        let room_welcome = read_welcome(&mut room_reader, deadline)?;
        verify_versions(&room_welcome)?;

        let attach_frame = format!(
            "{}\n",
            json!({ "id": "2", "op": "attach", "unit": unit_id })
        );
        ipc::write_frame_bounded(&room_stream, &attach_frame, deadline)
            .map_err(|e| MeshError::unavailable(format!("cannot attach to OMP room: {e}")))?;
        let attach_reply = read_json_bounded(&mut room_reader, deadline)?;
        if attach_reply.get("id").and_then(Value::as_str) != Some("2")
            || attach_reply.get("ok").and_then(Value::as_bool) != Some(true)
        {
            return Err(MeshError::unavailable("OMP daemon refused room attach"));
        }

        let state_frame = format!(
            "{}\n",
            json!({
                "t": "state",
                "state": {
                    "project": "/",
                    "sessionFile": null,
                    "status": "idle",
                    "agents": [],
                    "title": "acporter",
                }
            })
        );
        ipc::write_frame_bounded(&room_stream, &state_frame, deadline)
            .map_err(|e| MeshError::unavailable(format!("cannot publish OMP presence: {e}")))?;

        let writer_stream = room_stream
            .try_clone()
            .map_err(|e| MeshError::unavailable(format!("cannot clone OMP room socket: {e}")))?;
        let _ = room_stream.set_read_timeout(None);
        let link = Arc::new(ActiveLink {
            epoch,
            ctrl_stream,
            room_stream,
            writer: Mutex::new(writer_stream),
            reader_handle: Mutex::new(None),
        });

        Ok((link, room_reader))
    }

    fn retire_link(&self, epoch: u64, reason: CloseReason) {
        let retired = {
            let mut state = lock(&self.state);
            if state
                .link
                .as_ref()
                .is_none_or(|active| active.epoch != epoch)
            {
                return;
            }
            let link = state.link.take();
            state.roster_ready = false;
            state.roster.clear();
            state.ref_map.clear();
            settle_all(&mut state, reason.as_str());
            self.cv.notify_all();
            link
        };
        if let Some(link) = retired {
            link.shutdown_sockets();
            if thread::current().name() != Some("omp-mesh-reader") {
                link.join_reader();
            }
        }
    }

    fn remove_pending_before_send(&self, epoch: u64, sender: &str) {
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        if let Some(entry) = state.pending.remove(sender) {
            state.pending_by_id.remove(&entry.send_id);
        }
    }

    fn cancel_pending(&self, epoch: u64, sender: &str) {
        let mut state = lock(&self.state);
        if let Some(entry) = state.pending.get(sender)
            && entry.epoch == epoch
        {
            let entry = state.pending.remove(sender).expect("checked above");
            state.pending_by_id.remove(&entry.send_id);
            let outcome = match entry.phase {
                Phase::Sending => SendOutcome::Unconfirmed {
                    reason: "cancelled",
                },
                Phase::Admitted => SendOutcome::NoReply {
                    reason: "cancelled",
                },
            };
            let _ = entry.tx.send(SlotEvent::Settled(outcome));
        }
    }

    fn timeout_pending(&self, epoch: u64, sender: &str) -> Option<SendOutcome> {
        let mut state = lock(&self.state);
        let entry = state.pending.get(sender)?;
        if entry.epoch != epoch {
            return None;
        }
        let entry = state.pending.remove(sender).expect("checked above");
        state.pending_by_id.remove(&entry.send_id);
        Some(match entry.phase {
            Phase::Sending => SendOutcome::Unconfirmed { reason: "deadline" },
            Phase::Admitted => SendOutcome::NoReply { reason: "deadline" },
        })
    }

    fn apply_roster(&self, epoch: u64, peers: Vec<RawPeer>) {
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        let self_pid = std::process::id();
        let filtered: Vec<RawPeer> = peers.into_iter().filter(|p| p.pid != self_pid).collect();
        let (entries, ref_map) = build_roster(filtered);
        let live_pids: HashSet<u32> = entries.iter().map(|e| e.pid).collect();
        state.roster = entries;
        state.ref_map = ref_map;
        state.roster_ready = true;
        settle_departed(&mut state, &live_pids);
        self.cv.notify_all();
    }

    fn apply_peer(&self, epoch: u64, peer: RawPeer) {
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        if peer.pid == std::process::id() {
            return;
        }
        let mut raw: Vec<RawPeer> = state
            .roster
            .iter()
            .filter(|e| e.pid != peer.pid)
            .map(RosterEntry::to_raw)
            .collect();
        raw.push(peer);
        let (entries, ref_map) = build_roster(raw);
        state.roster = entries;
        state.ref_map = ref_map;
    }

    fn apply_receipt(&self, epoch: u64, send_id: &str, outcome: &str, error_text: Option<&str>) {
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        let Some(sender) = state.pending_by_id.remove(send_id) else {
            return;
        };
        let Some(entry) = state.pending.get_mut(&sender) else {
            return;
        };
        if entry.epoch != epoch || entry.phase != Phase::Sending {
            return;
        }
        match outcome {
            "injected" | "woken" | "revived" => {
                if entry.wait_secs == 0 {
                    let entry = state.pending.remove(&sender).expect("checked above");
                    let _ = entry.tx.send(SlotEvent::Settled(SendOutcome::NoReply {
                        reason: "not_requested",
                    }));
                } else {
                    entry.phase = Phase::Admitted;
                    let _ = entry.tx.send(SlotEvent::Admitted);
                }
            }
            "failed" => {
                let target_pid = entry.target_pid;
                let entry = state.pending.remove(&sender).expect("checked above");
                let text = error_text.unwrap_or("");
                let settled = classify_failure(target_pid, text);
                let _ = entry.tx.send(SlotEvent::Settled(settled));
            }
            _ => {
                let entry = state.pending.remove(&sender).expect("checked above");
                let _ = entry.tx.send(SlotEvent::Settled(SendOutcome::Unconfirmed {
                    reason: "unknown",
                }));
            }
        }
    }

    fn handle_deliver(
        &self,
        epoch: u64,
        deliver_id: &str,
        from_pid: u32,
        to: &str,
        body: &str,
        progress: bool,
    ) -> Value {
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return refused_receipt(
                deliver_id,
                to,
                "Refused: acporter accepts correlated replies only.",
            );
        }
        let Some(entry) = state.pending.get(to) else {
            return refused_receipt(
                deliver_id,
                to,
                "Refused: acporter accepts correlated replies only.",
            );
        };
        if entry.epoch != epoch {
            return refused_receipt(
                deliver_id,
                to,
                "Refused: acporter accepts correlated replies only.",
            );
        }
        if entry.target_pid != from_pid {
            return refused_receipt(deliver_id, to, "Refused: unexpected reply sender.");
        }
        if progress {
            return positive_receipt(deliver_id, to);
        }
        let entry = state.pending.remove(to).expect("checked above");
        state.pending_by_id.remove(&entry.send_id);
        let (reply, truncated) = truncate_utf8(body, MAX_REPLY_BYTES);
        let _ = entry.tx.send(SlotEvent::Settled(SendOutcome::Replied {
            reply,
            truncated,
        }));
        positive_receipt(deliver_id, to)
    }
}

fn positive_receipt(id: &str, to: &str) -> Value {
    json!({"t": "receipt", "id": id, "receipt": {"to": to, "outcome": "injected"}})
}

fn refused_receipt(id: &str, to: &str, error: &str) -> Value {
    json!({"t": "receipt", "id": id, "receipt": {"to": to, "outcome": "failed", "error": error}})
}

fn classify_failure(target_pid: u32, text: &str) -> SendOutcome {
    if text == format!("No live omp instance with pid {target_pid}.") {
        SendOutcome::Rejected {
            reason: "not_found",
            detail: sanitize_bounded(text, DETAIL_MAX_CHARS),
        }
    } else if text.starts_with("Refused: ") {
        SendOutcome::Rejected {
            reason: "refused",
            detail: sanitize_bounded(text, DETAIL_MAX_CHARS),
        }
    } else if text == "Delivery unconfirmed (timed out)." {
        SendOutcome::Unconfirmed { reason: "deadline" }
    } else if text == format!("Instance {target_pid} left.") {
        SendOutcome::Unconfirmed {
            reason: "peer_left",
        }
    } else {
        SendOutcome::Unconfirmed { reason: "unknown" }
    }
}

fn drain_settled_or(rx: &mpsc::Receiver<SlotEvent>, fallback: SendOutcome) -> SendOutcome {
    while let Ok(event) = rx.try_recv() {
        if let SlotEvent::Settled(outcome) = event {
            return outcome;
        }
    }
    fallback
}

fn settle_all(state: &mut MeshState, reason: &'static str) {
    let entries: Vec<PendingEntry> = state.pending.drain().map(|(_, e)| e).collect();
    state.pending_by_id.clear();
    for entry in entries {
        let outcome = match entry.phase {
            Phase::Sending => SendOutcome::Unconfirmed { reason },
            Phase::Admitted => SendOutcome::NoReply { reason },
        };
        let _ = entry.tx.send(SlotEvent::Settled(outcome));
    }
}

fn settle_departed(state: &mut MeshState, live_pids: &HashSet<u32>) {
    let gone: Vec<String> = state
        .pending
        .iter()
        .filter(|(_, e)| !live_pids.contains(&e.target_pid))
        .map(|(k, _)| k.clone())
        .collect();
    for sender in gone {
        if let Some(entry) = state.pending.remove(&sender) {
            state.pending_by_id.remove(&entry.send_id);
            let outcome = match entry.phase {
                Phase::Sending => SendOutcome::Unconfirmed {
                    reason: "peer_left",
                },
                Phase::Admitted => SendOutcome::NoReply {
                    reason: "peer_left",
                },
            };
            let _ = entry.tx.send(SlotEvent::Settled(outcome));
        }
    }
}

struct RawPeer {
    pid: u32,
    project: String,
    cwd: Option<String>,
    session_id: Option<String>,
    status: String,
    title: Option<String>,
    last_activity: Option<u64>,
    subagents: Option<u64>,
}

impl RosterEntry {
    fn to_raw(&self) -> RawPeer {
        RawPeer {
            pid: self.pid,
            project: self.workspace.to_string_lossy().into_owned(),
            cwd: None,
            session_id: self.session_id.clone(),
            status: self.status.clone(),
            title: self.title.clone(),
            last_activity: self.last_activity,
            subagents: self.subagents,
        }
    }
}

fn parse_raw_peer(value: &Value) -> Option<RawPeer> {
    let obj = value.as_object()?;
    let pid_u64 = obj.get("pid")?.as_u64()?;
    let pid = u32::try_from(pid_u64).ok().filter(|&p| p > 0)?;
    let project = obj.get("project")?.as_str()?.to_owned();
    let status = obj.get("status")?.as_str()?.to_owned();
    let cwd = obj
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let session_id = obj
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let title = obj.get("title").and_then(Value::as_str).map(str::to_owned);
    let last_activity = obj.get("lastActivity").and_then(Value::as_u64);
    let subagents = obj
        .get("agents")
        .and_then(Value::as_array)
        .map(|arr| arr.len() as u64);
    Some(RawPeer {
        pid,
        project,
        cwd,
        session_id,
        status,
        title,
        last_activity,
        subagents,
    })
}

fn build_roster(raw: Vec<RawPeer>) -> (Vec<RosterEntry>, HashMap<String, u32>) {
    let mut pid_counts: HashMap<u32, usize> = HashMap::new();
    let mut ref_counts: HashMap<String, usize> = HashMap::new();
    let mut prelim: Vec<(RawPeer, Option<String>)> = Vec::with_capacity(raw.len());
    for peer in raw {
        *pid_counts.entry(peer.pid).or_insert(0) += 1;
        let candidate = peer
            .session_id
            .as_deref()
            .map(|sid| peer_reference(peer.pid, sid));
        if let Some(ref r) = candidate {
            *ref_counts.entry(r.clone()).or_insert(0) += 1;
        }
        prelim.push((peer, candidate));
    }

    let mut entries = Vec::with_capacity(prelim.len());
    let mut ref_map = HashMap::new();
    for (peer, candidate) in prelim {
        let ws_raw = peer.cwd.as_deref().unwrap_or(peer.project.as_str());
        let workspace =
            canonical_workspace(Path::new(ws_raw)).unwrap_or_else(|_| PathBuf::from(ws_raw));
        let ws_key = workspace_key(&workspace);
        let ws_label = clean(&workspace_label(&workspace));
        let title = peer
            .title
            .as_deref()
            .map(|t| sanitize_bounded(t, TITLE_MAX_CHARS));
        let status = clean(&peer.status);
        let peer_ref = candidate
            .filter(|r| pid_counts.get(&peer.pid) == Some(&1) && ref_counts.get(r) == Some(&1));
        if let Some(ref r) = peer_ref {
            ref_map.insert(r.clone(), peer.pid);
        }
        entries.push(RosterEntry {
            pid: peer.pid,
            session_id: peer.session_id,
            workspace,
            workspace_key: ws_key,
            workspace_label: ws_label,
            status,
            title,
            last_activity: peer.last_activity,
            subagents: peer.subagents,
            peer_ref,
        });
    }
    (entries, ref_map)
}

fn peer_reference(pid: u32, session_id: &str) -> String {
    let mut bytes = Vec::with_capacity(REF_PREFIX.len() + 16 + session_id.len());
    bytes.extend_from_slice(REF_PREFIX);
    bytes.extend_from_slice(pid.to_string().as_bytes());
    bytes.push(b':');
    bytes.extend_from_slice(session_id.as_bytes());
    let forward = fnv1a(&bytes);
    bytes.reverse();
    let backward = fnv1a(&bytes);
    format!("p-{forward:016x}{backward:016x}")
}

fn sanitize_bounded(text: &str, max_chars: usize) -> String {
    let cleaned = clean(text);
    if cleaned.chars().count() <= max_chars {
        return cleaned;
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = cleaned.chars().take(keep).collect();
    out.push('…');
    out
}

fn truncate_utf8(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_owned(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_owned(), true)
}

fn reader_loop(mesh_weak: Weak<OmpMesh>, link: Arc<ActiveLink>, mut reader: FrameReader) {
    let epoch = link.epoch;
    while let Ok(Some(line)) = reader.read_frame() {
        let Some(mesh) = mesh_weak.upgrade() else {
            return;
        };
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            mesh.retire_link(epoch, CloseReason::Disconnected);
            return;
        };
        let Some(obj) = value.as_object() else {
            mesh.retire_link(epoch, CloseReason::Disconnected);
            return;
        };
        let Some(tag) = obj.get("t").and_then(Value::as_str) else {
            mesh.retire_link(epoch, CloseReason::Disconnected);
            return;
        };
        match tag {
            "roster" => {
                let Some(arr) = obj.get("peers").and_then(Value::as_array) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let mut peers = Vec::with_capacity(arr.len());
                for item in arr {
                    let Some(peer) = parse_raw_peer(item) else {
                        mesh.retire_link(epoch, CloseReason::Disconnected);
                        return;
                    };
                    peers.push(peer);
                }
                mesh.apply_roster(epoch, peers);
            }
            "peer" => {
                let Some(peer) = obj.get("peer").and_then(parse_raw_peer) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                mesh.apply_peer(epoch, peer);
            }
            "receipt" => {
                let Some(id) = obj.get("id").and_then(Value::as_str) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Some(receipt) = obj.get("receipt").and_then(Value::as_object) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Some(outcome) = receipt.get("outcome").and_then(Value::as_str) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let error_text = receipt.get("error").and_then(Value::as_str);
                mesh.apply_receipt(epoch, id, outcome, error_text);
            }
            "deliver" => {
                let Some(id) = obj.get("id").and_then(Value::as_str) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Some(from_pid_u64) = obj.get("fromPid").and_then(Value::as_u64) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Ok(from_pid) = u32::try_from(from_pid_u64) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Some(to) = obj.get("to").and_then(Value::as_str) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let Some(body) = obj.get("body").and_then(Value::as_str) else {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                };
                let progress = obj.get("progress").and_then(Value::as_bool) == Some(true);
                let reply = mesh.handle_deliver(epoch, id, from_pid, to, body, progress);
                let frame = format!("{reply}\n");
                let write_res = {
                    let mut writer = lock(&link.writer);
                    write_frame_timeout(&mut writer, frame.as_bytes(), WRITE_TIMEOUT)
                };
                if write_res.is_err() {
                    mesh.retire_link(epoch, CloseReason::Disconnected);
                    return;
                }
            }
            _ => {}
        }
    }
    if let Some(mesh) = mesh_weak.upgrade() {
        mesh.retire_link(epoch, CloseReason::Disconnected);
    }
}

fn resolve_daemon_dir(
    configured: Option<&Path>,
    get_env: impl Fn(&str) -> Option<OsString>,
) -> Result<PathBuf, MeshError> {
    if let Some(dir) = configured {
        return Ok(dir.to_path_buf());
    }
    if let Some(dir) = get_env("OMP_DAEMON_DIR") {
        let path = PathBuf::from(dir);
        if path.is_absolute() {
            return Ok(path);
        }
    }
    if let Some(xdg_state) = get_env("XDG_STATE_HOME") {
        let base = PathBuf::from(xdg_state);
        if base.is_absolute() {
            let omp_root = base.join("omp");
            if fs::symlink_metadata(&omp_root).is_ok() {
                return Ok(omp_root.join("run/daemon"));
            }
        }
    }
    if let Some(home) = get_env("HOME") {
        let path = PathBuf::from(home);
        if path.is_absolute() {
            return Ok(path.join(".omp/run/daemon"));
        }
    }
    Err(MeshError::unavailable(
        "cannot determine OMP daemon directory",
    ))
}

fn verify_and_read_token(dir: &Path, uid: u32) -> Result<String, MeshError> {
    let dir_meta = match fs::symlink_metadata(dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(MeshError::unavailable(
                "OMP daemon directory does not exist",
            ));
        }
        Err(e) => {
            return Err(MeshError::unavailable(format!(
                "cannot inspect OMP daemon directory: {e}"
            )));
        }
    };
    if dir_meta.file_type().is_symlink() || !dir_meta.file_type().is_dir() {
        return Err(MeshError::untrusted(
            "OMP daemon directory must be a real directory",
        ));
    }
    if dir_meta.uid() != uid {
        return Err(MeshError::untrusted(
            "OMP daemon directory is owned by another user",
        ));
    }
    if dir_meta.mode() & 0o022 != 0 {
        return Err(MeshError::untrusted(
            "OMP daemon directory must not be writable by group or others",
        ));
    }

    let token_path = dir.join("token");
    let c_path = std::ffi::CString::new(token_path.as_os_str().as_bytes())
        .map_err(|_| MeshError::untrusted("OMP token path contains NUL"))?;
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let err = io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ENOENT) => Err(MeshError::unavailable("OMP daemon token is missing")),
            Some(libc::ELOOP) => Err(MeshError::untrusted(
                "OMP daemon token must not be a symlink",
            )),
            _ => Err(MeshError::unavailable(format!(
                "cannot open OMP daemon token: {err}"
            ))),
        };
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    let meta = file
        .metadata()
        .map_err(|e| MeshError::unavailable(format!("cannot inspect OMP token: {e}")))?;
    if !meta.file_type().is_file() {
        return Err(MeshError::untrusted(
            "OMP daemon token must be a regular file",
        ));
    }
    if meta.uid() != uid {
        return Err(MeshError::untrusted(
            "OMP daemon token is owned by another user",
        ));
    }
    if meta.mode() & 0o077 != 0 {
        return Err(MeshError::untrusted(
            "OMP daemon token must not grant group or other access",
        ));
    }
    if meta.len() > MAX_TOKEN_BYTES as u64 {
        return Err(MeshError::untrusted("OMP daemon token exceeds size limit"));
    }
    let mut buf = Vec::new();
    file.by_ref()
        .take((MAX_TOKEN_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| MeshError::unavailable(format!("cannot read OMP token: {e}")))?;
    if buf.len() > MAX_TOKEN_BYTES {
        return Err(MeshError::untrusted("OMP daemon token exceeds size limit"));
    }
    let text = String::from_utf8(buf)
        .map_err(|_| MeshError::untrusted("OMP daemon token is not valid UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(MeshError::unavailable("OMP daemon token is empty"));
    }
    Ok(trimmed.to_owned())
}

fn verify_socket_path(socket: &Path, uid: u32) -> Result<(), MeshError> {
    let meta = match fs::symlink_metadata(socket) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(MeshError::unavailable("OMP daemon socket is missing"));
        }
        Err(e) => {
            return Err(MeshError::unavailable(format!(
                "cannot inspect OMP daemon socket: {e}"
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_socket() {
        return Err(MeshError::untrusted(
            "OMP daemon endpoint must be a Unix socket",
        ));
    }
    if meta.uid() != uid {
        return Err(MeshError::untrusted(
            "OMP daemon socket is owned by another user",
        ));
    }
    Ok(())
}

fn connect_trusted(socket: &Path, uid: u32, deadline: Instant) -> Result<UnixStream, MeshError> {
    let bytes = socket.as_os_str().as_bytes();
    if bytes.len() >= 108 {
        return Err(MeshError::unavailable("OMP daemon socket path is too long"));
    }
    let mut addr = libc::sockaddr_un {
        sun_family: libc::AF_UNIX as libc::sa_family_t,
        sun_path: [0; 108],
    };
    for (slot, byte) in addr.sun_path.iter_mut().zip(bytes) {
        *slot = *byte as libc::c_char;
    }
    let len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;

    let stream = loop {
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(MeshError::unavailable("timed out connecting to OMP daemon"));
        }
        let raw = unsafe {
            libc::socket(
                libc::AF_UNIX,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                0,
            )
        };
        if raw < 0 {
            return Err(MeshError::unavailable(format!(
                "cannot create Unix socket: {}",
                io::Error::last_os_error()
            )));
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let rc = unsafe {
            libc::connect(
                fd.as_raw_fd(),
                (&addr as *const libc::sockaddr_un).cast(),
                len,
            )
        };
        if rc == 0 {
            let s = UnixStream::from(fd);
            s.set_nonblocking(false)
                .map_err(|e| MeshError::unavailable(format!("cannot configure socket: {e}")))?;
            break s;
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EAGAIN) => {
                thread::sleep(CONNECT_TICK.min(budget));
            }
            Some(libc::EINPROGRESS) => {
                let mut pollfd = [libc::pollfd {
                    fd: fd.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                }];
                let ms = budget.as_millis().min(i32::MAX as u128) as i32;
                let ready = unsafe { libc::poll(pollfd.as_mut_ptr(), 1, ms) };
                if ready <= 0 {
                    continue;
                }
                let mut code: libc::c_int = 0;
                let mut opt_len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
                let ok = unsafe {
                    libc::getsockopt(
                        fd.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_ERROR,
                        (&mut code as *mut libc::c_int).cast(),
                        &mut opt_len,
                    )
                };
                if ok < 0 || code != 0 {
                    let e = if ok < 0 {
                        io::Error::last_os_error()
                    } else {
                        io::Error::from_raw_os_error(code)
                    };
                    return Err(MeshError::unavailable(format!(
                        "cannot connect to OMP daemon: {e}"
                    )));
                }
                let s = UnixStream::from(fd);
                s.set_nonblocking(false)
                    .map_err(|e| MeshError::unavailable(format!("cannot configure socket: {e}")))?;
                break s;
            }
            _ => {
                return Err(MeshError::unavailable(format!(
                    "cannot connect to OMP daemon: {err}"
                )));
            }
        }
    };

    let cred = peer::credentials(&stream)
        .map_err(|e| MeshError::untrusted(format!("cannot verify OMP daemon credentials: {e}")))?;
    if cred.uid != uid {
        return Err(MeshError::untrusted(
            "OMP daemon process is owned by another user",
        ));
    }
    Ok(stream)
}

fn send_hello(stream: &UnixStream, token: &str, deadline: Instant) -> Result<(), MeshError> {
    let exe = std::env::current_exe()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "acporter".to_owned());
    let hello = format!(
        "{}\n",
        json!({
            "v": OMP_CONTROL_PROTOCOL,
            "token": token,
            "client": {
                "pid": std::process::id(),
                "build": ipc::BUILD,
                "exe": [exe],
            }
        })
    );
    ipc::write_frame_bounded(stream, &hello, deadline)
        .map_err(|e| MeshError::unavailable(format!("cannot send OMP hello: {e}")))
}

fn read_json_bounded(reader: &mut FrameReader, deadline: Instant) -> Result<Value, MeshError> {
    let line = reader
        .read_frame_bounded(deadline)
        .map_err(|e| MeshError::unavailable(format!("cannot read OMP frame: {e}")))?
        .ok_or_else(|| MeshError::unavailable("OMP daemon closed the connection"))?;
    serde_json::from_str::<Value>(&line)
        .map_err(|_| MeshError::unavailable("OMP daemon sent malformed JSON"))
}

fn read_welcome(reader: &mut FrameReader, deadline: Instant) -> Result<Value, MeshError> {
    let value = read_json_bounded(reader, deadline)?;
    if value.get("error").and_then(Value::as_str).is_some() {
        return Err(MeshError::unavailable("OMP daemon rejected hello"));
    }
    Ok(value)
}

fn verify_versions(welcome: &Value) -> Result<(), MeshError> {
    let ctrl = welcome.get("v").and_then(Value::as_u64);
    let mesh = welcome
        .get("caps")
        .and_then(Value::as_object)
        .and_then(|caps| caps.get("agents"))
        .and_then(Value::as_u64);
    if ctrl == Some(OMP_CONTROL_PROTOCOL) && mesh == Some(OMP_MESH_PROTOCOL) {
        return Ok(());
    }
    let ctrl_str = ctrl.map_or_else(|| "missing".to_owned(), |v| v.to_string());
    let mesh_str = mesh.map_or_else(|| "missing".to_owned(), |v| v.to_string());
    Err(MeshError::incompatible(format!(
        "expected OMP control {OMP_CONTROL_PROTOCOL} and agent mesh {OMP_MESH_PROTOCOL}, got control {ctrl_str} and agent mesh {mesh_str}"
    )))
}

fn write_frame_timeout(writer: &mut UnixStream, bytes: &[u8], timeout: Duration) -> io::Result<()> {
    ipc::write_frame_bounded(
        writer,
        std::str::from_utf8(bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-utf8 frame"))?,
        Instant::now() + timeout,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn resolve_dir_precedence_matches_omp_19_8_14() {
        let tmp = tempfile::tempdir().unwrap();
        let xdg = tmp.path().join("state");
        fs::create_dir_all(xdg.join("omp")).unwrap();
        let home = tmp.path().join("home");

        let explicit = PathBuf::from("/explicit/omp");
        assert_eq!(
            resolve_daemon_dir(Some(&explicit), |_| Some(OsString::from("/env/omp"))).unwrap(),
            explicit
        );

        let env_map = HashMap::from([
            ("OMP_DAEMON_DIR", OsString::from("/env/omp")),
            ("XDG_STATE_HOME", xdg.as_os_str().to_owned()),
            ("HOME", home.as_os_str().to_owned()),
        ]);
        assert_eq!(
            resolve_daemon_dir(None, |k| env_map.get(k).cloned()).unwrap(),
            PathBuf::from("/env/omp")
        );

        let xdg_map = HashMap::from([
            ("XDG_STATE_HOME", xdg.as_os_str().to_owned()),
            ("HOME", home.as_os_str().to_owned()),
        ]);
        assert_eq!(
            resolve_daemon_dir(None, |k| xdg_map.get(k).cloned()).unwrap(),
            xdg.join("omp/run/daemon")
        );

        let xdg_empty = tmp.path().join("empty-state");
        fs::create_dir_all(&xdg_empty).unwrap();
        let home_map = HashMap::from([
            ("XDG_STATE_HOME", xdg_empty.as_os_str().to_owned()),
            ("HOME", home.as_os_str().to_owned()),
        ]);
        assert_eq!(
            resolve_daemon_dir(None, |k| home_map.get(k).cloned()).unwrap(),
            home.join(".omp/run/daemon")
        );

        let tcp_only = HashMap::from([("OMP_DAEMON_TCP", OsString::from("127.0.0.1:9999"))]);
        assert!(resolve_daemon_dir(None, |k| tcp_only.get(k).cloned()).is_err());
    }

    #[test]
    fn sanitize_and_utf8_truncation_preserve_char_boundaries() {
        let hostile = format!("a\u{1b}[31m{}\u{202e}", "я".repeat(130));
        let cleaned = sanitize_bounded(&hostile, TITLE_MAX_CHARS);
        assert_eq!(cleaned.chars().count(), TITLE_MAX_CHARS);
        assert!(cleaned.ends_with('…'));
        assert!(!cleaned.chars().any(char::is_control));

        let mut s = "a".repeat(MAX_REPLY_BYTES - 1);
        s.push('😀');
        let (cut, truncated) = truncate_utf8(&s, MAX_REPLY_BYTES);
        assert!(truncated);
        assert_eq!(cut.len(), MAX_REPLY_BYTES - 1);
        assert!(cut.is_char_boundary(cut.len()));

        let exact = "b".repeat(MAX_REPLY_BYTES);
        let (keep, truncated) = truncate_utf8(&exact, MAX_REPLY_BYTES);
        assert!(!truncated);
        assert_eq!(keep.len(), MAX_REPLY_BYTES);
    }

    #[test]
    fn untrusted_token_and_directory_are_rejected() {
        let uid = crate::endpoint::current_uid().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o777)).unwrap();
        fs::write(tmp.path().join("token"), "secret").unwrap();
        fs::set_permissions(tmp.path().join("token"), fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            verify_and_read_token(tmp.path(), uid).unwrap_err().code,
            "mesh_untrusted"
        );

        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(tmp.path().join("token"), fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            verify_and_read_token(tmp.path(), uid).unwrap_err().code,
            "mesh_untrusted"
        );

        let real = tmp.path().join("real");
        fs::write(&real, "secret").unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o600)).unwrap();
        fs::remove_file(tmp.path().join("token")).unwrap();
        std::os::unix::fs::symlink(&real, tmp.path().join("token")).unwrap();
        assert_eq!(
            verify_and_read_token(tmp.path(), uid).unwrap_err().code,
            "mesh_untrusted"
        );
    }

    #[test]
    fn classify_failure_maps_exact_refusals_and_unknown_text() {
        assert_eq!(
            classify_failure(42, "No live omp instance with pid 42."),
            SendOutcome::Rejected {
                reason: "not_found",
                detail: "No live omp instance with pid 42.".to_owned(),
            }
        );
        assert_eq!(
            classify_failure(42, "Refused: budget exceeded"),
            SendOutcome::Rejected {
                reason: "refused",
                detail: "Refused: budget exceeded".to_owned(),
            }
        );
        assert_eq!(
            classify_failure(42, "Delivery unconfirmed (timed out)."),
            SendOutcome::Unconfirmed { reason: "deadline" }
        );
        assert_eq!(
            classify_failure(42, "Instance 42 left."),
            SendOutcome::Unconfirmed {
                reason: "peer_left"
            }
        );
        assert_eq!(
            classify_failure(42, "Some future failure message"),
            SendOutcome::Unconfirmed { reason: "unknown" }
        );
        assert_eq!(
            classify_failure(42, "No live omp instance with pid 99."),
            SendOutcome::Unconfirmed { reason: "unknown" }
        );
    }

    #[test]
    fn idle_leave_closes_link_without_leaving_thread() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_millis(50), Duration::from_secs(5));
        let (ctrl_a, ctrl_b) = UnixStream::pair().unwrap();
        let (room_a, _room_b) = UnixStream::pair().unwrap();
        let writer = room_a.try_clone().unwrap();
        let link = Arc::new(ActiveLink {
            epoch: 1,
            ctrl_stream: ctrl_a,
            room_stream: room_a,
            writer: Mutex::new(writer),
            reader_handle: Mutex::new(Some(thread::spawn(move || {
                let mut buf = [0u8; 8];
                let mut s = ctrl_b;
                let _ = s.read(&mut buf);
            }))),
        });
        {
            let mut st = lock(&mesh.state);
            st.next_gen = 1;
            st.link = Some(link);
            st.last_op_at = Instant::now() - Duration::from_millis(100);
        }
        mesh.expire_idle();
        assert!(lock(&mesh.state).link.is_none());
    }
}
