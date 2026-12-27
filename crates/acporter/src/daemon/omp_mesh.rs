//! Opt-in OMP agent mesh backend: passive, on-demand client for the local
//! OMP daemon's `agents` room (control protocol 1, mesh protocol 3).

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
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
use session::registry::MeshScope;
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
const WRITE_QUEUE: usize = MAX_PENDING;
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

    fn invalid_workspace() -> Self {
        Self {
            code: "invalid_workspace",
            message: "subtree mesh scope requires a workspace".to_owned(),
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
    candidate: Option<String>,
    workspace: PathBuf,
    canonical: bool,
    had_parent_dir: bool,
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

enum WriteReceipt {
    Written,
    CancelledBeforeDispatch,
    UnknownPeer,
    Detached,
}

enum DispatchVerdict {
    Cancelled,
    UnknownPeer,
    Detached,
}

struct SendCommit {
    cancel: Arc<MeshCancel>,
    mesh: Weak<OmpMesh>,
    sender: String,
    peer_ref: String,
    target_pid: u32,
    epoch: u64,
    scope: Option<PathBuf>,
    mode: MeshScope,
}

enum WriteRequest {
    Frame {
        frame: String,
        commit: Option<SendCommit>,
        receipt: Sender<io::Result<WriteReceipt>>,
    },
    Shutdown {
        receipt: Sender<()>,
    },
}

struct WriterHandle {
    tx: mpsc::SyncSender<WriteRequest>,
    handle: JoinHandle<()>,
}

struct ActiveLink {
    epoch: u64,
    ctrl_stream: UnixStream,
    room_stream: UnixStream,
    writer: Mutex<Option<WriterHandle>>,
    reader_handle: Mutex<Option<JoinHandle<()>>>,
}

impl ActiveLink {
    fn start(
        epoch: u64,
        ctrl_stream: UnixStream,
        room_stream: UnixStream,
        writer_stream: UnixStream,
    ) -> io::Result<Arc<Self>> {
        let (tx, requests) = mpsc::sync_channel(WRITE_QUEUE);
        let handle = thread::Builder::new()
            .name("omp-mesh-writer".to_owned())
            .spawn(move || writer_loop(writer_stream, requests))?;
        Ok(Arc::new(Self {
            epoch,
            ctrl_stream,
            room_stream,
            writer: Mutex::new(Some(WriterHandle { tx, handle })),
            reader_handle: Mutex::new(None),
        }))
    }

    fn write_frame(&self, frame: String, commit: Option<SendCommit>) -> io::Result<WriteReceipt> {
        let cancel = commit.as_ref().map(|commit| Arc::clone(&commit.cancel));
        let tx = {
            let writer = lock(&self.writer);
            let Some(handle) = writer.as_ref() else {
                if cancel.as_ref().is_some_and(|cancel| cancel.is_cancelled()) {
                    return Ok(WriteReceipt::CancelledBeforeDispatch);
                }
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "OMP mesh writer is closed",
                ));
            };
            handle.tx.clone()
        };
        let (receipt, rx) = mpsc::channel();
        let request = WriteRequest::Frame {
            frame,
            commit,
            receipt,
        };
        if tx.send(request).is_err() {
            if cancel.as_ref().is_some_and(|cancel| cancel.is_cancelled()) {
                return Ok(WriteReceipt::CancelledBeforeDispatch);
            }
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "OMP mesh writer stopped",
            ));
        }
        match rx.recv() {
            Ok(result) => result,
            Err(_) => {
                if cancel.as_ref().is_some_and(|cancel| cancel.is_cancelled()) {
                    return Ok(WriteReceipt::CancelledBeforeDispatch);
                }
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "OMP mesh writer stopped before confirming the write",
                ))
            }
        }
    }

    fn shutdown_sockets(&self) {
        let _ = self.room_stream.shutdown(Shutdown::Both);
        let _ = self.ctrl_stream.shutdown(Shutdown::Both);
    }

    fn join_reader(&self) {
        let handle = lock(&self.reader_handle).take();
        let Some(handle) = handle else {
            return;
        };
        if handle.thread().id() == thread::current().id() {
            return;
        }
        let _ = handle.join();
    }

    fn drain_writer(&self) {
        let writer = { lock(&self.writer).take() };
        let Some(writer) = writer else {
            return;
        };
        let (receipt, rx) = mpsc::channel();
        if writer.tx.send(WriteRequest::Shutdown { receipt }).is_ok() {
            let _ = rx.recv();
        }
        let _ = writer.handle.join();
    }
}

struct MeshState {
    closed: bool,
    next_gen: u64,
    link: Option<Arc<ActiveLink>>,
    joining: bool,
    teardowns: usize,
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

    fn commit_locked(state: &mut CancelState, mesh: Weak<OmpMesh>, sender: &str, epoch: u64) {
        if matches!(*state, CancelState::Prepared) {
            *state = CancelState::Committed {
                mesh,
                sender: sender.to_owned(),
                epoch,
            };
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

fn has_parent_dir(path: &Path) -> bool {
    path.components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
}

fn workspace_matches(entry: &RosterEntry, scope: &Path, mode: MeshScope) -> bool {
    if !entry.canonical
        || entry.had_parent_dir
        || !entry.workspace.is_absolute()
        || !scope.is_absolute()
        || has_parent_dir(&entry.workspace)
        || has_parent_dir(scope)
    {
        return false;
    }
    match mode {
        MeshScope::Workspace => entry.workspace == scope,
        MeshScope::Subtree => entry.workspace.starts_with(scope),
    }
}

fn check_scope(scope: Option<&Path>, mode: MeshScope) -> Result<(), MeshError> {
    if mode == MeshScope::Subtree && scope.is_none() {
        return Err(MeshError::invalid_workspace());
    }
    Ok(())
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
                teardowns: 0,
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

    #[cfg(test)]
    pub(crate) fn test_attach_blocked_link(&self, epoch: u64, release: mpsc::Receiver<()>) {
        let (ctrl_a, _ctrl_b) = UnixStream::pair().unwrap();
        let (room_a, _room_b) = UnixStream::pair().unwrap();
        let writer = room_a.try_clone().unwrap();
        let handle = thread::spawn(move || {
            let _ = release.recv();
        });
        let link = ActiveLink::start(epoch, ctrl_a, room_a, writer).unwrap();
        *lock(&link.reader_handle) = Some(handle);
        let mut state = lock(&self.state);
        state.next_gen = epoch;
        state.link = Some(link);
        state.roster_ready = true;
    }

    #[cfg(test)]
    pub(crate) fn test_is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    pub(crate) fn peers(
        self: &Arc<Self>,
        scope: Option<&Path>,
        mode: MeshScope,
    ) -> Result<Vec<Value>, MeshError> {
        let _guard = self.enter_op()?;
        check_scope(scope, mode)?;
        self.ensure_joined()?;
        let state = lock(&self.state);
        if state.closed {
            return Err(MeshError::unavailable("OMP mesh backend is disabled"));
        }
        let mut records: Vec<(String, String, String, String, Value)> = state
            .roster
            .iter()
            .filter(|entry| match scope {
                Some(path) => workspace_matches(entry, path, mode),
                None => true,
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

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send(
        self: &Arc<Self>,
        scope: Option<&Path>,
        mode: MeshScope,
        caller_pid: Option<libc::pid_t>,
        peer_ref: &str,
        prompt: &str,
        wait_secs: u64,
        cancel: Arc<MeshCancel>,
    ) -> Result<SendOutcome, MeshError> {
        let _guard = self.enter_op()?;
        check_scope(scope, mode)?;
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
            let matches_scope = match scope {
                Some(path) => state
                    .roster
                    .iter()
                    .any(|entry| entry.pid == pid && workspace_matches(entry, path, mode)),
                None => true,
            };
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
        let commit = SendCommit {
            cancel: Arc::clone(&cancel),
            mesh: Arc::downgrade(self),
            sender: sender.clone(),
            peer_ref: peer_ref.to_owned(),
            target_pid,
            epoch,
            scope: scope.map(Path::to_path_buf),
            mode,
        };
        match link.write_frame(frame, Some(commit)) {
            Ok(WriteReceipt::Written) => {}
            Ok(WriteReceipt::CancelledBeforeDispatch) => {
                self.remove_pending_before_send(epoch, &sender);
                return Err(MeshError::cancelled());
            }
            Ok(WriteReceipt::UnknownPeer) => {
                self.remove_pending_before_send(epoch, &sender);
                return Err(MeshError::unknown_peer());
            }
            Ok(WriteReceipt::Detached) => {
                return Ok(drain_settled_or(
                    &rx,
                    SendOutcome::Unconfirmed {
                        reason: CloseReason::Disconnected.as_str(),
                    },
                ));
            }
            Err(_) => {
                self.retire_link(epoch, CloseReason::Disconnected);
                if cancel.is_cancelled() {
                    return Err(MeshError::cancelled());
                }
                return Ok(drain_settled_or(
                    &rx,
                    SendOutcome::Unconfirmed {
                        reason: CloseReason::Disconnected.as_str(),
                    },
                ));
            }
        }

        let mut deadline = Instant::now() + self.receipt_deadline;
        let mut expected = Phase::Sending;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(remaining) {
                Ok(SlotEvent::Admitted) => {
                    expected = Phase::Admitted;
                    deadline = Instant::now() + Duration::from_secs(wait_secs);
                }
                Ok(SlotEvent::Settled(outcome)) => return Ok(outcome),
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(outcome) = self.timeout_pending(epoch, &sender, expected) {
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
        let retired = {
            let mut state = lock(&self.state);
            let Some(epoch) = state.link.as_ref().map(|link| link.epoch) else {
                return;
            };
            if state.active_ops != 0
                || !state.pending.is_empty()
                || state.last_op_at.elapsed() < self.idle_leave
            {
                return;
            }
            let link = detach_link(&mut state, epoch, CloseReason::Disconnected);
            if link.is_some() {
                self.cv.notify_all();
            }
            link
        };
        if let Some(link) = retired {
            link.shutdown_sockets();
            link.join_reader();
            link.drain_writer();
            self.finish_teardown();
        }
    }

    pub(crate) fn close(&self, reason: CloseReason) {
        let link = {
            let mut state = lock(&self.state);
            state.closed = true;
            let link = state.link.take();
            if link.is_some() {
                state.teardowns += 1;
                state.roster_ready = false;
                state.roster.clear();
                state.ref_map.clear();
                settle_all(&mut state, reason.as_str());
            }
            self.cv.notify_all();
            link
        };
        if let Some(link) = link {
            link.shutdown_sockets();
            link.join_reader();
            link.drain_writer();
            self.finish_teardown();
        }
        let mut state = lock(&self.state);
        while state.joining || state.teardowns > 0 {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn finish_teardown(&self) {
        let mut state = lock(&self.state);
        state.teardowns -= 1;
        self.cv.notify_all();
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
                drop(state);
                link.shutdown_sockets();
                link.drain_writer();
                let mut state = lock(&self.state);
                state.joining = false;
                self.cv.notify_all();
                return Err(MeshError::unavailable("OMP mesh backend is disabled"));
            }
            state.link = Some(Arc::clone(&link));
            state.roster_ready = false;
            state.roster.clear();
            state.ref_map.clear();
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
                    state.joining = false;
                    self.cv.notify_all();
                }
                Err(e) => {
                    state.link = None;
                    let err = MeshError::unavailable(format!("cannot spawn mesh reader: {e}"));
                    state.last_failure = Some((Instant::now(), err.clone()));
                    self.cv.notify_all();
                    drop(state);
                    link.shutdown_sockets();
                    link.drain_writer();
                    let mut state = lock(&self.state);
                    state.joining = false;
                    self.cv.notify_all();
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

    fn check_open(&self) -> Result<(), MeshError> {
        if lock(&self.state).closed {
            return Err(MeshError::unavailable("OMP mesh backend is disabled"));
        }
        Ok(())
    }

    fn open_and_attach(
        self: &Arc<Self>,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(Arc<ActiveLink>, FrameReader), MeshError> {
        self.check_open()?;
        let dir = resolve_daemon_dir(self.configured_dir.as_deref(), |name| {
            std::env::var_os(name)
        })?;
        self.check_open()?;
        let (dir_file, token) = verify_and_read_token(&dir, self.uid)?;
        self.check_open()?;
        let sock_path = pinned_socket_path(&dir_file);
        let (ctrl_stream, ctrl_pid) = connect_pinned(&sock_path, self.uid, deadline)?;
        self.check_open()?;
        let mut ctrl_reader = FrameReader::new(&ctrl_stream)
            .map_err(|e| MeshError::unavailable(format!("cannot read OMP control socket: {e}")))?;
        send_hello(&ctrl_stream, &token, deadline)?;
        self.check_open()?;
        let welcome = read_welcome(&mut ctrl_reader, deadline)?;
        verify_versions(&welcome)?;
        self.check_open()?;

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
        self.check_open()?;

        let (room_stream, room_pid) = connect_pinned(&sock_path, self.uid, deadline)?;
        self.check_open()?;
        verify_same_peer(ctrl_pid, room_pid)?;
        let mut room_reader = FrameReader::new(&room_stream)
            .map_err(|e| MeshError::unavailable(format!("cannot read OMP room socket: {e}")))?;
        send_hello(&room_stream, &token, deadline)?;
        self.check_open()?;
        let room_welcome = read_welcome(&mut room_reader, deadline)?;
        verify_versions(&room_welcome)?;
        self.check_open()?;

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
        self.check_open()?;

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
        self.check_open()?;

        let writer_stream = room_stream
            .try_clone()
            .map_err(|e| MeshError::unavailable(format!("cannot clone OMP room socket: {e}")))?;
        let _ = room_stream.set_read_timeout(None);
        let link = ActiveLink::start(epoch, ctrl_stream, room_stream, writer_stream)
            .map_err(|e| MeshError::unavailable(format!("cannot spawn mesh writer: {e}")))?;

        Ok((link, room_reader))
    }

    fn retire_link(&self, epoch: u64, reason: CloseReason) {
        let retired = {
            let mut state = lock(&self.state);
            let link = detach_link(&mut state, epoch, reason);
            if link.is_some() {
                self.cv.notify_all();
            }
            link
        };
        if let Some(link) = retired {
            link.shutdown_sockets();
            link.join_reader();
            link.drain_writer();
            self.finish_teardown();
        }
    }

    fn authorize_dispatch(
        &self,
        commit: &SendCommit,
        send: impl FnOnce() -> io::Result<usize>,
    ) -> Result<io::Result<usize>, DispatchVerdict> {
        let mut state = lock(&self.state);
        let mut cancel_state = lock(&commit.cancel.state);
        if matches!(*cancel_state, CancelState::CancelledBeforeSend) {
            remove_pending_entry(&mut state, &commit.sender);
            return Err(DispatchVerdict::Cancelled);
        }
        if state.closed
            || state
                .link
                .as_ref()
                .is_none_or(|active| active.epoch != commit.epoch)
        {
            return Err(DispatchVerdict::Detached);
        }
        let reference_matches = state.ref_map.get(&commit.peer_ref) == Some(&commit.target_pid);
        let scope_matches = match commit.scope.as_deref() {
            Some(scope) => state.roster.iter().any(|entry| {
                entry.pid == commit.target_pid && workspace_matches(entry, scope, commit.mode)
            }),
            None => true,
        };
        if !reference_matches || !scope_matches {
            remove_pending_entry(&mut state, &commit.sender);
            return Err(DispatchVerdict::UnknownPeer);
        }
        let pending_matches = state
            .pending
            .get(&commit.sender)
            .is_some_and(|entry| entry.epoch == commit.epoch);
        if !pending_matches {
            return Err(DispatchVerdict::UnknownPeer);
        }
        let result = send();
        if matches!(&result, Ok(written) if *written > 0) {
            MeshCancel::commit_locked(
                &mut cancel_state,
                commit.mesh.clone(),
                &commit.sender,
                commit.epoch,
            );
        }
        Ok(result)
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

    fn timeout_pending(&self, epoch: u64, sender: &str, expected: Phase) -> Option<SendOutcome> {
        let mut state = lock(&self.state);
        let entry = state.pending.get(sender)?;
        if entry.epoch != epoch || entry.phase != expected {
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
        let self_pid = std::process::id();
        let filtered: Vec<RawPeer> = peers
            .into_iter()
            .filter(|peer| peer.pid != self_pid)
            .collect();
        let (entries, ref_map) = build_roster(filtered);
        let live_pids: HashSet<u32> = entries.iter().map(|e| e.pid).collect();
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        state.roster = entries;
        state.ref_map = ref_map;
        state.roster_ready = true;
        settle_departed(&mut state, &live_pids);
        self.cv.notify_all();
    }

    fn apply_peer(&self, epoch: u64, peer: RawPeer) {
        if peer.pid == std::process::id() {
            return;
        }
        let replacement = prepare_peer(peer);
        let replacement_pid = replacement.pid;
        let mut state = lock(&self.state);
        if state
            .link
            .as_ref()
            .is_none_or(|active| active.epoch != epoch)
        {
            return;
        }
        let mut affected: HashSet<String> = HashSet::new();
        state.roster.retain(|entry| {
            if entry.pid == replacement_pid {
                if let Some(candidate) = &entry.candidate {
                    affected.insert(candidate.clone());
                }
                false
            } else {
                true
            }
        });
        if let Some(candidate) = &replacement.candidate {
            affected.insert(candidate.clone());
        }
        state.roster.push(replacement);
        for candidate in affected {
            state.ref_map.remove(&candidate);
            let unique = {
                let mut matches = state
                    .roster
                    .iter()
                    .filter(|entry| entry.candidate.as_deref() == Some(candidate.as_str()));
                match (matches.next(), matches.next()) {
                    (Some(entry), None) => {
                        let pid = entry.pid;
                        state.roster.iter().filter(|other| other.pid == pid).count() == 1
                    }
                    _ => false,
                }
            };
            if unique {
                let index = state
                    .roster
                    .iter()
                    .position(|entry| entry.candidate.as_deref() == Some(candidate.as_str()))
                    .expect("unique candidate exists");
                let pid = state.roster[index].pid;
                state.roster[index].peer_ref = Some(candidate.clone());
                state.ref_map.insert(candidate, pid);
            } else {
                for entry in &mut state.roster {
                    if entry.candidate.as_deref() == Some(candidate.as_str()) {
                        entry.peer_ref = None;
                    }
                }
            }
        }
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

fn detach_link(state: &mut MeshState, epoch: u64, reason: CloseReason) -> Option<Arc<ActiveLink>> {
    if state
        .link
        .as_ref()
        .is_none_or(|active| active.epoch != epoch)
    {
        return None;
    }
    if !state.roster_ready {
        state.last_failure = Some((
            Instant::now(),
            MeshError::unavailable("OMP mesh link closed during join"),
        ));
    }
    let link = state.link.take();
    if link.is_some() {
        state.teardowns += 1;
    }
    state.roster_ready = false;
    state.roster.clear();
    state.ref_map.clear();
    settle_all(state, reason.as_str());
    link
}

fn remove_pending_entry(state: &mut MeshState, sender: &str) -> Option<PendingEntry> {
    let entry = state.pending.remove(sender)?;
    state.pending_by_id.remove(&entry.send_id);
    Some(entry)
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

fn prepare_peer(peer: RawPeer) -> RosterEntry {
    let ws_raw = peer.cwd.as_deref().unwrap_or(peer.project.as_str());
    let raw = Path::new(ws_raw);
    let had_parent_dir = has_parent_dir(raw);
    let (workspace, canonical) = match canonical_workspace(raw) {
        Ok(path) => (path, true),
        Err(_) => (PathBuf::from(ws_raw), false),
    };
    let ws_key = workspace_key(&workspace);
    let ws_label = clean(&workspace_label(&workspace));
    let title = peer
        .title
        .as_deref()
        .map(|t| sanitize_bounded(t, TITLE_MAX_CHARS));
    let status = clean(&peer.status);
    let candidate = peer
        .session_id
        .as_deref()
        .map(|sid| peer_reference(peer.pid, sid));
    RosterEntry {
        pid: peer.pid,
        candidate,
        workspace,
        canonical,
        had_parent_dir,
        workspace_key: ws_key,
        workspace_label: ws_label,
        status,
        title,
        last_activity: peer.last_activity,
        subagents: peer.subagents,
        peer_ref: None,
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
    finish_roster(raw.into_iter().map(prepare_peer).collect())
}

fn finish_roster(mut entries: Vec<RosterEntry>) -> (Vec<RosterEntry>, HashMap<String, u32>) {
    let mut pid_counts: HashMap<u32, usize> = HashMap::new();
    let mut ref_counts: HashMap<String, usize> = HashMap::new();
    for entry in &entries {
        *pid_counts.entry(entry.pid).or_insert(0) += 1;
        if let Some(candidate) = &entry.candidate {
            *ref_counts.entry(candidate.clone()).or_insert(0) += 1;
        }
    }

    let mut ref_map = HashMap::new();
    for entry in &mut entries {
        let peer_ref = entry.candidate.clone().filter(|candidate| {
            pid_counts.get(&entry.pid) == Some(&1) && ref_counts.get(candidate) == Some(&1)
        });
        if let Some(r) = &peer_ref {
            ref_map.insert(r.clone(), entry.pid);
        }
        entry.peer_ref = peer_ref;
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
                if link.write_frame(format!("{reply}\n"), None).is_err() {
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

fn verify_and_read_token(dir: &Path, uid: u32) -> Result<(File, String), MeshError> {
    let dir_path = std::ffi::CString::new(dir.as_os_str().as_bytes())
        .map_err(|_| MeshError::untrusted("OMP daemon directory path contains NUL"))?;
    let dir_fd = unsafe {
        libc::open(
            dir_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if dir_fd < 0 {
        let err = io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ENOENT) => Err(MeshError::unavailable(
                "OMP daemon directory does not exist",
            )),
            Some(libc::ELOOP) | Some(libc::ENOTDIR) => Err(MeshError::untrusted(
                "OMP daemon directory must be a real directory",
            )),
            _ => Err(MeshError::unavailable(format!(
                "cannot open OMP daemon directory: {err}"
            ))),
        };
    }
    let dir_file = unsafe { File::from_raw_fd(dir_fd) };
    let dir_meta = dir_file
        .metadata()
        .map_err(|e| MeshError::unavailable(format!("cannot inspect OMP daemon directory: {e}")))?;
    if !dir_meta.file_type().is_dir() {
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

    let fd = unsafe {
        libc::openat(
            dir_file.as_raw_fd(),
            c"token".as_ptr(),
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
    Ok((dir_file, trimmed.to_owned()))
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
    if meta.mode() & 0o022 != 0 {
        return Err(MeshError::untrusted(
            "OMP daemon socket must not be writable by group or others",
        ));
    }
    Ok(())
}

fn pinned_socket_path(dir: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}/daemon.sock", dir.as_raw_fd()))
}

fn connect_pinned(
    socket: &Path,
    uid: u32,
    deadline: Instant,
) -> Result<(UnixStream, libc::pid_t), MeshError> {
    verify_socket_path(socket, uid)?;
    connect_trusted(socket, uid, deadline)
}

fn verify_peer_credentials(cred: &peer::Credentials, uid: u32) -> Result<libc::pid_t, MeshError> {
    if cred.uid != uid {
        return Err(MeshError::untrusted(
            "OMP daemon process is owned by another user",
        ));
    }
    if cred.pid <= 0 {
        return Err(MeshError::untrusted(
            "OMP daemon process identifier is invalid",
        ));
    }
    Ok(cred.pid)
}

fn verify_same_peer(expected_pid: libc::pid_t, actual_pid: libc::pid_t) -> Result<(), MeshError> {
    if actual_pid != expected_pid {
        return Err(MeshError::untrusted(
            "OMP daemon process changed between sockets",
        ));
    }
    Ok(())
}

fn poll_timeout_ms(budget: Duration) -> i32 {
    budget.as_millis().clamp(1, i32::MAX as u128) as i32
}

fn connect_trusted(
    socket: &Path,
    uid: u32,
    deadline: Instant,
) -> Result<(UnixStream, libc::pid_t), MeshError> {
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
                let ms = poll_timeout_ms(budget);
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
    let pid = verify_peer_credentials(&cred, uid)?;
    Ok((stream, pid))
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

fn writer_loop(writer: UnixStream, requests: mpsc::Receiver<WriteRequest>) {
    let fd = writer.as_raw_fd();
    writer_loop_with(
        requests,
        move |bytes| send_nonblocking(fd, bytes),
        move |deadline| poll_writable(fd, deadline),
    );
}

fn commit_cancelled(commit: &Option<SendCommit>) -> bool {
    commit
        .as_ref()
        .is_some_and(|commit| commit.cancel.is_cancelled())
}

enum FrameResult {
    Sent,
    Receipt(WriteReceipt),
    BackendGone,
    Failed(io::Error),
}

fn writer_loop_with(
    requests: mpsc::Receiver<WriteRequest>,
    mut attempt: impl FnMut(&[u8]) -> io::Result<usize>,
    mut wait: impl FnMut(Instant) -> io::Result<()>,
) {
    while let Ok(request) = requests.recv() {
        match request {
            WriteRequest::Frame {
                frame,
                commit,
                receipt,
            } => {
                let result = match commit {
                    Some(commit) => {
                        write_committed_frame(frame.as_bytes(), &commit, &mut attempt, &mut wait)
                    }
                    None => complete_partial(
                        frame.as_bytes(),
                        Instant::now() + WRITE_TIMEOUT,
                        &mut attempt,
                        &mut wait,
                    ),
                };
                match result {
                    FrameResult::Sent => {
                        let _ = receipt.send(Ok(WriteReceipt::Written));
                    }
                    FrameResult::Receipt(receipt_result) => {
                        let _ = receipt.send(Ok(receipt_result));
                    }
                    FrameResult::BackendGone => {
                        let _ = receipt.send(Err(io::Error::new(
                            io::ErrorKind::NotConnected,
                            "OMP mesh backend is gone",
                        )));
                    }
                    FrameResult::Failed(err) => {
                        let kind = err.kind();
                        let _ = receipt.send(Err(err));
                        fail_queued_writes(&requests, kind);
                        break;
                    }
                }
            }
            WriteRequest::Shutdown { receipt } => {
                let _ = receipt.send(());
                break;
            }
        }
    }
}

fn write_committed_frame(
    bytes: &[u8],
    commit: &SendCommit,
    attempt: &mut impl FnMut(&[u8]) -> io::Result<usize>,
    wait: &mut impl FnMut(Instant) -> io::Result<()>,
) -> FrameResult {
    let deadline = Instant::now() + WRITE_TIMEOUT;
    let mut written = 0;
    loop {
        if Instant::now() >= deadline {
            return FrameResult::Failed(io::Error::from(io::ErrorKind::TimedOut));
        }
        let Some(mesh) = commit.mesh.upgrade() else {
            return FrameResult::BackendGone;
        };
        match mesh.authorize_dispatch(commit, || attempt(&bytes[written..])) {
            Err(DispatchVerdict::Cancelled) => {
                return FrameResult::Receipt(WriteReceipt::CancelledBeforeDispatch);
            }
            Err(DispatchVerdict::UnknownPeer) => {
                return FrameResult::Receipt(WriteReceipt::UnknownPeer);
            }
            Err(DispatchVerdict::Detached) => {
                return FrameResult::Receipt(WriteReceipt::Detached);
            }
            Ok(Err(err)) if err.kind() == io::ErrorKind::WouldBlock => {
                drop(mesh);
                if let Err(err) = wait_for_writable(deadline, wait) {
                    return FrameResult::Failed(err);
                }
            }
            Ok(Err(err)) if err.kind() == io::ErrorKind::Interrupted => {
                drop(mesh);
            }
            Ok(Err(err)) => return FrameResult::Failed(err),
            Ok(Ok(0)) => {
                return FrameResult::Failed(io::Error::from(io::ErrorKind::WriteZero));
            }
            Ok(Ok(count)) => {
                if count > bytes.len() - written {
                    return FrameResult::Failed(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "writer accepted more bytes than offered",
                    ));
                }
                written += count;
                if written == bytes.len() {
                    return FrameResult::Sent;
                }
                drop(mesh);
                return complete_partial(&bytes[written..], deadline, attempt, wait);
            }
        }
    }
}

fn complete_partial(
    mut bytes: &[u8],
    deadline: Instant,
    attempt: &mut impl FnMut(&[u8]) -> io::Result<usize>,
    wait: &mut impl FnMut(Instant) -> io::Result<()>,
) -> FrameResult {
    while !bytes.is_empty() {
        if Instant::now() >= deadline {
            return FrameResult::Failed(io::Error::from(io::ErrorKind::TimedOut));
        }
        match attempt(bytes) {
            Ok(0) => {
                return FrameResult::Failed(io::Error::from(io::ErrorKind::WriteZero));
            }
            Ok(count) => {
                if count > bytes.len() {
                    return FrameResult::Failed(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "writer accepted more bytes than offered",
                    ));
                }
                bytes = &bytes[count..];
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                if let Err(err) = wait_for_writable(deadline, wait) {
                    return FrameResult::Failed(err);
                }
            }
            Err(err) => return FrameResult::Failed(err),
        }
    }
    FrameResult::Sent
}

fn wait_for_writable(
    deadline: Instant,
    wait: &mut impl FnMut(Instant) -> io::Result<()>,
) -> io::Result<()> {
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        match wait(deadline) {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
}

fn send_nonblocking(fd: RawFd, bytes: &[u8]) -> io::Result<usize> {
    let sent = unsafe {
        libc::send(
            fd,
            bytes.as_ptr().cast(),
            bytes.len(),
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent >= 0 {
        return Ok(sent as usize);
    }
    let err = io::Error::last_os_error();
    match err.kind() {
        io::ErrorKind::Interrupted => Err(io::Error::from(io::ErrorKind::Interrupted)),
        io::ErrorKind::WouldBlock => Err(io::Error::from(io::ErrorKind::WouldBlock)),
        _ => Err(err),
    }
}

fn poll_writable(fd: RawFd, deadline: Instant) -> io::Result<()> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        let mut pollfd = [libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        }];
        let ready = unsafe { libc::poll(pollfd.as_mut_ptr(), 1, poll_timeout_ms(remaining)) };
        if ready > 0 {
            return Ok(());
        }
        if ready == 0 {
            continue;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

fn fail_queued_writes(requests: &mpsc::Receiver<WriteRequest>, kind: io::ErrorKind) {
    for request in requests.try_iter() {
        match request {
            WriteRequest::Frame {
                commit, receipt, ..
            } => {
                if commit_cancelled(&commit) {
                    let _ = receipt.send(Ok(WriteReceipt::CancelledBeforeDispatch));
                } else {
                    let _ = receipt.send(Err(io::Error::new(
                        kind,
                        "OMP mesh writer stopped after a write failure",
                    )));
                }
            }
            WriteRequest::Shutdown { receipt } => {
                let _ = receipt.send(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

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

        fs::remove_file(tmp.path().join("token")).unwrap();
        fs::write(tmp.path().join("token"), "  secret-token \n").unwrap();
        fs::set_permissions(tmp.path().join("token"), fs::Permissions::from_mode(0o600)).unwrap();
        let (_dir, token) = verify_and_read_token(tmp.path(), uid).unwrap();
        assert_eq!(token, "secret-token");

        let real_dir = tmp.path().join("real-dir");
        fs::create_dir(&real_dir).unwrap();
        fs::set_permissions(&real_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let dir_link = tmp.path().join("dir-link");
        std::os::unix::fs::symlink(&real_dir, &dir_link).unwrap();
        assert_eq!(
            verify_and_read_token(&dir_link, uid).unwrap_err().code,
            "mesh_untrusted"
        );
    }

    #[test]
    fn verify_socket_path_rejects_loose_permissions() {
        let uid = crate::endpoint::current_uid().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let sock = tmp.path().join("daemon.sock");
        let _listener = UnixListener::bind(&sock).unwrap();
        fs::set_permissions(&sock, fs::Permissions::from_mode(0o666)).unwrap();
        assert_eq!(
            verify_socket_path(&sock, uid).unwrap_err().code,
            "mesh_untrusted"
        );
        fs::set_permissions(&sock, fs::Permissions::from_mode(0o620)).unwrap();
        assert_eq!(
            verify_socket_path(&sock, uid).unwrap_err().code,
            "mesh_untrusted"
        );
        fs::set_permissions(&sock, fs::Permissions::from_mode(0o600)).unwrap();
        verify_socket_path(&sock, uid).unwrap();
    }

    #[test]
    fn pinned_directory_cannot_be_replaced_before_connect() {
        let uid = crate::endpoint::current_uid().unwrap();
        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mut dirs = Vec::new();
        for name in ["trusted", "attacker"] {
            let dir = root.path().join(name);
            fs::create_dir(&dir).unwrap();
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
            fs::write(dir.join("token"), "secret-token").unwrap();
            fs::set_permissions(dir.join("token"), fs::Permissions::from_mode(0o600)).unwrap();
            dirs.push(dir);
        }
        let trusted_dir = dirs.remove(0);
        let attacker_dir = dirs.remove(0);
        let trusted_sock = trusted_dir.join("daemon.sock");
        let attacker_sock = attacker_dir.join("daemon.sock");
        let trusted_listener = UnixListener::bind(&trusted_sock).unwrap();
        let attacker_listener = UnixListener::bind(&attacker_sock).unwrap();
        for sock in [&trusted_sock, &attacker_sock] {
            fs::set_permissions(sock, fs::Permissions::from_mode(0o600)).unwrap();
        }
        trusted_listener.set_nonblocking(true).unwrap();
        attacker_listener.set_nonblocking(true).unwrap();

        let (dir_file, token) = verify_and_read_token(&trusted_dir, uid).unwrap();
        assert_eq!(token, "secret-token");
        fs::rename(&trusted_dir, root.path().join("trusted-original")).unwrap();
        fs::rename(&attacker_dir, &trusted_dir).unwrap();

        let (stream, _pid) = connect_pinned(
            &pinned_socket_path(&dir_file),
            uid,
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
        let (accepted, _) = trusted_listener
            .accept()
            .expect("original verified directory receives the connect");
        assert_eq!(peer::credentials(&accepted).unwrap().uid, uid);
        assert!(attacker_listener.accept().is_err());
        drop(stream);
    }

    #[test]
    fn peer_credentials_require_own_uid_and_positive_pid() {
        let valid = peer::Credentials {
            uid: 1000,
            pid: 4321,
        };
        assert_eq!(verify_peer_credentials(&valid, 1000).unwrap(), 4321);
        let wrong_uid = peer::Credentials {
            uid: 1001,
            pid: 4321,
        };
        assert_eq!(
            verify_peer_credentials(&wrong_uid, 1000).unwrap_err().code,
            "mesh_untrusted"
        );
        for pid in [0, -1] {
            let cred = peer::Credentials { uid: 1000, pid };
            assert_eq!(
                verify_peer_credentials(&cred, 1000).unwrap_err().code,
                "mesh_untrusted"
            );
        }
    }

    #[test]
    fn connect_pinned_requires_same_daemon_pid() {
        verify_same_peer(4321, 4321).unwrap();
        assert_eq!(
            verify_same_peer(4321, 4322).unwrap_err().code,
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
        let link = ActiveLink::start(1, ctrl_a, room_a, writer).unwrap();
        *lock(&link.reader_handle) = Some(thread::spawn(move || {
            let mut buf = [0u8; 8];
            let mut s = ctrl_b;
            let _ = s.read(&mut buf);
        }));
        {
            let mut st = lock(&mesh.state);
            st.next_gen = 1;
            st.link = Some(link);
            st.last_op_at = Instant::now() - Duration::from_millis(100);
        }
        mesh.expire_idle();
        assert!(lock(&mesh.state).link.is_none());
    }

    #[test]
    fn workspace_matches_enforces_exact_and_subtree_boundaries() {
        let entry_at = |path: &str, canonical: bool| {
            let ws = PathBuf::from(path);
            RosterEntry {
                pid: 1,
                candidate: None,
                workspace_key: workspace_key(&ws),
                workspace_label: "ws".to_owned(),
                workspace: ws,
                canonical,
                had_parent_dir: false,
                status: "idle".to_owned(),
                title: None,
                last_activity: None,
                subagents: None,
                peer_ref: None,
            }
        };
        let scope = Path::new("/ws/app");
        let exact = entry_at("/ws/app", true);
        let child = entry_at("/ws/app/sub/repo", true);
        let sibling_prefix = entry_at("/ws/app-other", true);
        let parent = entry_at("/ws", true);
        let relative = entry_at("ws/app", true);
        let relative_scope = Path::new("ws/app");
        let uncanonical_child = entry_at("/ws/app/sub/repo", false);
        let traversal = entry_at("/ws/app/../other", true);
        let inner_traversal = entry_at("/ws/app/sub/../app", true);
        let traversal_scope = Path::new("/ws/app/../other");
        let root = entry_at("/", true);
        let root_scope = Path::new("/");
        let mut traversal_input = entry_at("/ws/app", true);
        traversal_input.had_parent_dir = true;

        assert!(workspace_matches(&exact, scope, MeshScope::Workspace));
        assert!(!workspace_matches(&child, scope, MeshScope::Workspace));
        assert!(!workspace_matches(
            &sibling_prefix,
            scope,
            MeshScope::Workspace
        ));
        assert!(!workspace_matches(&parent, scope, MeshScope::Workspace));
        assert!(!workspace_matches(&relative, scope, MeshScope::Workspace));
        assert!(!workspace_matches(
            &uncanonical_child,
            scope,
            MeshScope::Workspace
        ));
        assert!(!workspace_matches(
            &traversal_input,
            scope,
            MeshScope::Workspace
        ));

        assert!(workspace_matches(&exact, scope, MeshScope::Subtree));
        assert!(workspace_matches(&child, scope, MeshScope::Subtree));
        assert!(!workspace_matches(
            &sibling_prefix,
            scope,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(&parent, scope, MeshScope::Subtree));
        assert!(!workspace_matches(
            &uncanonical_child,
            scope,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(&traversal, scope, MeshScope::Subtree));
        assert!(!workspace_matches(
            &exact,
            traversal_scope,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(
            &traversal_input,
            scope,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(&relative, scope, MeshScope::Subtree));
        assert!(!workspace_matches(
            &exact,
            relative_scope,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(
            &inner_traversal,
            scope,
            MeshScope::Subtree
        ));
        assert!(workspace_matches(&root, root_scope, MeshScope::Subtree));
        assert!(workspace_matches(&child, root_scope, MeshScope::Subtree));
    }

    #[test]
    fn workspace_matches_distinguishes_non_utf8_paths_with_same_lossy_key() {
        use std::os::unix::ffi::OsStringExt;
        let scope_a = PathBuf::from(OsString::from_vec(b"/ws/a\xff".to_vec()));
        let scope_b = PathBuf::from(OsString::from_vec(b"/ws/a\xfe".to_vec()));
        assert_ne!(scope_a, scope_b);
        assert_eq!(scope_a.to_string_lossy(), scope_b.to_string_lossy());
        let key_a = workspace_key(&scope_a);
        let key_b = workspace_key(&scope_b);
        assert_eq!(key_a, key_b);
        let entry_at = |workspace: PathBuf| {
            let key = workspace_key(&workspace);
            RosterEntry {
                pid: 1,
                candidate: None,
                workspace,
                canonical: true,
                had_parent_dir: false,
                workspace_key: key,
                workspace_label: "ws".to_owned(),
                status: "idle".to_owned(),
                title: None,
                last_activity: None,
                subagents: None,
                peer_ref: None,
            }
        };
        let exact = entry_at(scope_a.clone());
        let other = entry_at(scope_b.clone());
        assert!(workspace_matches(&exact, &scope_a, MeshScope::Subtree));
        assert!(!workspace_matches(&other, &scope_a, MeshScope::Subtree));
        assert!(workspace_matches(&exact, &scope_a, MeshScope::Workspace));
        assert!(!workspace_matches(&other, &scope_a, MeshScope::Workspace));
        assert!(workspace_matches(&other, &scope_b, MeshScope::Workspace));
        assert!(!workspace_matches(&exact, &scope_b, MeshScope::Workspace));
    }

    fn raw_peer(pid: u32, cwd: &str) -> RawPeer {
        RawPeer {
            pid,
            project: cwd.to_owned(),
            cwd: Some(cwd.to_owned()),
            session_id: Some(format!("sid-{pid}")),
            status: "idle".to_owned(),
            title: None,
            last_activity: None,
            subagents: None,
        }
    }

    fn test_link(epoch: u64) -> Arc<ActiveLink> {
        let (ctrl_a, _ctrl_b) = UnixStream::pair().unwrap();
        let (room_a, _room_b) = UnixStream::pair().unwrap();
        let writer = room_a.try_clone().unwrap();
        ActiveLink::start(epoch, ctrl_a, room_a, writer).unwrap()
    }

    struct GatedWriter {
        writes: Arc<AtomicUsize>,
        tx: mpsc::SyncSender<WriteRequest>,
        handle: JoinHandle<()>,
        entered_rx: mpsc::Receiver<()>,
        release_tx: mpsc::Sender<()>,
    }

    fn gated_writer() -> GatedWriter {
        let (tx, requests) = mpsc::sync_channel(WRITE_QUEUE);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writes = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::clone(&writes);
        let handle = thread::spawn(move || {
            writer_loop_with(
                requests,
                |bytes| {
                    if write_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered_tx.send(()).unwrap();
                        let _ = release_rx.recv();
                    }
                    Ok(bytes.len())
                },
                |_| Ok(()),
            );
        });
        GatedWriter {
            writes,
            tx,
            handle,
            entered_rx,
            release_tx,
        }
    }

    fn link_with_writer(
        epoch: u64,
        tx: mpsc::SyncSender<WriteRequest>,
        handle: JoinHandle<()>,
    ) -> Arc<ActiveLink> {
        let (ctrl_a, _ctrl_b) = UnixStream::pair().unwrap();
        let (room_a, _room_b) = UnixStream::pair().unwrap();
        Arc::new(ActiveLink {
            epoch,
            ctrl_stream: ctrl_a,
            room_stream: room_a,
            writer: Mutex::new(Some(WriterHandle { tx, handle })),
            reader_handle: Mutex::new(None),
        })
    }

    #[test]
    fn build_roster_marks_traversal_and_dangling_peers_uncanonical() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("app");
        let child = root.join("sub");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&child).unwrap();
        fs::create_dir_all(&outside).unwrap();
        let dangling = root.join("dangling-link");
        std::os::unix::fs::symlink(tmp.path().join("missing"), &dangling).unwrap();
        let traversal = format!("{}/sub/../../outside", root.display());
        let inside_traversal = format!("{}/sub/../sub", root.display());
        let root_traversal = format!("{}/sub/..", root.display());

        let (entries, _) = build_roster(vec![
            raw_peer(1, &dangling.to_string_lossy()),
            raw_peer(2, &traversal),
            raw_peer(3, &child.to_string_lossy()),
            raw_peer(4, &inside_traversal),
            raw_peer(5, &root_traversal),
        ]);
        let entry = |pid: u32| entries.iter().find(|entry| entry.pid == pid).unwrap();
        let dangling_entry = entry(1);
        assert!(!dangling_entry.canonical);
        assert_eq!(dangling_entry.workspace, dangling);
        assert!(!workspace_matches(
            dangling_entry,
            &root,
            MeshScope::Subtree
        ));

        let traversal_entry = entry(2);
        assert!(traversal_entry.canonical);
        assert_eq!(
            traversal_entry.workspace,
            fs::canonicalize(&outside).unwrap()
        );
        assert!(!workspace_matches(
            traversal_entry,
            &root,
            MeshScope::Subtree
        ));

        let child_entry = entry(3);
        assert!(child_entry.canonical);
        assert!(!child_entry.had_parent_dir);
        assert!(workspace_matches(child_entry, &root, MeshScope::Subtree));

        let inside_entry = entry(4);
        assert!(inside_entry.canonical);
        assert!(inside_entry.had_parent_dir);
        assert_eq!(inside_entry.workspace, fs::canonicalize(&child).unwrap());
        assert!(!workspace_matches(inside_entry, &root, MeshScope::Subtree));

        let root_traversal_entry = entry(5);
        assert!(root_traversal_entry.canonical);
        assert!(root_traversal_entry.had_parent_dir);
        assert_eq!(
            root_traversal_entry.workspace,
            fs::canonicalize(&root).unwrap()
        );
        assert!(!workspace_matches(
            root_traversal_entry,
            &root,
            MeshScope::Subtree
        ));
        assert!(!workspace_matches(
            root_traversal_entry,
            &root,
            MeshScope::Workspace
        ));
    }

    #[test]
    fn subtree_calls_reject_missing_scope_before_joining() {
        let uid = crate::endpoint::current_uid().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("no-daemon");
        let mesh = OmpMesh::with_timeouts(
            Some(missing.clone()),
            uid,
            Duration::from_secs(60),
            Duration::from_secs(5),
        );
        let error = mesh
            .peers(None, MeshScope::Subtree)
            .expect_err("subtree peers must require a workspace");
        assert_eq!(error.code, "invalid_workspace");
        assert_eq!(error.message, "subtree mesh scope requires a workspace");
        {
            let state = lock(&mesh.state);
            assert!(!state.joining);
            assert!(state.last_failure.is_none());
            assert_eq!(state.active_ops, 0);
        }

        let cancel = MeshCancel::new();
        let error = mesh
            .send(
                None,
                MeshScope::Subtree,
                None,
                "peer-missing-scope",
                "ping",
                1,
                cancel,
            )
            .expect_err("subtree send must require a workspace");
        assert_eq!(error.code, "invalid_workspace");
        assert_eq!(error.message, "subtree mesh scope requires a workspace");
        {
            let state = lock(&mesh.state);
            assert!(!state.joining);
            assert!(state.last_failure.is_none());
            assert_eq!(state.active_ops, 0);
        }

        let workspace_mesh = OmpMesh::with_timeouts(
            Some(missing),
            uid,
            Duration::from_secs(60),
            Duration::from_secs(5),
        );
        let error = workspace_mesh
            .peers(None, MeshScope::Workspace)
            .expect_err("workspace peers must still attempt to join");
        assert_eq!(error.code, "mesh_unavailable");
        assert!(lock(&workspace_mesh.state).last_failure.is_some());
    }

    #[test]
    fn receipt_admission_beats_receipt_deadline_timeout() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(test_link(1));
            state.roster_ready = true;
        }
        let (tx, rx) = mpsc::channel();
        {
            let mut state = lock(&mesh.state);
            state
                .pending_by_id
                .insert("s-1".to_owned(), "r-1".to_owned());
            state.pending.insert(
                "r-1".to_owned(),
                PendingEntry {
                    epoch: 1,
                    target_pid: 42,
                    send_id: "s-1".to_owned(),
                    wait_secs: 30,
                    phase: Phase::Sending,
                    tx,
                },
            );
        }
        mesh.apply_receipt(1, "s-1", "injected", None);
        assert!(matches!(rx.try_recv(), Ok(SlotEvent::Admitted)));
        assert!(mesh.timeout_pending(1, "r-1", Phase::Sending).is_none());
        assert!(lock(&mesh.state).pending.contains_key("r-1"));
        assert_eq!(
            mesh.timeout_pending(1, "r-1", Phase::Admitted),
            Some(SendOutcome::NoReply { reason: "deadline" })
        );
        assert!(lock(&mesh.state).pending.is_empty());
    }

    #[test]
    fn expiry_does_not_tear_down_an_operation_that_entered_the_epoch() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_millis(1), Duration::from_secs(5));
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(test_link(1));
            state.roster_ready = true;
            state.last_op_at = Instant::now() - Duration::from_secs(5);
        }
        let guard = mesh.enter_op().unwrap();
        lock(&mesh.state).last_op_at = Instant::now() - Duration::from_secs(5);
        mesh.expire_idle();
        assert!(lock(&mesh.state).link.is_some());
        drop(guard);

        let (tx, _rx) = mpsc::channel();
        {
            let mut state = lock(&mesh.state);
            state.last_op_at = Instant::now() - Duration::from_secs(5);
            state.pending.insert(
                "r-1".to_owned(),
                PendingEntry {
                    epoch: 1,
                    target_pid: 42,
                    send_id: "s-1".to_owned(),
                    wait_secs: 30,
                    phase: Phase::Sending,
                    tx,
                },
            );
        }
        mesh.expire_idle();
        assert!(lock(&mesh.state).link.is_some());
        assert!(lock(&mesh.state).pending.contains_key("r-1"));

        lock(&mesh.state).pending.clear();
        mesh.expire_idle();
        let state = lock(&mesh.state);
        assert!(state.link.is_none());
        assert!(!state.roster_ready);
        assert!(state.roster.is_empty());
    }

    #[test]
    fn retire_link_records_failure_before_roster_ready() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(test_link(1));
            state.roster_ready = false;
        }
        mesh.retire_link(1, CloseReason::Disconnected);
        let state = lock(&mesh.state);
        assert!(state.link.is_none());
        let (_, error) = state.last_failure.as_ref().unwrap();
        assert_eq!(error.code, "mesh_unavailable");
        assert_eq!(error.message, "OMP mesh link closed during join");
    }

    #[test]
    fn open_and_attach_rejects_closed_backend_before_io() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh = OmpMesh::with_timeouts(
            Some(PathBuf::from("/nonexistent/omp-daemon")),
            uid,
            Duration::from_secs(60),
            Duration::from_secs(5),
        );
        mesh.close(CloseReason::Disabled);
        let error = match mesh.open_and_attach(1, Instant::now() + Duration::from_secs(1)) {
            Ok(_) => panic!("a closed backend must refuse attach"),
            Err(error) => error,
        };
        assert_eq!(error.code, "mesh_unavailable");
        assert_eq!(error.message, "OMP mesh backend is disabled");
    }

    #[test]
    fn apply_peer_keeps_non_utf8_canonical_workspace() {
        use std::os::unix::ffi::OsStringExt;
        let uid = crate::endpoint::current_uid().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let weird = std::ffi::OsString::from_vec(vec![b'w', 0xff, b's']);
        let target = tmp.path().join(&weird);
        fs::create_dir(&target).unwrap();
        let link_path = tmp.path().join("utf8-link");
        std::os::unix::fs::symlink(&target, &link_path).unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(test_link(1));
            state.roster_ready = true;
        }
        let link_ws = link_path.to_string_lossy().into_owned();
        let ref1 = peer_reference(1, "sid-1");
        let ref2 = peer_reference(2, "sid-2");
        mesh.apply_roster(1, vec![raw_peer(1, &link_ws)]);
        {
            let state = lock(&mesh.state);
            let entry = &state.roster[0];
            assert!(entry.canonical);
            assert_eq!(entry.workspace, target);
            assert_eq!(entry.peer_ref.as_deref(), Some(ref1.as_str()));
            assert_eq!(state.ref_map.get(&ref1), Some(&1));
        }
        let other = tmp.path().join("other");
        fs::create_dir(&other).unwrap();
        mesh.apply_peer(1, raw_peer(2, &other.to_string_lossy()));
        {
            let state = lock(&mesh.state);
            let entry = state.roster.iter().find(|entry| entry.pid == 1).unwrap();
            assert!(entry.canonical);
            assert_eq!(entry.workspace, target);
            assert_eq!(entry.peer_ref.as_deref(), Some(ref1.as_str()));
            let added = state.roster.iter().find(|entry| entry.pid == 2).unwrap();
            assert_eq!(added.peer_ref.as_deref(), Some(ref2.as_str()));
            assert_eq!(state.ref_map.get(&ref2), Some(&2));
        }
        let sub = tmp.path().join("sub");
        fs::create_dir(&sub).unwrap();
        let traversal = format!("{}/sub/../utf8-link", tmp.path().display());
        mesh.apply_peer(1, raw_peer(2, &traversal));
        {
            let state = lock(&mesh.state);
            assert_eq!(state.roster.len(), 2);
            let replaced = state.roster.iter().find(|entry| entry.pid == 2).unwrap();
            assert!(replaced.canonical);
            assert!(replaced.had_parent_dir);
            assert_eq!(replaced.workspace, target);
            assert_eq!(replaced.peer_ref.as_deref(), Some(ref2.as_str()));
        }
        let mut moved = raw_peer(2, &traversal);
        moved.session_id = Some("sid-2b".to_owned());
        mesh.apply_peer(1, moved);
        let moved_ref = peer_reference(2, "sid-2b");
        {
            let state = lock(&mesh.state);
            assert_eq!(state.roster.len(), 2);
            assert!(!state.ref_map.contains_key(&ref2));
            assert_eq!(state.ref_map.get(&moved_ref), Some(&2));
            let replaced = state.roster.iter().find(|entry| entry.pid == 2).unwrap();
            assert!(replaced.canonical);
            assert!(replaced.had_parent_dir);
            assert_eq!(replaced.workspace, target);
            assert_eq!(replaced.peer_ref.as_deref(), Some(moved_ref.as_str()));
        }
        let dup_ref = peer_reference(4, "sid-4");
        mesh.apply_roster(1, vec![raw_peer(4, &link_ws), raw_peer(4, &link_ws)]);
        {
            let state = lock(&mesh.state);
            assert_eq!(state.roster.len(), 2);
            assert!(state.roster.iter().all(|entry| entry.peer_ref.is_none()));
            assert!(state.ref_map.is_empty());
        }
        mesh.apply_peer(1, raw_peer(4, &link_ws));
        let state = lock(&mesh.state);
        assert_eq!(state.roster.len(), 1);
        let entry = &state.roster[0];
        assert!(entry.canonical);
        assert_eq!(entry.workspace, target);
        assert_eq!(entry.peer_ref.as_deref(), Some(dup_ref.as_str()));
        assert_eq!(state.ref_map.get(&dup_ref), Some(&4));
    }

    #[test]
    fn connect_poll_timeout_is_at_least_one_millisecond() {
        assert_eq!(poll_timeout_ms(Duration::ZERO), 1);
        assert_eq!(poll_timeout_ms(Duration::from_micros(500)), 1);
        assert_eq!(poll_timeout_ms(Duration::from_millis(25)), 25);
        assert_eq!(
            poll_timeout_ms(Duration::from_secs(10_000_000_000)),
            i32::MAX
        );
    }

    #[test]
    fn writer_stops_on_first_write_failure_and_fails_queued_frames() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(4);
        let (release_tx, release_rx) = mpsc::channel();
        let writes = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::clone(&writes);
        let handle = thread::spawn(move || {
            writer_loop_with(
                requests,
                |_| {
                    write_calls.fetch_add(1, Ordering::SeqCst);
                    let _ = release_rx.recv();
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom"))
                },
                |_| Ok(()),
            );
        });
        let (first_tx, first_rx) = mpsc::channel();
        let (second_tx, second_rx) = mpsc::channel();
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        tx.send(WriteRequest::Frame {
            frame: "first\n".to_owned(),
            commit: None,
            receipt: first_tx,
        })
        .unwrap();
        tx.send(WriteRequest::Frame {
            frame: "second\n".to_owned(),
            commit: None,
            receipt: second_tx,
        })
        .unwrap();
        tx.send(WriteRequest::Shutdown {
            receipt: shutdown_tx,
        })
        .unwrap();
        release_tx.send(()).unwrap();
        handle.join().unwrap();

        assert!(first_rx.recv().unwrap().is_err());
        assert!(second_rx.recv().unwrap().is_err());
        assert!(shutdown_rx.recv().is_ok());
        assert_eq!(writes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cancellation_while_queued_skips_write_and_returns_cancel_receipt() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(3);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writes = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::clone(&writes);
        let handle = thread::spawn(move || {
            writer_loop_with(
                requests,
                |bytes| {
                    if write_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered_tx.send(()).unwrap();
                        let _ = release_rx.recv();
                    }
                    Ok(bytes.len())
                },
                |_| Ok(()),
            );
        });
        let (gate_tx, gate_rx) = mpsc::channel();
        tx.send(WriteRequest::Frame {
            frame: "gate\n".to_owned(),
            commit: None,
            receipt: gate_tx,
        })
        .unwrap();
        entered_rx.recv().unwrap();

        let cancel = MeshCancel::new();
        let mesh = OmpMesh::with_timeouts(
            None,
            crate::endpoint::current_uid().unwrap(),
            Duration::from_secs(60),
            Duration::from_secs(5),
        );
        let (queued_tx, queued_rx) = mpsc::channel();
        tx.send(WriteRequest::Frame {
            frame: "cancelled\n".to_owned(),
            commit: Some(SendCommit {
                cancel: Arc::clone(&cancel),
                mesh: Arc::downgrade(&mesh),
                sender: "r-cancel".to_owned(),
                peer_ref: "peer-1".to_owned(),
                target_pid: 42,
                epoch: 1,
                scope: None,
                mode: MeshScope::Workspace,
            }),
            receipt: queued_tx,
        })
        .unwrap();
        cancel.cancel();
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        tx.send(WriteRequest::Shutdown {
            receipt: shutdown_tx,
        })
        .unwrap();
        release_tx.send(()).unwrap();
        handle.join().unwrap();

        assert!(matches!(gate_rx.recv().unwrap(), Ok(WriteReceipt::Written)));
        assert!(matches!(
            queued_rx.recv().unwrap(),
            Ok(WriteReceipt::CancelledBeforeDispatch)
        ));
        assert!(shutdown_rx.recv().is_ok());
        assert_eq!(writes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cancelled_send_before_dispatch_cleans_pending_entry() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let GatedWriter {
            writes,
            tx,
            handle,
            entered_rx,
            release_tx,
        } = gated_writer();
        let link = link_with_writer(1, tx, handle);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(Arc::clone(&link));
            state.roster_ready = true;
            state.ref_map.insert("peer-1".to_owned(), 42);
        }
        let gate_link = Arc::clone(&link);
        let gate = thread::spawn(move || gate_link.write_frame("gate\n".to_owned(), None));
        entered_rx.recv().unwrap();

        let cancel = MeshCancel::new();
        let send_mesh = Arc::clone(&mesh);
        let send_cancel = Arc::clone(&cancel);
        let sender = thread::spawn(move || {
            send_mesh.send(
                None,
                MeshScope::Workspace,
                None,
                "peer-1",
                "hello",
                5,
                send_cancel,
            )
        });
        let mut saw_pending = false;
        for _ in 0..1_000_000 {
            if lock(&mesh.state).pending.len() == 1 {
                saw_pending = true;
                break;
            }
            thread::yield_now();
        }
        assert!(
            saw_pending,
            "send must insert its pending entry before dispatch"
        );
        cancel.cancel();
        release_tx.send(()).unwrap();

        let error = sender
            .join()
            .unwrap()
            .expect_err("cancelled send must not dispatch");
        assert_eq!(error.code, "cancelled");
        assert_eq!(error.message, "peer message cancelled before dispatch");
        {
            let state = lock(&mesh.state);
            assert!(state.pending.is_empty());
            assert!(state.pending_by_id.is_empty());
        }
        assert!(matches!(gate.join().unwrap(), Ok(WriteReceipt::Written)));
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        mesh.close(CloseReason::Disabled);
    }

    #[test]
    fn stale_reference_before_dispatch_is_not_written() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let GatedWriter {
            writes,
            tx,
            handle,
            entered_rx,
            release_tx,
        } = gated_writer();
        let link = link_with_writer(1, tx, handle);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(Arc::clone(&link));
            state.roster_ready = true;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = canonical_workspace(tmp.path()).unwrap();
        let ws_str = ws.to_string_lossy().into_owned();
        mesh.apply_roster(1, vec![raw_peer(424242, &ws_str)]);
        let peer_ref = lock(&mesh.state)
            .ref_map
            .keys()
            .next()
            .cloned()
            .expect("roster registers a reference");

        let gate_link = Arc::clone(&link);
        let gate = thread::spawn(move || gate_link.write_frame("gate\n".to_owned(), None));
        entered_rx.recv().unwrap();

        let cancel = MeshCancel::new();
        let send_mesh = Arc::clone(&mesh);
        let send_ref = peer_ref.clone();
        let sender = thread::spawn(move || {
            send_mesh.send(
                None,
                MeshScope::Workspace,
                None,
                &send_ref,
                "hello",
                5,
                cancel,
            )
        });
        let mut saw_pending = false;
        for _ in 0..1_000_000 {
            if lock(&mesh.state).pending.len() == 1 {
                saw_pending = true;
                break;
            }
            thread::yield_now();
        }
        assert!(
            saw_pending,
            "send must insert its pending entry before dispatch"
        );
        let mut moved = raw_peer(424242, &ws_str);
        moved.session_id = Some("sid-new".to_owned());
        mesh.apply_peer(1, moved);
        assert_ne!(
            lock(&mesh.state).ref_map.get(&peer_ref),
            Some(&424242),
            "the original reference must no longer resolve"
        );
        release_tx.send(()).unwrap();

        let error = sender
            .join()
            .unwrap()
            .expect_err("stale references must not dispatch");
        assert_eq!(error.code, "unknown_peer");
        {
            let state = lock(&mesh.state);
            assert!(state.pending.is_empty());
            assert!(state.pending_by_id.is_empty());
        }
        assert!(matches!(gate.join().unwrap(), Ok(WriteReceipt::Written)));
        assert_eq!(writes.load(Ordering::SeqCst), 1, "stale send wrote a frame");
        mesh.close(CloseReason::Disabled);
    }

    #[test]
    fn moved_peer_out_of_scope_before_dispatch_is_not_written() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let GatedWriter {
            writes,
            tx,
            handle,
            entered_rx,
            release_tx,
        } = gated_writer();
        let link = link_with_writer(1, tx, handle);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(Arc::clone(&link));
            state.roster_ready = true;
        }
        let tmp = tempfile::tempdir().unwrap();
        let scope_dir = tmp.path().join("a");
        let other_dir = tmp.path().join("b");
        fs::create_dir_all(&scope_dir).unwrap();
        fs::create_dir_all(&other_dir).unwrap();
        let scope = canonical_workspace(&scope_dir).unwrap();
        let other = canonical_workspace(&other_dir).unwrap();
        mesh.apply_roster(1, vec![raw_peer(424242, &scope.to_string_lossy())]);
        let peer_ref = lock(&mesh.state)
            .ref_map
            .keys()
            .next()
            .cloned()
            .expect("roster registers a reference");

        let gate_link = Arc::clone(&link);
        let gate = thread::spawn(move || gate_link.write_frame("gate\n".to_owned(), None));
        entered_rx.recv().unwrap();

        let cancel = MeshCancel::new();
        let send_mesh = Arc::clone(&mesh);
        let send_ref = peer_ref.clone();
        let send_scope = scope.clone();
        let sender = thread::spawn(move || {
            send_mesh.send(
                Some(&send_scope),
                MeshScope::Workspace,
                None,
                &send_ref,
                "hello",
                5,
                cancel,
            )
        });
        let mut saw_pending = false;
        for _ in 0..1_000_000 {
            if lock(&mesh.state).pending.len() == 1 {
                saw_pending = true;
                break;
            }
            thread::yield_now();
        }
        assert!(
            saw_pending,
            "send must insert its pending entry before dispatch"
        );
        mesh.apply_roster(1, vec![raw_peer(424242, &other.to_string_lossy())]);
        assert_eq!(lock(&mesh.state).ref_map.get(&peer_ref), Some(&424242));
        release_tx.send(()).unwrap();

        let error = sender
            .join()
            .unwrap()
            .expect_err("moved peers must not dispatch");
        assert_eq!(error.code, "unknown_peer");
        {
            let state = lock(&mesh.state);
            assert!(state.pending.is_empty());
            assert!(state.pending_by_id.is_empty());
        }
        assert!(matches!(gate.join().unwrap(), Ok(WriteReceipt::Written)));
        assert_eq!(writes.load(Ordering::SeqCst), 1, "moved peer wrote a frame");
        mesh.close(CloseReason::Disabled);
    }

    #[test]
    fn departed_peer_before_dispatch_returns_unknown_peer_without_write() {
        for reappears in [false, true] {
            let uid = crate::endpoint::current_uid().unwrap();
            let mesh =
                OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
            let GatedWriter {
                writes,
                tx,
                handle,
                entered_rx,
                release_tx,
            } = gated_writer();
            let link = link_with_writer(1, tx, handle);
            {
                let mut state = lock(&mesh.state);
                state.next_gen = 1;
                state.link = Some(Arc::clone(&link));
                state.roster_ready = true;
            }
            let tmp = tempfile::tempdir().unwrap();
            let ws = canonical_workspace(tmp.path()).unwrap();
            let ws_str = ws.to_string_lossy().into_owned();
            mesh.apply_roster(1, vec![raw_peer(424242, &ws_str)]);
            let peer_ref = lock(&mesh.state)
                .ref_map
                .keys()
                .next()
                .cloned()
                .expect("roster registers a reference");

            let gate_link = Arc::clone(&link);
            let gate = thread::spawn(move || gate_link.write_frame("gate\n".to_owned(), None));
            entered_rx.recv().unwrap();

            let cancel = MeshCancel::new();
            let send_mesh = Arc::clone(&mesh);
            let send_ref = peer_ref.clone();
            let sender = thread::spawn(move || {
                send_mesh.send(
                    None,
                    MeshScope::Workspace,
                    None,
                    &send_ref,
                    "hello",
                    5,
                    cancel,
                )
            });
            let mut saw_pending = false;
            for _ in 0..1_000_000 {
                if lock(&mesh.state).pending.len() == 1 {
                    saw_pending = true;
                    break;
                }
                thread::yield_now();
            }
            assert!(
                saw_pending,
                "send must insert its pending entry before dispatch"
            );

            mesh.apply_roster(1, vec![]);
            {
                let state = lock(&mesh.state);
                assert!(state.pending.is_empty());
                assert!(state.pending_by_id.is_empty());
            }
            if reappears {
                mesh.apply_roster(1, vec![raw_peer(424242, &ws_str)]);
                assert_eq!(lock(&mesh.state).ref_map.get(&peer_ref), Some(&424242));
            }
            release_tx.send(()).unwrap();

            let error = sender
                .join()
                .unwrap()
                .expect_err("a peer that left before dispatch must not be written");
            assert_eq!(error.code, "unknown_peer");
            {
                let state = lock(&mesh.state);
                assert!(state.pending.is_empty());
                assert!(state.pending_by_id.is_empty());
            }
            assert!(matches!(gate.join().unwrap(), Ok(WriteReceipt::Written)));
            assert_eq!(
                writes.load(Ordering::SeqCst),
                1,
                "gate frame only; the departed peer send wrote a frame"
            );
            mesh.close(CloseReason::Disabled);
        }
    }

    #[test]
    fn would_block_then_cancel_is_revalidated_before_first_write() {
        for timed_out in [false, true] {
            let uid = crate::endpoint::current_uid().unwrap();
            let mesh =
                OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
            let (tx, requests) = mpsc::sync_channel(WRITE_QUEUE);
            let attempts = Arc::new(AtomicUsize::new(0));
            let accepted = Arc::new(AtomicUsize::new(0));
            let (poll_entered_tx, poll_entered_rx) = mpsc::channel();
            let (poll_release_tx, poll_release_rx) = mpsc::channel();
            let attempt_count = Arc::clone(&attempts);
            let accepted_bytes = Arc::clone(&accepted);
            let handle = thread::spawn(move || {
                writer_loop_with(
                    requests,
                    move |bytes| {
                        if attempt_count.fetch_add(1, Ordering::SeqCst) == 0 {
                            return Err(io::Error::from(io::ErrorKind::WouldBlock));
                        }
                        accepted_bytes.fetch_add(bytes.len(), Ordering::SeqCst);
                        Ok(bytes.len())
                    },
                    move |_deadline| {
                        let _ = poll_entered_tx.send(());
                        let _ = poll_release_rx.recv();
                        if timed_out {
                            Err(io::Error::from(io::ErrorKind::TimedOut))
                        } else {
                            Ok(())
                        }
                    },
                );
            });
            let link = link_with_writer(1, tx, handle);
            {
                let mut state = lock(&mesh.state);
                state.next_gen = 1;
                state.link = Some(Arc::clone(&link));
                state.roster_ready = true;
            }
            let tmp = tempfile::tempdir().unwrap();
            let ws = canonical_workspace(tmp.path()).unwrap();
            let ws_str = ws.to_string_lossy().into_owned();
            mesh.apply_roster(1, vec![raw_peer(424242, &ws_str)]);
            let peer_ref = lock(&mesh.state)
                .ref_map
                .keys()
                .next()
                .cloned()
                .expect("roster registers a reference");
            let cancel = MeshCancel::new();
            let send_mesh = Arc::clone(&mesh);
            let send_cancel = Arc::clone(&cancel);
            let sender = thread::spawn(move || {
                send_mesh.send(
                    None,
                    MeshScope::Workspace,
                    None,
                    &peer_ref,
                    "hello",
                    5,
                    send_cancel,
                )
            });
            poll_entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("writer must poll after WouldBlock");
            assert!(
                mesh.state.try_lock().is_ok(),
                "mesh state lock must be released while polling"
            );
            assert!(
                cancel.state.try_lock().is_ok(),
                "cancel state lock must be released while polling"
            );
            cancel.cancel();
            poll_release_tx.send(()).unwrap();

            let error = sender
                .join()
                .unwrap()
                .expect_err("cancelled send must not write");
            assert_eq!(error.code, "cancelled");
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert_eq!(accepted.load(Ordering::SeqCst), 0);
            {
                let state = lock(&mesh.state);
                assert!(state.pending.is_empty());
                assert!(state.pending_by_id.is_empty());
                assert_eq!(
                    state.link.is_none(),
                    timed_out,
                    "link retirement must match the wait outcome"
                );
            }
            mesh.close(CloseReason::Disabled);
        }
    }

    #[test]
    fn would_block_then_roster_change_is_revalidated_before_first_write() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let (tx, requests) = mpsc::sync_channel(WRITE_QUEUE);
        let attempts = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (poll_entered_tx, poll_entered_rx) = mpsc::channel();
        let (poll_release_tx, poll_release_rx) = mpsc::channel();
        let attempt_count = Arc::clone(&attempts);
        let accepted_bytes = Arc::clone(&accepted);
        let handle = thread::spawn(move || {
            writer_loop_with(
                requests,
                move |bytes| {
                    if attempt_count.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(io::Error::from(io::ErrorKind::WouldBlock));
                    }
                    accepted_bytes.fetch_add(bytes.len(), Ordering::SeqCst);
                    Ok(bytes.len())
                },
                move |_deadline| {
                    let _ = poll_entered_tx.send(());
                    let _ = poll_release_rx.recv();
                    Ok(())
                },
            );
        });
        let link = link_with_writer(1, tx, handle);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(Arc::clone(&link));
            state.roster_ready = true;
        }
        let tmp = tempfile::tempdir().unwrap();
        let ws = canonical_workspace(tmp.path()).unwrap();
        let ws_str = ws.to_string_lossy().into_owned();
        mesh.apply_roster(1, vec![raw_peer(424242, &ws_str)]);
        let peer_ref = lock(&mesh.state)
            .ref_map
            .keys()
            .next()
            .cloned()
            .expect("roster registers a reference");
        let send_mesh = Arc::clone(&mesh);
        let send_ref = peer_ref.clone();
        let sender = thread::spawn(move || {
            send_mesh.send(
                None,
                MeshScope::Workspace,
                None,
                &send_ref,
                "hello",
                5,
                MeshCancel::new(),
            )
        });
        poll_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("writer must poll after WouldBlock");
        let mut moved = raw_peer(424242, &ws_str);
        moved.session_id = Some("sid-new".to_owned());
        mesh.apply_peer(1, moved);
        assert_ne!(lock(&mesh.state).ref_map.get(&peer_ref), Some(&424242));
        poll_release_tx.send(()).unwrap();

        let error = sender
            .join()
            .unwrap()
            .expect_err("changed roster must not write");
        assert_eq!(error.code, "unknown_peer");
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(accepted.load(Ordering::SeqCst), 0);
        {
            let state = lock(&mesh.state);
            assert!(state.pending.is_empty());
            assert!(state.pending_by_id.is_empty());
        }
        mesh.close(CloseReason::Disabled);
    }

    #[test]
    fn write_frame_reports_cancel_when_writer_drops_receipt() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(1);
        let handle = thread::spawn(move || {
            if let Ok(WriteRequest::Frame { receipt, .. }) = requests.recv() {
                drop(receipt);
            }
        });
        let link = link_with_writer(1, tx, handle);
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let cancel = MeshCancel::new();
        cancel.cancel();
        let receipt = link
            .write_frame(
                "hello\n".to_owned(),
                Some(SendCommit {
                    cancel,
                    mesh: Arc::downgrade(&mesh),
                    sender: "r-cancel".to_owned(),
                    peer_ref: "peer-1".to_owned(),
                    target_pid: 42,
                    epoch: 1,
                    scope: None,
                    mode: MeshScope::Workspace,
                }),
            )
            .unwrap();
        assert!(matches!(receipt, WriteReceipt::CancelledBeforeDispatch));
        link.drain_writer();
    }

    #[test]
    fn write_frame_preserves_failure_when_committed_writer_drops_receipt() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(1);
        let handle = thread::spawn(move || {
            if let Ok(WriteRequest::Frame { receipt, .. }) = requests.recv() {
                drop(receipt);
            }
        });
        let link = link_with_writer(1, tx, handle);
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let cancel = MeshCancel::new();
        MeshCancel::commit_locked(&mut lock(&cancel.state), Arc::downgrade(&mesh), "r-send", 1);
        cancel.cancel();
        let result = link.write_frame(
            "hello\n".to_owned(),
            Some(SendCommit {
                cancel,
                mesh: Arc::downgrade(&mesh),
                sender: "r-send".to_owned(),
                peer_ref: "peer-1".to_owned(),
                target_pid: 42,
                epoch: 1,
                scope: None,
                mode: MeshScope::Workspace,
            }),
        );
        let err = match result {
            Err(err) => err,
            Ok(_) => panic!("committed send failures must be preserved"),
        };
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        link.drain_writer();
    }

    #[test]
    fn cancel_before_dispatch_survives_previous_write_failure() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(4);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writes = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::clone(&writes);
        let handle = thread::spawn(move || {
            writer_loop_with(
                requests,
                |_| {
                    write_calls.fetch_add(1, Ordering::SeqCst);
                    entered_tx.send(()).unwrap();
                    let _ = release_rx.recv();
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom"))
                },
                |_| Ok(()),
            );
        });
        let (first_tx, first_rx) = mpsc::channel();
        tx.send(WriteRequest::Frame {
            frame: "first\n".to_owned(),
            commit: None,
            receipt: first_tx,
        })
        .unwrap();
        entered_rx.recv().unwrap();

        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let cancel = MeshCancel::new();
        cancel.cancel();
        let (cancelled_tx, cancelled_rx) = mpsc::channel();
        tx.send(WriteRequest::Frame {
            frame: "cancelled\n".to_owned(),
            commit: Some(SendCommit {
                cancel,
                mesh: Arc::downgrade(&mesh),
                sender: "r-cancel".to_owned(),
                peer_ref: "peer-1".to_owned(),
                target_pid: 42,
                epoch: 1,
                scope: None,
                mode: MeshScope::Workspace,
            }),
            receipt: cancelled_tx,
        })
        .unwrap();
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        tx.send(WriteRequest::Shutdown {
            receipt: shutdown_tx,
        })
        .unwrap();
        release_tx.send(()).unwrap();
        handle.join().unwrap();

        assert!(first_rx.recv().unwrap().is_err());
        assert!(matches!(
            cancelled_rx.recv().unwrap(),
            Ok(WriteReceipt::CancelledBeforeDispatch)
        ));
        assert!(shutdown_rx.recv().is_ok());
        assert_eq!(writes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn write_frame_preserves_cancel_on_closed_queue() {
        let (tx, requests) = mpsc::sync_channel::<WriteRequest>(1);
        drop(requests);
        let handle = thread::spawn(|| {});
        let link = link_with_writer(1, tx, handle);
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let cancel = MeshCancel::new();
        cancel.cancel();
        let receipt = link
            .write_frame(
                "hello\n".to_owned(),
                Some(SendCommit {
                    cancel,
                    mesh: Arc::downgrade(&mesh),
                    sender: "r-cancel".to_owned(),
                    peer_ref: "peer-1".to_owned(),
                    target_pid: 42,
                    epoch: 1,
                    scope: None,
                    mode: MeshScope::Workspace,
                }),
            )
            .unwrap();
        assert!(matches!(receipt, WriteReceipt::CancelledBeforeDispatch));
    }

    #[test]
    fn close_waits_for_detached_retirement() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let link = test_link(1);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let reader = thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        started_rx.recv().unwrap();
        *lock(&link.reader_handle) = Some(reader);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 1;
            state.link = Some(Arc::clone(&link));
            state.roster_ready = true;
        }
        let retire_mesh = Arc::clone(&mesh);
        let retire = thread::spawn(move || retire_mesh.retire_link(1, CloseReason::Disconnected));
        let mut detached = false;
        for _ in 0..1_000_000 {
            let state = lock(&mesh.state);
            if state.link.is_none() && state.teardowns == 1 {
                detached = true;
                break;
            }
        }
        assert!(detached, "retirement must detach the link before close");

        let (ctrl_a, _ctrl_b) = UnixStream::pair().unwrap();
        let (room_a, mut room_peer) = UnixStream::pair().unwrap();
        let writer_stream = room_a.try_clone().unwrap();
        let replacement = ActiveLink::start(2, ctrl_a, room_a, writer_stream).unwrap();
        let (repl_started_tx, repl_started_rx) = mpsc::channel();
        let (repl_release_tx, repl_release_rx) = mpsc::channel();
        let repl_reader = thread::spawn(move || {
            repl_started_tx.send(()).unwrap();
            let _ = repl_release_rx.recv();
        });
        repl_started_rx.recv().unwrap();
        *lock(&replacement.reader_handle) = Some(repl_reader);
        {
            let mut state = lock(&mesh.state);
            state.next_gen = 2;
            state.link = Some(Arc::clone(&replacement));
            state.roster_ready = true;
        }
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let observer = thread::spawn(move || {
            let mut byte = [0u8; 1];
            let _ = room_peer.read(&mut byte);
            let _ = shutdown_tx.send(());
        });

        let (closed_tx, closed_rx) = mpsc::channel();
        let close_mesh = Arc::clone(&mesh);
        let close = thread::spawn(move || {
            close_mesh.close(CloseReason::Disabled);
            closed_tx.send(()).unwrap();
        });
        let mut saw_closed = false;
        for _ in 0..1_000_000 {
            if mesh.test_is_closed() {
                saw_closed = true;
                break;
            }
            thread::yield_now();
        }
        assert!(saw_closed, "close marks the mesh closed before waiting");
        shutdown_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("replacement link must shut down while the old retirement is blocked");
        assert!(
            closed_rx.try_recv().is_err(),
            "close must wait for the detached retirement to finish"
        );
        repl_release_tx.send(()).unwrap();
        let mut replacement_retired = false;
        for _ in 0..1_000_000 {
            let state = lock(&mesh.state);
            if state.link.is_none() && state.teardowns == 1 {
                replacement_retired = true;
                break;
            }
            thread::yield_now();
        }
        assert!(
            replacement_retired,
            "close must finish the replacement teardown before waiting"
        );
        assert!(
            closed_rx.try_recv().is_err(),
            "close must still wait for the old retirement to finish"
        );
        release_tx.send(()).unwrap();
        retire.join().unwrap();
        close.join().unwrap();
        closed_rx.recv().unwrap();
        observer.join().unwrap();
        let state = lock(&mesh.state);
        assert!(state.link.is_none());
        assert_eq!(state.teardowns, 0);
    }

    #[test]
    fn close_waits_for_join_in_progress() {
        let uid = crate::endpoint::current_uid().unwrap();
        let mesh =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        lock(&mesh.state).joining = true;
        let (closed_tx, closed_rx) = mpsc::channel();
        let close_mesh = Arc::clone(&mesh);
        let close = thread::spawn(move || {
            close_mesh.close(CloseReason::Disabled);
            closed_tx.send(()).unwrap();
        });
        let mut saw_closed = false;
        for _ in 0..1_000_000 {
            if mesh.test_is_closed() {
                saw_closed = true;
                break;
            }
            thread::yield_now();
        }
        assert!(saw_closed, "close marks the mesh closed before waiting");
        assert!(
            closed_rx.try_recv().is_err(),
            "close must wait for the in-progress join to finish"
        );
        {
            let mut state = lock(&mesh.state);
            state.joining = false;
            mesh.cv.notify_all();
        }
        close.join().unwrap();
        closed_rx.recv().unwrap();
    }
}
