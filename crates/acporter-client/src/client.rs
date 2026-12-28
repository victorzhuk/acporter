//! One client connection to the daemon socket: hello handshake, request
//! submission, and per-operation demux of update, permission and terminal
//! frames.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io;
use std::mem::size_of;
use std::net::Shutdown;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::io::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use session::acp::{Decision, Permission};

use crate::ipc::{self, FrameReader, Request};

/// Budget of the handshake, `status`, `close` and `claim`.
pub const CALL: Duration = Duration::from_secs(60);

/// Budget of one `spawn` or `send` turn.
pub const TURN: Duration = Duration::from_secs(32 * 60);

const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause between connect attempts while the peer's listen backlog is full.
const CONNECT_TICK: Duration = Duration::from_millis(250);

/// Queued updates past this bound are dropped, so a stalled reader of a
/// live turn cannot grow the queue without end. Control frames always
/// enter.
const UPDATE_QUEUE_CAP: usize = 256;

/// Why the daemon refused or dropped the handshake.
#[derive(Debug)]
pub enum ConnectError {
    Refused {
        // Typed contract; the CLI reports the refusal code.
        #[allow(dead_code)]
        code: String,
        message: String,
    },
    Closed,
    Io(io::Error),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { message, .. } => {
                write!(f, "the daemon refused the connection: {message}")
            }
            Self::Closed => write!(f, "the daemon closed the connection during the handshake"),
            Self::Io(error) => write!(f, "cannot connect to the daemon: {error}"),
        }
    }
}

/// A connection-level failure that ends every in-flight operation.
#[derive(Debug)]
pub enum Failure {
    Closed,
    Io(io::Error),
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => write!(f, "the daemon closed the connection"),
            Self::Io(error) => write!(f, "{error}"),
        }
    }
}

/// Why a `call` did not return the terminal frame.
#[derive(Debug)]
pub enum CallError {
    Fault { code: String, message: String },
    Closed,
    Timeout,
    Io(io::Error),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fault { message, .. } => write!(f, "{message}"),
            Self::Closed => write!(f, "the daemon closed the connection"),
            Self::Timeout => write!(f, "the daemon did not answer in time"),
            Self::Io(error) => write!(f, "{error}"),
        }
    }
}

/// A daemon capability that a request needs and the connected daemon omitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedCapability {
    SpawnRole,
    SpawnAgent,
    Fleets,
    WorkerControl,
    PeerMessaging,
    FleetMesh,
}

impl fmt::Display for UnsupportedCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SpawnRole => {
                "the connected daemon does not support role selection; upgrade the daemon to spawn with a role"
            }
            Self::SpawnAgent => {
                "the connected daemon does not support the agent catalog; upgrade the daemon to use agents"
            }
            Self::Fleets => {
                "the connected daemon does not support fleets; upgrade the daemon to use --fleet"
            }
            Self::WorkerControl => {
                "the connected daemon does not support worker control; upgrade the daemon to control workers"
            }
            Self::PeerMessaging => {
                "the connected daemon does not support peer messaging; enable [backends.omp-mesh] or upgrade the daemon"
            }
            Self::FleetMesh => {
                "the connected daemon does not support fleet-scoped mesh peer operations; upgrade the daemon to use --fleet with mesh"
            }
        })
    }
}

impl std::error::Error for UnsupportedCapability {}

/// Why the capability gate refused a request before any frame was written.
enum Refusal {
    Capability(UnsupportedCapability),
    InvalidCwd,
}

impl Refusal {
    fn into_io(self) -> io::Error {
        match self {
            Self::Capability(capability) => io::Error::new(io::ErrorKind::Unsupported, capability),
            Self::InvalidCwd => io::Error::new(
                io::ErrorKind::InvalidInput,
                "the events cwd is not valid UTF-8",
            ),
        }
    }
}

impl From<UnsupportedCapability> for Refusal {
    fn from(capability: UnsupportedCapability) -> Self {
        Self::Capability(capability)
    }
}

/// One daemon frame routed to its operation.
#[derive(Debug)]
pub enum Frame {
    Update(Value),
    /// One telemetry observation of an observe operation.
    // Typed contract; the MCP bridge ignores the payload.
    #[allow(dead_code)]
    Observation(Value),
    /// The session identity a spawn announces before its first turn runs.
    Started {
        handle: String,
        worker: u64,
        source: String,
        agent: Option<String>,
        model: Option<String>,
    },
    Permission {
        action: String,
        request: Permission,
        expires_in: Duration,
    },
    // Typed contract; the payload names the acknowledged action.
    #[allow(dead_code)]
    Accepted(String),
    // Typed contract; the CLI surfaces the rejection.
    #[allow(dead_code)]
    Rejected {
        action: String,
        code: String,
        message: String,
    },
    Ok(Value),
    Error {
        code: String,
        message: String,
    },
}

struct Inner {
    stream: UnixStream,
    writer: Mutex<bool>,
    writer_cv: Condvar,
    ops: Mutex<HashMap<u64, Arc<OpShared>>>,
    next_id: AtomicU64,
    dead: AtomicBool,
}

struct WriterGuard<'a> {
    inner: &'a Inner,
}

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        *self
            .inner
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = false;
        self.inner.writer_cv.notify_one();
    }
}

impl Inner {
    fn write(&self, frame: &str) -> Result<(), Failure> {
        self.write_frame(frame, None)
    }

    /// Bounds both writer acquisition and socket writes by one cutoff.
    fn write_bounded(&self, frame: &str, deadline: Instant) -> Result<(), Failure> {
        self.write_frame(frame, Some(deadline))
    }

    fn write_frame(&self, frame: &str, deadline: Option<Instant>) -> Result<(), Failure> {
        if self.dead.load(Ordering::Acquire) {
            return Err(Failure::Closed);
        }
        let timed_out = || Failure::Io(io::Error::from(io::ErrorKind::TimedOut));
        let mut busy = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        while *busy {
            match deadline {
                None => {
                    busy = self
                        .writer_cv
                        .wait(busy)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(timed_out());
                    }
                    busy = self
                        .writer_cv
                        .wait_timeout(busy, remaining)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                }
            }
        }
        *busy = true;
        drop(busy);
        let _guard = WriterGuard { inner: self };
        if self.dead.load(Ordering::Acquire) {
            return Err(Failure::Closed);
        }
        let deadline = deadline.unwrap_or_else(|| Instant::now() + WRITE_TIMEOUT);
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        match ipc::write_frame_bounded_with_progress(&self.stream, frame, deadline) {
            Ok(()) => self.restore_write_timeout(),
            Err(failure) => {
                let timeout = matches!(
                    failure.error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                );
                if !failure.wrote_any && timeout {
                    self.restore_write_timeout()?;
                    Err(timed_out())
                } else {
                    self.fail_all();
                    Err(Failure::Io(failure.error))
                }
            }
        }
    }

    /// Restores the blocking write timeout after a bounded write and severs
    /// the connection when the socket refuses it.
    fn restore_write_timeout(&self) -> Result<(), Failure> {
        self.stream
            .set_write_timeout(Some(WRITE_TIMEOUT))
            .map_err(|error| {
                self.fail_all();
                Failure::Io(error)
            })
    }

    /// Marks the connection dead and closes both socket halves, so the
    /// daemon and the demux thread see the end at once.
    fn sever(&self) {
        self.dead.store(true, Ordering::Release);
        let _ = self.stream.shutdown(Shutdown::Both);
    }

    /// Ends every operation: the connection stopped delivering frames.
    fn fail_all(&self) {
        self.sever();
        let ops = self.ops.lock().unwrap_or_else(PoisonError::into_inner);
        for shared in ops.values() {
            shared.close();
        }
    }

    /// Drops one operation's slot. The owner's `Op` keeps its own handle
    /// on the shared state, so queued frames survive the removal.
    fn retire(&self, id: u64) {
        self.ops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
    }

    #[cfg(test)]
    fn op_count(&self) -> usize {
        self.ops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// A connection to the daemon: one handshake, many operations.
pub struct Client {
    inner: Arc<Inner>,
    #[cfg(test)]
    demux: Option<thread::JoinHandle<()>>,
    // Typed contract; read by build() for CLI and bridge callers.
    build: String,
    // True only when the daemon's hello announced `spawnRole: true`.
    spawn_role: bool,
    // True only when the daemon's hello announced `workerControl: true`.
    worker_control: bool,
    // True only when the daemon's hello announced `spawnAgent: true`.
    spawn_agent: bool,
    // True only when the daemon's hello announced `fleets: true`.
    fleets: bool,
    // True only when the daemon's hello announced `earlyHandle: true`.
    early_handle: bool,
    // True only when the daemon's hello announced `progressOptOut: true`.
    progress_opt_out: bool,
    // True only when the daemon's hello announced `peerMessaging: true`.
    peer_messaging: bool,
    // True only when the daemon's hello announced `fleetMesh: true`.
    fleet_mesh: bool,
}

/// The parsed hello reply.
struct Hello {
    build: String,
    spawn_role: bool,
    worker_control: bool,
    spawn_agent: bool,
    fleets: bool,
    early_handle: bool,
    progress_opt_out: bool,
    peer_messaging: bool,
    fleet_mesh: bool,
}

impl Client {
    /// Connects, speaks the hello handshake, and starts the demux thread.
    pub fn connect(socket: &Path, timeout: Duration) -> Result<Client, ConnectError> {
        Self::connect_bounded(socket, Instant::now() + timeout)
    }

    /// Connects for one readiness probe: the whole attempt stays within
    /// `deadline` even while the listen backlog of the daemon socket is
    /// full or the peer stalls or trickles during the handshake. The
    /// connect runs in non-blocking mode with the remaining budget spent
    /// in `poll` and paced retries; the hello write and the hello read
    /// recompute the stream timeout from the remaining time before every
    /// syscall. Reply parsing and error categories are the ones of
    /// `from_stream`.
    pub fn connect_bounded(socket: &Path, deadline: Instant) -> Result<Client, ConnectError> {
        let stream = transport_bounded(socket, deadline).map_err(ConnectError::Io)?;
        Self::handshake_bounded(stream, deadline)
    }

    /// Handshakes an already connected socket. `UnixStream::pair` keeps
    /// the demux tests off the filesystem.
    #[cfg(test)]
    fn from_stream(stream: UnixStream, timeout: Duration) -> Result<Client, ConnectError> {
        Self::handshake_bounded(stream, Instant::now() + timeout)
    }

    /// The handshake phase of `connect_bounded`: the hello write and the
    /// hello read share the caller's cutoff, recomputed into a stream
    /// timeout before every syscall, so a stalled or trickling peer ends
    /// the attempt at the deadline instead of stretching it.
    fn handshake_bounded(stream: UnixStream, deadline: Instant) -> Result<Client, ConnectError> {
        ipc::write_frame_bounded(&stream, &ipc::hello(&[ipc::REVISION]), deadline)
            .map_err(ConnectError::Io)?;
        stream
            .set_write_timeout(Some(WRITE_TIMEOUT))
            .map_err(ConnectError::Io)?;
        let mut reader = FrameReader::new(&stream).map_err(ConnectError::Io)?;
        let reply = match reader.read_frame_bounded(deadline) {
            Ok(Some(line)) => line,
            Ok(None) => return Err(ConnectError::Closed),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                return Err(ConnectError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the handshake did not complete in time",
                )));
            }
            Err(error) => return Err(ConnectError::Io(error)),
        };
        let hello = Self::handshake_reply(&reply)?;
        Self::finish(stream, reader, hello)
    }

    /// Validates one hello reply: the shared IPC revision and a non-empty
    /// build identity; a refusal is the daemon's error frame.
    fn handshake_reply(reply: &str) -> Result<Hello, ConnectError> {
        let value = serde_json::from_str::<Value>(reply).map_err(|_| ConnectError::Closed)?;
        if ipc::repeated_key(reply) {
            return Err(ConnectError::Closed);
        }
        let Some(ok) = value.get("ok") else {
            return match value.get("error") {
                Some(error) => Err(ConnectError::Refused {
                    code: error["code"].as_str().unwrap_or_default().to_owned(),
                    message: error["message"].as_str().unwrap_or_default().to_owned(),
                }),
                None => Err(ConnectError::Closed),
            };
        };
        if ok.get("revision").and_then(Value::as_u64) != Some(ipc::REVISION) {
            return Err(ConnectError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the daemon reports IPC revision {:?}, expected {}",
                    ok.get("revision").and_then(Value::as_u64),
                    ipc::REVISION
                ),
            )));
        }
        // Role selection exists only when the daemon says so: any other
        // value, including an absent or non-boolean field, means no.
        let spawn_role = ok.get("spawnRole") == Some(&Value::Bool(true));
        // Worker-addressed control follows the same capability pattern.
        let worker_control = ok.get("workerControl") == Some(&Value::Bool(true));
        // The agent catalog follows the same capability pattern.
        let spawn_agent = ok.get("spawnAgent") == Some(&Value::Bool(true));
        // Fleet-scoped catalog and spawn requests follow the same pattern.
        let fleets = ok.get("fleets") == Some(&Value::Bool(true));
        // The early session announcement follows the same pattern.
        let early_handle = ok.get("earlyHandle") == Some(&Value::Bool(true));
        // Progress opt-out follows the same exact boolean pattern.
        let progress_opt_out = ok.get("progressOptOut") == Some(&Value::Bool(true));
        // Peer messaging follows the same exact boolean pattern.
        let peer_messaging = ok.get("peerMessaging") == Some(&Value::Bool(true));
        // Fleet-scoped peer operations follow the same exact boolean pattern.
        let fleet_mesh = ok.get("fleetMesh") == Some(&Value::Bool(true));
        match ok.get("build").and_then(Value::as_str) {
            Some(build) if !build.is_empty() => Ok(Hello {
                build: build.to_owned(),
                spawn_role,
                worker_control,
                spawn_agent,
                fleets,
                early_handle,
                progress_opt_out,
                peer_messaging,
                fleet_mesh,
            }),
            _ => Err(ConnectError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "the daemon reports no build identity",
            ))),
        }
    }

    /// Sets the demux read to block until a frame arrives or the socket shuts
    /// down, and hands the connection to its thread.
    fn finish(
        stream: UnixStream,
        reader: FrameReader,
        hello: Hello,
    ) -> Result<Client, ConnectError> {
        stream.set_read_timeout(None).map_err(ConnectError::Io)?;
        let inner = Arc::new(Inner {
            stream,
            writer: Mutex::new(false),
            writer_cv: Condvar::new(),
            ops: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            dead: AtomicBool::new(false),
        });
        let demux_inner = Arc::clone(&inner);
        let _demux_handle = thread::Builder::new()
            .spawn(move || demux(reader, demux_inner))
            .map_err(ConnectError::Io)?;
        Ok(Client {
            inner,
            #[cfg(test)]
            demux: Some(_demux_handle),
            build: hello.build,
            spawn_role: hello.spawn_role,
            worker_control: hello.worker_control,
            spawn_agent: hello.spawn_agent,
            fleets: hello.fleets,
            early_handle: hello.early_handle,
            progress_opt_out: hello.progress_opt_out,
            peer_messaging: hello.peer_messaging,
            fleet_mesh: hello.fleet_mesh,
        })
    }

    /// The daemon build identity from the hello reply.
    pub fn build(&self) -> &str {
        &self.build
    }

    /// True only when the daemon's hello announced `workerControl: true`,
    /// so the board may send worker-addressed control operations.
    pub fn worker_control(&self) -> bool {
        self.worker_control
    }

    /// True only when the hello of the daemon announced `earlyHandle: true`.
    pub fn early_handle(&self) -> bool {
        self.early_handle
    }

    /// True only when the daemon's hello announced `progressOptOut: true`.
    pub fn progress_opt_out(&self) -> bool {
        self.progress_opt_out
    }

    /// True only when the daemon's hello announced `peerMessaging: true`.
    pub fn peer_messaging(&self) -> bool {
        self.peer_messaging
    }

    /// True only when the daemon's hello announced `fleetMesh: true`.
    pub fn fleet_mesh(&self) -> bool {
        self.fleet_mesh
    }

    /// Lists live OMP mesh peers, scoped to `cwd` and an optional fleet.
    pub fn peers_for_fleet(
        &self,
        cwd: Option<&str>,
        fleet: Option<&str>,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        self.call(
            Request::Peers {
                cwd: cwd.map(str::to_owned),
                fleet: fleet.map(str::to_owned),
            },
            timeout,
        )
    }

    /// Lists live OMP mesh peers, scoped to `cwd` when supplied.
    pub fn peers(&self, cwd: Option<&str>, timeout: Duration) -> Result<Value, CallError> {
        self.peers_for_fleet(cwd, None, timeout)
    }

    /// Submits one peer message to a live OMP peer reference.
    pub fn peer_send(
        &self,
        cwd: Option<&str>,
        peer: &str,
        prompt: &str,
        wait_seconds: Option<u64>,
    ) -> Result<Op, Failure> {
        self.peer_send_for_fleet(cwd, None, peer, prompt, wait_seconds)
    }

    /// Submits one peer message under an optional named fleet scope.
    pub fn peer_send_for_fleet(
        &self,
        cwd: Option<&str>,
        fleet: Option<&str>,
        peer: &str,
        prompt: &str,
        wait_seconds: Option<u64>,
    ) -> Result<Op, Failure> {
        self.request(Request::PeerSend {
            cwd: cwd.map(str::to_owned),
            fleet: fleet.map(str::to_owned),
            peer: peer.to_owned(),
            prompt: prompt.to_owned(),
            wait_seconds,
        })
    }

    /// False once the connection failed or the client dropped.
    pub fn is_alive(&self) -> bool {
        !self.inner.dead.load(Ordering::Acquire)
    }

    /// Registers a new operation and writes its request frame. The
    /// capability gate runs first: a role-bearing spawn, an agent spawn
    /// or catalog listing, a worker control request, a fleet-scoped
    /// operation and a mesh peer operation are refused here, before any
    /// frame is written, when the daemon's hello did not announce the
    /// matching capability.
    pub fn request(&self, request: Request) -> Result<Op, Failure> {
        self.request_with_progress(request, true)
    }

    /// Submits a request, emitting `"progress": false` only when `progress` is
    /// `false` on `Spawn` or `Send` against a daemon advertising
    /// `progressOptOut: true`.
    pub fn request_with_progress(&self, request: Request, progress: bool) -> Result<Op, Failure> {
        self.require(&request)
            .map_err(|refusal| Failure::Io(refusal.into_io()))?;
        let wire_progress = progress || !self.progress_opt_out;
        self.submit(|id| request.frame_with_progress(id, wire_progress))
    }

    /// One `status` or `close` round trip. The catalog listing shares the
    /// bounded path, so its write and wait spend one deadline.
    pub fn call(&self, request: Request, timeout: Duration) -> Result<Value, CallError> {
        self.require(&request)
            .map_err(|refusal| CallError::Io(refusal.into_io()))?;
        if let Request::Agents { .. } = request {
            let deadline = Instant::now() + timeout;
            return self.call_bounded(request, deadline);
        }
        self.roundtrip(|id| request.frame(id), timeout)
    }

    /// The capability gate every submission runs first, in this order: a
    /// role-bearing spawn needs `spawnRole`, an agent spawn or the
    /// catalog listing needs `spawnAgent`, worker control needs
    /// `workerControl`, a mesh peer operation needs `peerMessaging` or
    /// `fleetMesh`, a fleet-scoped mesh operation needs `fleetMesh`, and
    /// a fleet-scoped request needs `fleets`. A request whose `Events` cwd
    /// is not UTF-8 is then refused as invalid input. A refusal never
    /// writes a frame, and no caller retries a scoped request unscoped.
    fn require(&self, request: &Request) -> Result<(), Refusal> {
        if let Request::Spawn { role: Some(_), .. } = request
            && !self.spawn_role
        {
            return Err(UnsupportedCapability::SpawnRole.into());
        }
        match request {
            Request::Spawn { agent: Some(_), .. } | Request::Agents { .. } if !self.spawn_agent => {
                return Err(UnsupportedCapability::SpawnAgent.into());
            }
            Request::Interrupt { .. } | Request::Kill { .. } | Request::Message { .. }
                if !self.worker_control =>
            {
                return Err(UnsupportedCapability::WorkerControl.into());
            }
            Request::Peers { .. } | Request::PeerSend { .. }
                if !self.peer_messaging && !self.fleet_mesh =>
            {
                return Err(UnsupportedCapability::PeerMessaging.into());
            }
            Request::Peers { fleet: Some(_), .. } | Request::PeerSend { fleet: Some(_), .. }
                if !self.fleet_mesh =>
            {
                return Err(UnsupportedCapability::FleetMesh.into());
            }
            Request::Spawn { fleet: Some(_), .. }
            | Request::Agents { fleet: Some(_) }
            | Request::Peers { fleet: Some(_), .. }
            | Request::PeerSend { fleet: Some(_), .. }
                if !self.fleets =>
            {
                return Err(UnsupportedCapability::Fleets.into());
            }
            _ => {}
        }
        if let Request::Events { cwd: Some(cwd), .. } = request
            && cwd.to_str().is_none()
        {
            return Err(Refusal::InvalidCwd);
        }
        Ok(())
    }

    /// Takes ownership of a spawned session in the workspace.
    pub fn claim(&self, workspace: &str, handle: &str) -> Result<Value, CallError> {
        self.roundtrip(|id| ipc::claim_frame(id, workspace, handle), CALL)
    }

    fn submit(&self, frame: impl FnOnce(u64) -> String) -> Result<Op, Failure> {
        self.submit_with(frame, |frame| self.inner.write(frame))
    }

    /// Registers one operation whose request write is bounded by an
    /// absolute cutoff.
    fn submit_bounded(
        &self,
        frame: impl FnOnce(u64) -> String,
        deadline: Instant,
    ) -> Result<Op, Failure> {
        self.submit_with(frame, |frame| self.inner.write_bounded(frame, deadline))
    }

    fn submit_with(
        &self,
        frame: impl FnOnce(u64) -> String,
        write: impl FnOnce(&str) -> Result<(), Failure>,
    ) -> Result<Op, Failure> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(OpShared::default());
        self.inner
            .ops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, Arc::clone(&shared));
        match write(&frame(id)) {
            Ok(()) => Ok(Op {
                id,
                inner: Arc::clone(&self.inner),
                shared,
            }),
            Err(failure) => {
                self.inner
                    .ops
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&id);
                shared.close();
                Err(failure)
            }
        }
    }

    fn roundtrip(
        &self,
        frame: impl FnOnce(u64) -> String,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        let op = self.submit(frame).map_err(CallError::from)?;
        self.await_reply(&op, Instant::now() + timeout)
    }

    /// Waits for the terminal frame of one operation until `deadline`.
    fn await_reply(&self, op: &Op, deadline: Instant) -> Result<Value, CallError> {
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(CallError::Timeout);
            }
            match op.next(deadline - now).map_err(CallError::from)? {
                Some(Frame::Ok(value)) => return Ok(value),
                Some(Frame::Error { code, message }) => {
                    return Err(CallError::Fault { code, message });
                }
                Some(_) => {}
                None => return Err(CallError::Timeout),
            }
        }
    }

    /// The writer lock, request write, and reply wait share `deadline`.
    /// The capability gate refuses unsupported requests before any write.
    pub fn call_bounded(&self, request: Request, deadline: Instant) -> Result<Value, CallError> {
        self.require(&request)
            .map_err(|refusal| CallError::Io(refusal.into_io()))?;
        let op = self
            .submit_bounded(|id| request.frame(id), deadline)
            .map_err(CallError::from)?;
        self.await_reply(&op, deadline)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.inner.fail_all();
    }
}

impl From<Failure> for CallError {
    fn from(failure: Failure) -> CallError {
        match failure {
            Failure::Closed => CallError::Closed,
            Failure::Io(error) => CallError::Io(error),
        }
    }
}

/// One in-flight operation: its frames queue until the owner reads them.
pub struct Op {
    id: u64,
    inner: Arc<Inner>,
    shared: Arc<OpShared>,
}

#[derive(Default)]
struct OpState {
    frames: VecDeque<Frame>,
    closed: bool,
}

#[derive(Default)]
struct OpShared {
    state: Mutex<OpState>,
    ready: Condvar,
}

impl OpShared {
    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        drop(state);
        self.ready.notify_all();
    }
}

impl Op {
    /// Waits for the next frame of this operation. `Ok(None)` means the
    /// timeout passed with nothing queued; a connection-level failure is
    /// `Err`.
    pub fn next(&self, timeout: Duration) -> Result<Option<Frame>, Failure> {
        let deadline = Instant::now() + timeout;
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(frame) = state.frames.pop_front() {
                return Ok(Some(frame));
            }
            if state.closed {
                return Err(Failure::Closed);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(None);
            }
            let (guard, _) = self
                .shared
                .ready
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
    }

    /// Answers a pending permission request.
    pub fn decide(&self, action: &str, decision: &Decision) -> Result<(), Failure> {
        self.inner.write_bounded(
            &ipc::decision_frame(self.id, action, decision),
            Instant::now() + WRITE_TIMEOUT,
        )
    }

    /// The connection-local id of this operation, stable for its
    /// lifetime.
    #[allow(dead_code)]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Asks the daemon to end this operation's turn.
    pub fn cancel(&self) -> Result<(), Failure> {
        self.inner.write(&ipc::cancel_frame(self.id))
    }

    /// Asks the daemon to end this turn within the caller's write deadline.
    pub fn cancel_bounded(&self, deadline: Instant) -> Result<(), Failure> {
        self.inner
            .write_bounded(&ipc::cancel_frame(self.id), deadline)
    }
}

impl Drop for Op {
    fn drop(&mut self) {
        self.inner.retire(self.id);
    }
}

/// The transport phase of `Client::connect_bounded`: connects to
/// `socket` within `deadline` even while the peer's listen backlog is
/// full. A blocking `UnixStream::connect` parks in the kernel until the
/// backlog drains, without any timeout, so the attempt runs in
/// non-blocking mode and the wait stays under the caller's control.
fn transport_bounded(socket: &Path, deadline: Instant) -> io::Result<UnixStream> {
    loop {
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the socket connect did not complete in time",
            ));
        }
        match connect_attempt(socket, budget)? {
            Some(stream) => {
                // The handshake reads with SO_RCVTIMEO, which Linux
                // ignores while the descriptor stays non-blocking.
                stream.set_nonblocking(false)?;
                return Ok(stream);
            }
            None => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if !remaining.is_zero() {
                    thread::sleep(CONNECT_TICK.min(remaining));
                }
            }
        }
    }
}

/// The `sockaddr_un` for a filesystem socket path, NUL-terminated inside
/// `sun_path`, with the byte length `connect(2)` expects.
fn connect_addr(socket: &Path) -> io::Result<(libc::sockaddr_un, libc::socklen_t)> {
    let bytes = socket.as_os_str().as_bytes();
    if bytes.len() >= 108 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the socket path does not fit in sockaddr_un",
        ));
    }
    if bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the socket path contains an embedded NUL",
        ));
    }
    let mut addr = libc::sockaddr_un {
        sun_family: libc::AF_UNIX as libc::sa_family_t,
        sun_path: [0; 108],
    };
    for (slot, byte) in addr.sun_path.iter_mut().zip(bytes) {
        *slot = *byte as libc::c_char;
    }
    Ok((addr, size_of::<libc::sockaddr_un>() as libc::socklen_t))
}

/// One non-blocking connect attempt. `Ok(Some(_))` carries a connected
/// stream that is still in non-blocking mode; `Ok(None)` reports a full
/// listen backlog or an interrupted wait and asks for a retry.
pub(crate) fn connect_attempt(socket: &Path, budget: Duration) -> io::Result<Option<UnixStream>> {
    let (addr, length) = connect_addr(socket)?;
    let raw = unsafe {
        libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // Safety: `raw` is a descriptor just returned by `socket(2)`; the
    // `OwnedFd` adopts it and closes it wherever this attempt fails, so
    // no descriptor leaks and none is closed twice.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let connected = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&addr as *const libc::sockaddr_un).cast(),
            length,
        )
    };
    if connected == 0 {
        return Ok(Some(UnixStream::from(fd)));
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        // Linux reports a full backlog as EAGAIN; a retry paces itself on
        // the caller's remaining budget.
        Some(libc::EAGAIN) => Ok(None),
        // An interrupted connect asks the caller for a retry on a fresh
        // descriptor; this attempt's descriptor closes on return.
        Some(libc::EINTR) => Ok(None),
        Some(libc::EINPROGRESS) => wait_connected(fd, budget),
        _ => Err(error),
    }
}

/// Waits for a connect in progress to settle within `budget` and reports
/// the result the same way `connect_attempt` does.
fn wait_connected(fd: OwnedFd, budget: Duration) -> io::Result<Option<UnixStream>> {
    let mut pollfds = [libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    }];
    let millis = budget.as_millis().min(i32::MAX as u128) as i32;
    let ready = unsafe { libc::poll(pollfds.as_mut_ptr(), 1, millis) };
    match ready {
        -1 => {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EINTR) {
                // A signal leaves the retry to the caller's loop, which
                // recomputes the remaining time.
                Ok(None)
            } else {
                Err(error)
            }
        }
        // A spent budget leaves the decision to the caller's loop.
        0 => Ok(None),
        _ => {
            let mut code: libc::c_int = 0;
            let mut length = size_of::<libc::c_int>() as libc::socklen_t;
            let read = unsafe {
                libc::getsockopt(
                    fd.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_ERROR,
                    (&mut code as *mut libc::c_int).cast(),
                    &mut length,
                )
            };
            if read < 0 {
                return Err(io::Error::last_os_error());
            }
            if code == 0 {
                Ok(Some(UnixStream::from(fd)))
            } else {
                Err(io::Error::from_raw_os_error(code))
            }
        }
    }
}

fn demux(mut reader: FrameReader, inner: Arc<Inner>) {
    loop {
        if inner.dead.load(Ordering::Acquire) {
            inner.fail_all();
            return;
        }
        match reader.read_frame() {
            Ok(Some(line)) => route(&inner, &line),
            Ok(None) => {
                inner.fail_all();
                return;
            }
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {}
            Err(_) => {
                inner.fail_all();
                return;
            }
        }
    }
}

fn route(inner: &Inner, line: &str) {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        inner.fail_all();
        return;
    };
    if ipc::repeated_key(line) {
        inner.fail_all();
        return;
    }
    let id = value.get("id").and_then(Value::as_u64);
    if value.get("accepted").and_then(Value::as_bool) == Some(true) {
        let Some(action) = value.get("action").and_then(Value::as_str) else {
            inner.fail_all();
            return;
        };
        deliver(inner, id, Frame::Accepted(action.to_owned()));
        return;
    }
    if let Some(error) = value.get("error") {
        let Some(code) = error.get("code").and_then(Value::as_str) else {
            inner.fail_all();
            return;
        };
        let Some(message) = error.get("message").and_then(Value::as_str) else {
            inner.fail_all();
            return;
        };
        match value.get("action") {
            Some(action) => {
                let Some(action) = action.as_str() else {
                    inner.fail_all();
                    return;
                };
                deliver(
                    inner,
                    id,
                    Frame::Rejected {
                        action: action.to_owned(),
                        code: code.to_owned(),
                        message: message.to_owned(),
                    },
                );
            }
            None => {
                // A terminal fault concerns one operation only.
                deliver(
                    inner,
                    id,
                    Frame::Error {
                        code: code.to_owned(),
                        message: message.to_owned(),
                    },
                );
            }
        }
        return;
    }
    if let Some(ok) = value.get("ok") {
        deliver(inner, id, Frame::Ok(ok.clone()));
        return;
    }
    if let Some(update) = value.get("update") {
        deliver(inner, id, Frame::Update(update.clone()));
        return;
    }
    if let Some(observation) = value.get("observation") {
        deliver(inner, id, Frame::Observation(observation.clone()));
        return;
    }
    if value.get("session").is_some() {
        match ipc::parse_session(&value) {
            Some((handle, worker, source, agent, model)) => deliver(
                inner,
                id,
                Frame::Started {
                    handle,
                    worker,
                    source,
                    agent,
                    model,
                },
            ),
            None => inner.fail_all(),
        }
        return;
    }
    if value.get("permission").is_some() {
        match ipc::parse_permission(&value) {
            Some((action, request, expires_in)) => {
                deliver(
                    inner,
                    id,
                    Frame::Permission {
                        action,
                        request,
                        expires_in,
                    },
                );
            }
            None => inner.fail_all(),
        }
        return;
    }
    inner.fail_all();
}

fn deliver(inner: &Inner, id: Option<u64>, frame: Frame) {
    let Some(id) = id else {
        inner.fail_all();
        return;
    };
    let terminal = matches!(frame, Frame::Ok(_) | Frame::Error { .. });
    let shared = inner
        .ops
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&id)
        .cloned();
    let Some(shared) = shared else { return };
    let queued_update = matches!(frame, Frame::Update(_) | Frame::Observation(_));
    let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.closed || (queued_update && state.frames.len() >= UPDATE_QUEUE_CAP) {
        return;
    }
    state.frames.push_back(frame);
    drop(state);
    if terminal {
        inner.retire(id);
    }
    shared.ready.notify_one();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::os::unix::ffi::OsStringExt as _;
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;
    use std::thread;
    use std::time::Instant;

    const TIMEOUT: Duration = Duration::from_secs(5);

    /// The typed capability inside an unsupported `io::Error` refusal.
    fn capability(error: &io::Error) -> UnsupportedCapability {
        assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{error}");
        *error
            .get_ref()
            .expect("the refusal carries an inner error")
            .downcast_ref::<UnsupportedCapability>()
            .expect("the refusal carries a typed capability")
    }

    /// Runs a scripted daemon peer on one half of a socket pair: the
    /// hello reply goes out first, then the scenario drives the frames.
    fn peer(
        stream: UnixStream,
        script: impl FnOnce(&mut BufReader<UnixStream>) + Send + 'static,
    ) -> thread::JoinHandle<()> {
        peer_hello(
            stream,
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
                ipc::REVISION
            ),
            script,
        )
    }

    /// `peer` with a custom hello line, so scenarios decide whether the
    /// daemon announces `spawnRole`.
    fn peer_hello(
        mut stream: UnixStream,
        hello: String,
        script: impl FnOnce(&mut BufReader<UnixStream>) + Send + 'static,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            stream.set_write_timeout(Some(TIMEOUT)).unwrap();
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            stream.write_all(hello.as_bytes()).unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).expect("the hello arrives");
            script(&mut reader);
        })
    }

    /// The raw request line after the hello, as JSON.
    fn next_request(reader: &mut BufReader<UnixStream>) -> Value {
        let mut line = String::new();
        reader.read_line(&mut line).expect("the request arrives");
        serde_json::from_str(line.trim()).expect("the request is JSON")
    }

    fn read_request(reader: &mut BufReader<UnixStream>) -> u64 {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        serde_json::from_str::<Value>(&line).expect("the request is JSON")["id"]
            .as_u64()
            .expect("the request carries an id")
    }

    fn status_request() -> Request {
        Request::Status {
            cwd: "/".to_owned(),
            handle: None,
        }
    }

    #[test]
    fn a_bounded_call_expires_while_another_writer_holds_the_lock() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let (released, reply) = std::sync::mpsc::channel();
        let peer = peer(theirs, move |reader| {
            let id = read_request(reader);
            reply.recv_timeout(TIMEOUT).expect("release the reply");
            writeln!(reader.get_mut(), "{{\"id\":{id},\"ok\":{{}}}}").unwrap();
            let mut line = String::new();
            assert_eq!(
                reader.read_line(&mut line).unwrap(),
                0,
                "unexpected request"
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client.request(status_request()).unwrap();

        thread::scope(|scope| {
            *client.inner.writer.lock().unwrap() = true;
            let locked = WriterGuard {
                inner: &client.inner,
            };
            let (done, result) = std::sync::mpsc::channel();
            let client = &client;
            let worker = scope.spawn(move || {
                let result = client.call_bounded(
                    status_request(),
                    Instant::now() + Duration::from_millis(100),
                );
                let _ = done.send(result);
            });
            let outcome = result.recv_timeout(Duration::from_secs(2));
            drop(locked);
            worker.join().unwrap();
            assert!(matches!(
                outcome,
                Ok(Err(CallError::Io(error))) if error.kind() == io::ErrorKind::TimedOut
            ));
        });

        assert!(client.is_alive());
        released.send(()).unwrap();
        assert!(matches!(op.next(TIMEOUT), Ok(Some(Frame::Ok(_)))));
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn a_bounded_call_restores_the_write_timeout() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let peer = peer(theirs, |reader| {
            let id = read_request(reader);
            writeln!(reader.get_mut(), "{{\"id\":{id},\"ok\":{{}}}}").unwrap();
            let mut line = String::new();
            assert_eq!(reader.read_line(&mut line).unwrap(), 0);
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        client
            .call_bounded(status_request(), Instant::now() + TIMEOUT)
            .unwrap();
        assert_eq!(
            client.inner.stream.write_timeout().unwrap(),
            Some(WRITE_TIMEOUT)
        );
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn a_bounded_handshake_restores_the_write_timeout() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let peer = peer(theirs, |reader| {
            let mut line = String::new();
            assert_eq!(reader.read_line(&mut line).unwrap(), 0);
        });
        let client = Client::handshake_bounded(mine, Instant::now() + TIMEOUT).unwrap();
        assert_eq!(
            client.inner.stream.write_timeout().unwrap(),
            Some(WRITE_TIMEOUT)
        );
        drop(client);
        peer.join().unwrap();
    }

    /// Shrinks the socket's send buffer so a small frame can fill it.
    fn shrink_send_buffer(stream: &UnixStream) {
        let size: libc::c_int = 4096;
        let set = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&size as *const libc::c_int).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "the small send buffer is set");
    }

    /// Fills the send queue with non-blocking sends until the kernel refuses
    /// more bytes, returning the queued byte count.
    fn fill_send_queue(stream: &UnixStream) -> usize {
        let chunk = [b'x'; 4096];
        let mut queued = 0;
        loop {
            let sent = unsafe {
                libc::send(
                    stream.as_raw_fd(),
                    chunk.as_ptr().cast(),
                    chunk.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if sent > 0 {
                queued += sent as usize;
                continue;
            }
            if sent == 0 {
                return queued;
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::WouldBlock => return queued,
                io::ErrorKind::Interrupted => continue,
                _ => panic!("filling the send queue failed: {error}"),
            }
        }
    }

    #[test]
    fn a_zero_byte_write_timeout_keeps_the_connection_and_a_live_operation() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        shrink_send_buffer(&mine);
        let (request_seen, request_seen_rx) = std::sync::mpsc::channel();
        let (drain, drain_rx) = std::sync::mpsc::channel::<usize>();
        let peer = peer(theirs, move |reader| {
            let id = read_request(reader);
            request_seen.send(id).unwrap();
            let filler = drain_rx.recv_timeout(TIMEOUT).expect("the test drains");
            reader
                .read_exact(&mut vec![0u8; filler])
                .expect("the filler is discarded");
            writeln!(reader.get_mut(), "{{\"id\":{id},\"ok\":{{}}}}").unwrap();
            let next = read_request(reader);
            writeln!(reader.get_mut(), "{{\"id\":{next},\"ok\":{{}}}}").unwrap();
            let mut line = String::new();
            assert_eq!(reader.read_line(&mut line).unwrap(), 0);
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client.request(status_request()).unwrap();
        request_seen_rx
            .recv_timeout(TIMEOUT)
            .expect("the live request arrives");
        let filler = fill_send_queue(&client.inner.stream);
        assert!(filler > 0, "the send queue filled");

        let started = Instant::now();
        let outcome = client.call_bounded(
            status_request(),
            Instant::now() + Duration::from_millis(200),
        );
        let spent = started.elapsed();
        assert!(
            matches!(&outcome, Err(CallError::Io(error)) if error.kind() == io::ErrorKind::TimedOut),
            "a zero-byte write timeout reports timeout: {outcome:?}"
        );
        assert!(
            spent >= Duration::from_millis(100),
            "the write waited for the cutoff: {spent:?}"
        );
        assert!(
            spent < Duration::from_secs(2),
            "the write did not stretch past the cutoff: {spent:?}"
        );
        assert!(
            client.is_alive(),
            "the connection survives a zero-byte write timeout"
        );
        assert_eq!(
            client.inner.stream.write_timeout().unwrap(),
            Some(WRITE_TIMEOUT)
        );

        drain.send(filler).unwrap();
        assert!(
            matches!(op.next(TIMEOUT), Ok(Some(Frame::Ok(_)))),
            "the live operation still completes"
        );
        let reply = client
            .call_bounded(status_request(), Instant::now() + TIMEOUT)
            .expect("the connection accepts the next bounded call");
        assert_eq!(reply, serde_json::json!({}));
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn a_partial_write_severs_the_connection() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        shrink_send_buffer(&mine);
        let (done, done_rx) = std::sync::mpsc::channel();
        let peer = peer(theirs, move |reader| {
            done_rx.recv_timeout(TIMEOUT).expect("the test finishes");
            let mut rest = Vec::new();
            let _ = reader.read_to_end(&mut rest);
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client.request(status_request()).unwrap();
        let request = Request::Send {
            cwd: "/".to_owned(),
            handle: "h".to_owned(),
            prompt: "x".repeat(64 * 1024),
        };
        let started = Instant::now();
        let outcome = client.call_bounded(request, Instant::now() + Duration::from_millis(200));
        let spent = started.elapsed();
        assert!(
            matches!(
                &outcome,
                Err(CallError::Io(error))
                    if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut)
            ),
            "a partial write fails on the deadline: {outcome:?}"
        );
        assert!(
            spent < Duration::from_secs(2),
            "the partial write returned promptly: {spent:?}"
        );
        assert!(!client.is_alive(), "a partial write severs the connection");
        assert!(
            matches!(op.next(TIMEOUT), Err(Failure::Closed)),
            "the live operation fails with the severed connection"
        );
        drop(op);
        drop(client);
        done.send(()).unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn the_ordinary_constructor_cuts_off_a_trickled_hello() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let hello = format!(
            "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
            ipc::REVISION
        );
        let peer = thread::spawn(move || {
            let mut stream = theirs;
            for byte in hello.as_bytes() {
                if stream.write_all(&[*byte]).is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
        });
        let started = Instant::now();
        let Err(error) = Client::from_stream(mine, Duration::from_millis(150)) else {
            panic!("a trickled hello must not complete the handshake");
        };
        let spent = started.elapsed();
        let ConnectError::Io(error) = &error else {
            panic!("a trickled hello reports an io error, got {error:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            spent >= Duration::from_millis(100),
            "the constructor gave up after {spent:?} instead of spending the cutoff"
        );
        assert!(
            spent < Duration::from_secs(2),
            "the trickled hello stretched past the cutoff: {spent:?}"
        );
        peer.join().unwrap();
    }

    /// The hello of a daemon that supports role selection.
    fn supporting_hello() -> String {
        format!(
            "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnRole\":true}}}}\n",
            ipc::REVISION
        )
    }

    fn role_spawn() -> Request {
        Request::Spawn {
            cwd: "/ws".to_owned(),
            source: Some("peer".to_owned()),
            role: Some("z-architect".to_owned()),
            agent: None,
            fleet: None,
            prompt: "echo".to_owned(),
        }
    }

    #[test]
    fn spawn_agent_support_only_a_true_boolean() {
        for (hello, expected) in [
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true}}}}\n",
                    ipc::REVISION
                ),
                true,
            ),
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":\"true\"}}}}\n",
                    ipc::REVISION
                ),
                false,
            ),
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":1}}}}\n",
                    ipc::REVISION
                ),
                false,
            ),
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
                    ipc::REVISION
                ),
                false,
            ),
        ] {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let handle = peer_hello(theirs, hello, |_| {});
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            assert_eq!(client.spawn_agent, expected);
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn an_agent_spawn_on_an_unsupporting_daemon_writes_no_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let request = next_request(reader);
            assert_eq!(request["op"], "spawn");
            assert!(
                request.get("agent").is_none(),
                "a refused frame reached the daemon: {request}"
            );
            let id = request["id"].as_u64().expect("the request id");
            reader
                .get_mut()
                .write_all(format!("{{\"id\":{id},\"ok\":{{}}}}\n").as_bytes())
                .unwrap();
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let refusal = match client.request(Request::Spawn {
            cwd: "/ws".to_owned(),
            source: None,
            role: None,
            agent: Some("z-review-general".to_owned()),
            fleet: None,
            prompt: "echo".to_owned(),
        }) {
            Ok(_) => panic!("the agent spawn is refused"),
            Err(Failure::Io(error)) => error,
            Err(other) => panic!("the agent spawn reports a capability refusal: {other:?}"),
        };
        assert_eq!(capability(&refusal), UnsupportedCapability::SpawnAgent);
        assert!(
            refusal
                .to_string()
                .contains("does not support the agent catalog"),
            "{refusal}"
        );
        let Err(CallError::Io(refusal)) = client.call(Request::Agents { fleet: None }, TIMEOUT)
        else {
            panic!("the catalog listing is refused");
        };
        assert_eq!(capability(&refusal), UnsupportedCapability::SpawnAgent);
        assert!(
            refusal
                .to_string()
                .contains("does not support the agent catalog"),
            "{refusal}"
        );
        let ordinary = client
            .request(Request::Spawn {
                cwd: "/ws".to_owned(),
                source: Some("peer".to_owned()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "echo".to_owned(),
            })
            .expect("an ordinary request still goes through");
        match ordinary.next(TIMEOUT).expect("the reply arrives") {
            Some(frame) => assert!(matches!(frame, crate::client::Frame::Ok(_))),
            other => panic!("expected the ok reply, got {other:?}"),
        }
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_bounded_catalog_listing_on_an_unsupporting_daemon_writes_no_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let mut rest = String::new();
            reader
                .read_to_string(&mut rest)
                .expect("the socket ends when the client drops");
            assert!(
                rest.is_empty(),
                "a refused frame reached the daemon: {rest}"
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let Err(CallError::Io(refusal)) =
            client.call_bounded(Request::Agents { fleet: None }, Instant::now() + TIMEOUT)
        else {
            panic!("the bounded catalog listing is refused");
        };
        assert_eq!(capability(&refusal), UnsupportedCapability::SpawnAgent);
        assert!(
            refusal
                .to_string()
                .contains("does not support the agent catalog"),
            "{refusal}"
        );
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_catalog_listing_on_a_supporting_daemon_round_trips_bounded() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(
            theirs,
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true}}}}\n",
                ipc::REVISION
            ),
            |reader| {
                let request = next_request(reader);
                assert_eq!(request["op"], "agents", "{request}");
                let id = request["id"].as_u64().expect("the request id");
                reader
                    .get_mut()
                    .write_all(format!("{{\"id\":{id},\"ok\":{{\"agents\":[]}}}}\n").as_bytes())
                    .unwrap();
            },
        );
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let reply = client
            .call(Request::Agents { fleet: None }, TIMEOUT)
            .expect("the reply arrives");
        assert_eq!(reply, serde_json::json!({ "agents": [] }));
        drop(client);
        handle.join().unwrap();
    }

    /// The hello of a daemon that serves the agent catalog but not fleets.
    fn catalog_hello() -> String {
        format!(
            "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true}}}}\n",
            ipc::REVISION
        )
    }

    /// The hello of a daemon that serves the agent catalog and fleets.
    fn fleet_hello() -> String {
        format!(
            "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true,\"fleets\":true}}}}\n",
            ipc::REVISION
        )
    }

    fn plain_hello() -> String {
        format!(
            "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
            ipc::REVISION
        )
    }

    /// The hello replies a scoped request must be refused on: the fleets
    /// capability is absent, or not a true boolean.
    fn fleetless_hellos() -> Vec<String> {
        vec![
            catalog_hello(),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true,\"fleets\":1}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true,\"fleets\":\"true\"}}}}\n",
                ipc::REVISION
            ),
        ]
    }

    /// An agent spawn scoped to `fleet`.
    fn agent_spawn_with_fleet(fleet: Option<&str>) -> Request {
        Request::Spawn {
            cwd: "/ws".to_owned(),
            source: None,
            role: None,
            agent: Some("z-review-general".to_owned()),
            fleet: fleet.map(str::to_owned),
            prompt: "echo".to_owned(),
        }
    }

    /// A raw spawn scoped to `fleet`.
    fn raw_spawn_with_fleet(fleet: Option<&str>) -> Request {
        Request::Spawn {
            cwd: "/ws".to_owned(),
            source: Some("peer".to_owned()),
            role: None,
            agent: None,
            fleet: fleet.map(str::to_owned),
            prompt: "echo".to_owned(),
        }
    }

    /// Every scoped request shape with the fleet it must put on the wire.
    fn scoped_requests() -> Vec<(Request, &'static str)> {
        vec![
            (
                Request::Agents {
                    fleet: Some("default".to_owned()),
                },
                "default",
            ),
            (
                Request::Agents {
                    fleet: Some("review".to_owned()),
                },
                "review",
            ),
            (agent_spawn_with_fleet(Some("review")), "review"),
            (raw_spawn_with_fleet(Some("review")), "review"),
        ]
    }

    /// A peer that answers the hello, then reads to EOF and fails if any
    /// request frame reached it: a refused write never left the client.
    fn silent_peer(hello: String) -> (UnixStream, thread::JoinHandle<()>) {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(theirs, hello, |reader| {
            let mut rest = String::new();
            reader
                .read_to_string(&mut rest)
                .expect("the socket ends when the client drops");
            assert!(
                rest.is_empty(),
                "a refused frame reached the daemon: {rest}"
            );
        });
        (mine, handle)
    }

    /// The peer of a scoped success: it asserts the fleet on the wire
    /// and, when `replies`, answers one ok frame.
    fn fleet_peer(fleet: &'static str, replies: bool) -> (UnixStream, thread::JoinHandle<()>) {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(theirs, fleet_hello(), move |reader| {
            let request = next_request(reader);
            assert_eq!(request["fleet"], fleet, "{request}");
            let id = request["id"].as_u64().expect("the request carries an id");
            if replies {
                reader
                    .get_mut()
                    .write_all(format!("{{\"id\":{id},\"ok\":{{\"agents\":[]}}}}\n").as_bytes())
                    .unwrap();
            }
        });
        (mine, handle)
    }

    #[test]
    fn fleets_capability_follows_the_hello() {
        for (hello, expected) in [
            (fleet_hello(), true),
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true,\"fleets\":\"true\"}}}}\n",
                    ipc::REVISION
                ),
                false,
            ),
            (
                format!(
                    "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnAgent\":true,\"fleets\":1}}}}\n",
                    ipc::REVISION
                ),
                false,
            ),
            (catalog_hello(), false),
        ] {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let handle = peer_hello(theirs, hello, |_| {});
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            assert_eq!(client.fleets, expected);
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_scoped_request_on_a_daemon_without_fleets_writes_no_frame() {
        for hello in fleetless_hellos() {
            for (request, _) in scoped_requests() {
                let (mine, handle) = silent_peer(hello.clone());
                let client = Client::from_stream(mine, TIMEOUT).unwrap();
                let Err(Failure::Io(error)) = client.request(request) else {
                    panic!("the scoped request is refused")
                };
                assert_eq!(capability(&error), UnsupportedCapability::Fleets);
                assert!(
                    error.to_string().contains("does not support fleets"),
                    "{error}"
                );
                drop(client);
                handle.join().unwrap();
            }
        }
        // The agent gate keeps its precedence over the fleet gate.
        let (mine, handle) = silent_peer(plain_hello());
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let Err(Failure::Io(error)) = client.request(agent_spawn_with_fleet(Some("review"))) else {
            panic!("the agent spawn is refused")
        };
        assert_eq!(capability(&error), UnsupportedCapability::SpawnAgent);
        assert!(
            error
                .to_string()
                .contains("does not support the agent catalog"),
            "{error}"
        );
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_scoped_call_on_a_daemon_without_fleets_writes_no_frame() {
        for hello in fleetless_hellos() {
            for (request, _) in scoped_requests() {
                let (mine, handle) = silent_peer(hello.clone());
                let client = Client::from_stream(mine, TIMEOUT).unwrap();
                let Err(CallError::Io(error)) = client.call(request, TIMEOUT) else {
                    panic!("the scoped call is refused")
                };
                assert_eq!(capability(&error), UnsupportedCapability::Fleets);
                assert!(
                    error.to_string().contains("does not support fleets"),
                    "{error}"
                );
                drop(client);
                handle.join().unwrap();
            }
        }
    }

    #[test]
    fn a_scoped_bounded_call_on_a_daemon_without_fleets_writes_no_frame() {
        for hello in fleetless_hellos() {
            for (request, _) in scoped_requests() {
                let (mine, handle) = silent_peer(hello.clone());
                let client = Client::from_stream(mine, TIMEOUT).unwrap();
                let Err(CallError::Io(error)) =
                    client.call_bounded(request, Instant::now() + TIMEOUT)
                else {
                    panic!("the scoped bounded call is refused")
                };
                assert_eq!(capability(&error), UnsupportedCapability::Fleets);
                assert!(
                    error.to_string().contains("does not support fleets"),
                    "{error}"
                );
                drop(client);
                handle.join().unwrap();
            }
        }
    }

    #[test]
    fn a_scoped_request_on_a_fleet_daemon_carries_the_fleet() {
        for (request, fleet) in scoped_requests() {
            let (mine, handle) = fleet_peer(fleet, false);
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            let op = client
                .request(request)
                .expect("the scoped request goes out");
            drop(op);
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_scoped_call_on_a_fleet_daemon_carries_the_fleet() {
        for (request, fleet) in scoped_requests() {
            let (mine, handle) = fleet_peer(fleet, true);
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            let reply = client.call(request, TIMEOUT).expect("the reply arrives");
            assert_eq!(reply, serde_json::json!({ "agents": [] }));
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_scoped_bounded_call_on_a_fleet_daemon_carries_the_fleet() {
        for (request, fleet) in scoped_requests() {
            let (mine, handle) = fleet_peer(fleet, true);
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            let reply = client
                .call_bounded(request, Instant::now() + TIMEOUT)
                .expect("the reply arrives");
            assert_eq!(reply, serde_json::json!({ "agents": [] }));
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn hello_support_only_a_true_boolean() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(theirs, supporting_hello(), |_| {});
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        assert!(client.spawn_role);
        drop(client);
        handle.join().unwrap();

        for hello in [
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\"}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnRole\":\"true\"}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnRole\":1}}}}\n",
                ipc::REVISION
            ),
        ] {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let handle = peer_hello(theirs, hello, |_| {});
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            assert!(!client.spawn_role);
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_role_spawn_on_an_unsupporting_daemon_writes_no_spawn_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let request = next_request(reader);
            assert_eq!(request["op"], "spawn");
            assert!(
                request.get("role").is_none(),
                "the ordinary spawn carries no role: {request}"
            );
            let id = request["id"].as_u64().expect("the request id");
            reader
                .get_mut()
                .write_all(format!("{{\"id\":{id},\"ok\":{{}}}}\n").as_bytes())
                .unwrap();
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let refusal = client.request(role_spawn());
        let Err(Failure::Io(error)) = refusal else {
            panic!("the role spawn is refused");
        };
        assert_eq!(capability(&error), UnsupportedCapability::SpawnRole);
        assert!(
            error
                .to_string()
                .contains("does not support role selection"),
            "{error}"
        );
        let ordinary = client
            .request(Request::Spawn {
                role: None,
                cwd: "/ws".to_owned(),
                source: Some("peer".to_owned()),
                agent: None,
                fleet: None,
                prompt: "echo".to_owned(),
            })
            .expect("an ordinary request still goes through");
        match ordinary.next(TIMEOUT).expect("the reply arrives") {
            Some(frame) => assert!(matches!(frame, crate::client::Frame::Ok(_))),
            other => panic!("expected the ok reply, got {other:?}"),
        }
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_supported_role_spawn_reaches_the_daemon_with_the_role() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(theirs, supporting_hello(), |reader| {
            let request = next_request(reader);
            assert_eq!(request["op"], "spawn");
            assert_eq!(request["role"], "z-architect", "{request}");
            let id = request["id"].as_u64().expect("the request id");
            reader
                .get_mut()
                .write_all(format!("{{\"id\":{id},\"ok\":{{}}}}\n").as_bytes())
                .unwrap();
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client.request(role_spawn()).expect("the spawn goes out");
        match op.next(TIMEOUT).expect("the reply arrives") {
            Some(frame) => assert!(matches!(frame, crate::client::Frame::Ok(_))),
            other => panic!("expected the ok reply, got {other:?}"),
        }
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_spawn_announces_its_session_before_the_terminal_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(
            theirs,
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"spawnRole\":true,\"earlyHandle\":true}}}}\n",
                ipc::REVISION
            ),
            |reader| {
                let request = next_request(reader);
                assert_eq!(request["op"], "spawn", "{request}");
                let id = request["id"].as_u64().expect("the request id");
                assert_eq!(id, 1);
                let stream = reader.get_mut();
                stream
                    .write_all(
                        "{\"id\":1,\"session\":{\"handle\":\"h1\",\"worker\":1,\"source\":\"peer\",\"agent\":null}}\n"
                            .as_bytes(),
                    )
                    .unwrap();
                stream
                    .write_all(
                        "{\"id\":1,\"ok\":{\"handle\":\"h1\",\"stopReason\":\"end_turn\",\"answer\":\"\"}}\n"
                            .as_bytes(),
                    )
                    .unwrap();
            },
        );
        let client = Client::from_stream(mine, TIMEOUT).expect("the handshake succeeds");
        assert!(client.early_handle(), "the daemon announces earlyHandle");
        let op = client
            .request(Request::Spawn {
                cwd: "/ws".to_owned(),
                source: Some("peer".to_owned()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "echo".to_owned(),
            })
            .expect("the spawn goes out");
        match op.next(CALL).expect("the session frame arrives") {
            Some(Frame::Started {
                handle,
                worker,
                source,
                agent,
                model,
            }) => {
                assert_eq!(handle, "h1");
                assert_eq!(worker, 1);
                assert_eq!(source, "peer");
                assert_eq!(agent, None);
                assert_eq!(model, None);
            }
            other => panic!("expected the session frame first, got {other:?}"),
        }
        match op.next(CALL).expect("the terminal frame arrives") {
            Some(frame) => assert!(matches!(frame, Frame::Ok(_))),
            other => panic!("expected the ok reply, got {other:?}"),
        }
        drop(op);
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn early_handle_capability_only_a_true_boolean() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(
            theirs,
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"earlyHandle\":true}}}}\n",
                ipc::REVISION
            ),
            |_| {},
        );
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        assert!(client.early_handle());
        drop(client);
        handle.join().unwrap();

        for hello in [
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"earlyHandle\":\"true\"}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"earlyHandle\":1}}}}\n",
                ipc::REVISION
            ),
            plain_hello(),
        ] {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let handle = peer_hello(theirs, hello, |_| {});
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            assert!(!client.early_handle());
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_session_frame_survives_a_full_update_queue() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let request = next_request(reader);
            assert_eq!(request["op"], "spawn", "{request}");
            let id = request["id"].as_u64().expect("the request id");
            assert_eq!(id, 1);
            {
                let stream = reader.get_mut();
                let update = "{\"id\":1,\"update\":{\"kind\":\"thought\",\"text\":\"u\"}}\n";
                // One update more than the cap: its drop proves the queue
                // is at UPDATE_QUEUE_CAP when the session frame arrives.
                for _ in 0..UPDATE_QUEUE_CAP + 1 {
                    stream.write_all(update.as_bytes()).unwrap();
                }
                stream
                    .write_all(
                        "{\"id\":1,\"session\":{\"handle\":\"h1\",\"worker\":1,\"source\":\"peer\",\"agent\":null}}\n"
                            .as_bytes(),
                    )
                    .unwrap();
                stream
                    .write_all(
                        "{\"id\":1,\"ok\":{\"handle\":\"h1\",\"stopReason\":\"end_turn\",\"answer\":\"\"}}\n"
                            .as_bytes(),
                    )
                    .unwrap();
            }
            let second = next_request(reader);
            assert_eq!(second["op"], "status", "{second}");
            reader
                .get_mut()
                .write_all(format!("{{\"id\":{},\"ok\":{{}}}}\n", second["id"]).as_bytes())
                .unwrap();
        });
        let client = Client::from_stream(mine, TIMEOUT).expect("the handshake succeeds");
        let op = client
            .request(Request::Spawn {
                cwd: "/ws".to_owned(),
                source: Some("peer".to_owned()),
                role: None,
                agent: None,
                fleet: None,
                prompt: "echo".to_owned(),
            })
            .expect("the spawn goes out");
        let parked = client
            .request(status_request())
            .expect("the status goes out");
        // The status reply is routed after every frame of the spawn, so
        // once it arrives the spawn queue is final: the test reads no
        // update while the queue fills, which makes the cap reached at
        // the session frame deterministic.
        parked.next(TIMEOUT).expect("the status reply arrives");
        for i in 0..UPDATE_QUEUE_CAP {
            match op.next(TIMEOUT).expect("the update arrives") {
                Some(Frame::Update(_)) => {}
                other => panic!("expected update {} first, got {other:?}", i + 1),
            }
        }
        match op.next(TIMEOUT).expect("the session frame arrives") {
            Some(Frame::Started { .. }) => {}
            other => panic!("expected the session frame after the full queue, got {other:?}"),
        }
        match op.next(TIMEOUT).expect("the terminal frame arrives") {
            Some(Frame::Ok(_)) => {}
            other => panic!("expected the ok reply, got {other:?}"),
        }
        drop(op);
        drop(parked);
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn a_terminal_error_stays_local() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let peer = peer(theirs, |reader| {
            let first = read_request(reader);
            let second = read_request(reader);
            let stream = reader.get_mut();
            stream
                .write_all(ipc::error(Some(first), "boom", "first failed").as_bytes())
                .unwrap();
            stream
                .write_all(ipc::ok(second, serde_json::json!({"sessions": []})).as_bytes())
                .unwrap();
            read_request(reader);
        });
        let client = Client::from_stream(mine, TIMEOUT).expect("the handshake succeeds");
        let first = client
            .request(status_request())
            .expect("the request goes out");
        let second = client
            .request(status_request())
            .expect("the request goes out");
        assert_eq!(second.id(), first.id() + 1, "ids are stable");
        assert!(matches!(
            first.next(TIMEOUT).expect("the queue survives"),
            Some(Frame::Error { ref code, .. }) if code == "boom"
        ));
        assert!(matches!(
            second.next(TIMEOUT).expect("the queue survives"),
            Some(Frame::Ok(_))
        ));
        assert!(
            client.is_alive(),
            "one operation's fault kills nothing else"
        );
        let third = client
            .request(status_request())
            .expect("the connection outlives one operation's fault");
        drop(third);
        assert_eq!(
            client.inner.op_count(),
            0,
            "terminal operations leave the demux map"
        );
        peer.join().unwrap();
    }

    #[test]
    fn invalid_envelopes_close_pending_operations_promptly() {
        let cases = vec![
            ("ok missing id", r#"{"ok":{}}"#.to_owned()),
            (
                "update missing id",
                r#"{"update":{"kind":"thought","text":"x"}}"#.to_owned(),
            ),
            (
                "observation missing id",
                r#"{"observation":{"event":1}}"#.to_owned(),
            ),
            (
                "session missing id",
                r#"{"session":{"handle":"h","worker":1,"source":"peer"}}"#.to_owned(),
            ),
            (
                "permission missing id",
                r#"{"permission":{"action":"a","toolCallId":"t","title":"x","options":[],"expiresInMs":1}}"#
                    .to_owned(),
            ),
            (
                "accepted missing id",
                r#"{"accepted":true,"action":"a"}"#.to_owned(),
            ),
            (
                "rejected missing id",
                r#"{"action":"a","error":{"code":"x","message":"y"}}"#.to_owned(),
            ),
            ("ok with string id", r#"{"id":"1","ok":{}}"#.to_owned()),
            (
                "update with float id",
                r#"{"id":1.5,"update":{}}"#.to_owned(),
            ),
            (
                "observation with null id",
                r#"{"id":null,"observation":{}}"#.to_owned(),
            ),
            (
                "error with non-string code",
                r#"{"id":1,"error":{"code":7,"message":"x"}}"#.to_owned(),
            ),
            (
                "error with non-string message",
                r#"{"id":1,"error":{"code":"x","message":false}}"#.to_owned(),
            ),
            (
                "error without code",
                r#"{"id":1,"error":{"message":"x"}}"#.to_owned(),
            ),
            (
                "error without message",
                r#"{"id":1,"error":{"code":"x"}}"#.to_owned(),
            ),
            (
                "error not an object",
                r#"{"id":1,"error":"x"}"#.to_owned(),
            ),
            (
                "rejection with non-string action",
                r#"{"id":1,"action":7,"error":{"code":"x","message":"y"}}"#.to_owned(),
            ),
            (
                "rejection with null action",
                r#"{"id":1,"action":null,"error":{"code":"x","message":"y"}}"#.to_owned(),
            ),
            (
                "unrecognized envelope",
                r#"{"id":1,"surprise":true}"#.to_owned(),
            ),
            ("empty object", r#"{}"#.to_owned()),
            ("json array", r#"[1,2]"#.to_owned()),
            (
                "connection refusal without id",
                ipc::error(None, "busy", "connection limit reached")
                    .trim_end()
                    .to_owned(),
            ),
        ];
        for (label, frame) in cases {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let handle = peer(theirs, move |reader| {
                let _ = read_request(reader);
                reader
                    .get_mut()
                    .write_all(format!("{frame}\n").as_bytes())
                    .unwrap();
                let mut rest = String::new();
                let read = reader.read_line(&mut rest);
                assert!(
                    matches!(read, Ok(0)),
                    "{label}: the client closed the socket, got {read:?}"
                );
            });
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            let op = client.request(status_request()).unwrap();
            let started = Instant::now();
            let outcome = op.next(Duration::from_secs(2));
            let spent = started.elapsed();
            assert!(
                matches!(outcome, Err(Failure::Closed)),
                "{label}: the pending operation fails closed, got {outcome:?}"
            );
            assert!(
                spent < Duration::from_secs(2),
                "{label}: the pending operation closed in {spent:?}"
            );
            assert!(!client.is_alive(), "{label}: the connection is dead");
            drop(op);
            drop(client);
            handle.join().unwrap();
        }
    }

    #[test]
    fn a_valid_frame_for_a_retired_operation_is_ignored() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let first = read_request(reader);
            reader
                .get_mut()
                .write_all(ipc::ok(first, serde_json::json!({"sessions": []})).as_bytes())
                .unwrap();
            let second = read_request(reader);
            reader
                .get_mut()
                .write_all(ipc::ok(first, serde_json::json!({"stale": true})).as_bytes())
                .unwrap();
            reader
                .get_mut()
                .write_all(ipc::ok(second, serde_json::json!({"sessions": []})).as_bytes())
                .unwrap();
            let mut rest = String::new();
            let _ = reader.read_to_string(&mut rest);
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let first = client.request(status_request()).unwrap();
        assert!(matches!(first.next(TIMEOUT), Ok(Some(Frame::Ok(_)))));
        drop(first);
        assert_eq!(client.inner.op_count(), 0);
        let second = client.request(status_request()).unwrap();
        assert!(matches!(second.next(TIMEOUT), Ok(Some(Frame::Ok(_)))));
        assert!(client.is_alive(), "a stale frame kills nothing");
        drop(second);
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn abandoned_ops_retire_and_drop_closes_the_socket() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let peer = peer(theirs, |reader| {
            let start = Instant::now();
            let mut rest = String::new();
            reader
                .read_to_string(&mut rest)
                .expect("the socket ends promptly");
            assert!(
                start.elapsed() < TIMEOUT,
                "EOF took {:?}; the drop did not close the socket",
                start.elapsed()
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).expect("the handshake succeeds");
        let op = client
            .request(status_request())
            .expect("the request goes out");
        assert_eq!(client.inner.op_count(), 1);
        drop(op);
        assert_eq!(client.inner.op_count(), 0, "abandoned operations retire");
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn the_hello_reply_must_match_revision_and_build() {
        for (reply, good) in [
            ("{\"ok\":{\"revision\":2,\"build\":\"test\"}}", false),
            ("{\"ok\":{\"revision\":1,\"build\":\"\"}}", false),
            (
                "{\"ok\":{\"revision\":1,\"build\":\"0.9.0\",\"build\":\"test\"}}",
                false,
            ),
            ("{\"ok\":{\"revision\":1,\"build\":\"0.9.0\"}}", true),
        ] {
            let (mine, theirs) = UnixStream::pair().unwrap();
            let peer = thread::spawn(move || {
                theirs.set_write_timeout(Some(TIMEOUT)).unwrap();
                theirs.set_read_timeout(Some(TIMEOUT)).unwrap();
                let mut reader = BufReader::new(theirs);
                let mut hello = String::new();
                reader.read_line(&mut hello).expect("the hello arrives");
                let hello = serde_json::from_str::<Value>(&hello).expect("the hello is JSON");
                assert_eq!(hello["op"], "hello", "the first frame is the hello");
                assert_eq!(
                    hello["versions"],
                    serde_json::json!([ipc::REVISION]),
                    "the hello announces the shared IPC revision"
                );
                reader
                    .get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .unwrap();
            });
            let client = Client::from_stream(mine, TIMEOUT);
            assert_eq!(client.is_ok(), good, "reply: {reply}");
            if let Ok(client) = &client {
                assert_eq!(client.build(), "0.9.0");
            }
            drop(client);
            peer.join().unwrap();
        }
    }

    static SIGNAL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static SIGNAL_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    extern "C" fn count_signal(_: libc::c_int) {
        SIGNAL_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    struct SignalGuard {
        signal: libc::c_int,
        previous: libc::sigaction,
    }

    impl SignalGuard {
        fn install(signal: libc::c_int) -> Self {
            SIGNAL_COUNT.store(0, Ordering::SeqCst);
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

    fn wait_until_polling(tid: libc::pid_t) {
        let path = format!("/proc/self/task/{tid}/syscall");
        let deadline = Instant::now() + Duration::from_secs(2);
        let poll = libc::SYS_poll as libc::c_long;
        let ppoll = libc::SYS_ppoll as libc::c_long;
        loop {
            let active = std::fs::read_to_string(&path).ok().and_then(|text| {
                text.split_whitespace()
                    .next()
                    .and_then(|number| number.parse::<libc::c_long>().ok())
            });
            if active.is_some_and(|number| number == poll || number == ppoll) {
                return;
            }
            assert!(Instant::now() < deadline, "the thread blocks in poll");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn interrupt_thread(tid: libc::pid_t, signal: libc::c_int) {
        let sent = unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, signal) };
        assert_eq!(sent, 0, "the signal is delivered");
    }

    #[test]
    fn interrupted_connect_wait_returns_a_retry_and_a_fresh_wait_connects() {
        let _lock = SIGNAL_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let _guard = SignalGuard::install(libc::SIGUSR2);
        let (mine, _theirs) = UnixStream::pair().expect("a socket pair opens");
        let size: libc::c_int = 4096;
        let set = unsafe {
            libc::setsockopt(
                mine.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&size as *const libc::c_int).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "the small send buffer is set");
        mine.set_nonblocking(true)
            .expect("the pair is non-blocking");
        let chunk = [0u8; 16 * 1024];
        loop {
            match (&mine).write(&chunk) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("filling the socket failed: {error}"),
            }
        }
        let tid = thread_id();
        let interrupter = thread::spawn(move || {
            wait_until_polling(tid);
            interrupt_thread(tid, libc::SIGUSR2);
        });
        let outcome = wait_connected(OwnedFd::from(mine), TIMEOUT);
        interrupter.join().expect("the interrupter finishes");
        assert!(
            outcome
                .expect("an interrupted wait is not an error")
                .is_none(),
            "an interrupted poll asks the caller for a retry"
        );
        assert!(SIGNAL_COUNT.load(Ordering::SeqCst) >= 1);

        let (ready, _peer) = UnixStream::pair().expect("a second pair opens");
        ready
            .set_nonblocking(true)
            .expect("the second pair is non-blocking");
        let stream = wait_connected(OwnedFd::from(ready), TIMEOUT)
            .expect("a fresh wait is not an error")
            .expect("the writable socket connects");
        let flags = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0, "the stream descriptor is readable");
        assert_ne!(
            flags & libc::O_NONBLOCK,
            0,
            "the wait keeps non-blocking mode for transport to restore"
        );
    }

    /// Fills the listener's accept queue by holding every connection that
    /// the kernel accepts; the first refused attempt means it is full.
    /// The cap covers any listen backlog up to `net.core.somaxconn`.
    fn fill_backlog(path: &Path) -> Vec<UnixStream> {
        let mut held = Vec::new();
        for _ in 0..8192 {
            match connect_attempt(path, TIMEOUT).unwrap() {
                Some(stream) => held.push(stream),
                None => return held,
            }
        }
        panic!("the backlog never filled with {} streams held", held.len());
    }

    fn quiet_client() -> (Client, thread::JoinHandle<()>) {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer(theirs, |reader| {
            let mut rest = String::new();
            reader
                .read_to_string(&mut rest)
                .expect("the socket ends when the client drops");
            assert!(
                rest.is_empty(),
                "a refused frame reached the daemon: {rest}"
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        (client, handle)
    }

    fn non_utf8_events() -> Request {
        Request::Events {
            cwd: Some(PathBuf::from(OsString::from_vec(b"/ws/\xff".to_vec()))),
            workspace: None,
            from: 0,
            to: None,
            source: None,
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            limit: 0,
            cursor: None,
        }
    }

    #[test]
    fn a_non_utf8_events_cwd_is_refused_before_any_write() {
        let (client, handle) = quiet_client();
        let Err(Failure::Io(error)) = client.request_with_progress(non_utf8_events(), true) else {
            panic!("the non-UTF-8 cwd is refused");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        drop(client);
        handle.join().unwrap();

        let (client, handle) = quiet_client();
        let Err(CallError::Io(error)) = client.call(non_utf8_events(), TIMEOUT) else {
            panic!("the non-UTF-8 cwd is refused");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        drop(client);
        handle.join().unwrap();

        let (client, handle) = quiet_client();
        let Err(CallError::Io(error)) =
            client.call_bounded(non_utf8_events(), Instant::now() + TIMEOUT)
        else {
            panic!("the non-UTF-8 cwd is refused");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn connect_addr_rejects_an_embedded_nul() {
        let Err(error) = connect_addr(Path::new("/tmp/daemon\0.sock")) else {
            panic!("a path with an embedded NUL is rejected");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    }

    #[test]
    fn connect_stays_within_the_deadline_on_a_full_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let held = fill_backlog(&path);
        let start = Instant::now();
        let Err(error) =
            Client::connect_bounded(&path, Instant::now() + Duration::from_millis(500))
        else {
            panic!("a saturated backlog must refuse the connect");
        };
        let spent = start.elapsed();
        let ConnectError::Io(error) = &error else {
            panic!("a full backlog reports an io error, got {error:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            spent >= Duration::from_millis(450),
            "the connect gave up after {spent:?} instead of spending the budget"
        );
        assert!(
            spent < Duration::from_secs(2),
            "the probe did not return promptly: {spent:?}"
        );
        // Nothing accepted a connection while the probe ran: the backlog
        // must still refuse every attempt, slot for slot.
        assert!(
            connect_attempt(&path, TIMEOUT).unwrap().is_none(),
            "the backlog stayed saturated"
        );
        drop(held);
        drop(listener);
    }

    #[test]
    fn connect_returns_a_blocking_stream_against_a_live_socket() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let stream =
            transport_bounded(&path, Instant::now() + TIMEOUT).expect("the connect completes");
        // Safety: the descriptor of a connected UnixStream.
        let flags = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0);
        assert_eq!(
            flags & libc::O_NONBLOCK,
            0,
            "the stream is back in blocking mode"
        );
        drop(listener);
    }

    #[test]
    fn connect_reports_an_absent_socket_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let Err(error) =
            Client::connect_bounded(&dir.path().join("absent.sock"), Instant::now() + TIMEOUT)
        else {
            panic!("an absent socket must refuse the connect");
        };
        let ConnectError::Io(error) = &error else {
            panic!("an absent socket reports an io error, got {error:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    /// A peer that answers the hello phase one byte at a time and never
    /// completes the frame line: the probe must end at its cutoff even
    /// though every individual read still had time left.
    #[test]
    fn connect_bounded_ends_by_the_cutoff_while_the_hello_trickles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("daemon.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let peer = thread::spawn(move || {
            let mut stream = listener.accept().unwrap().0;
            stream.set_read_timeout(Some(TIMEOUT)).unwrap();
            let mut byte = [0u8; 1];
            loop {
                match stream.read(&mut byte) {
                    Ok(0) | Err(_) => return,
                    Ok(_) if byte[0] == b'\n' => break,
                    Ok(_) => {}
                }
            }
            // Trickle well past the probe's cutoff, then end the byte
            // stream so a probe that rides the trickle still sees EOF.
            for _ in 0..60 {
                if stream.write_all(b"{").is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
        });
        let start = Instant::now();
        let Err(error) =
            Client::connect_bounded(&path, Instant::now() + Duration::from_millis(600))
        else {
            panic!("a trickling peer must not complete the handshake");
        };
        let spent = start.elapsed();
        let ConnectError::Io(error) = &error else {
            panic!("a trickling peer reports an io error, got {error:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            spent >= Duration::from_millis(500),
            "the probe gave up after {spent:?} instead of spending the cutoff"
        );
        assert!(
            spent < Duration::from_secs(2),
            "the trickling hello stretched past the cutoff: {spent:?}"
        );
        peer.join().unwrap();
    }

    #[test]
    fn dropping_client_wakes_blocked_demux_promptly() {
        let (a, mut b) = UnixStream::pair().expect("pair");
        let peer = thread::spawn(move || {
            let mut reader = FrameReader::new(&b).unwrap();
            let _ = reader.read_frame().unwrap();
            let _ = ipc::write_frame(
                &b,
                &ipc::hello_reply(ipc::REVISION, true, true, true, true, true),
            );
            // Keep the peer open and silent while the client drops.
            let mut buf = [0u8; 64];
            while let Ok(read) = b.read(&mut buf) {
                if read == 0 {
                    break;
                }
            }
        });
        let mut client = Client::from_stream(a, TIMEOUT).expect("connected");
        let demux = client.demux.take().expect("the demux handle");
        let op = client
            .request(status_request())
            .expect("the request writes");
        let started = Instant::now();
        drop(client);
        let Err(failure) = op.next(Duration::from_millis(100)) else {
            panic!("the pending operation must close with the client");
        };
        assert!(matches!(&failure, Failure::Closed), "{failure:?}");
        let deadline = started + Duration::from_millis(100);
        while !demux.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            demux.is_finished(),
            "client drop must wake demux immediately"
        );
        assert!(started.elapsed() < Duration::from_millis(100));
        demux.join().unwrap();
        peer.join().unwrap();
    }

    #[test]
    fn a_repeated_key_result_closes_the_connection() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        let peer = peer(theirs, |reader| {
            let id = read_request(reader);
            writeln!(
                reader.get_mut(),
                "{{\"id\":{id},\"ok\":{{\"a\":1,\"a\":2}}}}"
            )
            .unwrap();
            let mut line = String::new();
            assert_eq!(
                reader.read_line(&mut line).unwrap(),
                0,
                "the socket closes after the repeated-key result"
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client
            .request(status_request())
            .expect("the status request is admitted");
        assert!(
            matches!(op.next(TIMEOUT), Err(Failure::Closed)),
            "the repeated-key result must not deliver an ambiguous frame"
        );
        assert!(!client.is_alive());
        drop(client);
        peer.join().unwrap();
    }

    #[test]
    fn dropping_client_closes_pending_operation_with_poisoned_op_map() {
        let (mine, theirs) = UnixStream::pair().expect("pair");
        let peer = peer(theirs, |reader| {
            let _ = read_request(reader);
            let mut line = String::new();
            assert_eq!(
                reader.read_line(&mut line).unwrap(),
                0,
                "the socket closes on client drop"
            );
        });
        let client = Client::from_stream(mine, TIMEOUT).expect("connected");
        let op = client
            .request(status_request())
            .expect("the request writes");
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = client.inner.ops.lock().expect("operation map");
            panic!("poison the operation map");
        }));
        assert!(poisoned.is_err(), "the operation map is poisoned");
        drop(client);
        assert!(matches!(op.next(TIMEOUT), Err(Failure::Closed)));
        peer.join().unwrap();
    }

    #[test]
    fn progress_opt_out_capability_is_exact_and_omitted_for_legacy_daemons() {
        for (reply, expected) in [
            (
                ipc::hello_reply_with(ipc::REVISION, false, false, false, false, false, true),
                true,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","progressOptOut":"true"}}"#.to_owned() + "\n",
                false,
            ),
            (
                ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
                false,
            ),
        ] {
            let (a, b) = UnixStream::pair().expect("pair");
            let peer = thread::spawn(move || {
                let mut reader = FrameReader::new(&b).unwrap();
                let _ = reader.read_frame().unwrap();
                ipc::write_frame(&b, &reply).unwrap();
                let sent = reader.read_frame().unwrap().unwrap();
                let val: Value = serde_json::from_str(&sent).unwrap();
                let _ = ipc::write_frame(
                    &b,
                    &format!(
                        "{{\"id\":{},\"ok\":{{\"stopReason\":\"end_turn\",\"answer\":\"\"}}}}\n",
                        val["id"]
                    ),
                );
                val
            });
            let client = Client::from_stream(a, Duration::from_secs(5)).expect("connected");
            assert_eq!(client.progress_opt_out(), expected);
            let op = client
                .request_with_progress(
                    Request::Send {
                        cwd: "/w".into(),
                        handle: "h".into(),
                        prompt: "hi".into(),
                    },
                    false,
                )
                .unwrap();
            let _ = op.next(Duration::from_secs(2)).unwrap();
            let seen = peer.join().unwrap();
            if expected {
                assert_eq!(seen["progress"], serde_json::json!(false));
            } else {
                assert!(seen.get("progress").is_none());
            }
        }
    }

    #[test]
    fn worker_control_requests_refuse_on_a_legacy_hello_and_write_no_frames() {
        let worker_requests = || {
            [
                Request::Interrupt {
                    cwd: Some("/ws".to_owned()),
                    worker: 7,
                },
                Request::Kill {
                    cwd: None,
                    worker: 7,
                },
                Request::Message {
                    cwd: Some("/ws".to_owned()),
                    worker: 7,
                    prompt: "hi".to_owned(),
                },
            ]
        };
        for hello in [
            plain_hello(),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"workerControl\":\"true\"}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"workerControl\":1}}}}\n",
                ipc::REVISION
            ),
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"workerControl\":false}}}}\n",
                ipc::REVISION
            ),
        ] {
            let (mine, handle) = silent_peer(hello);
            let client = Client::from_stream(mine, TIMEOUT).unwrap();
            assert!(!client.worker_control());
            for request in worker_requests() {
                let Err(Failure::Io(error)) = client.request(request) else {
                    panic!("a worker control request is refused");
                };
                assert_eq!(capability(&error), UnsupportedCapability::WorkerControl);
            }
            for request in worker_requests() {
                let Err(CallError::Io(error)) = client.call(request, TIMEOUT) else {
                    panic!("a worker control call is refused");
                };
                assert_eq!(capability(&error), UnsupportedCapability::WorkerControl);
            }
            for request in worker_requests() {
                let Err(CallError::Io(error)) =
                    client.call_bounded(request, Instant::now() + TIMEOUT)
                else {
                    panic!("a worker control bounded call is refused");
                };
                assert_eq!(capability(&error), UnsupportedCapability::WorkerControl);
            }
            drop(client);
            handle.join().unwrap();
        }

        let (mine, theirs) = UnixStream::pair().unwrap();
        let handle = peer_hello(
            theirs,
            format!(
                "{{\"ok\":{{\"revision\":{},\"build\":\"test\",\"workerControl\":true}}}}\n",
                ipc::REVISION
            ),
            |reader| {
                let request = next_request(reader);
                assert_eq!(request["op"], "interrupt", "{request}");
                assert_eq!(request["worker"], 7, "{request}");
            },
        );
        let client = Client::from_stream(mine, TIMEOUT).unwrap();
        let op = client
            .request(Request::Interrupt {
                cwd: Some("/ws".to_owned()),
                worker: 7,
            })
            .expect("worker control is advertised");
        drop(op);
        drop(client);
        handle.join().unwrap();
    }

    #[test]
    fn peer_messaging_requires_exact_boolean_true_and_refuses_without_writing() {
        for (reply, expected) in [
            (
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
                true,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","peerMessaging":"true"}}"#.to_owned() + "\n",
                false,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","peerMessaging":1}}"#.to_owned() + "\n",
                false,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","peerMessaging":false}}"#.to_owned() + "\n",
                false,
            ),
            (
                ipc::hello_reply(ipc::REVISION, false, false, false, false, false),
                false,
            ),
        ] {
            let (a, b) = UnixStream::pair().expect("pair");
            let peer = thread::spawn(move || {
                let mut reader = FrameReader::new(&b).unwrap();
                let _ = reader.read_frame().unwrap();
                ipc::write_frame(&b, &reply).unwrap();
                let mut rest = Vec::new();
                let mut stream = b;
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let _ = stream.read_to_end(&mut rest);
                String::from_utf8_lossy(&rest).into_owned()
            });
            let client = Client::from_stream(a, Duration::from_secs(5)).expect("connected");
            assert_eq!(client.peer_messaging(), expected);
            if !expected {
                let Err(CallError::Io(error)) = client.peers(Some("/w"), Duration::from_secs(1))
                else {
                    panic!("the peer listing is refused");
                };
                assert_eq!(capability(&error), UnsupportedCapability::PeerMessaging);
                let Err(Failure::Io(error)) = client.peer_send(Some("/w"), "p-1", "hi", None)
                else {
                    panic!("the peer message is refused");
                };
                assert_eq!(capability(&error), UnsupportedCapability::PeerMessaging);
            }
            drop(client);
            let received = peer.join().unwrap();
            if !expected {
                assert!(
                    received.is_empty(),
                    "refused peer request wrote bytes: {received:?}"
                );
            }
        }
    }

    #[test]
    fn fleet_mesh_requires_exact_boolean_true_and_gates_fleet_peers() {
        for (reply, expected) in [
            (
                ipc::hello_reply_fleet_mesh(
                    ipc::REVISION,
                    false,
                    false,
                    false,
                    true,
                    false,
                    false,
                    true,
                    true,
                ),
                true,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","peerMessaging":true,"fleetMesh":"true"}}"#
                    .to_owned()
                    + "\n",
                false,
            ),
            (
                r#"{"ok":{"revision":1,"build":"b","peerMessaging":true,"fleetMesh":1}}"#
                    .to_owned()
                    + "\n",
                false,
            ),
            (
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
                false,
            ),
        ] {
            let (a, b) = UnixStream::pair().expect("pair");
            let peer = thread::spawn(move || {
                let mut reader = FrameReader::new(&b).expect("reader");
                let _ = reader.read_frame().expect("hello");
                ipc::write_frame(&b, &reply).expect("hello reply");
                if expected {
                    let line = reader.read_frame().expect("frame").expect("request");
                    let frame: Value = serde_json::from_str(&line).expect("json");
                    assert_eq!(frame["op"], "peers");
                    assert_eq!(frame["fleet"], "default");
                    ipc::write_frame(
                        &b,
                        &format!("{{\"id\":{},\"ok\":{{\"peers\":[]}}}}\n", frame["id"]),
                    )
                    .expect("reply");
                } else {
                    let mut rest = Vec::new();
                    let mut stream = &b;
                    std::io::Read::read_to_end(&mut stream, &mut rest).expect("eof");
                    assert!(
                        rest.is_empty(),
                        "refused fleet request wrote bytes: {rest:?}"
                    );
                }
            });
            let client = Client::from_stream(a, Duration::from_secs(5)).expect("connected");
            assert_eq!(client.fleet_mesh(), expected);
            let result =
                client.peers_for_fleet(Some("/w"), Some("default"), Duration::from_secs(2));
            if expected {
                assert_eq!(result.expect("reply")["peers"], serde_json::json!([]));
            } else {
                let Err(CallError::Io(error)) = &result else {
                    panic!("the fleet peer listing is refused");
                };
                assert_eq!(capability(error), UnsupportedCapability::FleetMesh);
            }
            drop(client);
            peer.join().unwrap();
        }
    }
}
