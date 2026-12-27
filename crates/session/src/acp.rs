//! ACP v1 client over one worker's stdin and stdout.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{
    Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError, sync_channel,
};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::observe::{Direction, Transfer, TransferSink};
use crate::registry::{Pick, Selection};

pub(crate) const MAX_LINE: usize = 1 << 20;
const QUEUE: usize = 16;
const DIAGNOSTIC_BYTES: usize = 4096;
const MESSAGE_CUT: usize = 200;
const TICK: Duration = Duration::from_millis(100);
const POLL_SLICE: Duration = Duration::from_millis(50);
const SEND_SLICE: Duration = Duration::from_millis(10);
const SHORT_WRITE_BUDGET: Duration = Duration::from_secs(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn wait_timeout<'a, T>(
    signal: &Condvar,
    guard: MutexGuard<'a, T>,
    timeout: Duration,
) -> MutexGuard<'a, T> {
    signal
        .wait_timeout(guard, timeout)
        .unwrap_or_else(PoisonError::into_inner)
        .0
}

/// The one ACP version this client requests and accepts.
pub(crate) const PROTOCOL_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Update {
    Message {
        text: String,
    },
    Thought {
        text: String,
    },
    ToolCall {
        id: String,
        title: Option<String>,
        kind: Option<String>,
        status: Option<String>,
    },
    Other {
        kind: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionOption {
    pub id: String,
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Permission {
    pub tool_call_id: String,
    pub title: String,
    pub options: Vec<PermissionOption>,
}

impl Permission {
    /// Builds a request; the struct stays `#[non_exhaustive]` for callers
    /// outside this crate.
    pub fn new(tool_call_id: String, title: String, options: Vec<PermissionOption>) -> Self {
        Self {
            tool_call_id,
            title,
            options,
        }
    }

    /// Declines with the first `reject_once`, else the first `reject_always`,
    /// else cancels the request.
    pub fn decline(&self) -> Decision {
        for kind in ["reject_once", "reject_always"] {
            if let Some(option) = self.options.iter().find(|option| option.kind == kind) {
                return Decision::Select(option.id.clone());
            }
        }
        Decision::Cancel
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Decision {
    Select(String),
    Cancel,
}

/// The identity of a new session, announced after the worker session
/// exists and before the first turn runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionStarted<'a> {
    pub handle: &'a str,
    pub worker: u64,
    pub source: &'a str,
    pub agent: Option<&'a str>,
    pub model: Option<&'a str>,
}

/// One active control option of the worker's final session state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveOption {
    pub control_id: String,
    pub value: String,
    pub name: Option<String>,
}

/// The startup selections a session opened with. Every slot stays `None`
/// unless the final state names exactly one control of that id and one
/// active option for it, or an applied selection whose value stayed
/// current carries the name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupIdentity {
    pub model: Option<ActiveOption>,
    pub role: Option<ActiveOption>,
    pub provider: Option<ActiveOption>,
    pub effort: Option<ActiveOption>,
    pub mode: Option<ActiveOption>,
}

pub trait TurnSink {
    #[allow(unused_variables)]
    fn started(&mut self, session: &SessionStarted) {}
    #[allow(unused_variables)]
    fn update(&mut self, update: Update) {}
    #[allow(unused_variables)]
    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        Decision::Cancel
    }
    /// Whether the last `permission` call ended at its deadline instead of a
    /// decision or a cancel. The default reports no deadline.
    fn permission_expired(&self) -> bool {
        false
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AcpError {
    #[error("the worker did not answer before the deadline")]
    Timeout,
    #[error("the worker closed its output before it answered")]
    Closed,
    #[error("the worker rejected the request: {code} {message}")]
    Rpc { code: i64, message: String },
    #[error("the worker sent an invalid response: {reason}")]
    Protocol { reason: &'static str },
    #[error("ACP protocol version mismatch: requested {requested}, agent returned {returned}")]
    ProtocolVersion { requested: u64, returned: String },
    #[error("the worker rejected session creation: {code}")]
    SessionRejected { code: i64 },
    #[error("worker I/O failed: {source}")]
    Io {
        #[source]
        source: io::Error,
    },
}

/// The cumulative session cost one worker reported with a usage update.
#[derive(Debug, Clone, PartialEq)]
pub struct Cost {
    pub amount: serde_json::Number,
    pub currency: String,
}

/// The context counts and cost of one completed turn.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnUsage {
    pub context_used: u64,
    pub context_size: u64,
    pub cost: Option<Cost>,
}

/// What one completed prompt observed: its first activity and its usage.
#[derive(Debug, Clone, PartialEq)]
pub struct Prompted {
    pub first_update: Option<Duration>,
    pub usage: Option<TurnUsage>,
}

/// The initialize reply one worker gave: its negotiated version and its
/// own capability advertisement.
struct SessionCaps {
    version: u64,
    agent_capabilities: Value,
}

/// The admission state of one prompt: which session it belongs to, when
/// it was admitted, and the activity observed while it was outstanding.
struct TurnMeter {
    session_id: String,
    admitted: Instant,
    first_update: Option<Duration>,
    usage: Option<TurnUsage>,
}

enum Event {
    Response {
        id: u64,
        result: Result<Value, (i64, String)>,
    },
    MalformedResponse {
        id: u64,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
        received: Instant,
    },
    Notification {
        method: String,
        params: Value,
        received: Instant,
    },
}

enum Handled {
    Continue,
    Done(Result<Value, AcpError>),
}

/// Exclusive receive access held by an exchange while its request frame is
/// written, plus the non-notification frames set aside for after the write.
struct Prefetch<'a> {
    rx: &'a Receiver<Event>,
    deferred: &'a mut Vec<Event>,
}

#[derive(Default)]
struct WriteProgress {
    written: usize,
    retries: u32,
}

enum Outcome {
    Line(Vec<u8>, Instant),
    Discarded(u64),
    Overflow,
    Eof,
}

struct PassSink;

impl TurnSink for PassSink {}

struct EndState {
    flag: bool,
    cause: Option<&'static str>,
}

struct Shared {
    end: Mutex<EndState>,
    end_signal: Condvar,
    diagnostics: Mutex<Vec<u8>>,
    draining: AtomicBool,
    drain_lock: Mutex<()>,
    drain_signal: Condvar,
}

impl Shared {
    fn new() -> Self {
        Self {
            end: Mutex::new(EndState {
                flag: false,
                cause: None,
            }),
            end_signal: Condvar::new(),
            diagnostics: Mutex::new(Vec::new()),
            draining: AtomicBool::new(false),
            drain_lock: Mutex::new(()),
            drain_signal: Condvar::new(),
        }
    }

    fn begin_drain(&self) {
        let _guard = lock(&self.drain_lock);
        self.draining.store(true, Ordering::Release);
        self.drain_signal.notify_all();
    }

    fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    fn await_send_slot(&self) {
        let guard = lock(&self.drain_lock);
        if self.is_draining() {
            return;
        }
        drop(wait_timeout(&self.drain_signal, guard, SEND_SLICE));
    }

    fn mark_ended(&self, cause: Option<&'static str>) {
        let mut end = lock(&self.end);
        end.flag = true;
        if end.cause.is_none() {
            end.cause = cause;
        }
        self.end_signal.notify_all();
    }

    fn has_ended(&self) -> bool {
        lock(&self.end).flag
    }

    fn end_error(&self) -> AcpError {
        match lock(&self.end).cause {
            Some(reason) => AcpError::Protocol { reason },
            None => AcpError::Closed,
        }
    }

    fn record_stderr(&self, bytes: &[u8]) {
        let mut ring = lock(&self.diagnostics);
        ring.extend_from_slice(bytes);
        let excess = ring.len().saturating_sub(DIAGNOSTIC_BYTES);
        if excess > 0 {
            ring.drain(..excess);
        }
    }
}

/// The cancel ordering state of the current turn.
#[derive(Default)]
struct CancelGate {
    turn: u64,
    deadline: Option<Instant>,
    /// The current turn's prompt frame is on the wire; later cancels
    /// write straight away.
    written: bool,
    /// A cancel that arrived before the prompt frame; the prompt
    /// exchange writes it right after the frame and arms its grace there.
    pending: Option<PendingCancel>,
}

struct PendingCancel {
    session_id: String,
    grace: Duration,
}

pub struct Agent {
    shared: Arc<Shared>,
    stdin: Mutex<Option<Arc<ChildStdin>>>,
    frames: Mutex<bool>,
    frames_cv: Condvar,
    /// Orders the turn cancel against the current turn's prompt frame.
    cancel_gate: Mutex<CancelGate>,
    desynced: AtomicBool,
    rx_busy: Mutex<bool>,
    rx_cv: Condvar,
    rx: Mutex<Receiver<Event>>,
    next_id: AtomicU64,
    transfers: TransferSink,
    caps: Mutex<Option<SessionCaps>>,
    // Lock order: `meter` outer, `cost` inner, nowhere else.
    meter: Mutex<Option<TurnMeter>>,
    cost: Mutex<Option<Cost>>,
    prompted: Mutex<Prompted>,
}

impl Agent {
    pub fn from_child(child: &mut Child, transfers: TransferSink) -> io::Result<Agent> {
        let piped = child.stdin.is_some() && child.stdout.is_some() && child.stderr.is_some();
        if !piped {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "worker stdio must be piped",
            ));
        }
        let stdin = child.stdin.take().expect("checked piped stdin");
        let stdout = child.stdout.take().expect("checked piped stdout");
        let stderr = child.stderr.take().expect("checked piped stderr");
        set_nonblocking(&stdin)?;
        let (sender, receiver) = sync_channel::<Event>(QUEUE);
        let shared = Arc::new(Shared::new());
        spawn_reader(sender, shared.clone(), stdout, transfers.clone());
        spawn_stderr_reader(shared.clone(), stderr);
        Ok(Agent {
            shared,
            stdin: Mutex::new(Some(Arc::new(stdin))),
            frames: Mutex::new(false),
            frames_cv: Condvar::new(),
            cancel_gate: Mutex::new(CancelGate::default()),
            desynced: AtomicBool::new(false),
            rx_busy: Mutex::new(false),
            rx_cv: Condvar::new(),
            rx: Mutex::new(receiver),
            next_id: AtomicU64::new(1),
            transfers,
            caps: Mutex::new(None),
            meter: Mutex::new(None),
            cost: Mutex::new(None),
            prompted: Mutex::new(Prompted {
                first_update: None,
                usage: None,
            }),
        })
    }

    pub fn initialize(
        &self,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<u64, AcpError> {
        let params = json!({
            "protocolVersion": PROTOCOL_VERSION,
            "clientCapabilities": {},
            "clientInfo": {"name": "acporter", "version": env!("CARGO_PKG_VERSION")},
        });
        let result = self.exchange("initialize", params, &mut PassSink, timeout, cancelled)?;
        let version = negotiated_version(&result)?;
        // Each worker's own successful reply governs its capabilities, so
        // a second worker never reuses the first one's advertisement.
        *lock(&self.caps) = Some(SessionCaps {
            version,
            agent_capabilities: result["agentCapabilities"].clone(),
        });
        Ok(version)
    }

    pub fn new_session(
        &self,
        cwd: &Path,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<String, AcpError> {
        self.new_session_with_role(cwd, None, timeout, cancelled)
            .map(|(id, _)| id)
    }

    /// Opens the session and, when `role` is set, selects it from the
    /// advertised configuration and confirms the applied value before
    /// returning; the caller must not prompt after a refusal. The
    /// returned identity resolves every slot from the final control
    /// state.
    pub fn new_session_with_role(
        &self,
        cwd: &Path,
        role: Option<&str>,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(String, StartupIdentity), AcpError> {
        self.reset_session_state();
        let deadline = Instant::now() + timeout;
        let params = json!({
            "cwd": cwd.to_string_lossy(),
            "mcpServers": [],
        });
        let mut state = self.exchange("session/new", params, &mut PassSink, timeout, cancelled)?;
        let id = state["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(AcpError::Protocol {
                reason: "session id",
            })?
            .to_owned();
        let mut explicit = BTreeMap::new();
        if let Some(role) = role {
            let (config, option, ambiguous) =
                advertised_role(&state, role).ok_or(AcpError::Protocol {
                    reason: "requested role unavailable",
                })?;
            let value = Value::String(option.value.clone());
            let applied = [(config.clone(), value.clone())];
            let params = json!({"sessionId": &id, "configId": &config, "value": value});
            state = self.exchange(
                "session/set_config_option",
                params,
                &mut PassSink,
                deadline.saturating_duration_since(Instant::now()),
                cancelled,
            )?;
            if !bundle_confirmed(&state, &applied) {
                return Err(AcpError::Protocol {
                    reason: "requested role was not confirmed",
                });
            }
            if !ambiguous {
                explicit.insert(config, option);
            }
        }
        Ok((id, resolve_startup_identity(&state, &explicit)))
    }

    /// Opens the session and applies `bundle` to the advertised controls in
    /// order, then confirms every applied selection before returning. All
    /// selections share one startup deadline. `body` travels as one
    /// `systemPrompt` text block on the creation request itself; a
    /// worker rejection of that request reports its numeric code alone.
    /// The returned identity resolves every slot from the final control
    /// state.
    pub fn new_session_with_bundle(
        &self,
        cwd: &Path,
        bundle: &[Selection],
        body: Option<&str>,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(String, StartupIdentity), AcpError> {
        self.reset_session_state();
        let deadline = Instant::now() + timeout;
        let mut params = json!({
            "cwd": cwd.to_string_lossy(),
            "mcpServers": [],
        });
        if let Some(text) = body {
            params["systemPrompt"] = system_prompt(text, self.fx_worker());
        }
        // Only a body-bearing session creation reports a worker rejection
        // by its numeric code; every later refusal keeps its own mapping.
        let result = match self.exchange("session/new", params, &mut PassSink, timeout, cancelled) {
            Ok(result) => result,
            Err(AcpError::Rpc { code, .. }) if body.is_some() => {
                return Err(AcpError::SessionRejected { code });
            }
            Err(error) => return Err(error),
        };
        let Some(id) = result["sessionId"].as_str().filter(|id| !id.is_empty()) else {
            return Err(AcpError::Protocol {
                reason: "session id",
            });
        };
        let id = id.to_owned();
        let mut state = result;
        let mut explicit: BTreeMap<String, ActiveOption> = BTreeMap::new();
        let mut applied: Vec<(String, Value)> = Vec::with_capacity(bundle.len());
        for selection in bundle {
            let matched = advertised_selection(&state, selection)?;
            let value = Value::String(matched.value.clone());
            let params = json!({
                "sessionId": &id,
                "configId": selection.id,
                "value": value.clone(),
            });
            state = self.exchange(
                "session/set_config_option",
                params,
                &mut PassSink,
                deadline.saturating_duration_since(Instant::now()),
                cancelled,
            )?;
            explicit.insert(
                selection.id.clone(),
                ActiveOption {
                    control_id: selection.id.clone(),
                    value: matched.value,
                    name: matched.name,
                },
            );
            applied.push((selection.id.clone(), value));
        }
        if !bundle_confirmed(&state, &applied) {
            return Err(AcpError::Protocol {
                reason: "requested selection was not confirmed",
            });
        }
        Ok((id, resolve_startup_identity(&state, &explicit)))
    }

    pub fn prompt(
        &self,
        session_id: &str,
        text: &str,
        sink: &mut dyn TurnSink,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<String, AcpError> {
        let params = json!({
            "sessionId": session_id,
            "prompt": [{"type": "text", "text": text}],
        });
        // The meter admits this prompt before the exchange, so activity
        // notifications during it attribute to this session only. A
        // pre-admitted turn keeps the admission instant its caller
        // recorded, so the first update and the turn span share one clock
        // origin.
        let mut meter = lock(&self.meter);
        let admitted = match meter.as_ref() {
            Some(active) if active.session_id == session_id => active.admitted,
            _ => Instant::now(),
        };
        *meter = Some(TurnMeter {
            session_id: session_id.to_owned(),
            admitted,
            first_update: None,
            usage: None,
        });
        drop(meter);
        let result = self.exchange("session/prompt", params, sink, timeout, cancelled);
        let meter = lock(&self.meter).take();
        if result.is_ok()
            && let Some(meter) = meter
        {
            *lock(&self.prompted) = Prompted {
                first_update: meter.first_update,
                usage: meter.usage,
            };
        }
        let result = result?;
        match result["stopReason"].as_str() {
            Some(reason) => Ok(reason.to_string()),
            None => Err(AcpError::Protocol {
                reason: "stop reason",
            }),
        }
    }

    /// Asks the worker to cancel `session_id`. An interrupt that arrives
    /// before the current turn's prompt frame is held until the frame is
    /// on the wire, so the worker never reads the cancellation first; the
    /// grace arms at the write either way.
    pub(crate) fn cancel(&self, turn: u64, session_id: &str, grace: Duration) {
        {
            let mut gate = lock(&self.cancel_gate);
            if gate.turn != turn {
                return;
            }
            if !gate.written {
                match &mut gate.pending {
                    Some(held) => held.grace = held.grace.min(grace),
                    None => {
                        gate.pending = Some(PendingCancel {
                            session_id: session_id.to_owned(),
                            grace,
                        });
                    }
                }
                return;
            }
        }
        self.dispatch_cancel(turn, session_id, grace);
    }

    /// The close path's notification: written at once, without the gate.
    /// The session is already marked for teardown and the input closes
    /// right after, so a held notification would never leave.
    pub(crate) fn cancel_unordered(&self, session_id: &str) {
        self.write_cancel(session_id, None);
    }

    /// A new turn starts with no prompt frame on the wire and no held
    /// cancel: leftovers from the previous turn must not route a new
    /// interrupt or leak onto the next frame.
    pub(crate) fn reset_cancel_gate(&self, turn: u64) {
        *lock(&self.cancel_gate) = CancelGate {
            turn,
            ..CancelGate::default()
        };
    }

    /// Whether the prompt frame for `turn` was written completely to the
    /// worker. A turn whose prompt never reached the wire reports false.
    pub(crate) fn prompt_dispatched(&self, turn: u64) -> bool {
        let gate = lock(&self.cancel_gate);
        gate.turn == turn && gate.written
    }

    pub(crate) fn cancel_deadline(&self) -> Option<Instant> {
        lock(&self.cancel_gate).deadline
    }

    fn dispatch_cancel(&self, turn: u64, session_id: &str, grace: Duration) {
        self.write_cancel(session_id, Some(turn));
        let mut gate = lock(&self.cancel_gate);
        if gate.turn == turn {
            let deadline = Instant::now() + grace;
            gate.deadline = Some(gate.deadline.map_or(deadline, |held| held.min(deadline)));
        }
    }

    fn write_cancel(&self, session_id: &str, turn: Option<u64>) {
        let _ = self.write_message(
            &json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": session_id},
            }),
            Instant::now() + SHORT_WRITE_BUDGET,
            &|| false,
            turn,
            None,
        );
    }

    pub fn close_input(&self) {
        self.shared.begin_drain();
        *lock(&self.stdin) = None;
    }

    pub fn diagnostics(&self) -> Vec<u8> {
        lock(&self.shared.diagnostics).clone()
    }

    /// Whether this worker's own initialize reply advertised `name` under
    /// its negotiated version's session capability path.
    pub fn session_capability(&self, name: &str) -> bool {
        let caps = lock(&self.caps);
        caps.as_ref()
            .is_some_and(|caps| session_capability(&caps.agent_capabilities, caps.version, name))
    }

    /// Whether this worker's own initialize reply marks it as fx.
    fn fx_worker(&self) -> bool {
        let caps = lock(&self.caps);
        caps.as_ref()
            .is_some_and(|caps| fx_worker(&caps.agent_capabilities))
    }

    /// What the last completed prompt observed.
    pub fn last_prompt(&self) -> Prompted {
        lock(&self.prompted).clone()
    }

    /// Publishes the admission instant of this session's next turn, so the
    /// turn span and the meter's first update share one clock origin.
    pub(crate) fn admit_turn(&self, session_id: &str, admitted: Instant) {
        *lock(&self.meter) = Some(TurnMeter {
            session_id: session_id.to_owned(),
            admitted,
            first_update: None,
            usage: None,
        });
    }

    /// A new ACP session starts with an empty usage store: the retained
    /// cost and the last prompt belong to the ACP session, never to the
    /// worker process.
    fn reset_session_state(&self) {
        *lock(&self.cost) = None;
        *lock(&self.prompted) = Prompted {
            first_update: None,
            usage: None,
        };
    }

    pub fn wait_end(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut end = lock(&self.shared.end);
        while !end.flag {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            end = wait_timeout(&self.shared.end_signal, end, remaining);
        }
        end.flag
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn write_message(
        &self,
        value: &Value,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
        cancel_turn: Option<u64>,
        prefetch: Option<Prefetch<'_>>,
    ) -> Result<Instant, AcpError> {
        let out_of_sync = || AcpError::Io {
            source: io::Error::new(
                ErrorKind::InvalidData,
                "the worker input holds a partial frame",
            ),
        };
        if self.desynced.load(Ordering::Acquire) {
            return Err(out_of_sync());
        }
        let mut line = value.to_string().into_bytes();
        line.push(b'\n');
        let _frame = self.lock_frame(deadline, cancelled)?;
        if self.desynced.load(Ordering::Acquire) {
            return Err(out_of_sync());
        }
        let mut progress = WriteProgress::default();
        let result = self.write_frame(
            &line,
            &mut progress,
            deadline,
            cancelled,
            cancel_turn,
            prefetch,
        );
        (self.transfers)(Transfer {
            direction: Direction::Out,
            bytes: progress.written as u64,
            frames: u64::from(result.is_ok()),
            retries: progress.retries,
        });
        if result.is_err() && progress.written > 0 {
            self.desynced.store(true, Ordering::Release);
        }
        result
    }

    // The whole frame holds this logical lock, so no other writer can splice
    // bytes into a partially written JSON line. `close_input` never takes it
    // and stays free to drop the pipe while a frame waits.
    fn lock_frame(
        &self,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<FlagGuard<'_>, AcpError> {
        acquire_flag(&self.frames, &self.frames_cv, deadline, cancelled)
    }

    fn write_frame(
        &self,
        line: &[u8],
        progress: &mut WriteProgress,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
        cancel_turn: Option<u64>,
        mut prefetch: Option<Prefetch<'_>>,
    ) -> Result<Instant, AcpError> {
        // The write can block on a backpressured worker: cancellation and
        // the deadline are polled before every attempt and between bounded
        // `POLLOUT` waits (<= 50 ms), so a blocked write interrupts promptly.
        loop {
            if cancelled() {
                return Err(AcpError::Closed);
            }
            if Instant::now() >= deadline {
                return Err(AcpError::Timeout);
            }
            let (attempt, started, pipe_for_poll) = {
                let guard = lock(&self.stdin);
                // Admission can invalidate a cancel while it waits on the pipe.
                // A frame with bytes already written must still finish in order.
                let gate = cancel_turn
                    .filter(|_| progress.written == 0)
                    .map(|_| lock(&self.cancel_gate));
                if gate
                    .as_ref()
                    .is_some_and(|gate| Some(gate.turn) != cancel_turn)
                {
                    return Err(AcpError::Closed);
                }
                // A fast reply can arrive before the write syscall returns.
                let started = Instant::now();
                match guard.as_ref() {
                    Some(worker) => {
                        let attempt = (&**worker).write(&line[progress.written..]);
                        let poll_fd =
                            matches!(&attempt, Err(error) if error.kind() == ErrorKind::WouldBlock)
                                .then(|| Arc::clone(worker));
                        (attempt, started, poll_fd)
                    }
                    None => (
                        Err(io::Error::new(
                            ErrorKind::BrokenPipe,
                            "the worker input is closed",
                        )),
                        started,
                        None,
                    ),
                }
            };
            match attempt {
                Ok(0) => {
                    return Err(AcpError::Io {
                        source: io::Error::new(
                            ErrorKind::WriteZero,
                            "the worker pipe accepted no bytes",
                        ),
                    });
                }
                Ok(n) => {
                    progress.written += n;
                    if progress.written == line.len() {
                        return Ok(started);
                    }
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    progress.retries += 1;
                    if let Some(prefetch) = prefetch.as_mut() {
                        self.drain_prewrite(prefetch.rx, &mut *prefetch.deferred);
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(AcpError::Timeout);
                    }
                    let slice = remaining
                        .min(POLL_SLICE)
                        .as_millis()
                        .clamp(1, i32::MAX as u128) as i32;
                    if let Some(pipe) = pipe_for_poll {
                        // Holding `pipe: Arc<ChildStdin>` keeps the raw fd open
                        // for the whole `poll(2)` call without holding `self.stdin`.
                        let mut pfd = libc::pollfd {
                            fd: pipe.as_raw_fd(),
                            events: libc::POLLOUT,
                            revents: 0,
                        };
                        // SAFETY: `pfd` points to one valid `pollfd` whose fd stays alive in `pipe`.
                        let _ = unsafe { libc::poll(&mut pfd, 1, slice) };
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(source) => return Err(AcpError::Io { source }),
            }
        }
    }

    /// Frees queue slots for a blocked request write. Requests and responses
    /// stay bounded in `deferred` for handling once the frame lock is free.
    fn drain_prewrite(&self, rx: &Receiver<Event>, deferred: &mut Vec<Event>) {
        while deferred.len() < QUEUE {
            match rx.try_recv() {
                Ok(Event::Notification { .. }) => {}
                Ok(event) => deferred.push(event),
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }
    }

    fn exchange(
        &self,
        method: &str,
        params: Value,
        sink: &mut dyn TurnSink,
        timeout: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, AcpError> {
        let deadline = Instant::now() + timeout;
        let id = self.next_id();
        let _rx_flag = acquire_flag(&self.rx_busy, &self.rx_cv, deadline, cancelled)?;
        let rx = lock(&self.rx);
        self.drain(&rx, sink, deadline, cancelled)?;
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let mut deferred = Vec::new();
        let written = self.write_message(
            &request,
            deadline,
            cancelled,
            None,
            Some(Prefetch {
                rx: &rx,
                deferred: &mut deferred,
            }),
        )?;
        // The prompt frame is on the wire: an interrupt held ahead of it
        // goes out now, right after the frame, and its grace starts here.
        if method == "session/prompt" {
            let mut gate = lock(&self.cancel_gate);
            gate.written = true;
            let turn = gate.turn;
            let held = gate.pending.take();
            drop(gate);
            if let Some(held) = held {
                self.dispatch_cancel(turn, &held.session_id, held.grace);
            }
        }
        for event in deferred {
            Self::gate(deadline, cancelled)?;
            if let Handled::Done(result) = self.serve(id, written, event, sink, deadline, cancelled)
            {
                Self::gate(deadline, cancelled)?;
                return result;
            }
        }
        loop {
            if cancelled() {
                return Err(AcpError::Closed);
            }
            if self.shared.has_ended() {
                return self.finish(&rx, id, written, sink, deadline, cancelled);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(AcpError::Timeout);
            }
            match rx.recv_timeout(TICK.min(remaining)) {
                Ok(event) => {
                    Self::gate(deadline, cancelled)?;
                    if let Handled::Done(result) =
                        self.serve(id, written, event, sink, deadline, cancelled)
                    {
                        Self::gate(deadline, cancelled)?;
                        return result;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return self.finish(&rx, id, written, sink, deadline, cancelled);
                }
            }
        }
    }

    // No separate lock_receiver helper needed: acquire_flag handles cancellation and deadline.

    /// Drops stale notifications and replies so they cannot reach this sink.
    /// Drained requests are answered through `PassSink`, so a stale permission
    /// is cancelled instead of reaching the current turn's sink.
    fn drain(
        &self,
        rx: &Receiver<Event>,
        _sink: &mut dyn TurnSink,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(), AcpError> {
        loop {
            if self.shared.has_ended() {
                return Err(self.shared.end_error());
            }
            if cancelled() {
                return Err(AcpError::Closed);
            }
            if Instant::now() >= deadline {
                return Err(AcpError::Timeout);
            }
            match rx.try_recv() {
                Ok(Event::Request {
                    id, method, params, ..
                }) => {
                    self.answer(&id, &method, params, &mut PassSink, deadline, cancelled)?;
                }
                Ok(Event::Notification { .. })
                | Ok(Event::Response { .. })
                | Ok(Event::MalformedResponse { .. }) => {}
                Err(TryRecvError::Empty) => return Ok(()),
                Err(TryRecvError::Disconnected) => return Err(AcpError::Closed),
            }
        }
    }

    /// Rejects a call that was cancelled or ran past its deadline.
    fn gate(deadline: Instant, cancelled: &dyn Fn() -> bool) -> Result<(), AcpError> {
        if cancelled() {
            return Err(AcpError::Closed);
        }
        if Instant::now() >= deadline {
            return Err(AcpError::Timeout);
        }
        Ok(())
    }

    /// Answers queued events after the worker ended, else reports its cause.
    /// The deadline and cancellation gate every accepted event, so nothing is
    /// served after the call expired.
    fn finish(
        &self,
        rx: &Receiver<Event>,
        id: u64,
        written: Instant,
        sink: &mut dyn TurnSink,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, AcpError> {
        loop {
            if cancelled() {
                return Err(AcpError::Closed);
            }
            if Instant::now() >= deadline {
                return Err(AcpError::Timeout);
            }
            match rx.try_recv() {
                Ok(event) => {
                    Self::gate(deadline, cancelled)?;
                    if let Handled::Done(result) =
                        self.serve(id, written, event, sink, deadline, cancelled)
                    {
                        Self::gate(deadline, cancelled)?;
                        return result;
                    }
                }
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => {
                    return Err(self.shared.end_error());
                }
            }
        }
    }

    fn serve(
        &self,
        expected: u64,
        written: Instant,
        event: Event,
        sink: &mut dyn TurnSink,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Handled {
        match event {
            Event::Response { id, result } if id == expected => Handled::Done(match result {
                Ok(value) => Ok(value),
                Err((code, message)) => Err(AcpError::Rpc { code, message }),
            }),
            Event::MalformedResponse { id } if id == expected => {
                Handled::Done(Err(AcpError::Protocol {
                    reason: "malformed response",
                }))
            }
            Event::Response { .. } | Event::MalformedResponse { .. } => Handled::Continue,
            Event::Request {
                id,
                method,
                params,
                received,
            } => {
                let answered = if method == "session/request_permission" && received < written {
                    self.answer(&id, &method, params, &mut PassSink, deadline, cancelled)
                } else {
                    self.answer(&id, &method, params, sink, deadline, cancelled)
                };
                match answered {
                    Ok(()) => Handled::Continue,
                    Err(error) => Handled::Done(Err(error)),
                }
            }
            Event::Notification {
                method,
                params,
                received,
            } => {
                if received >= written {
                    self.notice(&method, params, sink);
                }
                Handled::Continue
            }
        }
    }

    fn answer(
        &self,
        id: &Value,
        method: &str,
        params: Value,
        sink: &mut dyn TurnSink,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(), AcpError> {
        let reply = if method == "session/request_permission" {
            let decision = if self.is_active_session(&params) {
                let call = &params["toolCall"];
                let options = params["options"]
                    .as_array()
                    .map(|entries| {
                        entries
                            .iter()
                            .filter_map(|entry| {
                                let id = entry["optionId"].as_str()?;
                                let name = entry["name"].as_str()?;
                                let kind = entry["kind"].as_str()?;
                                Some(PermissionOption {
                                    id: id.to_string(),
                                    name: name.to_string(),
                                    kind: kind.to_string(),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let request = Permission {
                    tool_call_id: text_at(call, "toolCallId"),
                    title: text_at(call, "title"),
                    options,
                };
                sink.permission(request, cancelled)
            } else {
                // A permission for a missing or foreign session is cancelled
                // directly, without offering it to the current turn's sink.
                Decision::Cancel
            };
            let outcome = match decision {
                Decision::Select(option) => json!({"outcome": "selected", "optionId": option}),
                Decision::Cancel => json!({"outcome": "cancelled"}),
            };
            json!({"jsonrpc": "2.0", "id": id, "result": {"outcome": outcome}})
        } else {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": "Method not found"},
            })
        };
        // The worker must learn the outcome of its request even while the
        // turn is being cancelled, so the answer write ignores the cancel
        // flag and stays bounded by the frame budget and the turn deadline.
        self.write_message(
            &reply,
            Instant::now()
                + SHORT_WRITE_BUDGET.min(deadline.saturating_duration_since(Instant::now())),
            &|| false,
            None,
            None,
        )
        .map(|_| ())
    }

    /// Whether a frame's `sessionId` names the active turn's session.
    fn is_active_session(&self, params: &Value) -> bool {
        let session_id = params["sessionId"].as_str();
        let meter = lock(&self.meter);
        meter
            .as_ref()
            .is_some_and(|active| Some(active.session_id.as_str()) == session_id)
    }

    fn notice(&self, method: &str, params: Value, sink: &mut dyn TurnSink) {
        if method != "session/update" || !self.is_active_session(&params) {
            return;
        }
        self.track(
            &params,
            params["update"]["sessionUpdate"].as_str().unwrap_or(""),
        );
        let update = &params["update"];
        let kind = update["sessionUpdate"].as_str().unwrap_or("");
        let mapped = match kind {
            "agent_message_chunk" => {
                update["content"]["text"]
                    .as_str()
                    .map(|text| Update::Message {
                        text: text.to_string(),
                    })
            }
            "agent_thought_chunk" => {
                update["content"]["text"]
                    .as_str()
                    .map(|text| Update::Thought {
                        text: text.to_string(),
                    })
            }
            "tool_call" | "tool_call_update" => Some(Update::ToolCall {
                id: text_at(update, "toolCallId"),
                title: update["title"].as_str().map(str::to_string),
                kind: update["kind"].as_str().map(str::to_string),
                status: update["status"].as_str().map(str::to_string),
            }),
            _ => Some(Update::Other {
                kind: kind.to_string(),
            }),
        };
        if let Some(update) = mapped {
            sink.update(update);
        }
    }

    /// Attributes activity before the notification reaches the sink: the
    /// meter counts its own session only, a first activity latches once,
    /// and a malformed usage update is ignored as a whole.
    fn track(&self, params: &Value, kind: &str) {
        let mut meter = lock(&self.meter);
        let Some(active) = meter.as_mut() else {
            return;
        };
        if params["sessionId"].as_str() != Some(active.session_id.as_str()) {
            return;
        }
        match kind {
            "agent_message_chunk" | "agent_thought_chunk" | "tool_call" | "tool_call_update"
                if active.first_update.is_none() =>
            {
                active.first_update = Some(active.admitted.elapsed());
            }
            "usage_update" => {
                if let Some(usage) = usage_update(&params["update"]) {
                    // Lock order: the meter stays locked while `cost` is
                    // taken; nothing takes them the other way around.
                    let cost = match usage.cost {
                        Some(cost) => {
                            *lock(&self.cost) = Some(cost.clone());
                            Some(cost)
                        }
                        None => lock(&self.cost).clone(),
                    };
                    active.usage = Some(TurnUsage {
                        context_used: usage.context_used,
                        context_size: usage.context_size,
                        cost,
                    });
                }
            }
            _ => {}
        }
    }
}

fn text_at(value: &Value, key: &str) -> String {
    value[key].as_str().unwrap_or("").to_string()
}

// The descriptor is owned by the `ChildStdin` handle and stays open for the
// duration of the call, so the two `fcntl` calls touch only a valid descriptor.
pub(crate) fn set_nonblocking(file: &ChildStdin) -> io::Result<()> {
    let descriptor = file.as_raw_fd();
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(descriptor, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn cut(text: &str, limit: usize) -> String {
    text.chars().take(limit).collect()
}

fn parse_line(line: &str, received: Instant) -> Option<Event> {
    let value: Value = serde_json::from_str(line).ok()?;
    let object = value.as_object()?;
    let id = object.get("id").and_then(Value::as_u64);
    if let Some(method) = object.get("method") {
        let mixed = object.contains_key("result")
            || object.get("error").is_some_and(|error| !error.is_null());
        if mixed {
            return id.map(|id| Event::MalformedResponse { id });
        }
        if let Some(method) = method.as_str() {
            let params = object.get("params").cloned().unwrap_or(Value::Null);
            return match object.get("id") {
                Some(id) if !id.is_null() => Some(Event::Request {
                    id: id.clone(),
                    method: method.to_string(),
                    params,
                    received,
                }),
                _ => Some(Event::Notification {
                    method: method.to_string(),
                    params,
                    received,
                }),
            };
        }
    }
    if let Some(error) = object.get("error").filter(|error| !error.is_null()) {
        if object.contains_key("result") {
            return id.map(|id| Event::MalformedResponse { id });
        }
        let Some(error) = error.as_object() else {
            return id.map(|id| Event::MalformedResponse { id });
        };
        let (Some(code), Some(message)) = (
            error.get("code").and_then(Value::as_i64),
            error.get("message").and_then(Value::as_str),
        ) else {
            return id.map(|id| Event::MalformedResponse { id });
        };
        return id.map(|id| Event::Response {
            id,
            result: Err((code, cut(message, MESSAGE_CUT))),
        });
    }
    if let Some(result) = object.get("result") {
        return id.map(|id| Event::Response {
            id,
            result: Ok(result.clone()),
        });
    }
    id.map(|id| Event::MalformedResponse { id })
}

#[derive(Clone, Copy)]
struct ReadStamp {
    generation: u64,
    at: Instant,
}

/// Stamps each successful read so buffered lines keep the read return
/// instant instead of the later line-assembly instant.
struct StampedReader<R> {
    inner: R,
    stamp: Rc<Cell<ReadStamp>>,
}

impl<R: Read> Read for StampedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buffer)?;
        if read > 0 {
            let previous = self.stamp.get();
            self.stamp.set(ReadStamp {
                generation: previous.generation.wrapping_add(1),
                at: Instant::now(),
            });
        }
        Ok(read)
    }
}

fn spawn_reader(
    sender: SyncSender<Event>,
    shared: Arc<Shared>,
    stdout: ChildStdout,
    transfers: TransferSink,
) {
    std::thread::spawn(move || {
        let stamp = Rc::new(Cell::new(ReadStamp {
            generation: 0,
            at: Instant::now(),
        }));
        let mut reader = BufReader::new(StampedReader {
            inner: stdout,
            stamp: Rc::clone(&stamp),
        });
        let mut buffer_at = stamp.get().at;
        let mut buffer_generation = 0u64;
        let mut discarding = shared.is_draining();
        'lines: loop {
            let mut line = Vec::new();
            let mut line_at = None;
            let mut discarded = 0u64;
            let outcome = 'assemble: loop {
                if !discarding && shared.is_draining() {
                    discarding = true;
                }
                if discarding && !line.is_empty() {
                    discarded += line.len() as u64;
                    line.clear();
                    line_at = None;
                }
                let chunk = match reader.fill_buf() {
                    Ok([]) => break 'assemble Outcome::Eof,
                    Ok(chunk) => {
                        let current = stamp.get();
                        if current.generation != buffer_generation {
                            buffer_generation = current.generation;
                            buffer_at = current.at;
                        }
                        chunk
                    }
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => break 'assemble Outcome::Eof,
                };
                if !discarding && shared.is_draining() {
                    discarding = true;
                    if !line.is_empty() {
                        discarded += line.len() as u64;
                        line.clear();
                        line_at = None;
                    }
                }
                match chunk.iter().position(|byte| *byte == b'\n') {
                    Some(end) => {
                        if discarding {
                            discarded += end as u64 + 1;
                            reader.consume(end + 1);
                            break 'assemble Outcome::Discarded(discarded);
                        }
                        if line.len() + end > MAX_LINE {
                            break 'assemble Outcome::Overflow;
                        }
                        if line_at.is_none() {
                            line_at = Some(buffer_at);
                        }
                        line.extend_from_slice(&chunk[..end]);
                        reader.consume(end + 1);
                        break 'assemble Outcome::Line(
                            std::mem::take(&mut line),
                            line_at.unwrap_or(buffer_at),
                        );
                    }
                    None => {
                        if discarding {
                            discarded += chunk.len() as u64;
                            let buffered = chunk.len();
                            reader.consume(buffered);
                        } else {
                            if line.len() + chunk.len() > MAX_LINE {
                                break 'assemble Outcome::Overflow;
                            }
                            if line_at.is_none() {
                                line_at = Some(buffer_at);
                            }
                            line.extend_from_slice(chunk);
                            let buffered = chunk.len();
                            reader.consume(buffered);
                        }
                    }
                }
            };
            match outcome {
                Outcome::Line(line, received) => {
                    (transfers)(Transfer {
                        direction: Direction::In,
                        bytes: line.len() as u64 + 1,
                        frames: 1,
                        retries: 0,
                    });
                    if discarding || shared.is_draining() {
                        discarding = true;
                        continue;
                    }
                    let event = match std::str::from_utf8(&line) {
                        Ok(text) => parse_line(text, received),
                        Err(_) => {
                            shared.mark_ended(Some("a line is not UTF-8"));
                            break;
                        }
                    };
                    let Some(mut event) = event else { continue };
                    loop {
                        if shared.is_draining() {
                            discarding = true;
                            break;
                        }
                        match sender.try_send(event) {
                            Ok(()) => break,
                            Err(TrySendError::Full(returned)) => {
                                event = returned;
                                shared.await_send_slot();
                            }
                            Err(TrySendError::Disconnected(_)) => break 'lines,
                        }
                    }
                }
                Outcome::Discarded(bytes) => {
                    (transfers)(Transfer {
                        direction: Direction::In,
                        bytes,
                        frames: 1,
                        retries: 0,
                    });
                }
                Outcome::Overflow => {
                    (transfers)(Transfer {
                        direction: Direction::In,
                        bytes: line.len() as u64,
                        frames: 0,
                        retries: 0,
                    });
                    shared.mark_ended(Some("a line exceeds 1 MiB"));
                    break;
                }
                Outcome::Eof => {
                    let bytes = discarded + line.len() as u64;
                    if bytes > 0 {
                        (transfers)(Transfer {
                            direction: Direction::In,
                            bytes,
                            frames: 0,
                            retries: 0,
                        });
                    }
                    break;
                }
            }
        }
        shared.mark_ended(None);
    });
}

fn spawn_stderr_reader(shared: Arc<Shared>, stderr: ChildStderr) {
    std::thread::spawn(move || {
        let mut stderr = stderr;
        let mut chunk = [0u8; DIAGNOSTIC_BYTES];
        loop {
            match stderr.read(&mut chunk) {
                Ok(0) => break,
                Ok(read) => shared.record_stderr(&chunk[..read]),
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    });
}

struct FlagGuard<'a> {
    flag: &'a Mutex<bool>,
    cv: &'a Condvar,
}

impl Drop for FlagGuard<'_> {
    fn drop(&mut self) {
        *lock(self.flag) = false;
        self.cv.notify_one();
    }
}

fn acquire_flag<'a>(
    flag: &'a Mutex<bool>,
    cv: &'a Condvar,
    deadline: Instant,
    cancelled: &dyn Fn() -> bool,
) -> Result<FlagGuard<'a>, AcpError> {
    let mut busy = lock(flag);
    while *busy {
        if cancelled() {
            return Err(AcpError::Closed);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(AcpError::Timeout);
        }
        busy = wait_timeout(cv, busy, remaining.min(POLL_SLICE));
    }
    *busy = true;
    Ok(FlagGuard { flag, cv })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decline_prefers_reject_options() {
        let request = |kinds: &[&str]| {
            Permission::new(
                "call".into(),
                "Hold".into(),
                kinds
                    .iter()
                    .enumerate()
                    .map(|(index, kind)| PermissionOption {
                        id: format!("option-{index}"),
                        name: format!("Option {index}"),
                        kind: (*kind).to_string(),
                    })
                    .collect(),
            )
        };
        assert_eq!(
            request(&["allow_once", "reject_once", "reject_always"]).decline(),
            Decision::Select("option-1".into())
        );
        assert_eq!(
            request(&["reject_always", "allow_once"]).decline(),
            Decision::Select("option-0".into())
        );
        assert_eq!(
            request(&["allow_once", "reject_always"]).decline(),
            Decision::Select("option-1".into())
        );
        assert_eq!(request(&["allow_once"]).decline(), Decision::Cancel);
        assert_eq!(request(&[]).decline(), Decision::Cancel);
    }

    #[test]
    fn capability_paths_follow_the_negotiated_version() {
        let v1 = json!({"sessionCapabilities": {"systemPrompt": {}, "flat": "yes"}});
        assert!(session_capability(&v1, 1, "systemPrompt"));
        assert!(
            !session_capability(&v1, 1, "flat"),
            "a non-object value advertises nothing"
        );
        assert!(!session_capability(&v1, 1, "missing"));
        assert!(!session_capability(&json!({}), 1, "systemPrompt"));
        assert!(
            !session_capability(&json!({"session": {"systemPrompt": {}}}), 1, "systemPrompt"),
            "another capability root does not count"
        );
        assert!(!session_capability(
            &json!({"sessionCapabilities": {"systemPrompt": null}}),
            1,
            "systemPrompt"
        ));
        assert!(
            !session_capability(
                &json!({"sessionCapabilities": {"systemPrompt": {}}}),
                2,
                "systemPrompt"
            ),
            "an unimplemented version advertises nothing"
        );
    }

    #[test]
    fn only_an_fx_object_marks_the_worker() {
        assert!(fx_worker(&json!({"_meta": {"fx": {"steering": true}}})));
        assert!(fx_worker(&json!({"_meta": {"fx": {}}})));
        assert!(!fx_worker(&json!({"_meta": {"fx": null}})));
        assert!(!fx_worker(&json!({"_meta": {"fx": true}})));
        assert!(
            !fx_worker(&json!({"sessionCapabilities": {"systemPrompt": {}}})),
            "the capability alone does not mark fx"
        );
    }

    #[test]
    fn usage_updates_read_only_valid_members() {
        assert_eq!(
            usage_update(&json!({"sessionUpdate": "usage_update", "used": 10, "size": 100})),
            Some(TurnUsage {
                context_used: 10,
                context_size: 100,
                cost: None,
            })
        );
        assert_eq!(
            usage_update(&json!({
                "sessionUpdate": "usage_update",
                "used": 10,
                "size": 100,
                "cost": {"amount": 1.5, "currency": "USD"},
            })),
            Some(TurnUsage {
                context_used: 10,
                context_size: 100,
                cost: Some(Cost {
                    amount: serde_json::Number::from_f64(1.5).expect("finite"),
                    currency: "USD".into(),
                }),
            })
        );
        for malformed in [
            json!({"used": -1, "size": 100}),
            json!({"used": 10, "size": 1.5}),
            json!({"used": 10, "size": 1e30}),
            json!({"used": 10, "size": 100, "cost": "USD"}),
            json!({"used": 10, "size": 100, "cost": {"amount": "1", "currency": "USD"}}),
            json!({
                "used": 10,
                "size": 100,
                "cost": {"amount": 1, "currency": "U".repeat(65)},
            }),
            json!({
                "used": 10,
                "size": 100,
                "cost": {"amount": 1, "currency": "US\u{0}D"},
            }),
            json!({"used": 10, "size": 100, "cost": {"amount": 1, "currency": ""}}),
        ] {
            assert!(
                usage_update(&malformed).is_none(),
                "a malformed update must be refused: {malformed}"
            );
        }
        assert_eq!(
            usage_update(&json!({"used": 10, "size": 100, "cost": null})),
            Some(TurnUsage {
                context_used: 10,
                context_size: 100,
                cost: None,
            }),
            "a null cost carries no value and retains"
        );
    }

    #[test]
    fn version_failures_report_requested_and_bounded_returned_text() {
        assert_eq!(
            negotiated_version(&json!({"protocolVersion": 1})).ok(),
            Some(1)
        );
        let numeric = negotiated_version(&json!({"protocolVersion": 2})).unwrap_err();
        let AcpError::ProtocolVersion {
            requested,
            returned,
        } = &numeric
        else {
            panic!("numeric version 2 is a protocol version error");
        };
        assert_eq!(*requested, 1);
        assert_eq!(returned, "2");
        assert_eq!(
            numeric.to_string(),
            "ACP protocol version mismatch: requested 1, agent returned 2"
        );

        let missing = negotiated_version(&json!({})).unwrap_err();
        let AcpError::ProtocolVersion { returned, .. } = &missing else {
            panic!("a missing version is a protocol version error");
        };
        assert_eq!(returned, "null");

        let noisy = format!("{}{}", "\n".repeat(2), "é".repeat(140));
        let unclean = negotiated_version(&json!({"protocolVersion": noisy})).unwrap_err();
        let AcpError::ProtocolVersion {
            requested,
            returned,
        } = &unclean
        else {
            panic!("a non-numeric version is a protocol version error");
        };
        assert_eq!(*requested, 1);
        assert_eq!(returned.chars().count(), 128);
        assert!(returned.chars().all(|character| !character.is_control()));
        assert!(returned.starts_with("é"));
    }

    #[test]
    fn a_delayed_cancel_cannot_enter_the_next_turn() {
        use std::process::{Command, Stdio};

        let writes = Arc::new(AtomicU64::new(0));
        let transfers = Arc::new({
            let writes = Arc::clone(&writes);
            move |transfer: Transfer| {
                if transfer.direction == Direction::Out {
                    writes.fetch_add(transfer.frames, Ordering::Relaxed);
                }
            }
        });
        let mut child = Command::new("/bin/cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let agent = Agent::from_child(&mut child, transfers).unwrap();
        agent.reset_cancel_gate(1);
        agent.reset_cancel_gate(2);
        agent.cancel(1, "warm-session", Duration::ZERO);
        let leaked = lock(&agent.cancel_gate).pending.is_some();
        // A cancel may also have passed the gate before admission reset it.
        agent.dispatch_cancel(1, "warm-session", Duration::ZERO);
        agent.close_input();
        assert!(child.wait().unwrap().success());
        assert!(!leaked, "the next turn inherited a delayed cancel");
        assert_eq!(writes.load(Ordering::Relaxed), 0);
        assert!(agent.cancel_deadline().is_none());
    }

    #[test]
    fn cancel_before_the_prompt_frame_reaches_the_worker_after_it() {
        use std::process::{Command, Stdio};
        use std::thread;

        // The unit test binary sits in the profile's deps directory; the
        // crate's fixture binary sits in the profile directory above it.
        let exe = std::env::current_exe().expect("unit test binary path");
        let peer = exe
            .ancestors()
            .nth(2)
            .expect("profile directory")
            .join("acp_peer");
        assert!(
            peer.is_file(),
            "the acp_peer fixture binary is missing at {}",
            peer.display()
        );
        let home = tempfile::tempdir().expect("peer home tempdir");
        let mut command = Command::new(&peer);
        command
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("ACP_PEER_HOME", home.path())
            .env("ACP_PEER_TOKEN", "t");
        let mut child = command.spawn().expect("spawn acp_peer");
        let agent = Arc::new(
            Agent::from_child(&mut child, crate::observe::discard_transfers())
                .expect("agent over the peer pipes"),
        );
        let timeout = Duration::from_secs(10);
        agent.initialize(timeout, &|| false).expect("initialize");
        let session_id = agent
            .new_session(home.path(), timeout, &|| false)
            .expect("session/new");
        agent.reset_cancel_gate(1);
        // The interrupt registers while no prompt frame is on the wire, so
        // the gate must hold it instead of writing.
        agent.cancel(1, &session_id, Duration::from_secs(1));
        assert!(
            lock(&agent.cancel_gate).pending.is_some(),
            "a cancel ahead of the prompt frame must be held"
        );
        assert!(
            agent.cancel_deadline().is_none(),
            "a held cancel must not arm its grace"
        );
        // The fixture answers `cancelled` only from inside its prompt
        // handler, after it has read the prompt request; a cancellation
        // that reached it first would land outside that handler, be
        // ignored, and leave the prompt to a timeout instead.
        let turn = thread::spawn({
            let agent = Arc::clone(&agent);
            let session_id = session_id.clone();
            move || {
                agent
                    .prompt(&session_id, "await-cancel", &mut PassSink, timeout, &|| {
                        false
                    })
                    .expect("prompt answers cancelled")
            }
        })
        .join()
        .expect("prompt thread");
        assert_eq!(turn, "cancelled");
        assert!(
            agent.cancel_deadline().is_some(),
            "the grace arms when the notification is written"
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[derive(Default)]
    pub(super) struct TurnRecorder {
        pub(super) permissions: Vec<Permission>,
        pub(super) updates: Vec<Update>,
    }

    impl TurnSink for TurnRecorder {
        fn update(&mut self, update: Update) {
            self.updates.push(update);
        }

        fn permission(&mut self, request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
            self.permissions.push(request);
            Decision::Select("allow".into())
        }
    }

    pub(super) fn recording_agent() -> (
        Agent,
        SyncSender<Event>,
        std::process::Child,
        tempfile::TempDir,
        std::path::PathBuf,
    ) {
        let dir = tempfile::tempdir().expect("wire tempdir");
        let wire = dir.path().join("wire.jsonl");
        let mut child = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("cat > \"$1\"")
            .arg("sh")
            .arg(&wire)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn wire recorder");
        let stdin = child.stdin.take().expect("piped stdin");
        set_nonblocking(&stdin).expect("nonblocking pipe");
        let (sender, receiver) = sync_channel(QUEUE);
        let agent = Agent {
            shared: Arc::new(Shared::new()),
            stdin: Mutex::new(Some(Arc::new(stdin))),
            frames: Mutex::new(false),
            frames_cv: Condvar::new(),
            cancel_gate: Mutex::new(CancelGate::default()),
            desynced: AtomicBool::new(false),
            rx_busy: Mutex::new(false),
            rx_cv: Condvar::new(),
            rx: Mutex::new(receiver),
            next_id: AtomicU64::new(1),
            transfers: crate::observe::discard_transfers(),
            caps: Mutex::new(None),
            meter: Mutex::new(None),
            cost: Mutex::new(None),
            prompted: Mutex::new(Prompted {
                first_update: None,
                usage: None,
            }),
        };
        (agent, sender, child, dir, wire)
    }

    pub(super) fn finish_wire(
        agent: &Agent,
        mut child: std::process::Child,
        wire: &std::path::Path,
    ) -> Vec<Value> {
        agent.close_input();
        assert!(child.wait().expect("wait wire recorder").success());
        std::fs::read_to_string(wire)
            .expect("read wire log")
            .lines()
            .map(|line| serde_json::from_str(line).expect("wire frame is JSON"))
            .collect()
    }

    fn permission_frame(id: u64, session_id: Option<&str>) -> Event {
        permission_frame_at(id, session_id, Instant::now())
    }

    fn permission_frame_at(id: u64, session_id: Option<&str>, received: Instant) -> Event {
        let mut params = json!({
            "toolCall": {"toolCallId": "call-1", "title": "Run"},
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
        });
        if let Some(session_id) = session_id {
            params["sessionId"] = Value::String(session_id.to_owned());
        }
        Event::Request {
            id: json!(id),
            method: "session/request_permission".to_owned(),
            params,
            received,
        }
    }

    fn cancelled_reply(id: u64) -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {"outcome": {"outcome": "cancelled"}},
        })
    }

    #[test]
    fn stale_same_session_permission_is_cancelled_on_wire() {
        let (agent, sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        sender
            .send(permission_frame(41, Some("session-a")))
            .expect("queue stale permission");
        let deadline = Instant::now() + Duration::from_secs(5);
        {
            let rx = lock(&agent.rx);
            agent
                .drain(&rx, &mut sink, deadline, &|| false)
                .expect("drain stale request");
        }
        let frames = finish_wire(&agent, child, &wire);
        assert!(
            sink.permissions.is_empty(),
            "a drained permission must not reach the turn sink"
        );
        assert_eq!(frames, vec![cancelled_reply(41)]);
    }

    #[test]
    fn foreign_or_missing_session_permission_is_cancelled_on_wire() {
        let (agent, _sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        let received = Instant::now();
        for event in [
            permission_frame_at(51, Some("session-b"), received),
            permission_frame_at(52, None, received),
        ] {
            let handled = agent.serve(99, received, event, &mut sink, deadline, &|| false);
            assert!(matches!(handled, Handled::Continue));
        }
        let frames = finish_wire(&agent, child, &wire);
        assert!(
            sink.permissions.is_empty(),
            "a foreign permission must not reach the turn sink"
        );
        assert_eq!(frames, vec![cancelled_reply(51), cancelled_reply(52)]);
    }

    #[test]
    fn active_session_permission_reaches_the_turn_sink() {
        let (agent, _sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        let written = Instant::now();
        let received = written + Duration::from_millis(1);
        let handled = agent.serve(
            99,
            written,
            permission_frame_at(61, Some("session-a"), received),
            &mut sink,
            deadline,
            &|| false,
        );
        assert!(matches!(handled, Handled::Continue));
        let frames = finish_wire(&agent, child, &wire);
        assert_eq!(sink.permissions.len(), 1);
        assert_eq!(sink.permissions[0].tool_call_id, "call-1");
        assert_eq!(
            frames,
            vec![json!({
                "jsonrpc": "2.0",
                "id": 61,
                "result": {"outcome": {"outcome": "selected", "optionId": "allow"}},
            })]
        );
    }

    #[test]
    fn pre_dispatch_permissions_are_cancelled_on_wire() {
        let (agent, sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);

        let queued_received = Instant::now();
        let queued_written = queued_received + Duration::from_millis(1);
        let handled = agent.serve(
            99,
            queued_written,
            permission_frame_at(81, Some("session-a"), queued_received),
            &mut sink,
            deadline,
            &|| false,
        );
        assert!(matches!(handled, Handled::Continue));

        let deferred_received = Instant::now();
        let deferred_written = deferred_received + Duration::from_millis(1);
        sender
            .send(permission_frame_at(
                82,
                Some("session-a"),
                deferred_received,
            ))
            .expect("queue permission for prewrite drain");
        let mut deferred = Vec::new();
        {
            let rx = lock(&agent.rx);
            agent.drain_prewrite(&rx, &mut deferred);
        }
        assert_eq!(deferred.len(), 1);
        for event in deferred {
            let handled = agent.serve(99, deferred_written, event, &mut sink, deadline, &|| false);
            assert!(matches!(handled, Handled::Continue));
        }

        let frames = finish_wire(&agent, child, &wire);
        assert!(
            sink.permissions.is_empty(),
            "pre-dispatch permissions must not reach the turn sink"
        );
        assert_eq!(frames, vec![cancelled_reply(81), cancelled_reply(82)]);
    }

    #[test]
    fn unknown_method_keeps_the_method_not_found_reply() {
        let (agent, _sender, child, _dir, wire) = recording_agent();
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        agent
            .answer(
                &json!(71),
                "session/unknown",
                json!({"sessionId": "session-a"}),
                &mut sink,
                deadline,
                &|| false,
            )
            .expect("answer unknown method");
        let frames = finish_wire(&agent, child, &wire);
        assert!(sink.permissions.is_empty());
        assert_eq!(
            frames,
            vec![json!({
                "jsonrpc": "2.0",
                "id": 71,
                "error": {"code": -32601, "message": "Method not found"},
            })]
        );
    }

    #[test]
    fn foreign_updates_are_ignored_with_a_matched_update_control() {
        let (agent, _sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        agent.notice(
            "session/update",
            json!({
                "sessionId": "session-b",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"text": "foreign"}},
            }),
            &mut sink,
        );
        agent.notice(
            "session/update",
            json!({
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"text": "missing"}},
            }),
            &mut sink,
        );
        assert!(
            sink.updates.is_empty(),
            "foreign and missing updates are dropped"
        );
        assert!(
            lock(&agent.meter).as_ref().unwrap().first_update.is_none(),
            "foreign updates must not reach track"
        );
        agent.notice(
            "session/update",
            json!({
                "sessionId": "session-a",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"text": "matched"}},
            }),
            &mut sink,
        );
        assert_eq!(
            sink.updates,
            vec![Update::Message {
                text: "matched".to_owned(),
            }]
        );
        assert!(
            lock(&agent.meter).as_ref().unwrap().first_update.is_some(),
            "the matched update reaches track"
        );
        let _ = finish_wire(&agent, child, &wire);
    }
}

/// One capability read path per negotiated protocol version: only the
/// version's own advertisement counts, and an unimplemented version
/// advertises nothing.
fn session_capability(agent_capabilities: &Value, version: u64, name: &str) -> bool {
    match version {
        1 => agent_capabilities["sessionCapabilities"][name].is_object(),
        _ => false,
    }
}

/// The body's `systemPrompt` value for one worker. ACP v1 defines an
/// object with a required mode. fx rejects that object with
/// `invalid_params` and reads only the bare content array.
fn system_prompt(text: &str, fx_array: bool) -> Value {
    let block = json!({"type": "text", "text": text});
    if fx_array {
        json!([block])
    } else {
        json!({"mode": "append", "content": [block]})
    }
}

/// Whether the worker's own initialize reply marks it as fx through
/// `agentCapabilities._meta.fx`, the namespace fx documents.
fn fx_worker(agent_capabilities: &Value) -> bool {
    agent_capabilities["_meta"]["fx"].is_object()
}

/// Reads one `usage_update` as bounded context counts and an optional
/// cost; any malformed member refuses the whole update. A missing or
/// null cost carries no value and lets the caller retain the last one.
fn usage_update(update: &Value) -> Option<TurnUsage> {
    let context_used = update["used"].as_u64()?;
    let context_size = update["size"].as_u64()?;
    let cost = match update.get("cost") {
        None | Some(Value::Null) => None,
        Some(value) => Some(cost_of(value)?),
    };
    Some(TurnUsage {
        context_used,
        context_size,
        cost,
    })
}

/// One cost object: a numeric amount and a nonempty currency of at most
/// 64 UTF-8 bytes without control characters.
fn cost_of(value: &Value) -> Option<Cost> {
    let currency = value.get("currency")?.as_str()?;
    let amount = value.get("amount")?.as_number()?.clone();
    let valid =
        !currency.is_empty() && currency.len() <= 64 && !currency.chars().any(char::is_control);
    valid.then_some(Cost {
        amount,
        currency: currency.to_owned(),
    })
}

/// The negotiated protocol version: only numeric `1` is accepted. Every
/// other or missing value becomes `ProtocolVersion` carrying a bounded,
/// control-free rendering of what the agent returned.
fn negotiated_version(result: &Value) -> Result<u64, AcpError> {
    if result["protocolVersion"].as_u64() == Some(PROTOCOL_VERSION) {
        return Ok(PROTOCOL_VERSION);
    }
    let returned = match result["protocolVersion"].as_str() {
        Some(text) => text.to_string(),
        None => result["protocolVersion"].to_string(),
    };
    let returned: String = returned
        .chars()
        .filter(|character| !character.is_control())
        .take(128)
        .collect();
    Err(AcpError::ProtocolVersion {
        requested: PROTOCOL_VERSION,
        returned,
    })
}

/// The advertised option a selection resolved to.
#[derive(Debug, PartialEq, Eq)]
struct Matched {
    value: String,
    name: Option<String>,
}

/// Resolves `selection` against the controls of `state`: exactly one control
/// with that id, exactly one option matching the pick, and a non-empty value.
fn advertised_selection(state: &Value, selection: &Selection) -> Result<Matched, AcpError> {
    let unavailable = || AcpError::Protocol {
        reason: "requested selection is unavailable",
    };
    let Some(controls) = state["configOptions"].as_array() else {
        return Err(unavailable());
    };
    let mut same_id = controls
        .iter()
        .filter(|control| control["id"].as_str() == Some(selection.id.as_str()));
    let Some(control) = same_id.next() else {
        return Err(unavailable());
    };
    if same_id.next().is_some() {
        return Err(AcpError::Protocol {
            reason: "the control is advertised more than once",
        });
    }
    let mut matching = control["options"]
        .as_array()
        .into_iter()
        .flat_map(|options| leaf_options(options))
        .filter(|option| match &selection.pick {
            Pick::Name(name) => option["name"].as_str() == Some(name.as_str()),
            Pick::Value(value) => option["value"].as_str() == Some(value.as_str()),
        });
    let Some(option) = matching.next() else {
        return Err(unavailable());
    };
    if matching.next().is_some() {
        return Err(AcpError::Protocol {
            reason: "the selection is ambiguous",
        });
    }
    let Some(value) = option["value"].as_str().filter(|value| !value.is_empty()) else {
        return Err(unavailable());
    };
    Ok(Matched {
        value: value.to_owned(),
        name: option["name"].as_str().map(str::to_owned),
    })
}

/// Every applied selection must stay current on exactly one control of
/// the last reply: one control per selected id, and its current value
/// equals the applied value. A duplicated control refuses even when one
/// copy reports the applied value.
fn bundle_confirmed(state: &Value, applied: &[(String, Value)]) -> bool {
    let Some(controls) = state["configOptions"].as_array() else {
        return false;
    };
    applied.iter().all(|(id, value)| {
        let mut same_id = controls
            .iter()
            .filter(|control| control["id"].as_str() == Some(id.as_str()));
        let Some(control) = same_id.next() else {
            return false;
        };
        same_id.next().is_none() && control["currentValue"] == *value
    })
}

/// The advertised selection for `role`: the exact value among the
/// `role` control's leaf options first - flat or grouped - then the
/// requested name among the `model` control's leaf options, the
/// `@meta` groups first and the flat entries after. The first valid
/// option of the winning tier travels with the owning config id and a
/// flag for whether that tier matched more than once: startup
/// confirmation and refusal rules never change on ambiguity, but an
/// ambiguous tier must not publish fallback provenance. Only non-empty
/// string values qualify; `mode` and `thought_level` options never
/// qualify.
fn advertised_role(session: &Value, role: &str) -> Option<(String, ActiveOption, bool)> {
    if role.is_empty() {
        return None;
    }
    let controls = session["configOptions"].as_array()?;
    let named = |option: &Value| {
        option["name"].as_str() == Some(role)
            && option["value"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
    };
    let resolved = |control_id: &str, option: &Value| {
        Some((
            control_id.to_owned(),
            ActiveOption {
                control_id: control_id.to_owned(),
                value: option["value"].as_str()?.to_owned(),
                name: option["name"].as_str().map(str::to_owned),
            },
        ))
    };
    let mut role_values = controls
        .iter()
        .filter(|control| control["id"] == "role")
        .filter_map(|control| control["options"].as_array())
        .flat_map(|options| leaf_options(options))
        .filter(|option| option["value"].as_str() == Some(role));
    if let Some(option) = role_values.next() {
        let ambiguous = role_values.next().is_some();
        let (control_id, active) = resolved("role", option)?;
        return Some((control_id, active, ambiguous));
    }
    let models = controls.iter().find(|control| control["id"] == "model")?;
    let options = models["options"].as_array()?;
    let mut meta = options
        .iter()
        .filter(|group| group["group"] == "@meta")
        .filter_map(|group| group["options"].as_array())
        .flatten()
        .filter(|option| named(option));
    if let Some(option) = meta.next() {
        let ambiguous = meta.next().is_some();
        let (control_id, active) = resolved("model", option)?;
        return Some((control_id, active, ambiguous));
    }
    let mut flat = options.iter().filter(|option| {
        option.get("group").is_none() && option.get("options").is_none() && named(option)
    });
    let option = flat.next()?;
    let ambiguous = flat.next().is_some();
    let (control_id, active) = resolved("model", option)?;
    Some((control_id, active, ambiguous))
}

/// The control ids every effort control may advertise under.
const EFFORT_CONTROLS: [&str; 3] = ["effort", "reasoning_effort", "thought_level"];

/// Resolves the startup identity from the final control state: every
/// slot names the single control of its id with the one matching active
/// option, and effort additionally accepts exactly one recognized
/// control. Without advertised options, an applied selection whose
/// value stayed current carries the slot.
fn resolve_startup_identity(
    state: &Value,
    explicit: &BTreeMap<String, ActiveOption>,
) -> StartupIdentity {
    StartupIdentity {
        model: resolve_control(state, "model", explicit),
        role: resolve_control(state, "role", explicit),
        provider: resolve_control(state, "provider", explicit),
        effort: sole_control(state, &EFFORT_CONTROLS)
            .and_then(|id| resolve_control(state, id, explicit)),
        mode: resolve_control(state, "mode", explicit),
    }
}

/// The one control whose id is in `ids`; any other count is `None`.
fn sole_control<'a>(state: &'a Value, ids: &[&str]) -> Option<&'a str> {
    let mut matching = state["configOptions"]
        .as_array()?
        .iter()
        .filter_map(|control| control["id"].as_str().filter(|id| ids.contains(id)));
    let id = matching.next()?;
    matching.next().is_none().then_some(id)
}

/// The active option of `control_id` in `state`: exactly one control of
/// the id, a non-empty current value, and either one leaf option
/// matching the value or an applied selection whose value stayed
/// current. Missing, ambiguous, or mistyped options leave `None`.
fn resolve_control(
    state: &Value,
    control_id: &str,
    explicit: &BTreeMap<String, ActiveOption>,
) -> Option<ActiveOption> {
    let controls = state["configOptions"].as_array()?;
    let mut same_id = controls
        .iter()
        .filter(|control| control["id"].as_str() == Some(control_id));
    let control = same_id.next()?;
    if same_id.next().is_some() {
        return None;
    }
    let current = control["currentValue"]
        .as_str()
        .filter(|value| !value.is_empty())?;
    match control.get("options") {
        Some(Value::Array(options)) => {
            let mut matching =
                leaf_options(options).filter(|option| option["value"].as_str() == Some(current));
            let option = matching.next()?;
            if matching.next().is_some() {
                return None;
            }
            Some(ActiveOption {
                control_id: control_id.to_owned(),
                value: current.to_owned(),
                name: option["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned),
            })
        }
        None | Some(Value::Null) => explicit
            .get(control_id)
            .filter(|applied| applied.value == current)
            .cloned(),
        Some(_) => None,
    }
}

/// The leaf options of one control's option list: a group entry's
/// children replace the entry, every other entry stays itself.
fn leaf_options(options: &[Value]) -> impl Iterator<Item = &Value> {
    options.iter().flat_map(|entry| {
        entry["options"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_else(|| std::slice::from_ref(entry))
    })
}

#[cfg(test)]
mod role_tests {
    use super::*;

    fn option(
        control_id: &str,
        value: &str,
        name: Option<&str>,
    ) -> Option<(String, ActiveOption, bool)> {
        Some((
            control_id.to_owned(),
            ActiveOption {
                control_id: control_id.to_owned(),
                value: value.to_owned(),
                name: name.map(str::to_owned),
            },
            false,
        ))
    }

    fn ambiguous_option(
        control_id: &str,
        value: &str,
        name: Option<&str>,
    ) -> Option<(String, ActiveOption, bool)> {
        let mut resolved = option(control_id, value, name)?;
        resolved.2 = true;
        Some(resolved)
    }

    #[test]
    fn a_single_current_selection_confirms() {
        let response = json!({"configOptions":[{"id":"role","currentValue":"standard"}]});
        let applied = [("role".to_owned(), json!("standard"))];
        assert!(bundle_confirmed(&response, &applied));
        let changed = [("role".to_owned(), json!("z-architect"))];
        assert!(!bundle_confirmed(&response, &changed));
        assert!(!bundle_confirmed(&json!({}), &applied));
        let model = json!({"configOptions":[{"id":"model","currentValue":"opaque"}]});
        assert!(bundle_confirmed(
            &model,
            &[("model".to_owned(), json!("opaque"))]
        ));
        assert!(!bundle_confirmed(&model, &changed));
    }

    #[test]
    fn selects_only_advertised_roles_and_models() {
        let session = json!({"configOptions": [
            {"id":"role","options":[
                {"value":"z-architect","name":"Architect"},
                {"value":"","name":"Empty"},
                {"value": 3}
            ]},
            {"id":"model","options":[
                {"group":"@meta","options":[
                    {"name":"architect","value":"opaque"},
                    {"name":"broken","value":""}
                ]},
                {"name":"Gemini 3.8 Flash","value":"gemini-3.8-flash"},
                {"name":"Opaque Value","value":""}
            ]},
            {"id":"mode","options":[
                {"name":"Gemini 3.8 Flash","value":"must-not-match"}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "z-architect"),
            option("role", "z-architect", Some("Architect"))
        );
        assert_eq!(
            advertised_role(&session, "architect"),
            option("model", "opaque", Some("architect"))
        );
        assert_eq!(
            advertised_role(&session, "Gemini 3.8 Flash"),
            option("model", "gemini-3.8-flash", Some("Gemini 3.8 Flash"))
        );
        assert_eq!(advertised_role(&session, "gemini-3.8-flash"), None);
        assert_eq!(advertised_role(&session, "Opaque Value"), None);
        assert_eq!(advertised_role(&session, "Empty"), None);
        assert_eq!(advertised_role(&session, "broken"), None);
        assert_eq!(advertised_role(&session, "missing"), None);
        assert_eq!(advertised_role(&json!({}), "z-architect"), None);
        let modes = json!({"configOptions": [
            {"id":"mode","currentValue":"agent-full-access"}
        ]});
        assert_eq!(advertised_role(&modes, "agent-full-access"), None);
    }

    #[test]
    fn an_empty_role_resolves_nothing() {
        let session = json!({"configOptions": [
            {"id":"role","options":[{"value":"","name":"Empty"}]}
        ]});
        assert_eq!(advertised_role(&session, ""), None);
    }

    #[test]
    fn a_grouped_role_value_resolves_from_the_role_control() {
        let session = json!({"configOptions": [
            {"id":"role","options":[
                {"name":"Modes","options":[
                    {"value":"z-architect","name":"Architect"},
                    {"value":"standard","name":"Standard"}
                ]}
            ]},
            {"id":"model","options":[
                {"name":"Gemini 3.8 Flash","value":"gemini-3.8-flash"}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "z-architect"),
            option("role", "z-architect", Some("Architect"))
        );
    }

    #[test]
    fn an_ambiguous_grouped_role_value_selects_its_first_leaf() {
        let session = json!({"configOptions": [
            {"id":"role","options":[
                {"name":"Modes","options":[
                    {"value":"z-architect","name":"First"},
                    {"value":"z-architect","name":"Second"}
                ]}
            ]},
            {"id":"model","options":[
                {"group":"@meta","options":[
                    {"name":"z-architect","value":"must-not-match"}
                ]}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "z-architect"),
            ambiguous_option("role", "z-architect", Some("First")),
            "the ambiguous tier selects its first leaf and never reaches the model tier"
        );
    }

    #[test]
    fn a_unique_meta_name_precedes_a_same_named_flat_model() {
        let session = json!({"configOptions": [
            {"id":"model","options":[
                {"group":"@meta","options":[{"name":"architect","value":"meta"}]},
                {"name":"architect","value":"flat"}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "architect"),
            option("model", "meta", Some("architect"))
        );
    }

    #[test]
    fn an_ambiguous_meta_name_selects_without_falling_through() {
        let session = json!({"configOptions": [
            {"id":"model","options":[
                {"group":"@meta","options":[{"name":"architect","value":"one"}]},
                {"group":"@meta","options":[{"name":"architect","value":"two"}]},
                {"name":"architect","value":"flat"}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "architect"),
            ambiguous_option("model", "one", Some("architect"))
        );
    }

    #[test]
    fn a_non_meta_grouped_leaf_is_not_a_flat_model_name() {
        let session = json!({"configOptions": [
            {"id":"model","options":[
                {"group":"speed","options":[{"name":"architect","value":"slow"}]},
                {"name":"Other","value":"other"}
            ]}
        ]});
        assert_eq!(advertised_role(&session, "architect"), None);
    }

    #[test]
    fn an_ambiguous_flat_name_selects_its_first_leaf() {
        let session = json!({"configOptions": [
            {"id":"model","options":[
                {"name":"architect","value":"one"},
                {"name":"architect","value":"two"}
            ]}
        ]});
        assert_eq!(
            advertised_role(&session, "architect"),
            ambiguous_option("model", "one", Some("architect"))
        );
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;

    fn option(control_id: &str, value: &str, name: Option<&str>) -> Option<ActiveOption> {
        Some(ActiveOption {
            control_id: control_id.to_owned(),
            value: value.to_owned(),
            name: name.map(str::to_owned),
        })
    }

    fn explicit(id: &str, value: &str, name: Option<&str>) -> BTreeMap<String, ActiveOption> {
        let mut map = BTreeMap::new();
        map.insert(
            id.to_owned(),
            ActiveOption {
                control_id: id.to_owned(),
                value: value.to_owned(),
                name: name.map(str::to_owned),
            },
        );
        map
    }

    #[test]
    fn defaults_resolve_from_the_final_state() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"gemini-3.8-flash","options":[
                {"name":"Gemini 3.8 Flash","value":"gemini-3.8-flash"},
                {"name":"Other","value":"other"}
            ]},
            {"id":"mode","currentValue":"read-only","options":[
                {"name":"Read-only","value":"read-only"}
            ]}
        ]});
        let startup = resolve_startup_identity(&state, &BTreeMap::new());
        assert_eq!(
            startup.model,
            option("model", "gemini-3.8-flash", Some("Gemini 3.8 Flash"))
        );
        assert_eq!(startup.mode, option("mode", "read-only", Some("Read-only")));
        assert_eq!(startup.role, None);
        assert_eq!(startup.provider, None);
        assert_eq!(startup.effort, None);
    }

    #[test]
    fn grouped_options_flatten_for_the_matching_leaf() {
        let state = json!({"configOptions": [
            {"id":"provider","currentValue":"a","options":[
                {"group":"@meta","options":[
                    {"name":"Alpha","value":"a"},
                    {"name":"Beta","value":"b"}
                ]},
                {"name":"Flat","value":"f"}
            ]}
        ]});
        let startup = resolve_startup_identity(&state, &BTreeMap::new());
        assert_eq!(startup.provider, option("provider", "a", Some("Alpha")));
    }

    #[test]
    fn a_current_value_matching_two_leaves_stays_unresolved() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"same","options":[
                {"name":"First","value":"same"},
                {"name":"Second","value":"same"}
            ]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).model,
            None
        );
    }

    #[test]
    fn a_duplicated_control_stays_unresolved() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"a","options":[{"name":"A","value":"a"}]},
            {"id":"model","currentValue":"a","options":[{"name":"A","value":"a"}]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).model,
            None
        );
    }

    #[test]
    fn an_empty_current_value_stays_unresolved() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"","options":[{"name":"A","value":"a"}]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).model,
            None
        );
    }

    #[test]
    fn omitted_options_fall_back_to_the_applied_selection() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"opaque"},
            {"id":"role","currentValue":"standard"}
        ]});
        let startup = resolve_startup_identity(&state, &explicit("model", "opaque", Some("Fast")));
        assert_eq!(startup.model, option("model", "opaque", Some("Fast")));
        assert_eq!(startup.role, None, "no applied selection, no fallback");
        let drifted = resolve_startup_identity(&state, &explicit("model", "other", Some("Fast")));
        assert_eq!(drifted.model, None, "a moved value drops the fallback");
    }

    #[test]
    fn a_null_options_field_falls_back_like_an_omitted_one() {
        let state = json!({"configOptions": [
            {"id":"mode","currentValue":"read-only","options": null}
        ]});
        let startup = resolve_startup_identity(&state, &explicit("mode", "read-only", None));
        assert_eq!(startup.mode, option("mode", "read-only", None));
    }

    #[test]
    fn a_mistyped_options_field_stays_unresolved() {
        let state = json!({"configOptions": [
            {"id":"model","currentValue":"a","options": {"name": "A", "value": "a"}}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).model,
            None
        );
    }

    #[test]
    fn one_recognized_effort_control_resolves() {
        let state = json!({"configOptions": [
            {"id":"reasoning_effort","currentValue":"high","options":[
                {"name":"High","value":"high"}
            ]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).effort,
            option("reasoning_effort", "high", Some("High"))
        );
    }

    #[test]
    fn two_recognized_effort_controls_stay_unresolved() {
        let state = json!({"configOptions": [
            {"id":"effort","currentValue":"high","options":[{"name":"High","value":"high"}]},
            {"id":"reasoning_effort","currentValue":"high","options":[{"name":"High","value":"high"}]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).effort,
            None
        );
    }

    #[test]
    fn a_duplicated_effort_control_id_stays_unresolved() {
        let state = json!({"configOptions": [
            {"id":"thought_level","currentValue":"high","options":[{"name":"High","value":"high"}]},
            {"id":"thought_level","currentValue":"high","options":[{"name":"High","value":"high"}]}
        ]});
        assert_eq!(
            resolve_startup_identity(&state, &BTreeMap::new()).effort,
            None
        );
    }

    #[test]
    fn an_unrecognized_control_id_never_resolves() {
        let state = json!({"configOptions": [
            {"id":"verbosity","currentValue":"high","options":[{"name":"High","value":"high"}]}
        ]});
        let startup = resolve_startup_identity(&state, &BTreeMap::new());
        assert_eq!(startup.effort, None);
        assert_eq!(startup.model, None);
        assert_eq!(startup.mode, None);
    }
}

#[cfg(test)]
mod selection_tests {
    use super::tests::{TurnRecorder, finish_wire, recording_agent};
    use super::*;

    fn named(id: &str, name: &str) -> Selection {
        Selection {
            id: id.to_owned(),
            pick: Pick::Name(name.to_owned()),
        }
    }

    fn valued(id: &str, value: &str) -> Selection {
        Selection {
            id: id.to_owned(),
            pick: Pick::Value(value.to_owned()),
        }
    }

    #[test]
    fn a_name_matches_only_names_and_a_value_only_values() {
        let state = json!({"configOptions": [{"id": "mode", "options": [
            {"name": "Read-only", "value": "read-only"},
            {"name": "Full", "value": "full"}
        ]}]});
        assert_eq!(
            advertised_selection(&state, &named("mode", "Read-only")).unwrap(),
            Matched {
                value: "read-only".to_owned(),
                name: Some("Read-only".to_owned()),
            }
        );
        assert_eq!(
            advertised_selection(&state, &valued("mode", "read-only"))
                .unwrap()
                .value,
            "read-only"
        );
        for pick in [named("mode", "read-only"), valued("mode", "Read-only")] {
            assert!(matches!(
                advertised_selection(&state, &pick),
                Err(AcpError::Protocol {
                    reason: "requested selection is unavailable"
                })
            ));
        }
    }

    #[test]
    fn grouped_and_flat_options_are_searched() {
        let state = json!({"configOptions": [{"id": "mode", "options": [
            {"group": "@meta", "options": [{"name": "Grouped", "value": "g"}]},
            {"name": "Flat", "value": "f"}
        ]}]});
        assert_eq!(
            advertised_selection(&state, &named("mode", "Grouped"))
                .unwrap()
                .value,
            "g"
        );
        assert_eq!(
            advertised_selection(&state, &named("mode", "Flat"))
                .unwrap()
                .value,
            "f"
        );
    }

    #[test]
    fn a_duplicate_control_is_refused() {
        let state = json!({"configOptions": [
            {"id": "mode", "options": [{"name": "A", "value": "a"}]},
            {"id": "mode", "options": [{"name": "B", "value": "b"}]}
        ]});
        assert!(matches!(
            advertised_selection(&state, &named("mode", "A")),
            Err(AcpError::Protocol {
                reason: "the control is advertised more than once"
            })
        ));
    }

    #[test]
    fn an_ambiguous_match_is_refused() {
        let state = json!({"configOptions": [{"id": "mode", "options": [
            {"name": "Same", "value": "one"},
            {"name": "Same", "value": "two"}
        ]}]});
        assert!(matches!(
            advertised_selection(&state, &named("mode", "Same")),
            Err(AcpError::Protocol {
                reason: "the selection is ambiguous"
            })
        ));
    }

    #[test]
    fn two_matches_are_ambiguous_even_when_one_value_is_empty() {
        let state = json!({"configOptions": [{"id": "mode", "options": [
            {"name": "Same", "value": "one"},
            {"name": "Same", "value": ""}
        ]}]});
        assert!(matches!(
            advertised_selection(&state, &named("mode", "Same")),
            Err(AcpError::Protocol {
                reason: "the selection is ambiguous"
            })
        ));
    }

    #[test]
    fn a_name_matching_a_group_and_its_child_selects_only_the_child() {
        let state = json!({"configOptions": [{"id": "model", "options": [
            {"name": "Gemini 3.8 Flash", "options": [
                {"name": "Gemini 3.8 Flash", "value": "gemini-3-8-flash"}
            ]}
        ]}]});
        assert_eq!(
            advertised_selection(&state, &named("model", "Gemini 3.8 Flash"))
                .unwrap()
                .value,
            "gemini-3-8-flash"
        );
    }

    #[test]
    fn a_name_across_two_groups_is_ambiguous() {
        let state = json!({"configOptions": [{"id": "model", "options": [
            {"group": "@meta", "options": [{"name": "Same", "value": "one"}]},
            {"group": "other", "options": [{"name": "Same", "value": "two"}]}
        ]}]});
        assert!(matches!(
            advertised_selection(&state, &named("model", "Same")),
            Err(AcpError::Protocol {
                reason: "the selection is ambiguous"
            })
        ));
    }

    #[test]
    fn an_empty_value_or_a_missing_control_is_unavailable() {
        let empty = json!({"configOptions": [{"id": "mode", "options": [
            {"name": "Empty", "value": ""}
        ]}]});
        assert!(matches!(
            advertised_selection(&empty, &named("mode", "Empty")),
            Err(AcpError::Protocol {
                reason: "requested selection is unavailable"
            })
        ));
        let missing = json!({"configOptions": [{"id": "model", "options": [
            {"name": "Other", "value": "other"}
        ]}]});
        assert!(matches!(
            advertised_selection(&missing, &named("mode", "Other")),
            Err(AcpError::Protocol {
                reason: "requested selection is unavailable"
            })
        ));
        assert!(matches!(
            advertised_selection(&json!({}), &named("mode", "Other")),
            Err(AcpError::Protocol {
                reason: "requested selection is unavailable"
            })
        ));
    }

    #[test]
    fn the_complete_bundle_must_stay_confirmed() {
        let state = json!({"configOptions": [
            {"id": "mode", "currentValue": "read-only"},
            {"id": "reasoning_effort", "currentValue": "low"}
        ]});
        let applied = [
            ("mode".to_owned(), json!("read-only")),
            ("reasoning_effort".to_owned(), json!("high")),
        ];
        assert!(!bundle_confirmed(&state, &applied));
        assert!(bundle_confirmed(&state, &applied[..1]));
    }

    #[test]
    fn a_duplicated_final_control_is_not_confirmed() {
        let applied = [("mode".to_owned(), json!("read-only"))];
        let one_matches = json!({"configOptions": [
            {"id": "mode", "currentValue": "read-only"},
            {"id": "mode", "currentValue": "full"}
        ]});
        assert!(!bundle_confirmed(&one_matches, &applied));
        let both_match = json!({"configOptions": [
            {"id": "mode", "currentValue": "read-only"},
            {"id": "mode", "currentValue": "read-only"}
        ]});
        assert!(!bundle_confirmed(&both_match, &applied));
        let single = json!({"configOptions": [{"id": "mode", "currentValue": "read-only"}]});
        assert!(bundle_confirmed(&single, &applied));
        let pair = [
            ("mode".to_owned(), json!("read-only")),
            ("reasoning_effort".to_owned(), json!("high")),
        ];
        let mixed = json!({"configOptions": [
            {"id": "mode", "currentValue": "read-only"},
            {"id": "reasoning_effort", "currentValue": "high"},
            {"id": "reasoning_effort", "currentValue": "low"}
        ]});
        assert!(!bundle_confirmed(&mixed, &pair));
    }

    #[test]
    fn cancelled_interrupts_blocked_pipe_write_under_200ms() {
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let agent = Agent::from_child(&mut child, Arc::new(|_| {})).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let trigger = Arc::clone(&cancelled);
        let killer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            trigger.store(true, Ordering::Release);
        });
        // Larger than typical 64 KiB Linux pipe buffer so write blocks on WouldBlock.
        let payload = vec![b'x'; 512 * 1024];
        let mut progress = WriteProgress::default();
        let started = Instant::now();
        let result = agent.write_frame(
            &payload,
            &mut progress,
            Instant::now() + Duration::from_secs(5),
            &|| cancelled.load(Ordering::Acquire),
            None,
            None,
        );
        let elapsed = started.elapsed();
        killer.join().unwrap();
        agent.close_input();
        let _ = child.kill();
        let _ = child.wait();
        assert!(matches!(result, Err(AcpError::Closed)), "got {result:?}");
        assert!(
            elapsed < Duration::from_millis(200),
            "blocked write took {elapsed:?} to cancel"
        );
    }

    #[test]
    fn unread_burst_before_close_reaches_eof() {
        use std::process::{Command, Stdio};
        use std::sync::mpsc;

        let dir = tempfile::tempdir().expect("marker tempdir");
        let marker = dir.path().join("ready");
        let (seen_tx, seen_rx) = mpsc::channel();
        let transfers: TransferSink = Arc::new(move |transfer: Transfer| {
            if transfer.direction == Direction::In && transfer.frames > 0 {
                let _ = seen_tx.send(());
            }
        });
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
i=0
while [ "$i" -lt 40 ]; do
  printf '%s\n' '{"jsonrpc":"2.0","method":"session/update"}'
  i=$((i + 1))
done
printf ready > "$1"
cat >/dev/null
"#,
            )
            .arg("sh")
            .arg(&marker)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn burst worker");
        let agent = Agent::from_child(&mut child, transfers).expect("agent over worker pipes");
        for _ in 0..17 {
            seen_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("reader reached the unread burst");
        }
        let limit = Instant::now() + Duration::from_secs(5);
        while !marker.exists() {
            assert!(Instant::now() < limit, "worker did not finish its burst");
            std::thread::sleep(Duration::from_millis(5));
        }
        agent.close_input();
        let ended = agent.wait_end(Duration::from_secs(2));
        let status = child.wait().expect("reap burst worker");
        assert!(
            ended,
            "wait_end stalled on the full queue after close_input"
        );
        assert!(status.success(), "worker did not exit on stdin EOF");
        let mut frames = 17u64;
        while seen_rx.try_recv().is_ok() {
            frames += 1;
        }
        assert_eq!(
            frames, 40,
            "discarded frames must keep inbound transfer records"
        );
    }

    #[test]
    fn oversized_output_while_closing_is_discarded_through_eof() {
        use std::process::{Command, Stdio};

        let size = MAX_LINE + 4096;
        let line = r#"{"jsonrpc":"2.0","method":"session/update"}"#;
        let inbound = Arc::new(Mutex::new(Vec::<Transfer>::new()));
        let transfers: TransferSink = Arc::new({
            let inbound = Arc::clone(&inbound);
            move |transfer: Transfer| {
                if transfer.direction == Direction::In {
                    inbound.lock().unwrap().push(transfer);
                }
            }
        });
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
cat >/dev/null
head -c "$1" /dev/zero | tr '\0' 'x'
printf '\n'
printf '%s\n' "$2"
"#,
            )
            .arg("sh")
            .arg(size.to_string())
            .arg(line)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn oversized output worker");
        let agent = Agent::from_child(&mut child, transfers).expect("agent over worker pipes");
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "reader must reach the worker's actual EOF"
        );
        match agent.shared.end_error() {
            AcpError::Closed => {}
            other => panic!("a discarded oversized line must not fail the reader: {other:?}"),
        }
        let status = child.wait().expect("reap oversized output worker");
        assert!(status.success(), "worker reaches its own exit");
        let entries = inbound.lock().unwrap();
        let bytes: u64 = entries.iter().map(|transfer| transfer.bytes).sum();
        let frames: u64 = entries.iter().map(|transfer| transfer.frames).sum();
        assert_eq!(
            frames, 2,
            "both complete lines count as frames: {entries:?}"
        );
        assert_eq!(
            bytes,
            size as u64 + 1 + line.len() as u64 + 1,
            "discarded bytes still account for both lines: {entries:?}"
        );
    }

    #[test]
    fn oversized_output_while_active_marks_the_reader_ended() {
        use std::process::{Command, Stdio};

        let size = MAX_LINE + 4096;
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(r#"head -c "$1" /dev/zero | tr '\0' 'x'; printf '\n'"#)
            .arg("sh")
            .arg(size.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn overflowing worker");
        let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
            .expect("agent over worker pipes");
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "reader ends on active overflow"
        );
        match agent.shared.end_error() {
            AcpError::Protocol { reason } => assert_eq!(reason, "a line exceeds 1 MiB"),
            other => panic!("expected an overflow protocol error, got {other:?}"),
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn large_request_drains_pre_request_notifications() {
        use std::process::{Command, Stdio};

        let pad = "x".repeat(8192);
        let params = json!({"blob": "y".repeat(256 * 1024)});
        let request_len = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "test/request",
            "params": params.clone(),
        })
        .to_string()
        .len()
            + 1;
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
pad=$ACP_TEST_PAD
i=0
while [ "$i" -lt 40 ]; do
  printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"session-a","update":{"sessionUpdate":"agent_message_chunk","content":{"text":"%s"}}}}\n' "$pad"
  i=$((i + 1))
done
head -c "$1" >/dev/null
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'
cat >/dev/null
"#,
            )
            .arg("sh")
            .arg(request_len.to_string())
            .env("ACP_TEST_PAD", &pad)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn notification burst worker");
        let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
            .expect("agent over worker pipes");
        let mut sink = PassSink;
        let result = agent
            .exchange(
                "test/request",
                params,
                &mut sink,
                Duration::from_secs(5),
                &|| false,
            )
            .expect("large request completes despite pre-request notifications");
        assert_eq!(result, json!({"ok": true}));
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "worker ends on stdin EOF"
        );
        assert!(child.wait().expect("reap burst worker").success());
    }

    #[test]
    fn null_error_is_absent_and_null_result_is_valid() {
        let received = Instant::now();
        let Some(Event::Response { id, result }) = parse_line(
            r#"{"jsonrpc":"2.0","id":11,"error":null,"result":{"ok":true}}"#,
            received,
        ) else {
            panic!("an error:null frame with a result is an ordinary response");
        };
        assert_eq!(id, 11);
        assert_eq!(result, Ok(json!({"ok": true})));

        let Some(Event::Response { id, result }) = parse_line(
            r#"{"jsonrpc":"2.0","id":12,"error":null,"result":null}"#,
            received,
        ) else {
            panic!("a result:null response is valid");
        };
        assert_eq!(id, 12);
        assert_eq!(result, Ok(Value::Null));

        let long = "m".repeat(MESSAGE_CUT + 25);
        let line = json!({
            "jsonrpc": "2.0",
            "id": 13,
            "error": {"code": -32001, "message": long},
        })
        .to_string();
        let Some(Event::Response { id, result }) = parse_line(&line, received) else {
            panic!("a valid RPC error keeps its code and message");
        };
        assert_eq!(id, 13);
        assert_eq!(result, Err((-32001, "m".repeat(MESSAGE_CUT))));

        let Some(Event::MalformedResponse { id }) =
            parse_line(r#"{"jsonrpc":"2.0","id":14,"error":null}"#, received)
        else {
            panic!("a null error without a result is malformed");
        };
        assert_eq!(id, 14);
    }

    #[test]
    fn malformed_error_fields_and_result_combinations_are_rejected() {
        let received = Instant::now();
        for (expected, line) in [
            (
                31,
                r#"{"jsonrpc":"2.0","id":31,"error":{"message":"missing code"}}"#,
            ),
            (
                32,
                r#"{"jsonrpc":"2.0","id":32,"error":{"code":"-32000","message":"string code"}}"#,
            ),
            (
                33,
                r#"{"jsonrpc":"2.0","id":33,"error":{"code":-32000.5,"message":"float code"}}"#,
            ),
            (34, r#"{"jsonrpc":"2.0","id":34,"error":{"code":-32000}}"#),
            (
                35,
                r#"{"jsonrpc":"2.0","id":35,"error":{"code":-32000,"message":7}}"#,
            ),
            (
                36,
                r#"{"jsonrpc":"2.0","id":36,"error":{"code":-32000,"message":"both"},"result":null}"#,
            ),
            (
                37,
                r#"{"jsonrpc":"2.0","id":37,"error":{"code":-32000,"message":"both"},"result":{"ok":true}}"#,
            ),
            (
                38,
                r#"{"jsonrpc":"2.0","id":38,"method":"session/update","result":null}"#,
            ),
            (
                39,
                r#"{"jsonrpc":"2.0","id":39,"method":"session/request_permission","error":{"code":-32000,"message":"mixed"}}"#,
            ),
            (
                40,
                r#"{"jsonrpc":"2.0","id":40,"method":"session/update","error":null,"result":{"ok":true}}"#,
            ),
        ] {
            let Some(Event::MalformedResponse { id }) = parse_line(line, received) else {
                panic!("a malformed RPC error must stay malformed: {line}");
            };
            assert_eq!(id, expected, "malformed response id: {line}");
        }
        let Some(Event::Response { id, result }) = parse_line(
            r#"{"jsonrpc":"2.0","id":41,"error":{"code":-32000,"message":"fine"}}"#,
            received,
        ) else {
            panic!("a fully formed RPC error keeps its code and message");
        };
        assert_eq!(id, 41);
        assert_eq!(result, Err((-32000, "fine".to_owned())));
        let Some(Event::Response { id, result }) = parse_line(
            r#"{"jsonrpc":"2.0","id":43,"error":null,"result":{"ok":true}}"#,
            received,
        ) else {
            panic!("a null error without a method still carries a response");
        };
        assert_eq!(id, 43);
        assert_eq!(result, Ok(json!({"ok": true})));
        let Some(Event::Request {
            id, method, params, ..
        }) = parse_line(
            r#"{"jsonrpc":"2.0","id":42,"method":"session/request_permission","params":{"sessionId":"session-a"}}"#,
            received,
        )
        else {
            panic!("a reverse request with a colliding numeric id stays a request");
        };
        assert_eq!(id, json!(42));
        assert_eq!(method, "session/request_permission");
        assert_eq!(params, json!({"sessionId": "session-a"}));
        assert!(
            parse_line(
                r#"{"jsonrpc":"2.0","id":null,"error":{"code":"bad","message":"bad"}}"#,
                received
            )
            .is_none(),
            "a null id cannot correlate a malformed error reply"
        );
    }

    #[test]
    fn a_null_id_method_frame_is_not_answered() {
        let received = Instant::now();
        let Some(event) = parse_line(
            r#"{"jsonrpc":"2.0","id":null,"method":"session/request_permission","params":{"sessionId":"session-a","toolCall":{"toolCallId":"call-1","title":"Run"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}}"#,
            received,
        ) else {
            panic!("an id:null method frame is parsed");
        };
        assert!(
            matches!(&event, Event::Notification { method, .. } if method == "session/request_permission"),
            "an id:null method frame must not become a request"
        );
        let (agent, _sender, child, _dir, wire) = recording_agent();
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        let handled = agent.serve(99, Instant::now(), event, &mut sink, deadline, &|| false);
        assert!(matches!(handled, Handled::Continue));
        let frames = finish_wire(&agent, child, &wire);
        assert!(
            frames.is_empty(),
            "an id:null request must never be answered on the wire"
        );
    }

    #[test]
    fn malformed_response_correlates_by_numeric_id_only() {
        let received = Instant::now();
        let Some(Event::MalformedResponse { id }) =
            parse_line(r#"{"jsonrpc":"2.0","id":21}"#, received)
        else {
            panic!("a structurally invalid response with a numeric id is retained");
        };
        assert_eq!(id, 21);
        assert!(
            parse_line(r#"{"jsonrpc":"2.0","id":21"#, received).is_none(),
            "invalid JSON bytes never imply a response id"
        );
        assert!(
            parse_line(r#"{"jsonrpc":"2.0","id":null}"#, received).is_none(),
            "a null id cannot correlate a response"
        );

        let (agent, _sender, child, _dir, wire) = recording_agent();
        let mut sink = TurnRecorder::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        let event =
            parse_line(r#"{"jsonrpc":"2.0","id":21}"#, received).expect("malformed response");
        let foreign = agent.serve(22, Instant::now(), event, &mut sink, deadline, &|| false);
        assert!(matches!(foreign, Handled::Continue));
        let event =
            parse_line(r#"{"jsonrpc":"2.0","id":21}"#, received).expect("malformed response");
        let matched = agent.serve(21, Instant::now(), event, &mut sink, deadline, &|| false);
        assert!(
            matches!(matched, Handled::Done(Err(AcpError::Protocol { .. }))),
            "the matching malformed response is a protocol error"
        );
        let frames = finish_wire(&agent, child, &wire);
        assert!(frames.is_empty());
    }

    #[test]
    fn exchange_fails_immediately_on_a_matching_malformed_response() {
        use std::process::{Command, Stdio};

        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
read line
printf '%s\n' '{"jsonrpc":"2.0","id":1}'
cat >/dev/null
"#,
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn malformed responder");
        let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
            .expect("agent over responder pipes");
        let mut sink = PassSink;
        let result = agent.exchange(
            "test/request",
            json!({}),
            &mut sink,
            Duration::from_secs(5),
            &|| false,
        );
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "worker ends on stdin EOF"
        );
        assert!(child.wait().expect("reap responder").success());
        match result {
            Err(AcpError::Protocol { .. }) => {}
            other => panic!("expected an immediate protocol error, got {other:?}"),
        }
    }

    #[test]
    fn exchange_ignores_a_foreign_malformed_response() {
        use std::process::{Command, Stdio};

        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
read line
printf '%s\n' '{"jsonrpc":"2.0","id":99}'
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'
cat >/dev/null
"#,
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn foreign responder");
        let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
            .expect("agent over responder pipes");
        let mut sink = PassSink;
        let result = agent.exchange(
            "test/request",
            json!({}),
            &mut sink,
            Duration::from_secs(5),
            &|| false,
        );
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "worker ends on stdin EOF"
        );
        assert!(child.wait().expect("reap responder").success());
        assert_eq!(
            result.expect("a foreign malformed response does not fail the matching request"),
            json!({"ok": true})
        );
    }

    #[test]
    fn exchange_rejects_matching_mixed_method_and_response_frames() {
        use std::process::{Command, Stdio};

        for frame in [
            r#"{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"session-a"},"result":null}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"session-a"},"error":{"code":-32000,"message":"mixed"}}"#,
        ] {
            let mut child = Command::new("/bin/sh")
                .arg("-c")
                .arg(
                    r#"
read line
printf '%s\n' "$1"
cat >/dev/null
"#,
                )
                .arg("sh")
                .arg(frame)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn mixed responder");
            let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
                .expect("agent over responder pipes");
            let mut sink = PassSink;
            let result = agent.exchange(
                "test/request",
                json!({}),
                &mut sink,
                Duration::from_secs(5),
                &|| false,
            );
            agent.close_input();
            assert!(
                agent.wait_end(Duration::from_secs(5)),
                "worker ends on stdin EOF"
            );
            assert!(child.wait().expect("reap mixed responder").success());
            match result {
                Err(AcpError::Protocol { reason }) => assert_eq!(reason, "malformed response"),
                other => panic!("expected a protocol error for {frame}, got {other:?}"),
            }
        }
    }

    #[test]
    fn exchange_keeps_a_colliding_reverse_request_and_null_error_response() {
        use std::process::{Command, Stdio};

        let dir = tempfile::tempdir().expect("reverse request tempdir");
        let wire = dir.path().join("wire.jsonl");
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
IFS= read -r line
printf '%s\n' "$line" > "$1"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"session-a","toolCall":{"toolCallId":"call-1","title":"Run"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}}'
printf '%s\n' '{"jsonrpc":"2.0","id":1,"error":null,"result":{"ok":true}}'
cat >> "$1"
"#,
            )
            .arg("sh")
            .arg(&wire)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn reverse requester");
        let agent = Agent::from_child(&mut child, crate::observe::discard_transfers())
            .expect("agent over requester pipes");
        agent.admit_turn("session-a", Instant::now());
        let mut sink = TurnRecorder::default();
        let result = agent.exchange(
            "test/request",
            json!({}),
            &mut sink,
            Duration::from_secs(5),
            &|| false,
        );
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "worker ends on stdin EOF"
        );
        assert!(child.wait().expect("reap requester").success());
        assert_eq!(
            result.expect("null-error response succeeds"),
            json!({"ok": true})
        );
        assert_eq!(sink.permissions.len(), 1);
        assert_eq!(sink.permissions[0].tool_call_id, "call-1");
        let frames: Vec<Value> = std::fs::read_to_string(&wire)
            .expect("read wire log")
            .lines()
            .map(|line| serde_json::from_str(line).expect("wire frame is JSON"))
            .collect();
        assert_eq!(frames.len(), 2, "request and permission reply: {frames:?}");
        assert_eq!(frames[0]["method"], "test/request");
        assert_eq!(frames[1]["id"], 1);
        assert_eq!(frames[1]["result"]["outcome"]["outcome"], "selected");
    }

    struct GateState {
        inbound: u64,
        outbound: u64,
        at_seventeen: bool,
        release_seventeen: bool,
        request_written: bool,
    }

    struct ReaderGates {
        state: Mutex<GateState>,
        signal: Condvar,
    }

    impl ReaderGates {
        fn new() -> Self {
            Self {
                state: Mutex::new(GateState {
                    inbound: 0,
                    outbound: 0,
                    at_seventeen: false,
                    release_seventeen: false,
                    request_written: false,
                }),
                signal: Condvar::new(),
            }
        }

        fn wait_for(&self, what: &str, ready: impl Fn(&GateState) -> bool) {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut state = lock(&self.state);
            while !ready(&state) {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "timed out waiting for {what}");
                state = wait_timeout(
                    &self.signal,
                    state,
                    remaining.min(Duration::from_millis(100)),
                );
            }
        }

        fn release_seventeen(&self) {
            lock(&self.state).release_seventeen = true;
            self.signal.notify_all();
        }

        fn observe(&self, transfer: &Transfer) {
            let mut state = lock(&self.state);
            match transfer.direction {
                Direction::In if transfer.frames > 0 => {
                    state.inbound += 1;
                    if state.inbound == 17 {
                        state.at_seventeen = true;
                        self.signal.notify_all();
                        let deadline = Instant::now() + Duration::from_secs(10);
                        while !state.release_seventeen {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            assert!(
                                !remaining.is_zero(),
                                "reader stalled at the seventeenth frame"
                            );
                            state = wait_timeout(
                                &self.signal,
                                state,
                                remaining.min(Duration::from_millis(100)),
                            );
                        }
                    }
                }
                Direction::Out if transfer.frames > 0 => {
                    state.outbound += 1;
                    if state.outbound == 17 {
                        state.request_written = true;
                        self.signal.notify_all();
                    }
                }
                _ => {}
            }
        }
    }

    #[test]
    fn buffered_permission_backlog_is_cancelled_and_a_fresh_permission_reaches_the_sink() {
        use std::process::{Command, Stdio};

        let dir = tempfile::tempdir().expect("permission burst tempdir");
        let marker = dir.path().join("ready");
        let wire = dir.path().join("wire.jsonl");
        let gates = Arc::new(ReaderGates::new());
        let transfers: TransferSink = Arc::new({
            let gates = Arc::clone(&gates);
            move |transfer: Transfer| gates.observe(&transfer)
        });
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(
                r#"
i=0
while [ "$i" -lt 20 ]; do
  printf '{"jsonrpc":"2.0","id":"s%s","method":"session/request_permission","params":{"sessionId":"session-a"}}\n' "$i"
  i=$((i + 1))
done
printf ready > "$1"
while IFS= read -r line; do
  printf '%s\n' "$line" >> "$2"
  case "$line" in
    *test/request*) break;;
  esac
done
printf '%s\n' '{"jsonrpc":"2.0","id":"fresh-1","method":"session/request_permission","params":{"sessionId":"session-a","toolCall":{"toolCallId":"fresh","title":"Fresh"}}}'
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'
cat >> "$2"
"#,
            )
            .arg("sh")
            .arg(&marker)
            .arg(&wire)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn permission burst worker");
        let limit = Instant::now() + Duration::from_secs(5);
        while !marker.exists() {
            assert!(
                Instant::now() < limit,
                "worker did not finish writing its burst"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        let agent = Agent::from_child(&mut child, transfers).expect("agent over worker pipes");
        gates.wait_for("the seventeenth permission frame", |state| {
            state.at_seventeen
        });
        agent.admit_turn("session-a", Instant::now());
        let agent = Arc::new(agent);
        let exchange_agent = Arc::clone(&agent);
        let exchange = std::thread::spawn(move || {
            let mut sink = TurnRecorder::default();
            let result = exchange_agent.exchange(
                "test/request",
                json!({}),
                &mut sink,
                Duration::from_secs(10),
                &|| false,
            );
            (result, sink)
        });
        gates.wait_for("the request frame write", |state| state.request_written);
        gates.release_seventeen();
        let (result, sink) = exchange.join().expect("exchange thread");
        agent.close_input();
        assert!(
            agent.wait_end(Duration::from_secs(5)),
            "worker ends on stdin EOF"
        );
        assert!(
            child
                .wait()
                .expect("reap permission burst worker")
                .success()
        );
        assert_eq!(
            result.expect("mixed exchange completes"),
            json!({"ok": true})
        );
        assert_eq!(
            sink.permissions.len(),
            1,
            "only the post-dispatch permission reaches the sink: {:?}",
            sink.permissions
        );
        assert_eq!(sink.permissions[0].tool_call_id, "fresh");
        let frames: Vec<Value> = std::fs::read_to_string(&wire)
            .expect("read wire log")
            .lines()
            .map(|line| serde_json::from_str(line).expect("wire frame is JSON"))
            .collect();
        let request = frames
            .iter()
            .find(|frame| frame["method"] == "test/request")
            .expect("request frame on the wire");
        assert_eq!(request["id"], 1);
        let stale: Vec<&Value> = frames
            .iter()
            .filter(|frame| frame["id"].as_str().is_some_and(|id| id.starts_with('s')))
            .collect();
        assert_eq!(
            stale.len(),
            20,
            "every stale permission is answered: {frames:?}"
        );
        for i in 0..20 {
            let id = format!("s{i}");
            let replies: Vec<&Value> = stale
                .iter()
                .copied()
                .filter(|frame| frame["id"] == id.as_str())
                .collect();
            assert_eq!(replies.len(), 1, "exactly one reply for {id}: {frames:?}");
            assert_eq!(
                replies[0]["result"]["outcome"]["outcome"], "cancelled",
                "stale permission must be cancelled: {}",
                replies[0]
            );
        }
        let fresh: Vec<&Value> = frames
            .iter()
            .filter(|frame| frame["id"] == "fresh-1")
            .collect();
        assert_eq!(fresh.len(), 1);
        assert_eq!(fresh[0]["result"]["outcome"]["outcome"], "selected");
    }
}
