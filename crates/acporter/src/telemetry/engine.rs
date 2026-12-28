//! Local detector executables: a versioned JSON-lines protocol over pipes,
//! bounded per-engine queues, validated findings and capped restarts.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, ErrorKind, Read};
use std::os::unix::io::{AsRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{RecvTimeoutError, SyncSender, channel};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Map, Value, json};
use session::registry::Detector;

use super::lock;

/// Frames queued per engine process; one slot stays reserved for heartbeat
/// frames.
const QUEUE_CAP: usize = 256;
/// Observation references retained for the current engine process.
const REF_CAP: usize = 1024;
/// Longest engine line; longer ones are skipped through their newline.
const FRAME_CAP: usize = 16384;
/// Evidence entries one finding may carry.
const EVIDENCE_CAP: usize = 16;
/// Findings one engine may return inside a rolling minute.
const FINDINGS_PER_MINUTE: usize = 60;
const FINDING_WINDOW: Duration = Duration::from_secs(60);
/// Validated findings waiting for the collector.
pub(crate) const FINDING_QUEUE: usize = 256;
const STDERR_TAIL: usize = 4096;
const LAST_ERROR_CAP: usize = 200;
const HANDSHAKE_WITHIN: Duration = Duration::from_secs(5);
const PING_EVERY: Duration = Duration::from_secs(5);
const PONG_WITHIN: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_millis(100);
/// Ready time after which the restart streak resets.
const STABLE_AFTER: Duration = Duration::from_secs(60);
const BACKOFF: [Duration; 6] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
    Duration::from_secs(16),
    Duration::from_secs(30),
];

/// A bounded frame queue feeding an engine's stdin. Publishes only lock and
/// push; the writer thread does the pipe writes.
struct FrameQueue {
    slots: Mutex<Slots>,
    ready: Condvar,
}

struct Slots {
    frames: VecDeque<Value>,
    closed: bool,
}

impl FrameQueue {
    fn new() -> Self {
        Self {
            slots: Mutex::new(Slots {
                frames: VecDeque::new(),
                closed: false,
            }),
            ready: Condvar::new(),
        }
    }

    /// Enqueues the frames all or nothing. Without `reserve` the final slot
    /// stays free for heartbeat frames. `false` means closed or no room.
    fn push(&self, frames: Vec<Value>, reserve: bool) -> bool {
        let mut slots = lock(&self.slots);
        let cap = QUEUE_CAP - usize::from(!reserve);
        if slots.closed || slots.frames.len() + frames.len() > cap {
            return false;
        }
        slots.frames.extend(frames);
        drop(slots);
        self.ready.notify_one();
        true
    }

    fn close(&self) {
        let mut slots = lock(&self.slots);
        slots.closed = true;
        drop(slots);
        self.ready.notify_all();
    }

    /// Pops one frame without waiting; `None` when the queue holds none.
    #[cfg(test)]
    fn try_pop(&self) -> Option<Value> {
        lock(&self.slots).frames.pop_front()
    }

    /// Pops the next frame; `None` once the queue closed and drained.
    fn recv(&self) -> Option<Value> {
        let mut slots = lock(&self.slots);
        loop {
            if let Some(frame) = slots.frames.pop_front() {
                return Some(frame);
            }
            if slots.closed {
                return None;
            }
            slots = self
                .ready
                .wait(slots)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// One validated finding an engine returned.
#[derive(Debug)]
pub(crate) struct EngineFinding {
    pub detector: String,
    pub rule: String,
    pub severity: &'static str,
    pub source: Option<String>,
    /// Workspace key of the cited observation.
    pub key: Option<String>,
    /// Catalog agent of the cited observation.
    pub agent: Option<String>,
    /// Controller of the cited observation.
    pub controller: Option<String>,
    /// Worker of the cited observation; never detector evidence.
    pub worker: Option<u64>,
    pub evidence: BTreeMap<String, i64>,
    pub at: SystemTime,
}

/// Every configured detector, started with the collector.
pub(crate) struct Engines {
    engines: Vec<Arc<Engine>>,
}

impl Engines {
    /// Starts one `telemetry-engine` thread per registration.
    pub(crate) fn start(configs: &[Detector], findings: SyncSender<EngineFinding>) -> Arc<Engines> {
        let engines: Vec<Arc<Engine>> = configs
            .iter()
            .map(|config| Engine::new(config, findings.clone()))
            .collect();
        for engine in &engines {
            let engine = Arc::clone(engine);
            thread::Builder::new()
                .name("telemetry-engine".into())
                .spawn(move || engine.supervise())
                .expect("the telemetry-engine thread spawns");
        }
        Arc::new(Engines { engines })
    }

    /// Offers one published observation to every engine, in sequence order.
    pub(crate) fn publish(&self, observation: &Value) {
        for engine in &self.engines {
            engine.publish(observation);
        }
    }

    /// The `engines` member of a snapshot, in config order.
    pub(crate) fn health(&self) -> Value {
        Value::Array(self.engines.iter().map(|engine| engine.health()).collect())
    }

    /// Stops the supervise loops so no engine respawns; test cleanup.
    #[cfg(test)]
    pub(crate) fn halt(&self) {
        for engine in &self.engines {
            engine.halted.store(true, Ordering::Relaxed);
        }
    }
}

/// The lifecycle phase one snapshot reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Phase {
    #[default]
    Starting,
    Ready,
    Backoff,
    Unsupported,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Backoff => "backoff",
            Self::Unsupported => "unsupported",
        }
    }
}

/// One delivered observation the current process may cite.
#[derive(Debug, Clone)]
struct Ref {
    key: Option<String>,
    source: Option<String>,
    agent: Option<String>,
    controller: Option<String>,
    worker: Option<u64>,
}

/// The live state of one configured engine.
#[derive(Default)]
struct EngineState {
    phase: Phase,
    restarts: u64,
    delivered: u64,
    dropped: u64,
    gaps: u64,
    findings: u64,
    rejected: u64,
    throttled: u64,
    last_error: Option<String>,
    /// Observations this engine has not received; survives restarts.
    pending_lost: u64,
    /// The last sequence the current process received; 0 when none.
    last_sent: u64,
    /// The current process's stdin queue.
    queue: Option<Arc<FrameQueue>>,
    /// Observations delivered to the current process.
    refs: BTreeMap<u64, Ref>,
    /// `(sequence, rule)` pairs already accepted from the current process.
    cited: BTreeSet<(u64, String)>,
    /// Acceptance times inside the last finding window.
    finding_times: VecDeque<Instant>,
    pending_pong: Option<(u64, Instant)>,
    last_ping: Option<Instant>,
    next_nonce: u64,
}

/// How a reader frame ends a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Spawn,
    Exited,
    Handshake,
    Heartbeat,
    Input,
    Unsupported,
}

/// The outcome of one accepted control frame a reader must forward.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameOutcome {
    None,
    Ready,
    Unsupported,
}

enum RunEvent {
    Ready,
    Ended,
    Unsupported,
}

struct Engine {
    name: String,
    argv: Vec<String>,
    state: Mutex<EngineState>,
    findings: SyncSender<EngineFinding>,
    /// Bumped whenever a run ends; frames of an older run are stale.
    epoch: AtomicU64,
    /// Stops the supervise loop; only tests set it.
    halted: AtomicBool,
}

impl Engine {
    fn new(config: &Detector, findings: SyncSender<EngineFinding>) -> Arc<Engine> {
        Arc::new(Self {
            name: config.name.clone(),
            argv: config.argv.clone(),
            state: Mutex::new(EngineState::default()),
            findings,
            epoch: AtomicU64::new(0),
            halted: AtomicBool::new(false),
        })
    }

    /// Accounts one published observation and hands it to the current
    /// process when it is ready. A run of losses becomes one gap frame
    /// enqueued together with the observation, or nothing.
    fn publish(&self, observation: &Value) {
        let mut state = lock(&self.state);
        if state.phase != Phase::Ready {
            state.dropped += 1;
            state.pending_lost += 1;
            return;
        }
        let Some(queue) = state.queue.clone() else {
            state.dropped += 1;
            state.pending_lost += 1;
            return;
        };
        let Some(seq) = observation["seq"].as_u64() else {
            state.dropped += 1;
            state.pending_lost += 1;
            return;
        };
        let mut frame = Map::new();
        frame.insert("type".into(), json!("observation"));
        if let Some(members) = observation.as_object() {
            frame.extend(
                members
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone())),
            );
        }
        let frame = Value::Object(frame);
        if state.pending_lost > 0 {
            let gap = json!({
                "type": "gap",
                "afterSeq": state.last_sent,
                "lost": state.pending_lost,
            });
            if !queue.push(vec![gap, frame], false) {
                state.dropped += 1;
                state.pending_lost += 1;
                return;
            }
            state.pending_lost = 0;
            state.gaps += 1;
        } else if !queue.push(vec![frame], false) {
            state.dropped += 1;
            state.pending_lost += 1;
            return;
        }
        state.delivered += 1;
        state.last_sent = seq;
    }

    /// Registers the reference an observation frame earns when its final
    /// byte entered the pipe: a sequence becomes citable only after its
    /// frame was fully written, never while queued, in flight or skipped.
    /// The epoch check shares the lock with the mutation it guards.
    fn register_delivery_locked(&self, state: &mut EngineState, epoch: u64, frame: &Value) {
        if frame["type"].as_str() != Some("observation") {
            return;
        }
        let Some(seq) = frame["seq"].as_u64() else {
            return;
        };
        if self.epoch.load(Ordering::Relaxed) != epoch {
            return;
        }
        state.refs.insert(
            seq,
            Ref {
                key: frame["workspace"].as_str().map(str::to_owned),
                source: frame["source"].as_str().map(str::to_owned),
                agent: frame["agent"].as_str().map(str::to_owned),
                controller: frame["controller"].as_str().map(str::to_owned),
                worker: frame["worker"].as_u64().filter(|&id| id > 0),
            },
        );
        while state.refs.len() > REF_CAP {
            let Some((expired, _)) = state.refs.pop_first() else {
                break;
            };
            while let Some(&(cited, _)) = state.cited.first() {
                if cited != expired {
                    break;
                }
                state.cited.pop_first();
            }
        }
    }

    /// Writes one serialized frame to the engine's stdin. The fd is
    /// nonblocking: chunks are pumped in `poll` waits that never hold the
    /// state lock, and only the final, completing write runs inside one
    /// short lock interval together with its reference registration. A
    /// reply therefore cannot be validated before the frame it read is
    /// fully in the pipe, and no lock spans a blocking write. A teardown
    /// bumps the epoch and so breaks a frame parked on a stalled pipe
    /// within one tick. `false` ends the writer.
    fn write_frame(&self, epoch: u64, fd: RawFd, frame: &Value, bytes: &[u8]) -> bool {
        let mut sent = 0usize;
        while sent < bytes.len() {
            if !self.wait_writable(epoch, fd) {
                return false;
            }
            // Everything but the final byte is pumped outside the lock, so
            // the completing write stays small enough to hold the lock.
            while sent + 1 < bytes.len() {
                match write_chunk(fd, &bytes[sent..bytes.len() - 1]) {
                    Some(0) => break,
                    Some(n) => sent += n,
                    None => return false,
                }
                if !self.delivery_alive(epoch) {
                    return false;
                }
            }
            if sent + 1 < bytes.len() {
                continue;
            }
            let mut state = lock(&self.state);
            if !self.delivery_alive(epoch) {
                return false;
            }
            match write_chunk(fd, &bytes[sent..]) {
                Some(n) if sent + n == bytes.len() => {
                    self.register_delivery_locked(&mut state, epoch, frame);
                    return true;
                }
                Some(_) => {}
                None => return false,
            }
        }
        true
    }

    /// Whether frames of this run may still be written: the run has not
    /// been torn down.
    fn delivery_alive(&self, epoch: u64) -> bool {
        self.epoch.load(Ordering::Relaxed) == epoch
    }

    /// Waits until the pipe takes writes or the run ends, without holding
    /// the state lock: a stalled pipe parks the frame here, ticks recheck
    /// the run first, and a teardown breaks the park within one tick.
    fn wait_writable(&self, epoch: u64, fd: RawFd) -> bool {
        loop {
            if !self.delivery_alive(epoch) {
                return false;
            }
            match poll_writable(fd) {
                None => {}
                Some(writable) => return writable,
            }
        }
    }

    /// The `engines` member of a snapshot for this engine.
    fn health(&self) -> Value {
        let state = lock(&self.state);
        json!({
            "name": self.name,
            "state": state.phase.as_str(),
            "restarts": state.restarts,
            "delivered": state.delivered,
            "dropped": state.dropped,
            "gaps": state.gaps,
            "findings": state.findings,
            "rejected": state.rejected,
            "throttled": state.throttled,
            "lastError": state.last_error,
        })
    }

    /// Runs the engine forever: one process at a time, capped backoff
    /// between failed runs, never restarting an unsupported version.
    fn supervise(self: Arc<Self>) {
        let mut streak = 0usize;
        while !self.halted.load(Ordering::Relaxed) {
            let (end, ready_for) = self.run_once();
            if end == End::Unsupported {
                return;
            }
            lock(&self.state).restarts += 1;
            if ready_for >= STABLE_AFTER {
                streak = 0;
            }
            if self.halted.load(Ordering::Relaxed) {
                return;
            }
            thread::sleep(backoff(streak));
            streak += 1;
        }
    }

    /// One engine process: spawn, handshake, heartbeat pump and teardown.
    /// Answers the run's end and how long the process had been ready.
    fn run_once(self: &Arc<Self>) -> (End, Duration) {
        let mut command = Command::new(&self.argv[0]);
        command
            .args(&self.argv[1..])
            .env_clear()
            .current_dir("/")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        let daemon_pid = std::process::id() as libc::pid_t;
        // SAFETY: the closure runs in the forked child before exec. It asks
        // the kernel for a fatal parent-death signal and verifies the parent
        // is still this daemon, so an orphan never kills an unrelated new
        // daemon that reused the pid. A failed prctl aborts the spawn: an
        // engine that could outlive the daemon must not start.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != daemon_pid {
                    libc::_exit(1);
                }
                Ok(())
            });
        }
        session::manager::restore_daemon_control_signals(&mut command);
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                let mut state = lock(&self.state);
                state.phase = Phase::Backoff;
                state.last_error = Some(cap(format!("cannot start: {error}")));
                return (End::Spawn, Duration::ZERO);
            }
        };
        let epoch = self.epoch.load(Ordering::Relaxed);
        let queue = Arc::new(FrameQueue::new());
        let (events, event_rx) = channel::<RunEvent>();
        {
            let mut state = lock(&self.state);
            state.phase = Phase::Starting;
            state.queue = Some(Arc::clone(&queue));
            state.pending_pong = None;
            state.last_ping = None;
            state.next_nonce = 0;
            state.refs.clear();
            state.cited.clear();
            queue.push(vec![json!({ "type": "hello", "version": 1 })], false);
        }
        let stderr = child.stderr.take().expect("the engine stderr is piped");
        let stdout = child.stdout.take().expect("the engine stdout is piped");
        let stdin = child.stdin.take().expect("the engine stdin is piped");
        let ring: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let stderr_ring = Arc::clone(&ring);
        let stderr_thread = thread::spawn(move || {
            let mut stderr = stderr;
            let mut chunk = [0u8; 2048];
            loop {
                match stderr.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => {
                        let mut tail = lock(&*stderr_ring);
                        tail.extend_from_slice(&chunk[..read]);
                        if tail.len() > STDERR_TAIL {
                            let excess = tail.len() - STDERR_TAIL;
                            tail.drain(..excess);
                        }
                    }
                }
            }
        });
        {
            let engine = Arc::clone(self);
            let events = events.clone();
            thread::spawn(move || {
                let mut stdout = BufReader::new(stdout);
                pump(&mut stdout, &mut |line: Option<&[u8]>| {
                    let outcome = match line {
                        Some(line) => engine.frame(epoch, &String::from_utf8_lossy(line)),
                        None => {
                            engine.reject(epoch, "oversized frame");
                            FrameOutcome::None
                        }
                    };
                    match outcome {
                        FrameOutcome::Ready => {
                            let _ = events.send(RunEvent::Ready);
                        }
                        FrameOutcome::Unsupported => {
                            let _ = events.send(RunEvent::Unsupported);
                        }
                        FrameOutcome::None => {}
                    }
                });
                let _ = events.send(RunEvent::Ended);
            });
        }
        {
            let engine = Arc::clone(self);
            let queue = Arc::clone(&queue);
            thread::spawn(move || {
                let fd = stdin.as_raw_fd();
                if !set_nonblocking(fd) {
                    return;
                }
                while let Some(frame) = queue.recv() {
                    let mut line = frame.to_string();
                    line.push('\n');
                    if !engine.write_frame(epoch, fd, &frame, line.as_bytes()) {
                        break;
                    }
                }
            });
        }
        drop(events);
        let spawned = Instant::now();
        let mut ready_at: Option<Instant> = None;
        let mut end = End::Exited;
        let mut cause: Option<String> = None;
        loop {
            match event_rx.recv_timeout(TICK) {
                Ok(RunEvent::Ready) => {
                    ready_at = Some(Instant::now());
                    lock(&self.state).last_ping = Some(Instant::now());
                }
                Ok(RunEvent::Unsupported) => {
                    end = End::Unsupported;
                    break;
                }
                Ok(RunEvent::Ended) => break,
                Err(RecvTimeoutError::Disconnected) => {
                    end = End::Input;
                    cause = Some("closed its input".to_owned());
                    break;
                }
                Err(RecvTimeoutError::Timeout) => {
                    // The exit is observed through the pipes, never reaped
                    // here: the group kill below needs the child's pid
                    // unrecycled, and only the final `child.wait()` reaps.
                    if ready_at.is_none() {
                        if spawned.elapsed() >= HANDSHAKE_WITHIN {
                            end = End::Handshake;
                            cause = Some(format!(
                                "no ready reply within {} seconds",
                                HANDSHAKE_WITHIN.as_secs()
                            ));
                            break;
                        }
                        continue;
                    }
                    let now = Instant::now();
                    let mut state = lock(&self.state);
                    if let Some((_, since)) = state.pending_pong
                        && now.duration_since(since) >= PONG_WITHIN
                    {
                        end = End::Heartbeat;
                        cause = Some("stopped answering the heartbeat".to_owned());
                        break;
                    }
                    if state.pending_pong.is_none()
                        && state
                            .last_ping
                            .is_some_and(|at| now.duration_since(at) >= PING_EVERY)
                    {
                        state.next_nonce += 1;
                        let nonce = state.next_nonce;
                        let ping = json!({ "type": "ping", "nonce": nonce });
                        if queue.push(vec![ping], true) {
                            let now = Instant::now();
                            state.pending_pong = Some((nonce, now));
                            state.last_ping = Some(now);
                        }
                    }
                }
            }
        }
        // Stale frames of this run must not write into the next one.
        {
            let mut state = lock(&self.state);
            self.epoch.fetch_add(1, Ordering::Relaxed);
            state.phase = if end == End::Unsupported {
                Phase::Unsupported
            } else {
                Phase::Backoff
            };
            state.queue = None;
            state.pending_pong = None;
        }
        queue.close();
        // Kill the whole group before reaping its leader, so a recycled pid
        // is never mistaken for the engine.
        // SAFETY: the pid belongs to the engine child this run spawned.
        unsafe {
            libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
        }
        let status = child.wait().ok();
        let _ = stderr_thread.join();
        let tail = printable_tail(&lock(&*ring));
        if end != End::Unsupported {
            let mut text = cause.unwrap_or_else(|| {
                status
                    .map(|status| format!("exited {status}"))
                    .unwrap_or_else(|| "exited".to_owned())
            });
            if !tail.is_empty() {
                text.push_str(": ");
                text.push_str(&tail);
            }
            lock(&self.state).last_error = Some(cap(text));
        }
        (end, ready_at.map_or(Duration::ZERO, |at| at.elapsed()))
    }

    /// Handles one complete engine line under the state lock. A line of a
    /// finished run is dropped: the epoch check shares the lock with the
    /// mutations it guards.
    fn frame(&self, epoch: u64, line: &str) -> FrameOutcome {
        let mut state = lock(&self.state);
        if self.epoch.load(Ordering::Relaxed) != epoch {
            return FrameOutcome::None;
        }
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            Self::reject_locked(&mut state, "unknown frame type");
            return FrameOutcome::None;
        };
        let Some(map) = value.as_object() else {
            Self::reject_locked(&mut state, "unknown frame type");
            return FrameOutcome::None;
        };
        match map.get("type").and_then(Value::as_str) {
            Some("ready") => return self.accept_ready(&mut state, map),
            Some("pong") => {
                let pending = state.pending_pong.as_ref().map(|(nonce, _)| *nonce);
                if let Some(nonce) = pending
                    && map.len() == 2
                    && map["nonce"].as_u64() == Some(nonce)
                {
                    state.pending_pong = None;
                } else {
                    Self::reject_locked(&mut state, "invalid pong");
                }
            }
            Some("finding") => match self.accept(&mut state, map) {
                Ok(()) => {}
                Err("throttled") => state.throttled += 1,
                Err(reason) => Self::reject_locked(&mut state, reason),
            },
            _ => Self::reject_locked(&mut state, "unknown frame type"),
        }
        FrameOutcome::None
    }

    /// Accepts a `ready` frame of a fresh process.
    fn accept_ready(&self, state: &mut EngineState, map: &Map<String, Value>) -> FrameOutcome {
        if state.phase != Phase::Starting || map.len() != 2 || !map.contains_key("version") {
            Self::reject_locked(state, "unexpected ready");
            return FrameOutcome::None;
        }
        match map["version"].as_i64() {
            Some(1) => {
                state.phase = Phase::Ready;
                state.refs.clear();
                state.cited.clear();
                state.finding_times.clear();
                FrameOutcome::Ready
            }
            Some(other) => {
                state.phase = Phase::Unsupported;
                state.last_error = Some(cap(format!("unsupported version {other}")));
                FrameOutcome::Unsupported
            }
            None => {
                state.phase = Phase::Unsupported;
                state.last_error = Some("unsupported version".to_owned());
                FrameOutcome::Unsupported
            }
        }
    }

    /// Validates one `finding` frame against the references of the current
    /// process; `Err("throttled")` is a rate limit, not a rejection.
    fn accept(
        &self,
        state: &mut EngineState,
        frame: &Map<String, Value>,
    ) -> Result<(), &'static str> {
        const KEYS: [&str; 5] = ["type", "seq", "rule", "severity", "evidence"];
        if frame.len() != KEYS.len() || KEYS.iter().any(|key| !frame.contains_key(*key)) {
            return Err("invalid finding");
        }
        let Value::String(rule) = &frame["rule"] else {
            return Err("invalid rule");
        };
        if !valid_rule(rule) {
            return Err("invalid rule");
        }
        let severity = match frame["severity"].as_str() {
            Some("info") => "info",
            Some("warning") => "warning",
            Some("critical") => "critical",
            _ => return Err("invalid severity"),
        };
        let Value::Object(evidence_in) = &frame["evidence"] else {
            return Err("invalid evidence");
        };
        if evidence_in.len() > EVIDENCE_CAP {
            return Err("invalid evidence");
        }
        let mut evidence = BTreeMap::new();
        for (key, value) in evidence_in {
            if !valid_evidence_key(key) {
                return Err("invalid evidence");
            }
            let Some(number) = value.as_i64() else {
                return Err("invalid evidence");
            };
            evidence.insert(key.clone(), number);
        }
        let Some(seq) = frame["seq"].as_u64() else {
            return Err("invalid finding");
        };
        let Some(known) = state.refs.get(&seq) else {
            return Err("unobserved sequence");
        };
        if state.cited.contains(&(seq, rule.clone())) {
            return Err("duplicate finding");
        }
        let now = Instant::now();
        state
            .finding_times
            .retain(|at| now.duration_since(*at) <= FINDING_WINDOW);
        if state.finding_times.len() >= FINDINGS_PER_MINUTE {
            return Err("throttled");
        }
        state.finding_times.push_back(now);
        state.cited.insert((seq, rule.clone()));
        let finding = EngineFinding {
            detector: self.name.clone(),
            rule: rule.clone(),
            severity,
            source: known.source.clone(),
            key: known.key.clone(),
            agent: known.agent.clone(),
            controller: known.controller.clone(),
            worker: known.worker,
            evidence,
            at: SystemTime::now(),
        };
        state.findings += 1;
        if self.findings.try_send(finding).is_err() {
            state.throttled += 1;
        }
        Ok(())
    }

    /// Records one rejection reason for the current run only.
    fn reject(&self, epoch: u64, reason: &'static str) {
        let mut state = lock(&self.state);
        if self.epoch.load(Ordering::Relaxed) != epoch {
            return;
        }
        Self::reject_locked(&mut state, reason);
    }

    fn reject_locked(state: &mut EngineState, reason: &'static str) {
        state.rejected += 1;
        state.last_error = Some(cap(reason.to_owned()));
    }
}

/// Puts a descriptor into nonblocking mode, so writes wait in `poll`
/// outside the state lock instead of inside a blocking syscall.
fn set_nonblocking(fd: RawFd) -> bool {
    // SAFETY: `fd` is the engine stdin pipe owned by the calling writer
    // thread; the calls touch only that descriptor's status flags.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 {
            return false;
        }
        libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0
    }
}

/// Waits up to one tick for the pipe to take writes: `Some(true)` when it
/// is writable or gone (the next write reports which), `Some(false)` when
/// the poll itself failed, `None` when the tick passed without readiness,
/// so the caller can recheck the run and wait again.
fn poll_writable(fd: RawFd) -> Option<bool> {
    let mut fds = [libc::pollfd {
        fd,
        events: libc::POLLOUT,
        revents: 0,
    }];
    // SAFETY: `fd` is the engine stdin pipe owned by the calling writer
    // thread; `poll` only waits on its readiness.
    let ready = unsafe { libc::poll(fds.as_mut_ptr(), 1, TICK.as_millis() as i32) };
    if ready < 0 {
        let interrupted = std::io::Error::last_os_error().kind() == ErrorKind::Interrupted;
        return Some(!interrupted);
    }
    if ready == 0 {
        return None;
    }
    Some(fds[0].revents & (libc::POLLOUT | libc::POLLERR | libc::POLLHUP) != 0)
}

/// One nonblocking write of as many bytes as the pipe takes; `Some(0)`
/// when it is full right now, `None` when the pipe failed.
fn write_chunk(fd: RawFd, bytes: &[u8]) -> Option<usize> {
    loop {
        // SAFETY: `fd` is the engine stdin pipe owned by the calling
        // writer thread and `bytes` outlives the call; the write only
        // appends to that pipe.
        let written = unsafe { libc::write(fd, bytes.as_ptr().cast(), bytes.len()) };
        if written >= 0 {
            return Some(written as usize);
        }
        let kind = std::io::Error::last_os_error().kind();
        if kind == ErrorKind::Interrupted {
            continue;
        }
        return if kind == ErrorKind::WouldBlock {
            Some(0)
        } else {
            None
        };
    }
}

/// The wait before the next start of a streak-th engine run.
fn backoff(streak: usize) -> Duration {
    BACKOFF[streak.min(BACKOFF.len() - 1)]
}

/// `lastError` holds at most `LAST_ERROR_CAP` characters.
fn cap(text: String) -> String {
    text.chars().take(LAST_ERROR_CAP).collect()
}

/// `rule`: 1 to 64 characters of `[a-z][a-z0-9_]*`.
fn valid_rule(rule: &str) -> bool {
    let mut chars = rule.chars();
    match chars.next() {
        Some(first) if first.is_ascii_lowercase() => {}
        _ => return false,
    }
    rule.len() <= 64
        && chars.all(|rest| rest.is_ascii_lowercase() || rest.is_ascii_digit() || rest == '_')
}

/// Evidence keys: 1 to 32 characters of `[A-Za-z][A-Za-z0-9_]*`.
fn valid_evidence_key(key: &str) -> bool {
    let mut chars = key.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() => {}
        _ => return false,
    }
    key.len() <= 32 && chars.all(|rest| rest.is_ascii_alphanumeric() || rest == '_')
}

/// The stderr ring as printable text: control bytes become spaces and
/// newlines become separators.
fn printable_tail(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw);
    let mut printable = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\n' => printable.push_str(" | "),
            _ if character.is_control() => printable.push(' '),
            _ => printable.push(character),
        }
    }
    printable.trim().to_owned()
}

/// Splits an engine's stdout into lines without the newline. A line longer
/// than `FRAME_CAP` is skipped through its newline and reported once as
/// `None`; end of file flushes a trailing partial line.
fn pump(input: &mut impl BufRead, sink: &mut dyn FnMut(Option<&[u8]>)) {
    let mut line: Vec<u8> = Vec::new();
    let mut oversized = false;
    loop {
        let chunk = match input.fill_buf() {
            Ok([]) => break,
            Ok(chunk) => chunk,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        let consumed;
        if oversized {
            match chunk.iter().position(|&byte| byte == b'\n') {
                Some(at) => {
                    consumed = at + 1;
                    oversized = false;
                    sink(None);
                }
                None => consumed = chunk.len(),
            }
        } else {
            match chunk.iter().position(|&byte| byte == b'\n') {
                Some(at) => {
                    line.extend_from_slice(&chunk[..at]);
                    consumed = at + 1;
                    if line.len() > FRAME_CAP {
                        sink(None);
                    } else {
                        sink(Some(&line));
                    }
                    line.clear();
                }
                None => {
                    line.extend_from_slice(chunk);
                    consumed = chunk.len();
                    if line.len() > FRAME_CAP {
                        oversized = true;
                        line.clear();
                    }
                }
            }
        }
        input.consume(consumed);
    }
    if oversized || line.len() > FRAME_CAP {
        sink(None);
    } else if !line.is_empty() {
        sink(Some(&line));
    }
}

#[cfg(test)]
mod tests {
    use super::super::observation_base;
    use super::*;
    use std::sync::mpsc::{Receiver, channel, sync_channel};

    fn engine_with_findings() -> (Arc<Engine>, Receiver<EngineFinding>) {
        let detector = Detector {
            name: "watch".to_owned(),
            argv: vec!["/bin/x".to_owned()],
        };
        let (findings, collected) = sync_channel(4);
        (Engine::new(&detector, findings), collected)
    }

    fn observation(seq: u64, key: Option<&str>) -> Value {
        let mut value = observation_base(
            "tool_call",
            key,
            Some("peer"),
            Some(1),
            Some("reviewer"),
            Some("omp"),
            1,
        );
        value["seq"] = json!(seq);
        value
    }

    /// Readies a fresh process: a new queue and empty references.
    fn ready(engine: &Engine) -> Arc<FrameQueue> {
        let mut state = lock(&engine.state);
        state.phase = Phase::Ready;
        state.queue = Some(Arc::new(FrameQueue::new()));
        state.refs.clear();
        state.cited.clear();
        state
            .queue
            .as_ref()
            .map(Arc::clone)
            .expect("the queue is set")
    }

    /// Publishes one observation as the collector would, then hands every
    /// queued frame to the pipe like the writer thread: registers and
    /// drains, so the next publish fits.
    fn deliver(engine: &Engine, seq: u64, key: Option<&str>) {
        engine.publish(&observation(seq, key));
        let epoch = engine.epoch.load(Ordering::Relaxed);
        let queue = lock(&engine.state).queue.clone();
        if let Some(queue) = queue {
            let mut state = lock(&engine.state);
            while let Some(frame) = queue.try_pop() {
                engine.register_delivery_locked(&mut state, epoch, &frame);
            }
        }
    }

    fn frame_map(line: &str) -> Map<String, Value> {
        serde_json::from_str::<Value>(line)
            .expect("the frame parses")
            .as_object()
            .cloned()
            .expect("the frame is an object")
    }

    fn finding_line(seq: u64, rule: &str) -> String {
        format!(
            r#"{{"type":"finding","seq":{seq},"rule":"{rule}","severity":"info","evidence":{{}}}}"#
        )
    }

    #[test]
    fn backoff_grows_then_caps() {
        assert_eq!(backoff(0), Duration::from_secs(1));
        assert_eq!(backoff(1), Duration::from_secs(2));
        assert_eq!(backoff(2), Duration::from_secs(4));
        assert_eq!(backoff(3), Duration::from_secs(8));
        assert_eq!(backoff(4), Duration::from_secs(16));
        assert_eq!(backoff(5), Duration::from_secs(30));
        assert_eq!(backoff(6), Duration::from_secs(30));
        assert_eq!(backoff(7), Duration::from_secs(30));
    }

    #[test]
    fn finding_frames_are_validated() {
        let (engine, collected) = engine_with_findings();
        ready(&engine);
        deliver(&engine, 1, Some("ws"));
        let epoch = engine.epoch.load(Ordering::Relaxed);
        let cases: &[(&str, &str)] = &[
            (
                r#"{"type":"finding","seq":9,"rule":"x","severity":"info","evidence":{}}"#,
                "unobserved sequence",
            ),
            (
                r#"{"type":"finding","seq":"1","rule":"x","severity":"info","evidence":{}}"#,
                "invalid finding",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{},"extra":0}"#,
                "invalid finding",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{},"agent":"other"}"#,
                "invalid finding",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{},"controller":"droid"}"#,
                "invalid finding",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"Bad Rule","severity":"info","evidence":{}}"#,
                "invalid rule",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"fatal","evidence":{}}"#,
                "invalid severity",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{"a":1.5}}"#,
                "invalid evidence",
            ),
            (
                r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{"9x":1}}"#,
                "invalid evidence",
            ),
            ("not json", "unknown frame type"),
            (r#"{"type":"spawn"}"#, "unknown frame type"),
            (
                r#"{"op":"spawn","cwd":"/","source":"peer","prompt":"x"}"#,
                "unknown frame type",
            ),
        ];
        for (line, reason) in cases {
            engine.frame(epoch, line);
            let state = lock(&engine.state);
            assert_eq!(state.last_error.as_deref(), Some(*reason), "{line}");
        }
        let valid = r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{"a":1}}"#;
        engine.frame(epoch, valid);
        assert_eq!(lock(&engine.state).findings, 1);
        engine.frame(epoch, valid);
        let state = lock(&engine.state);
        assert_eq!(state.last_error.as_deref(), Some("duplicate finding"));
        assert_eq!(state.findings, 1);
        drop(state);
        let finding = collected
            .recv_timeout(Duration::from_secs(1))
            .expect("the finding arrives");
        assert_eq!(finding.detector, "watch");
        assert_eq!(finding.rule, "x");
        assert_eq!(finding.severity, "info");
        assert_eq!(finding.key.as_deref(), Some("ws"));
        assert_eq!(finding.source.as_deref(), Some("peer"));
        assert_eq!(finding.agent.as_deref(), Some("reviewer"));
        assert_eq!(finding.controller.as_deref(), Some("omp"));
        assert_eq!(finding.evidence["a"], 1);
        assert_eq!(
            finding.worker,
            Some(1),
            "the cited observation's worker follows the finding"
        );
    }

    #[test]
    fn references_capture_the_observed_worker_id_only() {
        let (engine, _collected) = engine_with_findings();
        ready(&engine);
        deliver(&engine, 1, None);
        assert_eq!(
            lock(&engine.state)
                .refs
                .get(&1)
                .expect("the delivered reference")
                .worker,
            Some(1)
        );
        for (seq, worker) in [(2u64, Value::Null), (3u64, json!(0))] {
            let mut bare = observation(seq, None);
            bare["worker"] = worker;
            engine.publish(&bare);
            let epoch = engine.epoch.load(Ordering::Relaxed);
            let queue = lock(&engine.state).queue.clone().expect("the queue is set");
            let mut state = lock(&engine.state);
            while let Some(frame) = queue.try_pop() {
                engine.register_delivery_locked(&mut state, epoch, &frame);
            }
            assert_eq!(
                state
                    .refs
                    .get(&seq)
                    .expect("the delivered reference")
                    .worker,
                None,
                "only a positive observed worker id attributes: seq {seq}"
            );
        }
    }

    #[test]
    fn a_queued_or_skipped_sequence_is_never_citable() {
        let (engine, collected) = engine_with_findings();
        ready(&engine);
        deliver(&engine, 1, Some("ws"));
        let epoch = engine.epoch.load(Ordering::Relaxed);
        for seq in 2..=QUEUE_CAP as u64 {
            engine.publish(&observation(seq, Some("ws")));
        }
        engine.publish(&observation(QUEUE_CAP as u64 + 1, Some("ws")));
        {
            let state = lock(&engine.state);
            assert_eq!(state.dropped, 1);
            assert_eq!(state.delivered, QUEUE_CAP as u64);
        }
        engine.frame(epoch, &finding_line(QUEUE_CAP as u64 / 2, "guess"));
        assert_eq!(
            lock(&engine.state).last_error.as_deref(),
            Some("unobserved sequence"),
            "a queued sequence is not citable"
        );
        engine.frame(epoch, &finding_line(QUEUE_CAP as u64 + 1, "guess"));
        assert_eq!(
            lock(&engine.state).last_error.as_deref(),
            Some("unobserved sequence"),
            "a skipped sequence is not citable"
        );
        engine.frame(epoch, &finding_line(1, "saw_delivered"));
        assert_eq!(lock(&engine.state).findings, 1);
        let queue = lock(&engine.state)
            .queue
            .clone()
            .expect("the engine is ready");
        {
            let mut state = lock(&engine.state);
            while let Some(frame) = queue.try_pop() {
                engine.register_delivery_locked(&mut state, epoch, &frame);
            }
        }
        engine.frame(epoch, &finding_line(QUEUE_CAP as u64 / 2, "saw_queued"));
        assert_eq!(lock(&engine.state).findings, 2);
        let delivered_finding = collected
            .recv_timeout(Duration::from_secs(1))
            .expect("the delivered finding arrives");
        assert_eq!(delivered_finding.rule, "saw_delivered");
        let queued_finding = collected
            .recv_timeout(Duration::from_secs(1))
            .expect("the queued finding arrives");
        assert_eq!(queued_finding.rule, "saw_queued");
        assert_eq!(queued_finding.key.as_deref(), Some("ws"));
        engine.frame(epoch, &finding_line(QUEUE_CAP as u64 + 1, "saw_skipped"));
        assert_eq!(
            lock(&engine.state).last_error.as_deref(),
            Some("unobserved sequence"),
            "the skipped sequence stays uncitable"
        );
    }

    #[test]
    fn references_expire_with_the_process() {
        let (engine, collected) = engine_with_findings();
        ready(&engine);
        for seq in 1..=REF_CAP as u64 + 1 {
            deliver(&engine, seq, None);
        }
        {
            let mut state = lock(&engine.state);
            assert_eq!(
                engine.accept(&mut state, &frame_map(&finding_line(1, "x"))),
                Err("unobserved sequence")
            );
            assert_eq!(
                engine.accept(
                    &mut state,
                    &frame_map(&finding_line(REF_CAP as u64 + 1, "x"))
                ),
                Ok(())
            );
        }
        let _ = collected.try_recv();
        ready(&engine);
        let mut state = lock(&engine.state);
        assert_eq!(
            engine.accept(
                &mut state,
                &frame_map(&finding_line(REF_CAP as u64 + 1, "x"))
            ),
            Err("unobserved sequence")
        );
    }

    #[test]
    fn finding_rate_is_bounded() {
        let (engine, _collected) = engine_with_findings();
        ready(&engine);
        for seq in 1..=FINDINGS_PER_MINUTE as u64 {
            deliver(&engine, seq, None);
        }
        let mut state = lock(&engine.state);
        for seq in 1..=FINDINGS_PER_MINUTE as u64 {
            assert_eq!(
                engine.accept(&mut state, &frame_map(&finding_line(seq, "x"))),
                Ok(()),
                "finding {seq}"
            );
        }
        assert_eq!(state.findings, FINDINGS_PER_MINUTE as u64);
        assert_eq!(state.rejected, 0);
        assert_eq!(
            engine.accept(&mut state, &frame_map(&finding_line(1, "y"))),
            Err("throttled")
        );
        assert_eq!(state.rejected, 0);
    }

    #[test]
    fn publish_counts_and_gaps() {
        let (engine, _collected) = engine_with_findings();
        engine.publish(&observation(1, None));
        engine.publish(&observation(2, None));
        {
            let state = lock(&engine.state);
            assert_eq!(state.dropped, 2);
            assert_eq!(state.delivered, 0);
            assert_eq!(state.pending_lost, 2);
        }
        let queue = ready(&engine);
        engine.publish(&observation(1, Some("ws")));
        {
            let state = lock(&engine.state);
            assert_eq!(state.delivered, 1);
            assert_eq!(state.gaps, 1);
            assert_eq!(state.pending_lost, 0);
        }
        assert_eq!(
            queue.recv().expect("the gap arrives"),
            json!({ "type": "gap", "afterSeq": 0, "lost": 2 })
        );
        assert_eq!(
            queue.recv().expect("the observation arrives")["seq"],
            json!(1)
        );
        for seq in 2..=QUEUE_CAP as u64 {
            engine.publish(&observation(seq, None));
        }
        assert_eq!(lock(&engine.state).delivered, QUEUE_CAP as u64);
        engine.publish(&observation(QUEUE_CAP as u64 + 1, None));
        assert_eq!(lock(&engine.state).dropped, 3);
        while queue.try_pop().is_some() {}
        engine.publish(&observation(QUEUE_CAP as u64 + 2, None));
        let gap = queue.recv().expect("the second gap arrives");
        assert_eq!(gap, json!({ "type": "gap", "afterSeq": 256, "lost": 1 }));
        assert_eq!(
            queue.recv().expect("the last observation arrives")["seq"],
            json!(258)
        );
        let state = lock(&engine.state);
        assert_eq!(state.delivered, 257);
        assert_eq!(state.gaps, 2);
        assert_eq!(state.last_sent, 258);
    }

    #[test]
    fn health_lists_every_counter() {
        let (engine, _collected) = engine_with_findings();
        let queue = ready(&engine);
        for seq in 1..=QUEUE_CAP as u64 - 1 {
            engine.publish(&observation(seq, Some("ws")));
        }
        while queue.try_pop().is_some() {}
        assert_eq!(
            engine.health(),
            json!({
                "name": "watch",
                "state": "ready",
                "restarts": 0,
                "delivered": QUEUE_CAP - 1,
                "dropped": 0,
                "gaps": 0,
                "findings": 0,
                "rejected": 0,
                "throttled": 0,
                "lastError": Value::Null,
            })
        );
    }

    /// A real operating-system pipe with both ends nonblocking.
    struct Pipe {
        read: RawFd,
        write: RawFd,
    }

    impl Pipe {
        fn nonblocking() -> Self {
            let mut fds: [libc::c_int; 2] = [0; 2];
            // SAFETY: the test owns both returned descriptors; `Drop`
            // closes each exactly once.
            let made = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK) };
            assert_eq!(made, 0, "the test pipe opens");
            Self {
                read: fds[0],
                write: fds[1],
            }
        }

        /// Writes junk until the pipe takes nothing more.
        fn fill(&self) {
            let junk = [b'x'; 4096];
            loop {
                match write_chunk(self.write, &junk) {
                    Some(0) | None => break,
                    Some(_) => {}
                }
            }
            let one = [b'y'];
            while write_chunk(self.write, &one) == Some(1) {}
        }

        /// Reads until the pipe gives nothing more.
        fn drain(&self) {
            let mut chunk = [0u8; 4096];
            loop {
                // SAFETY: the read end is owned by this test.
                let read = unsafe { libc::read(self.read, chunk.as_mut_ptr().cast(), chunk.len()) };
                if read <= 0 {
                    break;
                }
            }
        }
    }

    impl Drop for Pipe {
        fn drop(&mut self) {
            // SAFETY: the test owns both descriptors; each is closed once.
            unsafe {
                libc::close(self.read);
                libc::close(self.write);
            }
        }
    }

    /// Publishes observation 1 and takes its frame out of the queue, like
    /// the writer thread picking it up.
    fn queued_frame(engine: &Engine) -> (Value, Vec<u8>) {
        engine.publish(&observation(1, Some("ws")));
        let queue = lock(&engine.state)
            .queue
            .clone()
            .expect("the engine is ready");
        let frame = queue.try_pop().expect("the observation is queued");
        let mut line = frame.to_string().into_bytes();
        line.push(b'\n');
        (frame, line)
    }

    /// Parks a writer on a full pipe like the real writer thread does.
    fn parked_writer(
        engine: &Arc<Engine>,
        epoch: u64,
        fd: RawFd,
        frame: &Value,
        line: &[u8],
    ) -> Receiver<bool> {
        let (sent, done) = channel();
        let engine = Arc::clone(engine);
        let frame = frame.clone();
        let line = line.to_vec();
        thread::spawn(move || {
            let _ = sent.send(engine.write_frame(epoch, fd, &frame, &line));
        });
        done
    }

    #[test]
    fn an_in_flight_frame_is_citable_only_once_fully_written() {
        let (engine, collected) = engine_with_findings();
        ready(&engine);
        let pipe = Pipe::nonblocking();
        pipe.fill();
        let epoch = engine.epoch.load(Ordering::Relaxed);
        let (frame, line) = queued_frame(&engine);
        let done = parked_writer(&engine, epoch, pipe.write, &frame, &line);
        thread::sleep(Duration::from_millis(300));
        assert!(
            lock(&engine.state).refs.is_empty(),
            "an in-flight frame is not citable"
        );
        engine.frame(epoch, &finding_line(1, "saw_inflight"));
        assert_eq!(
            lock(&engine.state).last_error.as_deref(),
            Some("unobserved sequence")
        );

        pipe.drain();
        assert_eq!(
            done.recv_timeout(Duration::from_secs(5)),
            Ok(true),
            "the drained pipe completes the frame"
        );
        assert_eq!(lock(&engine.state).refs.len(), 1);
        engine.frame(epoch, &finding_line(1, "saw_written"));
        assert_eq!(lock(&engine.state).findings, 1);
        let finding = collected
            .recv_timeout(Duration::from_secs(1))
            .expect("the finding arrives");
        assert_eq!(finding.rule, "saw_written");
        assert_eq!(finding.key.as_deref(), Some("ws"));
    }

    #[test]
    fn a_torn_down_run_abandons_its_in_flight_frame() {
        let (engine, _collected) = engine_with_findings();
        ready(&engine);
        let pipe = Pipe::nonblocking();
        pipe.fill();
        let epoch = engine.epoch.load(Ordering::Relaxed);
        let (frame, line) = queued_frame(&engine);
        let done = parked_writer(&engine, epoch, pipe.write, &frame, &line);
        thread::sleep(Duration::from_millis(300));
        assert!(lock(&engine.state).refs.is_empty());
        // Teardown bumps the epoch while the frame is still parked on the
        // full pipe; the writer gives up within a tick and registers
        // nothing.
        engine.epoch.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            done.recv_timeout(Duration::from_secs(5)),
            Ok(false),
            "teardown breaks the pending write"
        );
        assert!(lock(&engine.state).refs.is_empty());
        pipe.drain();
    }
}
