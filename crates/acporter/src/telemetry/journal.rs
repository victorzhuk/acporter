//! The private event journal: append-only JSONL segments of the published
//! observations, with a bounded queue, rotation, retention and a recovery
//! gap for a truncated tail.
//!
//! The collector publishes under its own order lock, so lines reach the
//! writer in sequence order. A full queue counts drops, and one gap
//! envelope for the lost run is enqueued before any later line; the idle
//! tick and the clean stop flush producer loss even without later traffic,
//! so stranded loss is never silent. Shutdown closes the intake and queues
//! the writer's stop under the producer lock, so a publish that obtains
//! that lock after shutdown started is ignored instead of landing behind
//! the stop command; loss accepted before the cutoff is still flushed in
//! order. The writer thread owns the segment
//! files: every name is checked for symlinks, non-regular types, foreign
//! ownership and group-readable modes before it is opened, fresh segments
//! are created exclusively, and the open descriptor is verified after the
//! open. A foreign or otherwise unsafe path is never opened, chmoded,
//! truncated or deleted.

use std::cmp::Ordering as Cmp;
use std::collections::{BinaryHeap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::json_de;
use super::privacy::{safe_agent, safe_controller};

use crate::telemetry::history::EventPosition;
use crate::telemetry::rfc3339;
use crate::telemetry::{check_private_dir, ensure_private_dir};

/// Queued lines and gaps; further publishes are dropped and later reported
/// as one gap.
const QUEUE_CAP: usize = 256;
/// A line over this length is dropped and counted.
const MAX_LINE: usize = 64 << 10;
/// The journal size cap including the active segment.
const JOURNAL_BYTES: u64 = 64 << 20;
/// Closed segments older than this are pruned.
const RETENTION_MS: u64 = 3 * 24 * 60 * 60 * 1000;
/// The idle tick runs the pending-gap flush and the prune when loss or a
/// pending gap needs retry.
const IDLE_TICK: Duration = Duration::from_secs(1);
/// Maximum sleep interval for a healthy idle writer in production.
const PROD_IDLE_CEILING: Duration = Duration::from_secs(60);
const HOUR_MS: u64 = 60 * 60 * 1000;

/// Millis since the epoch, so tests can roll the clock back and forward.
pub(crate) type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The production queue, line, byte, retention, and idle-sleep limits.
#[derive(Debug, Clone)]
pub(crate) struct Caps {
    pub(crate) queue: usize,
    pub(crate) max_line: usize,
    pub(crate) journal_bytes: u64,
    pub(crate) retention_ms: u64,
    pub(crate) idle_ceiling: Duration,
}

impl Caps {
    pub(crate) const PRODUCTION: Caps = Caps {
        queue: QUEUE_CAP,
        max_line: MAX_LINE,
        journal_bytes: JOURNAL_BYTES,
        retention_ms: RETENTION_MS,
        idle_ceiling: PROD_IDLE_CEILING,
    };
}

pub(crate) fn real_clock() -> Clock {
    Arc::new(|| system_millis(SystemTime::now()))
}

fn system_millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or(0)
}

/// One coherent health sample of the journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JournalHealth {
    /// `ok`, `degraded` or `unavailable`.
    pub state: &'static str,
    pub retained_bytes: u64,
    pub retained_from: Option<u64>,
    /// The most recent error as a static code, never an OS path.
    pub last_error: Option<&'static str>,
    /// Lines that never reached a segment.
    pub dropped: u64,
    /// Gap envelopes written to a segment.
    pub gaps: u64,
}

impl JournalHealth {
    /// The snapshot value under `history.journal`.
    pub(crate) fn value(&self) -> Value {
        json!({
            "state": self.state,
            "retainedBytes": self.retained_bytes,
            "retainedFrom": self.retained_from,
            "lastError": self.last_error,
            "dropped": self.dropped,
            "gaps": self.gaps,
        })
    }
}

/// The writer-side health counters shared with [`Journal::health`].
#[derive(Debug, Default)]
struct Status {
    state: &'static str,
    last_error: Option<&'static str>,
    retained_bytes: u64,
    retained_from: Option<u64>,
    gaps: u64,
}

pub(crate) enum Command {
    Line {
        line: String,
        /// The observation sequence the producer already parsed, so writer
        /// losses can name their boundary without re-reading the JSON.
        seq: Option<u64>,
    },
    Gap {
        after_seq: Option<u64>,
        lost: Option<u64>,
    },
    Stop,
}

struct QueueState {
    buf: VecDeque<Command>,
    cap: usize,
    loss_dirty: bool,
}

struct CommandQueue {
    state: Mutex<QueueState>,
    cv: Condvar,
}

enum Wake {
    Command(Command),
    Loss,
    Timeout,
}

impl CommandQueue {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(QueueState {
                buf: VecDeque::with_capacity(cap.min(256)),
                cap,
                loss_dirty: false,
            }),
            cv: Condvar::new(),
        })
    }

    fn try_send(&self, cmd: Command) -> Result<(), Command> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.buf.len() >= state.cap {
            return Err(cmd);
        }
        state.buf.push_back(cmd);
        drop(state);
        self.cv.notify_all();
        Ok(())
    }

    fn notify_loss(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.loss_dirty = true;
        drop(state);
        self.cv.notify_all();
    }

    fn wait_space(&self, deadline: Instant) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.buf.len() < state.cap {
            return;
        }
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let _ = self.cv.wait_timeout(state, deadline - now);
    }
}

pub(crate) struct CommandReceiver {
    queue: Arc<CommandQueue>,
}

impl CommandReceiver {
    pub(crate) fn try_recv(&self) -> Result<Command, TryRecvError> {
        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cmd) = state.buf.pop_front() {
            drop(state);
            self.queue.cv.notify_all();
            Ok(cmd)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    pub(crate) fn recv_timeout(&self, timeout: Duration) -> Result<Command, RecvTimeoutError> {
        let deadline = Instant::now() + timeout;
        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(cmd) = state.buf.pop_front() {
                drop(state);
                self.queue.cv.notify_all();
                return Ok(cmd);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(RecvTimeoutError::Timeout);
            }
            state = self
                .queue
                .cv
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    fn wait_next(&self, timeout: Duration) -> Wake {
        let deadline = Instant::now() + timeout;
        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(cmd) = state.buf.pop_front() {
                drop(state);
                self.queue.cv.notify_all();
                return Wake::Command(cmd);
            }
            if state.loss_dirty {
                state.loss_dirty = false;
                return Wake::Loss;
            }
            let now = Instant::now();
            if now >= deadline {
                return Wake::Timeout;
            }
            state = self
                .queue
                .cv
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

/// Producer-side bookkeeping under the collector's order lock: the queue
/// sender, the last enqueued sequence and the drops waiting for their gap
/// envelope. `closed` is set under this same lock before the writer's Stop
/// is queued, so a publish that obtains the lock after it is set is
/// ignored and none can enqueue behind the Stop.
struct Producer {
    commands: Arc<CommandQueue>,
    last_seq: Option<u64>,
    pending_lost: u64,
    closed: bool,
}

impl Producer {
    /// Enqueues the pending loss gap. False when the queue stayed full: the
    /// caller must not send a line behind a gap that never entered the
    /// queue, because a receiver freeing a slot between the two attempts
    /// would let the line overtake the gap.
    fn flush(&mut self) -> bool {
        if self.pending_lost == 0 {
            return true;
        }
        let gap = Command::Gap {
            after_seq: self.last_seq,
            lost: Some(self.pending_lost),
        };
        match self.commands.try_send(gap) {
            Ok(()) => {
                self.pending_lost = 0;
                true
            }
            Err(_) => false,
        }
    }
}

/// The descriptor metadata identity, length, and modification time of
/// scanned segment bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScannedBytes {
    dev: u64,
    ino: u64,
    len: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
}

impl ScannedBytes {
    fn of(metadata: &fs::Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            len: metadata.len(),
            mtime_sec: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
        }
    }

    fn matches(&self, metadata: &fs::Metadata) -> bool {
        metadata.dev() == self.dev
            && metadata.ino() == self.ino
            && metadata.len() == self.len
            && metadata.mtime() == self.mtime_sec
            && metadata.mtime_nsec() == self.mtime_nsec
    }
}

/// Verified timestamp bounds of a closed segment bound to its exact file
/// identity, size, and modification time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VerifiedBounds {
    max_at_ms: u64,
    dev: u64,
    ino: u64,
    len: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
}

impl VerifiedBounds {
    fn matches(&self, metadata: &fs::Metadata) -> bool {
        metadata.dev() == self.dev
            && metadata.ino() == self.ino
            && metadata.len() == self.len
            && metadata.mtime() == self.mtime_sec
            && metadata.mtime_nsec() == self.mtime_nsec
    }
}

/// The shared scan view of the journal: its directory, its owner and
/// the committed prefix the writer publishes as it extends the newest
/// segment. The prefix is one coherent `(segment, bytes)` pair under a
/// short lock that is never held across storage work, so a replay
/// samples a consistent boundary without taking any writer lock.
struct ScanState {
    root: Option<PathBuf>,
    uid: u32,
    prefix: Mutex<(u64, u64)>,
    bounds: Mutex<Vec<(u64, VerifiedBounds)>>,
}

impl ScanState {
    fn publish(&self, segment_ms: u64, bytes: u64) {
        *self.prefix.lock().expect("journal prefix") = (segment_ms, bytes);
    }

    fn add_bytes(&self, bytes: u64) {
        let mut prefix = self.prefix.lock().expect("journal prefix");
        prefix.1 = prefix.1.saturating_add(bytes);
    }

    fn sample(&self) -> (u64, u64) {
        *self.prefix.lock().expect("journal prefix")
    }

    fn get_bound(&self, segment_ms: u64) -> Option<VerifiedBounds> {
        let bounds = self.bounds.lock().expect("journal bounds");
        bounds
            .binary_search_by_key(&segment_ms, |(ms, _)| *ms)
            .ok()
            .map(|i| bounds[i].1)
    }

    fn set_bound(&self, segment_ms: u64, bound: VerifiedBounds) {
        let mut bounds = self.bounds.lock().expect("journal bounds");
        match bounds.binary_search_by_key(&segment_ms, |(ms, _)| *ms) {
            Ok(i) => bounds[i].1 = bound,
            Err(i) => bounds.insert(i, (segment_ms, bound)),
        }
    }

    fn remove_bound(&self, segment_ms: u64) {
        let mut bounds = self.bounds.lock().expect("journal bounds");
        if let Ok(i) = bounds.binary_search_by_key(&segment_ms, |(ms, _)| *ms) {
            bounds.remove(i);
        }
    }
}

pub(crate) struct Journal {
    available: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    dropped: Arc<AtomicU64>,
    producer: Arc<Mutex<Producer>>,
    scan: Arc<ScanState>,
    /// The serialized-line cap, enforced before a line enters the queue.
    max_line: usize,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
    /// The writer's completion signal, so the stop wait shares the stop
    /// deadline instead of an unbounded join.
    done: Mutex<Option<Receiver<()>>>,
    #[cfg(test)]
    emission_opens: AtomicU64,
}

impl Journal {
    /// Starts the journal over `<history dir>/journal` and its writer
    /// thread. A `None` directory keeps the journal unavailable.
    pub(crate) fn start(instance: &str, dir: Option<PathBuf>, uid: u32) -> Arc<Journal> {
        Self::build(
            instance.to_owned(),
            dir,
            uid,
            Caps::PRODUCTION,
            real_clock(),
            true,
        )
        .0
    }

    fn build(
        instance: String,
        dir: Option<PathBuf>,
        uid: u32,
        caps: Caps,
        clock: Clock,
        spawn_writer: bool,
    ) -> (Arc<Journal>, Option<CommandReceiver>) {
        let commands = CommandQueue::new(caps.queue);
        let incoming = CommandReceiver {
            queue: Arc::clone(&commands),
        };
        let scan = Arc::new(ScanState {
            root: dir.clone(),
            uid,
            prefix: Mutex::new((0, 0)),
            bounds: Mutex::new(Vec::new()),
        });
        let available = Arc::new(AtomicBool::new(dir.is_some()));
        let status = Arc::new(Mutex::new(Status {
            state: if dir.is_some() { "ok" } else { "unavailable" },
            ..Status::default()
        }));
        let dropped = Arc::new(AtomicU64::new(0));
        let producer = Arc::new(Mutex::new(Producer {
            commands,
            last_seq: None,
            pending_lost: 0,
            closed: false,
        }));
        let (done, writer_done) = channel();
        let max_line = caps.max_line;
        let mut writer = Writer {
            instance,
            scan: Arc::clone(&scan),
            caps,
            clock,
            available: Arc::clone(&available),
            status: Arc::clone(&status),
            dropped: Arc::clone(&dropped),
            producer: Arc::clone(&producer),
            done,
            unavailable: false,
            active: None,
            reopen: None,
            pending_gap: None,
            last_seq: None,
            last_segment_ms: 0,
            segments: Vec::new(),
            retained_bytes: 0,
            last_safety_check: Instant::now(),
            expiry_backoff: false,
            #[cfg(test)]
            prune_sweeps: 0,
        };
        if writer.scan.root.is_none() {
            writer.mark_unavailable(None);
        }
        let mut pending_incoming = Some(incoming);
        let handle = if spawn_writer {
            writer.recover();
            let incoming = pending_incoming.take().expect("the journal receiver");
            Some(
                thread::Builder::new()
                    .name("telemetry-journal".into())
                    .spawn(move || writer.serve(incoming))
                    .expect("the journal writer thread"),
            )
        } else {
            None
        };
        let journal = Arc::new(Journal {
            available,
            status,
            dropped,
            producer,
            scan,
            max_line,
            handle: Mutex::new(handle),
            done: Mutex::new(Some(writer_done)),
            #[cfg(test)]
            emission_opens: AtomicU64::new(0),
        });
        (journal, pending_incoming)
    }

    /// Publishes one observation line. The caller holds the collector's
    /// order lock, so lines arrive in sequence order and
    /// `observation["seq"]` is the sequence a gap envelope names after a
    /// full queue.
    pub(crate) fn publish(&self, observation: &Value) {
        if !self.available.load(Ordering::Relaxed) {
            return;
        }
        let seq = observation.get("seq").and_then(Value::as_u64);
        let line = observation.to_string();
        let mut producer = self.producer.lock().expect("journal producer");
        if producer.closed {
            return;
        }
        if line.len() + 1 > self.max_line {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            producer.pending_lost = producer.pending_lost.saturating_add(1);
            producer.commands.notify_loss();
            return;
        }
        if !producer.flush() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            producer.pending_lost = producer.pending_lost.saturating_add(1);
            producer.commands.notify_loss();
            let mut status = self.status.lock().expect("journal status");
            if status.state != "unavailable" {
                status.state = "degraded";
            }
            status.last_error = Some("queue_full");
            return;
        }
        match producer.commands.try_send(Command::Line { line, seq }) {
            Ok(()) => producer.last_seq = seq,
            Err(_) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                producer.pending_lost = producer.pending_lost.saturating_add(1);
                producer.commands.notify_loss();
                let mut status = self.status.lock().expect("journal status");
                if status.state != "unavailable" {
                    status.state = "degraded";
                }
                status.last_error = Some("queue_full");
            }
        }
    }

    /// One coherent health sample.
    pub(crate) fn health(&self) -> JournalHealth {
        let status = self.status.lock().expect("journal status");
        JournalHealth {
            state: status.state,
            retained_bytes: status.retained_bytes,
            retained_from: status.retained_from,
            last_error: status.last_error,
            dropped: self.dropped.load(Ordering::Relaxed),
            gaps: status.gaps,
        }
    }

    /// Stops publishing, flushes the ordered producer loss, lets the writer
    /// drain the queue and the pending gap, and joins the writer thread
    /// within the same deadline. Later calls do nothing.
    pub(crate) fn stop(&self) {
        self.available.store(false, Ordering::Relaxed);
        let handle = self.handle.lock().expect("journal handle").take();
        let deadline = Instant::now() + Duration::from_secs(5);
        // Intake closes under the same lock that enqueues Stop, so a
        // publish that obtains this lock after shutdown started is
        // ignored and can never enqueue behind the writer's stop command.
        // Queue waits happen outside the lock so the writer can still
        // dequeue.
        let queue = {
            let mut producer = self.producer.lock().expect("journal producer");
            producer.closed = true;
            Arc::clone(&producer.commands)
        };
        let delivered = loop {
            let attempt = {
                let mut producer = self.producer.lock().expect("journal producer");
                if !producer.flush() {
                    None
                } else if handle.is_none() {
                    Some(true)
                } else {
                    match producer.commands.try_send(Command::Stop) {
                        Ok(()) => Some(true),
                        Err(_) => None,
                    }
                }
            };
            match attempt {
                Some(delivered) => break delivered,
                None if Instant::now() < deadline => queue.wait_space(deadline),
                None => break false,
            }
        };
        if let Some(handle) = handle
            && delivered
        {
            // The writer signals its own completion, so this wait shares
            // the stop deadline instead of parking in an unbounded join
            // behind a stalled segment write.
            let finished = match self.done.lock().expect("journal done").take() {
                Some(done) => {
                    let remaining = deadline
                        .checked_duration_since(Instant::now())
                        .unwrap_or_default();
                    match done.recv_timeout(remaining) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => true,
                        Err(RecvTimeoutError::Timeout) => false,
                    }
                }
                None => false,
            };
            if finished {
                let _ = handle.join();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn start_for_test(
        instance: &str,
        dir: Option<PathBuf>,
        uid: u32,
        caps: Caps,
        clock: Clock,
    ) -> Arc<Journal> {
        Self::build(instance.to_owned(), dir, uid, caps, clock, true).0
    }

    #[cfg(test)]
    pub(crate) fn producer_only(
        instance: &str,
        dir: Option<PathBuf>,
        uid: u32,
        caps: Caps,
        clock: Clock,
    ) -> (Arc<Journal>, CommandReceiver) {
        let (journal, incoming) = Self::build(instance.to_owned(), dir, uid, caps, clock, false);
        (journal, incoming.expect("the journal receiver"))
    }

    /// Publishes a committed prefix for tests over seeded segments.
    #[cfg(test)]
    pub(crate) fn seed_prefix(&self, segment_ms: u64, bytes: u64) {
        self.scan.publish(segment_ms, bytes);
    }

    /// Adds committed bytes for tests, as the writer does per line.
    #[cfg(test)]
    pub(crate) fn add_prefix_bytes(&self, bytes: u64) {
        self.scan.add_bytes(bytes);
    }

    /// The sampled committed prefix, for coherence assertions.
    #[cfg(test)]
    pub(crate) fn prefix_sample(&self) -> (u64, u64) {
        self.scan.sample()
    }

    /// One bounded replay page over the frozen window and prefix. The
    /// scan never locks the writer: it reads only accepted private
    /// segments, honors the frozen or sampled committed prefix, and
    /// counts gap coverage even when the row filters hide the envelopes.
    /// The emitted rows are the newest matching prefix that fits the
    /// page budget; everything below is counted, never dropped.
    pub(crate) fn replay(&self, request: &ReplayRequest) -> Result<ReplayPage, ReplayError> {
        let Some(root) = self.scan.root.clone() else {
            return Err(ReplayError::Unavailable);
        };
        match fs::symlink_metadata(&root) {
            Ok(metadata) if check_private_dir(&metadata, self.scan.uid).is_ok() => {}
            // The lazy directory appears with the first write; until it
            // exists a first page is simply empty. A frozen prefix still
            // needs the storage it points into, and anything else unsafe
            // stays unavailable.
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound && request.prefix.is_none() =>
            {
                return Ok(ReplayPage {
                    prefix: self.scan.sample(),
                    rows: Vec::new(),
                    position: None,
                    floor: 0,
                    gaps: 0,
                    lost: Some(0),
                    retained_from: None,
                });
            }
            _ => return Err(ReplayError::Unavailable),
        }
        let mut segments: Vec<(u64, PathBuf)> = Vec::new();
        // A failing listing or entry read is reported rather than mistaken
        // for an empty journal. A foreign or otherwise unsafe entry stays
        // excluded exactly as before, and one pruned after the listing is
        // simply gone.
        let entries = fs::read_dir(&root).map_err(|_| ReplayError::Unavailable)?;
        for entry in entries {
            let entry = entry.map_err(|_| ReplayError::Unavailable)?;
            let Some(ms) = parse_segment_name(&entry.file_name().to_string_lossy()) else {
                continue;
            };
            match fs::symlink_metadata(entry.path()) {
                Ok(metadata) if segment_accepted(&metadata, self.scan.uid) => {
                    segments.push((ms, entry.path()));
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(ReplayError::Unavailable),
            }
        }
        segments.sort_unstable_by_key(|(ms, _)| *ms);
        let retained_from = segments.first().map(|(ms, _)| *ms);
        let prefix = request.prefix.unwrap_or_else(|| self.scan.sample());
        let mut accum = Accum {
            heap: BinaryHeap::new(),
            limit: request.limit.max(1),
            matched: 0,
            gaps: 0,
            lost_sum: 0,
            lost_unknown: false,
        };
        let mut scanned_ids: Vec<(u64, (u64, u64))> = Vec::new();
        for (ms, path) in segments.iter().rev() {
            if *ms > prefix.0 {
                continue;
            }
            let cap = (*ms == prefix.0).then_some(prefix.1);
            // Only closed segments with verified metadata and max_at_ms < from are skipped.
            if cap.is_none()
                && let Ok(meta) = fs::symlink_metadata(path)
                && let Some(bound) = self.scan.get_bound(*ms)
            {
                if bound.matches(&meta) {
                    if bound.max_at_ms < request.from {
                        continue;
                    }
                } else {
                    self.scan.remove_bound(*ms);
                }
            }
            // A failed segment scan is reported rather than skipped, so a
            // replay never silently hides rows behind an IO error.
            let id = scan_segment(path, self.scan.uid, cap, MAX_LINE, &mut |offset, bytes| {
                accum.line(*ms, offset, bytes, request);
            })
            .map_err(|_| ReplayError::Unavailable)?;
            scanned_ids.push((*ms, id));
        }
        if accum.matched < request.floor {
            return Err(ReplayError::ExpiredCursor);
        }
        let mut kept: Vec<Candidate> = accum.heap.into_vec();
        kept.sort_unstable_by(|a, b| key_newer(a.key(), b.key()));
        // Group emission reads by segment and open at most one independent fd
        // per segment, keeping final path identity verification fail-closed.
        let mut by_segment: Vec<(u64, usize)> = kept
            .iter()
            .enumerate()
            .map(|(idx, candidate)| (candidate.segment_ms, idx))
            .collect();
        by_segment.sort_unstable_by_key(|&(ms, idx)| (ms, kept[idx].offset));
        let mut projected: Vec<Option<Value>> = vec![None; kept.len()];
        for group in by_segment.chunk_by(|a, b| a.0 == b.0) {
            let segment_ms = group[0].0;
            let Some(expected_id) = scanned_ids
                .iter()
                .find(|&&(ms, _)| ms == segment_ms)
                .map(|&(_, id)| id)
            else {
                return Err(ReplayError::ExpiredCursor);
            };
            let path = root.join(segment_name(segment_ms));
            let Some(pre_meta) = fs::symlink_metadata(&path).ok() else {
                return Err(ReplayError::ExpiredCursor);
            };
            if !segment_accepted(&pre_meta, self.scan.uid)
                || (pre_meta.dev(), pre_meta.ino()) != expected_id
            {
                return Err(ReplayError::ExpiredCursor);
            }
            let Ok(mut file) = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
                .open(&path)
            else {
                return Err(ReplayError::ExpiredCursor);
            };
            #[cfg(test)]
            {
                self.emission_opens.fetch_add(1, Ordering::Relaxed);
            }
            let Some(open_meta) = file.metadata().ok() else {
                return Err(ReplayError::ExpiredCursor);
            };
            if !segment_accepted(&open_meta, self.scan.uid)
                || (open_meta.dev(), open_meta.ino()) != expected_id
            {
                return Err(ReplayError::ExpiredCursor);
            }
            let file_len = open_meta.len();
            for &(_, idx) in group {
                let candidate = &kept[idx];
                let end = candidate
                    .offset
                    .saturating_add(candidate.len as u64)
                    .saturating_add(1);
                if file_len < end {
                    return Err(ReplayError::ExpiredCursor);
                }
                let Some(raw) = read_candidate_from_file(&mut file, candidate) else {
                    return Err(ReplayError::ExpiredCursor);
                };
                let Some(row) = project_event(raw, request) else {
                    return Err(ReplayError::ExpiredCursor);
                };
                projected[idx] = Some(row);
            }
            let Some(post_meta) = fs::symlink_metadata(&path).ok() else {
                return Err(ReplayError::ExpiredCursor);
            };
            if !segment_accepted(&post_meta, self.scan.uid)
                || (post_meta.dev(), post_meta.ino()) != expected_id
            {
                return Err(ReplayError::ExpiredCursor);
            }
        }
        let mut rows: Vec<Value> = Vec::new();
        let mut used = 0usize;
        let mut position: Option<EventPosition> = None;
        let budget = crate::ipc::page_budget().saturating_sub(events_fixed_bytes());
        for (idx, candidate) in kept.iter().enumerate() {
            let Some(row) = projected[idx].take() else {
                return Err(ReplayError::ExpiredCursor);
            };
            let cost = crate::ipc::page_bytes(&row.to_string());
            if used.saturating_add(cost) > budget {
                break;
            }
            used += cost;
            position = Some(EventPosition {
                at_ms: candidate.at_ms,
                instance: candidate.instance.clone(),
                seq: candidate.seq,
                segment_ms: candidate.segment_ms,
                offset: candidate.offset,
            });
            rows.push(row);
        }
        let floor = accum.matched.saturating_sub(rows.len() as u64);
        let lost = (!accum.lost_unknown).then_some(accum.lost_sum);
        Ok(ReplayPage {
            prefix,
            rows,
            position,
            floor,
            gaps: accum.gaps,
            lost,
            retained_from,
        })
    }
}

/// The recovered maximum timestamp and the descriptor metadata of the
/// preexisting bytes it covers, or proof that those bytes are unverified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveredBound {
    Verified {
        max_at_ms: Option<u64>,
        mark: ScannedBytes,
    },
    Unverified,
}

impl RecoveredBound {
    fn validate(&mut self, metadata: &fs::Metadata) {
        let stale = match self {
            RecoveredBound::Verified { mark, .. } => !mark.matches(metadata),
            RecoveredBound::Unverified => false,
        };
        if stale {
            *self = RecoveredBound::Unverified;
        }
    }
}

/// The recovered segment the first append reopens instead of rolling a
/// fresh name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reopen {
    name_ms: u64,
    bound: RecoveredBound,
}

/// The maximum timestamp the writer can prove covers every byte of a
/// segment, or that preexisting bytes were never verified so no bound may
/// be published for the whole segment.
#[derive(Debug, Clone, Copy)]
enum SegmentBound {
    Known(Option<u64>),
    Unverified,
}

/// One open segment and the bytes already in it.
struct Active {
    name_ms: u64,
    path: PathBuf,
    file: File,
    /// The clock value this segment belongs to; rotation decisions use it,
    /// while the file name stays monotonic so names never collide.
    stamp_ms: u64,
    bytes: u64,
    bound: SegmentBound,
}

struct Writer {
    instance: String,
    scan: Arc<ScanState>,
    caps: Caps,
    clock: Clock,
    available: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    dropped: Arc<AtomicU64>,
    producer: Arc<Mutex<Producer>>,
    /// Signals writer completion so the stop path waits with a deadline
    /// instead of parking in an unbounded join behind a stalled write.
    done: Sender<()>,
    unavailable: bool,
    active: Option<Active>,
    /// The recovered segment the first append reopens instead of rolling a
    /// fresh name, with its recovered bound tied to the scanned metadata.
    reopen: Option<Reopen>,
    /// A gap envelope that could not be written yet; writer-side losses
    /// coalesce into it.
    pending_gap: Option<(Option<u64>, Option<u64>)>,
    /// The last sequence persisted to a segment, so a new loss run names
    /// its correct preceding sequence.
    last_seq: Option<u64>,
    /// The highest segment millis used or seen, so names never collide.
    last_segment_ms: u64,
    segments: Vec<(u64, PathBuf, u64)>,
    retained_bytes: u64,
    last_safety_check: Instant,
    expiry_backoff: bool,
    #[cfg(test)]
    prune_sweeps: u64,
}

impl Writer {
    fn next_wait(&self) -> Duration {
        let mut wait = self.caps.idle_ceiling;
        let has_producer_loss = self.producer.lock().expect("journal producer").pending_lost > 0;
        if self.pending_gap.is_some() || has_producer_loss {
            wait = wait.min(IDLE_TICK);
        }
        let now = (self.clock)();
        let oldest = self
            .segments
            .first()
            .map(|(ms, _, _)| *ms)
            .into_iter()
            .chain(self.active.as_ref().map(|a| a.stamp_ms))
            .min();
        if let Some(oldest_ms) = oldest {
            let expires_at = oldest_ms.saturating_add(self.caps.retention_ms);
            if expires_at <= now {
                wait = wait.min(if self.expiry_backoff {
                    self.caps
                        .idle_ceiling
                        .saturating_sub(self.last_safety_check.elapsed())
                } else {
                    Duration::from_millis(1)
                });
            } else {
                wait = wait.min(Duration::from_millis(expires_at - now));
            }
        }
        wait
    }

    fn serve(mut self, incoming: CommandReceiver) {
        loop {
            let timeout = self.next_wait();
            match incoming.wait_next(timeout) {
                Wake::Command(Command::Line { line, seq }) => self.write_line(&line, seq),
                Wake::Command(Command::Gap { after_seq, lost }) => {
                    self.receive_gap(after_seq, lost)
                }
                Wake::Command(Command::Stop) => {
                    self.drain(&incoming);
                    break;
                }
                Wake::Loss => {
                    self.producer.lock().expect("journal producer").flush();
                    self.flush_pending();
                }
                Wake::Timeout => self.tick(),
            }
        }
        self.rotate();
        self.prune((self.clock)(), 0);
        // The stop path waits on this signal with a deadline instead of an
        // unbounded join.
        let _ = self.done.send(());
    }

    fn recover(&mut self) {
        let Some(root) = self.scan.root.clone() else {
            return;
        };
        // A fresh daemon keeps the directory lazy: recovery only inspects a
        // journal directory that already exists.
        let Ok(metadata) = fs::symlink_metadata(&root) else {
            return;
        };
        if check_private_dir(&metadata, self.scan.uid).is_err() {
            self.mark_unavailable(Some("unsafe_directory"));
            return;
        }
        let mut segments: Vec<u64> = Vec::new();
        let mut unsafe_segment = false;
        if let Ok(entries) = fs::read_dir(&root) {
            for entry in entries.flatten() {
                let Some(ms) = parse_segment_name(&entry.file_name().to_string_lossy()) else {
                    continue;
                };
                let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
                    continue;
                };
                if !segment_accepted(&metadata, self.scan.uid) {
                    unsafe_segment = true;
                    continue;
                }
                segments.push(ms);
            }
        }
        segments.sort_unstable();
        if unsafe_segment {
            self.note_error("unsafe_segment");
        }
        if let Some(&newest) = segments.last() {
            let path = root.join(segment_name(newest));
            let sampled = fs::symlink_metadata(&path)
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            self.scan.publish(newest, sampled);
            self.last_segment_ms = newest;
            match read_tail(&path, self.scan.uid) {
                Some(Tail::Complete { max_at_ms, scanned }) => {
                    let bound = match scanned {
                        Some(mark) => RecoveredBound::Verified { max_at_ms, mark },
                        None => RecoveredBound::Unverified,
                    };
                    self.reopen = Some(Reopen {
                        name_ms: newest,
                        bound,
                    });
                }
                Some(Tail::Truncated { last_seq }) => {
                    self.note_error("truncated_tail");
                    self.pending_gap = Some((last_seq, None));
                }
                None => self.note_error("unsafe_segment"),
            }
        }
        self.prune((self.clock)(), 0);
    }

    fn write_line(&mut self, line: &str, seq: Option<u64>) {
        if self.unavailable {
            return;
        }
        if line.len() + 1 > self.caps.max_line {
            self.lose();
            return;
        }
        if !self.flush_pending() {
            self.lose();
            return;
        }
        if self.append(line) {
            // Only a persisted observation advances the boundary a later
            // loss cites; gap envelopes keep the last actual sequence.
            if seq.is_some() {
                self.last_seq = seq;
            }
        } else {
            self.lose();
        }
    }

    /// Records one writer-side loss into the pending gap, so the next
    /// written envelope names the boundary before the lost run and no loss
    /// is stranded behind a blocked write.
    fn lose(&mut self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        let boundary = match self.pending_gap {
            Some((after_seq, lost)) => {
                self.pending_gap = Some((after_seq, lost.map(|count| count.saturating_add(1))));
                return;
            }
            None => self.last_seq,
        };
        self.pending_gap = Some((boundary, Some(1)));
    }

    fn receive_gap(&mut self, after_seq: Option<u64>, lost: Option<u64>) {
        let merged = match self.pending_gap {
            // The first gap owns the merged run: its boundary stays, even
            // when it is `None`, and an unknown count on either side keeps
            // the total unknown.
            Some((seq, count)) => (
                seq,
                match (count, lost) {
                    (Some(a), Some(b)) => Some(a.saturating_add(b)),
                    _ => None,
                },
            ),
            None => {
                // A producer boundary past the last committed observation
                // names a line a writer loss never persisted, so the
                // envelope cites the committed boundary instead.
                let boundary = match (self.last_seq, after_seq) {
                    (Some(committed), Some(p)) if committed < p => Some(committed),
                    (None, Some(_)) => None,
                    _ => after_seq,
                };
                (boundary, lost)
            }
        };
        self.pending_gap = Some(merged);
        self.flush_pending();
    }

    /// Writes the pending gap, if any. False when it still could not be
    /// written, so a later line must not jump ahead of it.
    fn flush_pending(&mut self) -> bool {
        let Some((after_seq, lost)) = self.pending_gap else {
            return true;
        };
        let envelope = gap_envelope(&self.instance, after_seq, lost, (self.clock)());
        if self.append(&envelope) {
            self.pending_gap = None;
            self.status.lock().expect("journal status").gaps += 1;
            true
        } else {
            false
        }
    }

    fn tick(&mut self) {
        // Ordered producer loss is flushed here and at the clean stop, so
        // stranded drops surface even without a later observation.
        self.producer.lock().expect("journal producer").flush();
        self.flush_pending();
        if self.expiry_backoff && self.last_safety_check.elapsed() < self.caps.idle_ceiling {
            return;
        }
        self.prune((self.clock)(), 0);
    }

    /// Writes everything already queued, in the order gaps and lines
    /// arrived.
    fn drain(&mut self, incoming: &CommandReceiver) {
        while let Ok(command) = incoming.try_recv() {
            match command {
                Command::Line { line, seq } => self.write_line(&line, seq),
                Command::Gap { after_seq, lost } => self.receive_gap(after_seq, lost),
                Command::Stop => {}
            }
        }
        self.producer.lock().expect("journal producer").flush();
        while let Ok(command) = incoming.try_recv() {
            match command {
                Command::Line { line, seq } => self.write_line(&line, seq),
                Command::Gap { after_seq, lost } => self.receive_gap(after_seq, lost),
                Command::Stop => {}
            }
        }
        self.flush_pending();
    }

    /// Appends one line using in-memory segment/byte tracking on the fast path,
    /// rotating and pruning only on hour rollover, rollback, expiry, cap
    /// pressure, or the safety-check ceiling.
    fn append(&mut self, line: &str) -> bool {
        let now = (self.clock)();
        let size = line.len() as u64 + 1;
        let line_at_ms = parse_at_ms(line);
        if !self.open_segment(now, now) {
            return false;
        }
        let cutoff = now.saturating_sub(self.caps.retention_ms);
        let behind = self
            .active
            .as_ref()
            .is_some_and(|active| now < active.stamp_ms);
        let rotates = behind
            || self.active.as_ref().is_some_and(|active| {
                active.bytes.saturating_add(size) > self.caps.journal_bytes
                    || now / HOUR_MS != active.stamp_ms / HOUR_MS
            });
        let safety_due = self.last_safety_check.elapsed() >= self.caps.idle_ceiling;
        let expiry_due = !self.expiry_backoff || safety_due;
        let expired = self
            .active
            .as_ref()
            .is_some_and(|active| active.stamp_ms < cutoff)
            || self.segments.first().is_some_and(|(ms, _, _)| *ms < cutoff);
        let needs_prune = (expired && expiry_due)
            || self.retained_bytes.saturating_add(size) > self.caps.journal_bytes
            || safety_due;
        if rotates {
            self.rotate();
            if !self.prune(now, size) {
                return false;
            }
            if !self.open_segment(now, now) {
                return false;
            }
        } else if needs_prune {
            if !self.prune(now, size) {
                return false;
            }
            if self.active.is_none() && !self.open_segment(now, now) {
                return false;
            }
        }
        let write = {
            let active = self.active.as_mut().expect("the active segment");
            active
                .file
                .write_all(line.as_bytes())
                .and_then(|()| active.file.write_all(b"\n"))
        };
        match write {
            Ok(()) => {
                let (name_ms, new_bytes) = {
                    let active = self.active.as_mut().expect("the active segment");
                    active.bytes = active.bytes.saturating_add(size);
                    if let Some(at_ms) = line_at_ms
                        && let SegmentBound::Known(max) = &mut active.bound
                    {
                        *max = Some((*max).map_or(at_ms, |m| m.max(at_ms)));
                    }
                    (active.name_ms, active.bytes)
                };
                self.update_segment_len(name_ms, new_bytes);
                self.retained_bytes = self.retained_bytes.saturating_add(size);
                self.scan.add_bytes(size);
                let mut status = self.status.lock().expect("journal status");
                status.retained_bytes = self.retained_bytes;
                if status.state == "degraded" {
                    status.state = "ok";
                }
                true
            }
            Err(_) => {
                if let Some(active) = self.active.as_ref() {
                    let pre = active.bytes;
                    let name_ms = active.name_ms;
                    if let Ok(metadata) = active.file.metadata() {
                        let actual = metadata.len();
                        let partial = actual.saturating_sub(pre);
                        if partial > 0 {
                            self.update_segment_len(name_ms, actual);
                            self.retained_bytes = self.retained_bytes.saturating_add(partial);
                            self.status.lock().expect("journal status").retained_bytes =
                                self.retained_bytes;
                            self.scan.add_bytes(partial);
                        }
                    }
                }
                self.rotate();
                self.note_error("write_failed");
                false
            }
        }
    }

    fn update_segment_len(&mut self, name_ms: u64, len: u64) {
        if let Some((_, _, slot)) = self.segments.iter_mut().find(|(ms, _, _)| *ms == name_ms) {
            *slot = len;
        }
    }

    fn rotate(&mut self) {
        if let Some(active) = self.active.take()
            && let SegmentBound::Known(Some(max_at_ms)) = active.bound
            && let Ok(meta) = active.file.metadata()
            && segment_accepted(&meta, self.scan.uid)
        {
            self.scan.set_bound(
                active.name_ms,
                VerifiedBounds {
                    max_at_ms,
                    dev: meta.dev(),
                    ino: meta.ino(),
                    len: meta.len(),
                    mtime_sec: meta.mtime(),
                    mtime_nsec: meta.mtime_nsec(),
                },
            );
        }
    }

    /// Opens the next segment: the recovered one first, then
    /// `max(now, last + 1)` so rotations never collide. Only the recovered
    /// safe segment is reopened, and it is vetted again first; every other
    /// segment is created exclusively, so a collision is never appended
    /// to. The open descriptor is verified, so an unsafe entry is never
    /// opened, chmoded or repaired. `stamp` is the clock value for
    /// rotation decisions, kept apart from the monotonic file name.
    fn open_segment(&mut self, now: u64, stamp: u64) -> bool {
        if self.active.is_some() {
            return true;
        }
        let Some(root) = self.scan.root.clone() else {
            return false;
        };
        if ensure_private_dir(&root, self.scan.uid).is_err() {
            self.note_error("unsafe_directory");
            return false;
        }
        let reopen = self.reopen.take();
        let reopening = reopen.is_some();
        let (name_ms, stamp, mut recovered) = match reopen {
            Some(reopen) => (reopen.name_ms, reopen.name_ms, Some(reopen.bound)),
            None => {
                let ms = now.max(self.last_segment_ms.saturating_add(1));
                self.last_segment_ms = ms;
                (ms, stamp, None)
            }
        };
        let path = root.join(segment_name(name_ms));
        let mut options = OpenOptions::new();
        // O_NONBLOCK keeps a FIFO swapped over the path from blocking the
        // open; regular files ignore it.
        options
            .append(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
        let mut expected = None;
        let file = if reopening {
            match fs::symlink_metadata(&path) {
                Ok(metadata) if segment_accepted(&metadata, self.scan.uid) => {
                    if let Some(bound) = recovered.as_mut() {
                        bound.validate(&metadata);
                    }
                    expected = Some((metadata.dev(), metadata.ino()));
                    options.open(&path)
                }
                _ => {
                    self.note_error("unsafe_segment");
                    return false;
                }
            }
        } else {
            options.mode(0o600).create_new(true).open(&path)
        };
        let Ok(file) = file else {
            self.note_error("write_failed");
            return false;
        };
        self.finish_open(file, path, name_ms, stamp, recovered, expected)
    }

    /// Verifies the open descriptor and takes the segment into use.
    fn finish_open(
        &mut self,
        file: File,
        path: PathBuf,
        name_ms: u64,
        stamp: u64,
        recovered: Option<RecoveredBound>,
        expected: Option<(u64, u64)>,
    ) -> bool {
        let Ok(metadata) = file.metadata() else {
            self.note_error("write_failed");
            return false;
        };
        if !segment_open_accepted(&metadata, self.scan.uid, expected, true) {
            self.note_error("unsafe_segment");
            return false;
        }
        let bound = match recovered {
            None => SegmentBound::Known(None),
            Some(RecoveredBound::Verified { max_at_ms, mark }) if mark.matches(&metadata) => {
                SegmentBound::Known(max_at_ms)
            }
            Some(_) => SegmentBound::Unverified,
        };
        let bytes = metadata.len();
        self.scan.remove_bound(name_ms);
        if let Some((_, _, slot)) = self.segments.iter_mut().find(|(ms, _, _)| *ms == name_ms) {
            *slot = bytes;
        } else {
            self.segments.push((name_ms, path.clone(), bytes));
            self.segments.sort_unstable_by_key(|(ms, _, _)| *ms);
        }
        self.retained_bytes = self.segments.iter().map(|(_, _, len)| *len).sum();
        self.active = Some(Active {
            name_ms,
            path,
            file,
            stamp_ms: stamp,
            bytes,
            bound,
        });
        self.scan.publish(name_ms, bytes);
        let mut status = self.status.lock().expect("journal status");
        status.retained_bytes = self.retained_bytes;
        status.retained_from = self.segments.first().map(|(ms, _, _)| *ms);
        true
    }

    /// Removes expired segments and the oldest closed ones until the
    /// retained total plus `incoming` bytes fits the cap. The root is
    /// re-checked first, so a path replaced by a symlink or a foreign
    /// directory is never followed or pruned. Bytes only leave the health
    /// counters when the removal succeeded; a foreign or unsafe path is
    /// never touched. Returns whether the prospective total fits.
    fn prune(&mut self, now: u64, incoming: u64) -> bool {
        if self.unavailable {
            return true;
        }
        let Some(root) = self.scan.root.clone() else {
            return true;
        };
        #[cfg(test)]
        {
            self.prune_sweeps = self.prune_sweeps.saturating_add(1);
        }
        self.last_safety_check = Instant::now();
        match fs::symlink_metadata(&root) {
            Ok(metadata) if check_private_dir(&metadata, self.scan.uid).is_ok() => {}
            Ok(_) => {
                self.note_error("unsafe_directory");
                self.expiry_backoff = true;
                return false;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                self.note_error("unsafe_directory");
                self.expiry_backoff = true;
                return false;
            }
        }
        // Retention also ages out the active segment while idle: past the
        // cutoff it closes first, so the scan below treats it as an
        // ordinary closed segment. The byte cap keeps its exemption.
        let cutoff = now.saturating_sub(self.caps.retention_ms);
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.stamp_ms < cutoff)
        {
            self.rotate();
        }
        let active_path = self.active.as_ref().map(|active| active.path.clone());
        let mut retained: Vec<(u64, PathBuf, u64)> = Vec::new();
        let mut expired_remaining = false;
        let entries = match fs::read_dir(&root) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => {
                self.note_error("unsafe_directory");
                self.expiry_backoff = true;
                return false;
            }
        };
        if let Some(entries) = entries {
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(_) => {
                        self.note_error("unsafe_directory");
                        self.expiry_backoff = true;
                        return false;
                    }
                };
                let Some(ms) = parse_segment_name(&entry.file_name().to_string_lossy()) else {
                    continue;
                };
                let path = entry.path();
                let Ok(metadata) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if !segment_accepted(&metadata, self.scan.uid) {
                    self.scan.remove_bound(ms);
                    continue;
                }
                if active_path.as_ref() == Some(&path) {
                    retained.push((ms, path, metadata.len()));
                    continue;
                }
                if ms < cutoff {
                    if fs::remove_file(&path).is_ok() {
                        self.scan.remove_bound(ms);
                        if self.reopen.is_some_and(|reopen| reopen.name_ms == ms) {
                            self.reopen = None;
                        }
                        continue;
                    }
                    expired_remaining = true;
                }
                retained.push((ms, path, metadata.len()));
            }
        }
        retained.sort_unstable_by_key(|(ms, _, _)| *ms);
        let mut total: u64 = retained.iter().map(|(_, _, len)| len).sum();
        let mut index = 0;
        while total + incoming > self.caps.journal_bytes && index < retained.len() {
            if active_path.as_ref() == Some(&retained[index].1) {
                index += 1;
                continue;
            }
            let (ms, path, len) = retained[index].clone();
            if fs::remove_file(&path).is_ok() {
                self.scan.remove_bound(ms);
                if self.reopen.is_some_and(|reopen| reopen.name_ms == ms) {
                    self.reopen = None;
                }
                retained.remove(index);
                total -= len;
            } else {
                index += 1;
            }
        }
        self.expiry_backoff = expired_remaining;
        self.segments = retained;
        self.retained_bytes = total;
        let mut status = self.status.lock().expect("journal status");
        status.retained_bytes = total;
        status.retained_from = self.segments.first().map(|(ms, _, _)| *ms);
        total + incoming <= self.caps.journal_bytes
    }

    fn note_error(&self, code: &'static str) {
        let mut status = self.status.lock().expect("journal status");
        if status.state != "unavailable" {
            status.state = "degraded";
        }
        status.last_error = Some(code);
    }

    fn mark_unavailable(&mut self, code: Option<&'static str>) {
        self.unavailable = true;
        self.available.store(false, Ordering::Relaxed);
        let mut status = self.status.lock().expect("journal status");
        status.state = "unavailable";
        if code.is_some() {
            status.last_error = code;
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Tail {
    Complete {
        max_at_ms: Option<u64>,
        scanned: Option<ScannedBytes>,
    },
    Truncated {
        last_seq: Option<u64>,
    },
}

/// Reads one segment and reports whether its last line is complete, with
/// the last complete sequence number or the true maximum `atMs` of the
/// complete lines. The path is vetted before the open and the descriptor
/// before and after the scan, so an unsafe type — including one swapped in
/// as a FIFO — is rejected without ever blocking, and contents that changed
/// while scanning carry no timestamp bound. The scan holds at most one
/// bounded line, and the crash-tail behavior is unchanged.
fn read_tail(path: &Path, uid: u32) -> Option<Tail> {
    let Ok(pre) = fs::symlink_metadata(path) else {
        return None;
    };
    if !segment_accepted(&pre, uid) {
        return None;
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let Ok(metadata) = file.metadata() else {
        return None;
    };
    if !segment_open_accepted(&metadata, uid, Some((pre.dev(), pre.ino())), false) {
        return None;
    }
    let mark = ScannedBytes::of(&metadata);
    let mut reader = BufReader::new(file);
    let mut last_seq = None;
    let mut max_at_ms: Option<u64> = None;
    let mut complete = false;
    let mut saw_line = false;
    let scanned = scan_lines(&mut reader, MAX_LINE, &mut |_offset, bytes| {
        saw_line = true;
        complete = true;
        let text = String::from_utf8_lossy(bytes);
        if let Ok(value) = serde_json::from_str::<Value>(text.trim_end()) {
            if let Some(seq) = value.get("seq").and_then(Value::as_u64) {
                last_seq = Some(seq);
            }
            if let Some(at_ms) = value.get("atMs").and_then(Value::as_u64) {
                max_at_ms = Some(max_at_ms.map_or(at_ms, |m: u64| m.max(at_ms)));
            }
        }
    });
    match scanned {
        Ok(false) => {}
        Ok(true) => {
            // The stream ends mid-line: the tail counts as seen but never
            // as complete, whether its bytes were held or discarded.
            saw_line = true;
            complete = false;
        }
        Err(_) => return None,
    }
    let stable = reader
        .get_ref()
        .metadata()
        .is_ok_and(|after| segment_accepted(&after, uid) && mark.matches(&after));
    if !saw_line || complete {
        if stable {
            Some(Tail::Complete {
                max_at_ms,
                scanned: Some(mark),
            })
        } else {
            Some(Tail::Complete {
                max_at_ms: None,
                scanned: None,
            })
        }
    } else {
        Some(Tail::Truncated { last_seq })
    }
}

/// Walks newline-terminated lines with a bounded buffer: `line` receives
/// each line's true start offset and its bytes without the newline, and
/// the return value says whether the stream ends mid-line. A line past
/// `max` bytes is discarded in chunks, never buffered whole, and is
/// reported once as an empty slice, complete or not. A replay consumer
/// shares this reader, so no scan can grow with the file content.
fn scan_lines<R: BufRead>(
    reader: &mut R,
    max: usize,
    line: &mut dyn FnMut(u64, &[u8]),
) -> std::io::Result<bool> {
    let mut held: Vec<u8> = Vec::new();
    let mut overflow = false;
    let mut start: u64 = 0;
    // The start of the line being read: a line that spans buffer chunks
    // keeps the offset where it began, not where its newline lands.
    let mut line_start: u64 = 0;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(overflow || !held.is_empty());
        }
        if held.is_empty() && !overflow {
            line_start = start;
        }
        let consumed;
        match available.iter().position(|byte| *byte == b'\n') {
            Some(offset) => {
                consumed = offset + 1;
                if overflow {
                    overflow = false;
                } else if held.len() + offset > max {
                    held.clear();
                    line(line_start, &[]);
                } else {
                    held.extend_from_slice(&available[..offset]);
                    line(line_start, &held);
                    held.clear();
                }
            }
            None => {
                consumed = available.len();
                if !overflow {
                    held.extend_from_slice(available);
                    if held.len() > max {
                        held.clear();
                        overflow = true;
                        line(line_start, &[]);
                    }
                }
            }
        }
        start += consumed as u64;
        reader.consume(consumed);
    }
}

/// The read-ahead of one segment scan; a scan never holds more than one
/// bounded line plus this buffer.
const READ_BUF: usize = 64 << 10;

/// One bounded replay page request over the committed prefix.
pub(crate) struct ReplayRequest {
    /// The frozen half-open window in milliseconds.
    pub from: u64,
    pub to: u64,
    /// The workspace key of a scoped query; `None` reads every workspace.
    pub key: Option<String>,
    pub source: Option<String>,
    pub agent: Option<String>,
    pub controller: Option<String>,
    pub instance: Option<String>,
    pub worker: Option<u64>,
    pub kind: Option<String>,
    /// The row cap of the page.
    pub limit: usize,
    /// The frozen `(segment, bytes)` prefix; `None` samples the writer's
    /// published prefix, so a first page never depends on rows the writer
    /// has not finished writing.
    pub prefix: Option<(u64, u64)>,
    /// The last emitted row of the previous page; the page resumes
    /// strictly below it.
    pub resume: Option<EventPosition>,
    /// The eligible-row count below `resume` the previous page recorded;
    /// a smaller count means retention removed visible rows.
    pub floor: u64,
}

/// One replay page and the coverage of its frozen window.
pub(crate) struct ReplayPage {
    /// The committed prefix this page ran under, so a chain freezes it.
    pub prefix: (u64, u64),
    /// Matching rows, newest first, a prefix of the matching sequence.
    pub rows: Vec<Value>,
    /// The last emitted row, with its private tie-break.
    pub position: Option<EventPosition>,
    /// Eligible rows below `position` under the frozen prefix.
    pub floor: u64,
    /// Gap envelopes of the window, counted even when filters hide them.
    pub gaps: u64,
    /// The summed gap loss; `None` when any gap lost count is unknown.
    pub lost: Option<u64>,
    /// The oldest retained segment, in milliseconds.
    pub retained_from: Option<u64>,
}

/// Why a replay produced no page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplayError {
    /// The journal directory is missing or unsafe, or a segment read failed.
    Unavailable,
    /// Retention removed rows the cursor still counts.
    ExpiredCursor,
}

/// One replayable candidate: its public key, its private physical
/// tie-break, and the encoded cost of emitting it.
#[derive(Clone)]
struct Candidate {
    at_ms: u64,
    instance: String,
    seq: Option<u64>,
    segment_ms: u64,
    offset: u64,
    len: usize,
}

impl Candidate {
    fn key(&self) -> (u64, &str, Option<u64>, u64, u64) {
        (
            self.at_ms,
            &self.instance,
            self.seq,
            self.segment_ms,
            self.offset,
        )
    }
}

/// The replay order: `(atMs, instance, seq)` descending with a null seq
/// below numeric values, then the private tie-break of segment id and
/// line byte offset, newest first. The order is total: two candidates
/// compare equal only when they are the same physical line.
fn key_newer(
    (a_at, a_instance, a_seq, a_segment, a_offset): (u64, &str, Option<u64>, u64, u64),
    (b_at, b_instance, b_seq, b_segment, b_offset): (u64, &str, Option<u64>, u64, u64),
) -> Cmp {
    b_at.cmp(&a_at)
        .then_with(|| b_instance.cmp(a_instance))
        .then_with(|| match (a_seq, b_seq) {
            (Some(a), Some(b)) => b.cmp(&a),
            (Some(_), None) => Cmp::Greater,
            (None, Some(_)) => Cmp::Less,
            (None, None) => Cmp::Equal,
        })
        .then_with(|| b_segment.cmp(&a_segment))
        .then_with(|| b_offset.cmp(&a_offset))
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.segment_ms == other.segment_ms && self.offset == other.offset
    }
}

impl Eq for Candidate {}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Cmp {
        // The heap evicts its maximum, so its ordering is the replay
        // order reversed and the retained set's oldest row sits on top.
        key_newer(self.key(), other.key())
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Cmp> {
        Some(self.cmp(other))
    }
}

/// The bounded accumulator of one scan: the newest `limit` matching rows
/// by replay order, the matching rows counted below them, and the gap
/// coverage of the frozen window.
struct Accum {
    heap: BinaryHeap<Candidate>,
    limit: usize,
    matched: u64,
    gaps: u64,
    lost_sum: u64,
    lost_unknown: bool,
}

struct ScanLine {
    at_ms: u64,
    kind: Option<String>,
    instance: Option<String>,
    seq: Option<u64>,
    workspace: Option<String>,
    source: Option<String>,
    agent: Option<String>,
    controller: Option<String>,
    worker: Option<u64>,
    lost: Option<u64>,
}

fn optional_number(scalar: json_de::Scalar) -> Result<Option<u64>, ()> {
    match scalar {
        json_de::Scalar::Null => Ok(None),
        scalar => match scalar.as_u64() {
            Some(number) => Ok(Some(number)),
            None => Err(()),
        },
    }
}

fn optional_label(scalar: json_de::Scalar) -> Result<Option<String>, ()> {
    match scalar {
        json_de::Scalar::Null => Ok(None),
        json_de::Scalar::Str(text) => Ok(Some(text)),
        _ => Err(()),
    }
}

fn parse_scan_line(text: &str) -> Option<ScanLine> {
    let mut at_ms = None;
    let mut kind = None;
    let mut instance = None;
    let mut seq = None;
    let mut seq_bad = false;
    let mut workspace = None;
    let mut source = None;
    let mut source_bad = false;
    let mut agent = None;
    let mut agent_bad = false;
    let mut controller = None;
    let mut controller_bad = false;
    let mut from_source_bad = false;
    let mut to_source_bad = false;
    let mut outcome = None;
    let mut outcome_bad = false;
    let mut worker = None;
    let mut worker_bad = false;
    let mut turn_bad = false;
    let mut lost = None;
    let mut measure_bad = false;
    let mut tool_present = false;
    let mut tool_key = None;
    let mut tool_kind = None;
    let mut tool_status = None;
    let mut tool_bad = false;
    let ok = json_de::parse_object(text, &mut |key, r| {
        match key {
            "atMs" => at_ms = r.scalar()?.as_u64(),
            "kind" => kind = r.scalar()?.into_str(),
            "instance" => instance = r.scalar()?.into_str(),
            "seq" => match optional_number(r.scalar()?) {
                Ok(number) => {
                    seq = number;
                    seq_bad = false;
                }
                Err(()) => {
                    seq = None;
                    seq_bad = true;
                }
            },
            "turn" => match optional_number(r.scalar()?) {
                Ok(_) => turn_bad = false,
                Err(()) => turn_bad = true,
            },
            "worker" => match optional_number(r.scalar()?) {
                Ok(number) => {
                    worker = number;
                    worker_bad = false;
                }
                Err(()) => {
                    worker = None;
                    worker_bad = true;
                }
            },
            "workspace" => workspace = r.scalar()?.into_str(),
            "source" => match optional_label(r.scalar()?) {
                Ok(label) => {
                    source = label;
                    source_bad = false;
                }
                Err(()) => {
                    source = None;
                    source_bad = true;
                }
            },
            "agent" => match optional_label(r.scalar()?) {
                Ok(label) => {
                    agent = label;
                    agent_bad = false;
                }
                Err(()) => {
                    agent = None;
                    agent_bad = true;
                }
            },
            "controller" => match optional_label(r.scalar()?) {
                Ok(label) => {
                    controller = label;
                    controller_bad = false;
                }
                Err(()) => {
                    controller = None;
                    controller_bad = true;
                }
            },
            "fromSource" => match optional_label(r.scalar()?) {
                Ok(_) => from_source_bad = false,
                Err(()) => from_source_bad = true,
            },
            "toSource" => match optional_label(r.scalar()?) {
                Ok(_) => to_source_bad = false,
                Err(()) => to_source_bad = true,
            },
            "outcome" => match optional_label(r.scalar()?) {
                Ok(label) => {
                    outcome = label;
                    outcome_bad = false;
                }
                Err(()) => {
                    outcome = None;
                    outcome_bad = true;
                }
            },
            "measure" => {
                lost = None;
                measure_bad = false;
                let mapped = r.map(&mut |name, inner| {
                    if name == "lost" {
                        lost = inner.scalar()?.as_u64();
                    } else {
                        inner.ignore()?;
                    }
                    Ok(())
                })?;
                if mapped == json_de::MapOutcome::Other {
                    measure_bad = true;
                }
            }
            "tool" => {
                tool_present = false;
                tool_bad = false;
                tool_key = None;
                tool_kind = None;
                tool_status = None;
                let mapped = r.map(&mut |name, inner| {
                    match name {
                        "key" => tool_key = inner.scalar()?.as_u64(),
                        "kind" => tool_kind = inner.scalar()?.into_str(),
                        "status" => tool_status = inner.scalar()?.into_str(),
                        _ => inner.ignore()?,
                    }
                    Ok(())
                })?;
                match mapped {
                    json_de::MapOutcome::Null => {}
                    json_de::MapOutcome::Object => tool_present = true,
                    json_de::MapOutcome::Other => tool_bad = true,
                }
            }
            _ => r.ignore()?,
        }
        Ok(())
    });
    if !ok {
        return None;
    }
    let at_ms = at_ms?;
    if source_bad
        || agent_bad
        || controller_bad
        || seq_bad
        || worker_bad
        || turn_bad
        || measure_bad
        || outcome_bad
        || tool_bad
    {
        return None;
    }
    let kind = kind?;
    if !kind_allowed(&kind) {
        return None;
    }
    let instance = instance?;
    if !instance_valid(&instance) {
        return None;
    }
    if let Some(outcome) = outcome.as_deref()
        && !outcome_allowed(&kind, outcome)
    {
        return None;
    }
    if kind == "fallback" && (from_source_bad || to_source_bad) {
        return None;
    }
    if tool_present && !tool_valid(tool_key, tool_kind.as_deref(), tool_status.as_deref()) {
        return None;
    }
    Some(ScanLine {
        at_ms,
        kind: Some(kind),
        instance: Some(instance),
        seq,
        workspace,
        source,
        agent,
        controller,
        worker,
        lost,
    })
}

fn parse_at_ms(text: &str) -> Option<u64> {
    parse_scan_line(text).map(|row| row.at_ms)
}

fn scan_matches(row: &ScanLine, request: &ReplayRequest) -> bool {
    if !workspace_matches(row.workspace.as_deref(), &request.key)
        || !label_matches(row.source.as_deref(), super::safe_source, &request.source)
        || !label_matches(row.agent.as_deref(), safe_agent, &request.agent)
        || !label_matches(
            row.controller.as_deref(),
            safe_controller,
            &request.controller,
        )
        || !exact_matches(row.instance.as_deref(), &request.instance)
        || !exact_matches(row.kind.as_deref(), &request.kind)
        || !worker_matches(row.worker, request.worker)
    {
        return false;
    }
    true
}

impl Accum {
    /// Examines one complete segment line at its true start offset using a
    /// streaming visitor without allocating a `serde_json::Value` tree.
    fn line(&mut self, segment_ms: u64, offset: u64, bytes: &[u8], request: &ReplayRequest) {
        if bytes.is_empty() {
            return;
        }
        let Ok(text) = std::str::from_utf8(bytes) else {
            return;
        };
        let Some(row) = parse_scan_line(text.trim_end()) else {
            return;
        };
        if row.at_ms < request.from || row.at_ms >= request.to {
            return;
        }
        // Gap coverage counts every gap of the window even when the row
        // filters would hide the envelope itself.
        if row.kind.as_deref() == Some("gap") {
            self.gaps = self.gaps.saturating_add(1);
            match row.lost {
                Some(count) => self.lost_sum = self.lost_sum.saturating_add(count),
                None => self.lost_unknown = true,
            }
        }
        if !scan_matches(&row, request) {
            return;
        }
        let Some(instance) = row.instance else {
            return;
        };
        let candidate = Candidate {
            at_ms: row.at_ms,
            instance,
            seq: row.seq,
            segment_ms,
            offset,
            len: bytes.len(),
        };
        if let Some(resume) = &request.resume
            && key_newer(candidate.key(), resume.key()) != Cmp::Greater
        {
            return;
        }
        self.matched = self.matched.saturating_add(1);
        self.retain(candidate);
    }

    /// Keeps the candidate among the newest `limit` rows. Every row it
    /// displaces or passes by stays counted below the emitted prefix.
    fn retain(&mut self, candidate: Candidate) {
        if self.heap.len() < self.limit {
            self.heap.push(candidate);
            return;
        }
        let enters = self
            .heap
            .peek()
            .is_some_and(|oldest| key_newer(candidate.key(), oldest.key()) == Cmp::Less);
        if enters {
            self.heap.push(candidate);
            let _ = self.heap.pop();
        }
    }
}

/// Streams the complete lines of one accepted segment in file order,
/// handing each line's true start offset and bytes to `line`. `cap`
/// bounds the read at a frozen prefix length; a partial write inside the
/// cap has its newline outside it and is never reported. The path and
/// the open descriptor are vetted like every other open, and a segment
/// the listing already accepted that fails a check here is an error, so
/// a replaced or loosened entry fails the page instead of hiding its
/// rows behind a clean partial result.
fn scan_segment(
    path: &Path,
    uid: u32,
    cap: Option<u64>,
    max_line: usize,
    line: &mut dyn FnMut(u64, &[u8]),
) -> std::io::Result<(u64, u64)> {
    let pre = fs::symlink_metadata(path)?;
    if !segment_accepted(&pre, uid) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unsafe segment",
        ));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !segment_open_accepted(&meta, uid, Some((pre.dev(), pre.ino())), false) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unsafe segment",
        ));
    }
    let id = (meta.dev(), meta.ino());
    let mut reader = BufReader::with_capacity(READ_BUF, file.take(cap.unwrap_or(u64::MAX)));
    scan_lines(&mut reader, max_line, line)?;
    Ok(id)
}

/// Reads and verifies one candidate line from an already-vetted segment fd.
fn read_candidate_from_file(file: &mut File, candidate: &Candidate) -> Option<Value> {
    file.seek(SeekFrom::Start(candidate.offset)).ok()?;
    let mut bytes = vec![0u8; candidate.len];
    file.read_exact(&mut bytes).ok()?;
    let mut newline = [0u8; 1];
    match file.read(&mut newline) {
        Ok(1) if newline[0] == b'\n' => {}
        _ => return None,
    }
    let text = std::str::from_utf8(&bytes).ok()?;
    let value: Value = serde_json::from_str(text.trim_end()).ok()?;
    let at_ms = value.get("atMs").and_then(Value::as_u64)?;
    let instance = value.get("instance").and_then(Value::as_str)?;
    let seq = value.get("seq").and_then(Value::as_u64);
    (at_ms == candidate.at_ms && instance == candidate.instance && seq == candidate.seq)
        .then_some(value)
}

/// The event kinds the collector emits; a stored row of any other kind
/// is not replayable content.
const EVENT_KINDS: [&str; 15] = [
    "capacity",
    "busy",
    "worker_started",
    "worker_ready",
    "turn_started",
    "first_answer",
    "permission_wait",
    "permission_decided",
    "tool_call",
    "backpressure",
    "turn_ended",
    "worker_closed",
    "deadline_expired",
    "gap",
    "fallback",
];

/// The turn outcomes, deadline phases, and fallback reasons the collector
/// writes as the `outcome` field.
const OUTCOMES: [&str; 13] = [
    "end_turn",
    "cancelled",
    "other",
    "timeout",
    "output_limit",
    "worker_error",
    "protocol",
    "failed",
    "startup",
    "turn",
    "permission",
    "start_failed",
    "worker_failed",
];

/// The fault codes a fallback can report, derived from the triggerable
/// supervisor faults.
const FALLBACK_REASONS: [&str; 4] = ["start_failed", "worker_failed", "worker_error", "timeout"];

/// The tool kinds and statuses of a tool-call observation.
const TOOL_KINDS: [&str; 5] = ["read", "edit", "execute", "other", "unknown"];
const TOOL_STATUSES: [&str; 4] = ["pending", "completed", "failed", "other"];

fn kind_allowed(kind: &str) -> bool {
    EVENT_KINDS.contains(&kind)
}

fn instance_valid(instance: &str) -> bool {
    instance.len() == 32
        && instance
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn tool_allowed(kind: &str, status: &str) -> bool {
    TOOL_KINDS.contains(&kind) && TOOL_STATUSES.contains(&status)
}

fn tool_valid(key: Option<u64>, kind: Option<&str>, status: Option<&str>) -> bool {
    key.is_some()
        && matches!((kind, status), (Some(kind), Some(status)) if tool_allowed(kind, status))
}

pub(super) fn fallback_reason_allowed(reason: &str) -> bool {
    FALLBACK_REASONS.contains(&reason) && OUTCOMES.contains(&reason)
}

fn outcome_allowed(kind: &str, outcome: &str) -> bool {
    if kind == "fallback" {
        fallback_reason_allowed(outcome)
    } else {
        OUTCOMES.contains(&outcome)
    }
}

/// The `u64 | null` projection of a stored field; another type fails the
/// row.
fn number_or_null(value: Option<&Value>) -> Option<Value> {
    match value {
        None | Some(Value::Null) => Some(Value::Null),
        Some(value) => value.as_u64().map(|number| json!(number)),
    }
}

/// The producer type of one measure entry: phase lengths are `u64`, the
/// `Exit` fields and gap bounds are `u64 | null`, and the warm,
/// expectation and OOM flags are booleans. An entry outside its type is
/// dropped, so stored text can never surface as a number or a status.
fn producer_measure(name: &str, value: &Value) -> Option<Value> {
    match name {
        "elapsedMs" | "permissionMs" | "limitMs" => value.as_u64().map(|n| json!(n)),
        "afterSeq" | "lost" | "exitCode" | "exitStatus" => number_or_null(Some(value)),
        "warm" | "expected" | "oom" => value.as_bool().map(|flag| json!(flag)),
        _ => None,
    }
}

/// The label text a projection keeps: non-empty, control-free and inside
/// the field's safe shape.
fn kept_label(text: &str, safe: impl Fn(&str) -> bool) -> bool {
    !text.is_empty() && !text.chars().any(char::is_control) && safe(text)
}

/// The `string | null` projection of one label. A non-string fails the
/// row; a string outside the `safe` shape nulls out, so a stored path,
/// control sequence or unknown name cannot ride into an analyst field.
fn label_or_null(value: Option<&Value>, safe: impl Fn(&str) -> bool) -> Option<Value> {
    match value {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::String(text)) => Some(if kept_label(text, safe) {
            json!(text)
        } else {
            Value::Null
        }),
        Some(_) => None,
    }
}

fn exact_matches(stored: Option<&str>, want: &Option<String>) -> bool {
    match want {
        None => true,
        Some(want) => stored == Some(want.as_str()),
    }
}

fn workspace_matches(stored: Option<&str>, want: &Option<String>) -> bool {
    match want {
        None => true,
        Some(want) => stored == Some(want.as_str()) && super::analyst_key(want),
    }
}

fn label_matches(stored: Option<&str>, safe: fn(&str) -> bool, want: &Option<String>) -> bool {
    match want {
        None => true,
        Some(want) => stored.is_some_and(|text| kept_label(text, safe) && text == want),
    }
}

fn worker_matches(stored: Option<u64>, want: Option<u64>) -> bool {
    match want {
        None => true,
        Some(want) => stored == Some(want),
    }
}

/// Whether one stored or projected row satisfies the request's scope and
/// filters. An exact label filter compares the label the projection would
/// emit, so a stored label that nulls out never matches and no page can
/// carry a nulled label behind its own filter.
fn row_matches(value: &Value, request: &ReplayRequest) -> bool {
    if !workspace_matches(value.get("workspace").and_then(Value::as_str), &request.key)
        || !label_matches(
            value.get("source").and_then(Value::as_str),
            super::safe_source,
            &request.source,
        )
        || !label_matches(
            value.get("agent").and_then(Value::as_str),
            safe_agent,
            &request.agent,
        )
        || !label_matches(
            value.get("controller").and_then(Value::as_str),
            safe_controller,
            &request.controller,
        )
        || !exact_matches(
            value.get("instance").and_then(Value::as_str),
            &request.instance,
        )
        || !exact_matches(value.get("kind").and_then(Value::as_str), &request.kind)
        || !worker_matches(value.get("worker").and_then(Value::as_u64), request.worker)
    {
        return false;
    }
    true
}

/// Rebuilds one stored row from the emitter's allowlist. Unknown fields
/// and measure entries outside their producer types are dropped, so no
/// stored path, error text or payload field can surface; a known field
/// of the wrong type, an unknown kind, an instance that is not the 32
/// hex identity, or an outcome or tool word outside the emitter
/// vocabulary fails the row; a workspace that is not a well-formed
/// opaque key and a path-like or control-containing label null out.
/// `at` is re-rendered from `atMs` with the shared formatter, never
/// echoed from storage. The projected row must still match the request,
/// so a replaced line can never pass behind its recorded key. Segment
/// ownership is storage provenance, not authentication: the same user
/// can write any byte, so every value is checked against what the
/// collector can emit.
fn project_event(value: Value, request: &ReplayRequest) -> Option<Value> {
    let stored = value.as_object()?;
    let kind = stored.get("kind")?.as_str()?;
    if !kind_allowed(kind) {
        return None;
    }
    let instance = stored.get("instance")?.as_str()?;
    let at_ms = stored.get("atMs")?.as_u64()?;
    if !instance_valid(instance) {
        return None;
    }
    let mut row = serde_json::Map::new();
    for name in ["seq", "worker", "turn"] {
        if let Some(value) = stored.get(name) {
            row.insert(name.into(), number_or_null(Some(value))?);
        }
    }
    row.insert("kind".into(), json!(kind));
    row.insert("at".into(), json!(rfc3339(u128::from(at_ms))));
    row.insert("atMs".into(), json!(at_ms));
    row.insert("instance".into(), json!(instance));
    match stored.get("workspace") {
        None | Some(Value::Null) => {}
        Some(value) => {
            let key = value
                .as_str()
                .filter(|key| crate::telemetry::analyst_key(key));
            row.insert(
                "workspace".into(),
                key.map(|key| json!(key)).unwrap_or(Value::Null),
            );
        }
    }
    if let Some(value) = stored.get("source") {
        row.insert(
            "source".into(),
            label_or_null(Some(value), super::safe_source)?,
        );
    }
    if let Some(value) = stored.get("agent") {
        row.insert("agent".into(), label_or_null(Some(value), safe_agent)?);
    }
    if let Some(value) = stored.get("controller") {
        row.insert(
            "controller".into(),
            label_or_null(Some(value), safe_controller)?,
        );
    }
    if kind == "fallback" {
        row.insert(
            "fromSource".into(),
            label_or_null(stored.get("fromSource"), super::safe_source)?,
        );
        row.insert(
            "toSource".into(),
            label_or_null(stored.get("toSource"), super::safe_source)?,
        );
    }
    match stored.get("measure") {
        None | Some(Value::Null) => {}
        Some(Value::Object(entries)) => {
            let mut clean = serde_json::Map::new();
            for (name, value) in entries {
                if let Some(typed) = producer_measure(name, value) {
                    clean.insert(name.clone(), typed);
                }
            }
            row.insert("measure".into(), Value::Object(clean));
        }
        Some(_) => return None,
    }
    match stored.get("outcome") {
        None | Some(Value::Null) => {}
        Some(Value::String(outcome)) if outcome_allowed(kind, outcome) => {
            row.insert("outcome".into(), json!(outcome));
        }
        Some(_) => return None,
    }
    match stored.get("tool") {
        None | Some(Value::Null) => {}
        Some(tool) => {
            let key = tool.get("key").and_then(Value::as_u64);
            let kind = tool.get("kind").and_then(Value::as_str);
            let status = tool.get("status").and_then(Value::as_str);
            match (key, kind, status) {
                (Some(key), Some(kind), Some(status)) if tool_allowed(kind, status) => {
                    row.insert(
                        "tool".into(),
                        json!({ "key": key, "kind": kind, "status": status }),
                    );
                }
                _ => return None,
            }
        }
    }
    let row = Value::Object(row);
    row_matches(&row, request).then_some(row)
}

/// The accounted cost of the fixed events reply members around the rows
/// array: the reply shell, maximum-length `u64` bounds and coverage
/// counters, a 32-hex workspace key with the label `analyst_workspace`
/// emits, and a maximum-length cursor token (`<32-hex instance>-<32-hex
/// suffix>`). `ipc::page_bytes` counts the compact structured copy and
/// the escaped MCP text copy under the shared half-frame budget.
fn events_fixed_bytes() -> usize {
    static FIXED: LazyLock<usize> = LazyLock::new(|| {
        let key = "0".repeat(32);
        let token = format!("{}-{}", "0".repeat(32), "0".repeat(32));
        let skeleton = json!({
            "v": 1,
            "workspace": super::analyst_workspace(&key),
            "from": u64::MAX,
            "to": u64::MAX,
            "retainedFrom": u64::MAX,
            "events": [],
            "cursor": token,
            "coverage": { "gaps": u64::MAX, "lost": u64::MAX },
        });
        crate::ipc::page_bytes(&skeleton.to_string())
    });
    *FIXED
}

fn gap_envelope(instance: &str, after_seq: Option<u64>, lost: Option<u64>, now: u64) -> String {
    json!({
        "kind": "gap",
        "at": rfc3339(u128::from(now)),
        "atMs": now,
        "instance": instance,
        "seq": after_seq,
        "measure": { "afterSeq": after_seq, "lost": lost },
        "workspace": Value::Null,
    })
    .to_string()
}

fn segment_name(ms: u64) -> String {
    format!("seg-{ms}.jsonl")
}

fn parse_segment_name(name: &str) -> Option<u64> {
    name.strip_prefix("seg-")?
        .strip_suffix(".jsonl")?
        .parse()
        .ok()
}

/// Whether a directory entry is a regular private file of this user: the
/// safe-segment predicate every scan and open shares.
fn segment_accepted(metadata: &fs::Metadata, uid: u32) -> bool {
    metadata.is_file() && metadata.uid() == uid && metadata.mode() & 0o077 == 0
}

/// Whether an open descriptor is a segment this process may use: an
/// accepted private file of this user, the same inode the path check
/// saw when one is given, and for a writable open a single link so no
/// other name aliases bytes the writer may extend.
fn segment_open_accepted(
    metadata: &fs::Metadata,
    uid: u32,
    expected: Option<(u64, u64)>,
    writable: bool,
) -> bool {
    segment_accepted(metadata, uid)
        && expected.is_none_or(|(dev, ino)| metadata.dev() == dev && metadata.ino() == ino)
        && (!writable || metadata.nlink() == 1)
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;
