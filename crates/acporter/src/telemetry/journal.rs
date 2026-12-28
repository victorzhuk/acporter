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

use crate::telemetry::history::{EventPosition, check_private_dir, ensure_private_dir};
use crate::telemetry::rfc3339;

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

/// The agent name shape of `session::registry`: lower-case words with
/// digits and dashes, at most 64 characters.
pub(super) fn safe_agent(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && name.chars().count() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Safe controller identifier (`[a-z][a-z0-9-]{0,63}`), accepting configured
/// hosts such as `zcode` across reloads while rejecting paths, spaces,
/// controls, and oversized strings.
pub(super) fn safe_controller(text: &str) -> bool {
    safe_agent(text)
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
mod tests {
    use std::ffi::CString;
    use std::fs;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use serde_json::{Value, json};

    use super::{
        Caps, Clock, Command, IDLE_TICK, Journal, MAX_LINE, ReplayError, ReplayPage, ReplayRequest,
        Writer, project_event, real_clock, scan_segment, segment_name,
    };
    use crate::endpoint::current_uid;

    const INSTANCE: &str = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6";

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|since| since.as_millis() as u64)
            .unwrap_or(0)
    }

    fn observation(seq: u64, at_ms: u64) -> Value {
        json!({
            "kind": "turn_started",
            "seq": seq,
            "atMs": at_ms,
            "instance": INSTANCE,
            "workspace": Value::Null,
        })
    }

    fn uid() -> u32 {
        current_uid().expect("the user identity")
    }

    /// Writes one owned private segment with compact JSON lines.
    fn seed_segment(root: &Path, ms: u64, lines: &[Value]) {
        let mut body = String::new();
        for line in lines {
            body.push_str(&line.to_string());
            body.push('\n');
        }
        let path = root.join(segment_name(ms));
        fs::write(&path, body).expect("the segment");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("the mode");
    }

    fn row(seq: u64, at_ms: u64, kind: &str, workspace: Value) -> Value {
        json!({
            "seq": seq,
            "kind": kind,
            "atMs": at_ms,
            "instance": INSTANCE,
            "workspace": workspace,
            "measure": {},
        })
    }

    fn gap(seq: u64, at_ms: u64, lost: Value) -> Value {
        json!({
            "seq": seq,
            "kind": "gap",
            "atMs": at_ms,
            "instance": INSTANCE,
            "workspace": Value::Null,
            "measure": { "afterSeq": seq, "lost": lost },
        })
    }

    fn replay_request(limit: usize) -> ReplayRequest {
        ReplayRequest {
            from: 0,
            to: u64::MAX,
            key: None,
            source: None,
            agent: None,
            controller: None,
            instance: None,
            worker: None,
            kind: None,
            limit,
            prefix: None,
            resume: None,
            floor: 0,
        }
    }

    fn seqs(page: &ReplayPage) -> Vec<u64> {
        page.rows
            .iter()
            .map(|row| row.get("seq").and_then(Value::as_u64).unwrap_or(u64::MAX))
            .collect()
    }

    #[test]
    fn replay_orders_rows_counts_hidden_gaps_and_freezes_the_prefix() {
        let (dir, root) = private_root();
        let older = root.clone();
        seed_segment(
            &older,
            1000,
            &[
                row(1, 1005, "turn_started", Value::Null),
                row(2, 1005, "tool_call", Value::Null),
                gap(3, 1010, json!(2)),
            ],
        );
        seed_segment(&root, 2000, &[row(4, 1005, "turn_started", Value::Null)]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(2000, 1 << 20);
        let page = journal.replay(&replay_request(10)).expect("the page");
        // Newest atMs first; the 1005 tie breaks by seq inside the same
        // instance, and the gap envelope at 1010 leads.
        assert_eq!(seqs(&page), [3, 4, 2, 1]);
        assert_eq!(page.retained_from, Some(1000));
        assert_eq!(page.gaps, 1);
        assert_eq!(page.lost, Some(2));

        // The kind filter hides the envelope; coverage still counts it.
        let mut request = replay_request(10);
        request.kind = Some("turn_started".to_owned());
        let page = journal.replay(&request).expect("the filtered page");
        assert_eq!(seqs(&page), [4, 1]);
        assert_eq!(page.gaps, 1);

        // A frozen prefix shorter than the newest segment drops its tail.
        let tail = fs::symlink_metadata(root.join(segment_name(2000)))
            .expect("the segment")
            .len()
            - 1;
        let mut request = replay_request(10);
        request.prefix = Some((2000, tail));
        let page = journal.replay(&request).expect("the frozen page");
        assert_eq!(seqs(&page), [3, 2, 1]);
        drop(journal);
        drop(dir);
    }

    #[test]
    fn replay_pages_strictly_below_the_position_and_expires_on_pruned_rows() {
        let (dir, root) = private_root();
        seed_segment(
            &root,
            1000,
            &[
                row(1, 1010, "turn_started", Value::Null),
                row(2, 1020, "turn_started", Value::Null),
                row(3, 1030, "turn_started", Value::Null),
            ],
        );
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let first = journal.replay(&replay_request(2)).expect("the first page");
        assert_eq!(seqs(&first), [3, 2]);
        assert_eq!(first.floor, 1);

        // The continuation resumes strictly below the emitted position and
        // stores the eligible count below its own position.
        let mut request = replay_request(2);
        request.resume = first.position.clone();
        request.floor = first.floor;
        let second = journal.replay(&request).expect("the second page");
        assert_eq!(seqs(&second), [1]);
        assert_eq!(second.floor, 0);

        // A count above the retained rows means the chain expired.
        let mut request = replay_request(2);
        request.resume = first.position;
        request.floor = 2;
        assert!(matches!(
            journal.replay(&request),
            Err(ReplayError::ExpiredCursor)
        ));
        drop(journal);
        drop(dir);
    }

    #[test]
    fn projection_allowlists_the_emitter_shape() {
        let mut stored = row(1, 1005, "turn_started", json!("abc123"));
        // A stored `at` never echoes: the projection re-renders it from
        // `atMs`, so hostile text in the field cannot surface.
        stored["at"] = json!("/home/zhuk/secret");
        stored["path"] = json!("/home/zhuk/secret");
        stored["measure"] = json!({ "warm": true, "bogus": 1, "elapsedMs": 12 });
        let projected = project_event(stored, &replay_request(10)).expect("the row");
        assert_eq!(projected["workspace"], json!("abc123"));
        assert_eq!(projected["at"], json!("1970-01-01T00:00:01.005Z"));
        assert_eq!(
            projected["measure"],
            json!({ "warm": true, "elapsedMs": 12 })
        );
        assert_eq!(projected.get("path"), None);

        let masked = project_event(
            row(2, 1006, "turn_started", json!("/home/zhuk/secret")),
            &replay_request(10),
        )
        .expect("the row");
        assert_eq!(masked["workspace"], Value::Null);

        assert_eq!(
            project_event(row(3, 1007, "mystery", Value::Null), &replay_request(10)),
            None
        );
    }

    #[test]
    fn projection_enforces_producer_types_and_labels() {
        // The exit measures are numbers: the numeric `Exit.status` of the
        // emitter survives, the string form of a tampered row drops.
        let mut closed = row(1, 1008, "worker_closed", Value::Null);
        closed["measure"] = json!({
            "expected": true,
            "oom": false,
            "exitCode": 0,
            "exitStatus": 137,
        });
        let projected = project_event(closed, &replay_request(10)).expect("the row");
        assert_eq!(
            projected["measure"],
            json!({
                "expected": true,
                "oom": false,
                "exitCode": 0,
                "exitStatus": 137,
            })
        );
        assert!(projected["measure"]["exitStatus"].is_u64());

        let mut forged = row(2, 1009, "worker_closed", Value::Null);
        forged["measure"] = json!({ "exitStatus": "signal 9 carried secrets", "lost": "many" });
        let projected = project_event(forged, &replay_request(10)).expect("the row");
        assert_eq!(projected["measure"], json!({}));

        // Labels survive when safe: a multiword unbounded source, a
        // registry-shaped agent, a known controller host.
        let mut labeled = row(3, 1010, "tool_call", Value::Null);
        labeled["source"] = json!("web crawler");
        labeled["agent"] = json!("web-agent");
        labeled["controller"] = json!("omp");
        labeled["outcome"] = json!("failed");
        labeled["tool"] = json!({ "key": 7, "kind": "read", "status": "completed" });
        let projected = project_event(labeled, &replay_request(10)).expect("the row");
        assert_eq!(projected["source"], json!("web crawler"));
        assert_eq!(projected["agent"], json!("web-agent"));
        assert_eq!(projected["controller"], json!("omp"));
        assert_eq!(projected["outcome"], json!("failed"));
        assert_eq!(
            projected["tool"],
            json!({ "key": 7, "kind": "read", "status": "completed" })
        );

        // Path-like, malformed and non-slug labels null out; the row
        // itself stays.
        let mut hostile = row(4, 1011, "tool_call", Value::Null);
        hostile["source"] = json!("/home/zhuk/secret");
        hostile["agent"] = json!("Not An Agent");
        hostile["controller"] = json!("/usr/bin/host");
        let projected = project_event(hostile, &replay_request(10)).expect("the row");
        assert_eq!(projected["source"], Value::Null);
        assert_eq!(projected["agent"], Value::Null);
        assert_eq!(projected["controller"], Value::Null);

        for bad in ["Mystery Host", "ctrl\u{0007}", "9host", &"a".repeat(65)] {
            let mut non_slug = row(4, 1011, "tool_call", Value::Null);
            non_slug["controller"] = json!(bad);
            let projected = project_event(non_slug, &replay_request(10)).expect("the row");
            assert_eq!(projected["controller"], Value::Null, "rejected {bad:?}");
        }

        let mut configured = row(4, 1011, "tool_call", Value::Null);
        configured["controller"] = json!("zcode");
        let mut req = replay_request(10);
        req.controller = Some("zcode".to_owned());
        let projected = project_event(configured, &req).expect("zcode survives replay");
        assert_eq!(projected["controller"], json!("zcode"));

        let mut control = row(5, 1012, "tool_call", Value::Null);
        control["source"] = json!("log\u{0007}\u{001b}[31m");
        let projected = project_event(control, &replay_request(10)).expect("the row");
        assert_eq!(projected["source"], Value::Null);

        // Words outside the emitter vocabularies fail the row.
        let mut lie = row(6, 1013, "turn_ended", Value::Null);
        lie["outcome"] = json!("exploded /home/zhuk/secret");
        assert_eq!(project_event(lie, &replay_request(10)), None);

        let mut alien_tool = row(7, 1014, "tool_call", Value::Null);
        alien_tool["tool"] = json!({ "key": 1, "kind": "read /etc/shadow", "status": "completed" });
        assert_eq!(project_event(alien_tool, &replay_request(10)), None);

        // The instance is the 32-hex identity; anything else fails.
        let mut alien = row(8, 1015, "turn_started", Value::Null);
        alien["instance"] = json!("jtest");
        assert_eq!(project_event(alien, &replay_request(10)), None);
    }

    #[test]
    fn replay_preserves_fallback_labels_and_nulls_absent_or_rejected() {
        let (dir, root) = private_root();
        let mut valid = row(1, 1010, "fallback", Value::Null);
        valid["source"] = json!("peer");
        valid["fromSource"] = json!("peer");
        valid["toSource"] = json!("peer3");
        valid["controller"] = json!("zcode");
        valid["outcome"] = json!("start_failed");
        let mut rejected = row(2, 1020, "fallback", Value::Null);
        rejected["source"] = json!("/home/zhuk/secret");
        rejected["fromSource"] = json!("../peer");
        rejected["toSource"] = json!("peer\u{0007}");
        rejected["controller"] = json!("/usr/bin/host");
        rejected["outcome"] = json!("worker_failed");
        let absent = row(3, 1030, "fallback", Value::Null);
        seed_segment(&root, 1000, &[valid, rejected, absent]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let page = journal
            .replay(&replay_request(10))
            .expect("the fallback page");
        assert_eq!(seqs(&page), [3, 2, 1]);
        let valid = &page.rows[2];
        assert_eq!(valid["source"], json!("peer"));
        assert_eq!(valid["fromSource"], json!("peer"));
        assert_eq!(valid["toSource"], json!("peer3"));
        assert_eq!(valid["controller"], json!("zcode"));
        assert_eq!(valid["outcome"], json!("start_failed"));
        let rejected = &page.rows[1];
        assert_eq!(rejected["source"], Value::Null);
        assert_eq!(rejected["fromSource"], Value::Null);
        assert_eq!(rejected["toSource"], Value::Null);
        assert_eq!(rejected["controller"], Value::Null);
        assert_eq!(rejected["outcome"], json!("worker_failed"));
        let absent = &page.rows[0];
        assert_eq!(absent["fromSource"], Value::Null);
        assert_eq!(absent["toSource"], Value::Null);
        assert!(absent.get("outcome").is_none());
        drop(journal);
        drop(dir);
    }

    #[test]
    fn replay_skips_unprojectable_rows_without_contaminating_the_page() {
        let (dir, root) = private_root();
        let mut bad_kind = row(1, 1010, "mystery", Value::Null);
        bad_kind["source"] = json!("peer");
        let mut bad_outcome = row(2, 1020, "turn_ended", Value::Null);
        bad_outcome["source"] = json!("peer");
        bad_outcome["outcome"] = json!("exploded");
        let mut bad_tool = row(3, 1030, "tool_call", Value::Null);
        bad_tool["tool"] = json!({ "key": 1, "kind": "read /etc/shadow", "status": "completed" });
        let mut bad_label = row(4, 1040, "turn_started", Value::Null);
        bad_label["source"] = json!({ "path": "/home/zhuk/secret" });
        let mut bad_fallback = row(5, 1050, "fallback", Value::Null);
        bad_fallback["outcome"] = json!("cancelled");
        let mut bad_gap = gap(6, 1060, json!(2));
        bad_gap["measure"] = json!("many");
        let valid = row(7, 1070, "turn_started", Value::Null);
        let mut valid_peer = row(8, 1080, "tool_call", Value::Null);
        valid_peer["source"] = json!("peer");
        seed_segment(
            &root,
            1000,
            &[
                bad_kind,
                bad_outcome,
                bad_tool,
                bad_label,
                bad_fallback,
                bad_gap,
                valid,
                valid_peer,
            ],
        );
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let page = journal.replay(&replay_request(2)).expect("the mixed page");
        assert_eq!(seqs(&page), [8, 7]);
        assert_eq!(page.floor, 0);
        assert_eq!(page.gaps, 0);

        let mut filtered = replay_request(10);
        filtered.source = Some("peer".to_owned());
        let page = journal.replay(&filtered).expect("the filtered page");
        assert_eq!(seqs(&page), [8]);
        assert_eq!(page.floor, 0);
        assert_eq!(page.gaps, 0);
        drop(journal);
        drop(dir);
    }

    #[test]
    fn replay_counts_unknown_gap_loss_and_drops_the_bad_measure() {
        let (dir, root) = private_root();
        seed_segment(&root, 1000, &[gap(1, 1010, json!("many"))]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(page.gaps, 1);
        assert_eq!(page.lost, None);
        assert_eq!(page.rows[0]["measure"], json!({ "afterSeq": 1 }));
        drop(journal);
        drop(dir);
    }

    #[test]
    fn replay_saturates_a_maximal_gap_loss() {
        let (_dir, root) = private_root();
        seed_segment(
            &root,
            1000,
            &[gap(1, 1010, json!(u64::MAX)), gap(2, 1020, json!(u64::MAX))],
        );
        let journal =
            Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
        journal.seed_prefix(1000, 1 << 20);
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(page.gaps, 2);
        assert_eq!(page.lost, Some(u64::MAX));
        assert_eq!(seqs(&page), [2, 1]);
        drop(journal);
    }

    #[test]
    fn an_empty_window_returns_an_empty_page() {
        let (dir, root) = private_root();
        seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let mut request = replay_request(10);
        request.from = 1005;
        request.to = 1005;
        let page = journal.replay(&request).expect("the page");
        assert!(page.rows.is_empty());
        assert_eq!(page.gaps, 0);
        assert_eq!(page.lost, Some(0));
        assert_eq!(page.position, None);
        assert_eq!(page.floor, 0);
        drop(journal);
        drop(dir);
    }

    #[test]
    fn a_missing_lazy_directory_is_an_empty_first_page() {
        let dir = tempfile::tempdir().expect("the temp dir");
        let root = dir.path().join("journal");
        let journal =
            Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert!(page.rows.is_empty());
        assert_eq!(page.retained_from, None);
        // A frozen prefix needs the storage it points into.
        let mut request = replay_request(10);
        request.prefix = Some((1000, 10));
        assert!(matches!(
            journal.replay(&request),
            Err(ReplayError::Unavailable)
        ));
        drop(journal);
        drop(dir);
    }

    #[test]
    fn replay_excludes_a_known_unsafe_segment() {
        let (dir, root) = private_root();
        seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
        let foreign = root.join(segment_name(500));
        fs::write(
            &foreign,
            row(0, 500, "turn_started", Value::Null).to_string(),
        )
        .expect("the segment");
        fs::set_permissions(&foreign, fs::Permissions::from_mode(0o644)).expect("the mode");
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(seqs(&page), [1]);
        assert_eq!(page.retained_from, Some(1000));
        drop(journal);
        drop(dir);
    }

    #[test]
    fn a_listed_segment_turned_unsafe_fails_the_scan() {
        let (dir, root) = private_root();
        let path = root.join(segment_name(1000));
        let body = format!("{}\n", row(1, 1005, "turn_started", Value::Null));
        fs::write(&path, body).expect("the segment");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("the mode");
        let mut lines = 0;
        scan_segment(&path, uid(), None, MAX_LINE, &mut |_offset, _bytes| {
            lines += 1
        })
        .expect("the accepted segment");
        assert_eq!(lines, 1);
        let err = scan_segment(&path, uid() ^ 1, None, MAX_LINE, &mut |_, _| {
            panic!("a segment with a mismatched owner must not be read");
        })
        .expect_err("the segment owner differs from the journal owner");
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        // The listing accepted this segment; once a safety check fails, the
        // scan fails with it instead of returning a clean partial page.
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("the mode");
        assert!(
            scan_segment(&path, uid(), None, MAX_LINE, &mut |_offset, _bytes| panic!(
                "no line may be read behind a failed check"
            ))
            .is_err()
        );
        drop(dir);
    }

    #[test]
    fn an_exact_label_filter_matches_only_projected_labels() {
        let (dir, root) = private_root();
        let mut escaped = row(1, 1005, "turn_started", Value::Null);
        escaped["source"] = json!("../escape");
        let mut named = row(2, 1005, "turn_started", Value::Null);
        named["source"] = json!("codex");
        let mut slashed = row(3, 1005, "turn_started", Value::Null);
        slashed["source"] = json!("a/b");
        seed_segment(&root, 1000, &[escaped, named, slashed]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        journal.seed_prefix(1000, 1 << 20);

        // The filter naming a stored label the projection nulls matches
        // nothing: no row may surface carrying `source: null` behind its
        // own filter.
        let mut request = replay_request(10);
        request.source = Some("a/b".to_owned());
        let page = journal.replay(&request).expect("the page");
        assert!(page.rows.is_empty());
        assert_eq!(page.floor, 0);

        // The safe label keeps its row and its value.
        let mut request = replay_request(10);
        request.source = Some("codex".to_owned());
        let page = journal.replay(&request).expect("the page");
        assert_eq!(seqs(&page), [2]);
        assert_eq!(page.rows[0]["source"], json!("codex"));

        // Without a filter the unsafe stored labels emit nulled.
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(seqs(&page), [3, 2, 1]);
        assert_eq!(page.rows[0]["source"], Value::Null);
        assert_eq!(page.rows[1]["source"], json!("codex"));
        assert_eq!(page.rows[2]["source"], Value::Null);
        drop(journal);
        drop(dir);
    }

    #[test]
    fn the_committed_prefix_publishes_and_samples_as_one_pair() {
        let journal = Journal::producer_only(INSTANCE, None, uid(), stable_caps(), real_clock()).0;
        journal.seed_prefix(1000, 100);
        assert_eq!(journal.prefix_sample(), (1000, 100));
        journal.add_prefix_bytes(50);
        assert_eq!(journal.prefix_sample(), (1000, 150));
        drop(journal);
    }

    #[test]
    fn the_page_stops_at_the_array_budget_and_counts_the_rest() {
        let (dir, root) = private_root();
        let source = "x".repeat(128);
        assert!(crate::telemetry::safe_source(&source));
        let seeded = 2000u64;
        let mut lines = Vec::with_capacity(seeded as usize);
        let mut prefix_bytes = 0u64;
        for seq in 1..=seeded {
            let mut line = row(seq, 1000 + seq, "turn_started", Value::Null);
            // A safe label at the source cap keeps each projected row large
            // enough that the array budget binds within the public limit.
            line["source"] = json!(source);
            prefix_bytes += line.to_string().len() as u64 + 1;
            lines.push(line);
        }
        seed_segment(&root, 1000, &lines);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        // The frozen prefix covers every seeded byte, so truncation cannot
        // explain the pagination.
        journal.seed_prefix(1000, prefix_bytes);
        let page = journal
            .replay(&replay_request(seeded as usize))
            .expect("the page");
        assert!(page.rows.len() < seeded as usize);
        let total: usize = page
            .rows
            .iter()
            .map(|row| crate::ipc::page_bytes(&row.to_string()))
            .sum();
        assert!(
            total <= crate::ipc::page_budget().saturating_sub(super::events_fixed_bytes()),
            "the rows fit under the budget left by the fixed events wrapper"
        );
        assert_eq!(page.floor, seeded - page.rows.len() as u64);
        assert_eq!(seqs(&page)[0], seeded);
        assert!(
            page.rows
                .iter()
                .all(|row| row.get("source") == Some(&json!(source))),
            "every emitted row keeps its valid source label"
        );
        drop(journal);
        drop(dir);
    }

    /// Every line across the segments, oldest segment first.
    fn journal_lines(root: &Path) -> Vec<String> {
        let mut lines = Vec::new();
        for (_, path) in segment_paths(root) {
            let Ok(metadata) = fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.file_type().is_symlink() {
                continue;
            }
            let Ok(text) = fs::read_to_string(&path) else {
                continue;
            };
            lines.extend(
                text.lines()
                    .filter(|line| !line.is_empty())
                    .map(str::to_owned),
            );
        }
        lines
    }

    fn segment_paths(root: &Path) -> Vec<(u64, PathBuf)> {
        let Ok(entries) = fs::read_dir(root) else {
            return Vec::new();
        };
        let mut segments: Vec<(u64, PathBuf)> = entries
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().to_string();
                let name = name
                    .strip_prefix("seg-")?
                    .strip_suffix(".jsonl")?
                    .to_string();
                Some((name.parse::<u64>().expect("segment millis"), entry.path()))
            })
            .collect();
        segments.sort_by_key(|(ms, _)| *ms);
        segments
    }

    fn mode_of(path: &Path) -> u32 {
        fs::symlink_metadata(path)
            .expect("the path")
            .permissions()
            .mode()
            & 0o777
    }

    fn wait_for(mut check: impl FnMut() -> bool) -> bool {
        for _ in 0..600 {
            if check() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        check()
    }

    /// Retention and byte caps that never prune, for fixtures with ancient
    /// segment names or a shifted clock.
    fn stable_caps() -> Caps {
        Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        }
    }

    fn private_root() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        fs::create_dir(&root).expect("the journal directory");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
        (dir, root)
    }

    /// A journal directory whose newest segment ends mid-line.
    fn truncated_root() -> (tempfile::TempDir, PathBuf) {
        let (dir, root) = private_root();
        let segment = root.join("seg-5000.jsonl");
        fs::write(
            &segment,
            "{\"kind\":\"t\",\"seq\":7,\"atMs\":1,\"instance\":\"jtest\"}\n{\"kind\":\"t\",\"seq\":8,\"at",
        )
        .expect("the segment");
        fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
        (dir, root)
    }

    /// A journal directory whose only segment line is incomplete, so the
    /// recovery gap has no known boundary or loss count.
    fn truncated_unknown_root() -> (tempfile::TempDir, PathBuf) {
        let (dir, root) = private_root();
        let segment = root.join("seg-5000.jsonl");
        fs::write(&segment, "{\"kind\":\"t\",\"seq\":8,\"at").expect("the segment");
        fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
        (dir, root)
    }

    /// A writer driven on the test thread over the channels of a
    /// producer-only journal, so every step is synchronous.
    fn driven_writer(journal: &Journal, _root: PathBuf, caps: Caps, clock: Clock) -> Writer {
        Writer {
            instance: INSTANCE.to_owned(),
            scan: Arc::clone(&journal.scan),
            caps,
            clock,
            available: Arc::clone(&journal.available),
            status: Arc::clone(&journal.status),
            dropped: Arc::clone(&journal.dropped),
            producer: Arc::clone(&journal.producer),
            done: std::sync::mpsc::channel().0,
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
            prune_sweeps: 0,
        }
    }

    fn fresh_segment(root: &Path) -> PathBuf {
        let paths = segment_paths(root);
        paths
            .last()
            .map(|(_, path)| path.clone())
            .expect("a segment")
    }

    #[test]
    fn journal_writes_private_dir_and_segments() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        journal.publish(&observation(1, now_ms()));
        journal.stop();

        assert_eq!(mode_of(&root), 0o700);
        let paths = segment_paths(&root);
        assert_eq!(paths.len(), 1);
        assert_eq!(mode_of(&paths[0].1), 0o600);
        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 1);
        let line: Value = serde_json::from_str(&lines[0]).expect("the line");
        assert_eq!(line["seq"], 1);
        assert_eq!(line["kind"], "turn_started");
        let health = journal.health();
        assert_eq!(health.state, "ok");
        assert_eq!(health.dropped, 0);
        assert_eq!(health.gaps, 0);
        assert_eq!(health.last_error, None);
        assert_eq!(health.retained_bytes, lines[0].len() as u64 + 1);
    }

    #[test]
    fn retained_from_is_available_on_the_first_write() {
        let (_dir, root) = private_root();
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        journal.publish(&observation(1, now_ms()));
        let appeared = wait_for(|| journal.health().retained_from.is_some());
        journal.stop();

        assert!(appeared, "the first write publishes the retained window");
        let name = fresh_segment(&root)
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(super::parse_segment_name)
            .expect("the segment name");
        assert_eq!(journal.health().retained_from, Some(name));
    }

    #[test]
    fn journal_refuses_a_symlinked_directory() {
        let dir = tempfile::tempdir().expect("scratch");
        let target = dir.path().join("target");
        fs::create_dir(&target).expect("the target");
        let root = dir.path().join("journal");
        symlink(&target, &root).expect("the symlink");
        let journal =
            Journal::start_for_test(INSTANCE, Some(root), uid(), Caps::PRODUCTION, real_clock());
        journal.publish(&observation(1, now_ms()));
        journal.stop();

        let health = journal.health();
        assert_eq!(health.state, "unavailable");
        assert_eq!(health.last_error, Some("unsafe_directory"));
        assert_eq!(fs::read_dir(&target).expect("the target").count(), 0);
    }

    #[test]
    fn journal_skips_unsafe_segments() {
        let (dir, root) = private_root();
        fs::write(dir.path().join("payload"), b"outside the journal").expect("the payload");
        symlink(dir.path().join("payload"), root.join("seg-1000.jsonl")).expect("the symlink");
        fs::create_dir(root.join("seg-1001.jsonl")).expect("the directory segment");
        fs::write(
            root.join("seg-1002.jsonl"),
            "{\"kind\":\"t\",\"seq\":5,\"atMs\":1,\"instance\":\"jtest\"}\n",
        )
        .expect("the complete segment");
        fs::set_permissions(
            root.join("seg-1002.jsonl"),
            fs::Permissions::from_mode(0o600),
        )
        .expect("the mode");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        journal.publish(&observation(7, now_ms()));
        journal.stop();

        let health = journal.health();
        assert_eq!(health.state, "ok", "the healthy append recovers the state");
        assert_eq!(health.last_error, Some("unsafe_segment"));
        assert!(
            fs::symlink_metadata(root.join("seg-1000.jsonl"))
                .expect("the symlink")
                .file_type()
                .is_symlink()
        );
        assert!(
            fs::symlink_metadata(root.join("seg-1001.jsonl"))
                .expect("the directory")
                .is_dir()
        );
        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("\"seq\":5"));
        assert!(lines[1].contains("\"seq\":7"));
    }

    #[test]
    fn unsafe_mode_segments_are_never_opened_or_repaired() {
        let (_dir, root) = private_root();
        let open_segment = root.join("seg-1000.jsonl");
        fs::write(
            &open_segment,
            "{\"kind\":\"t\",\"seq\":5,\"atMs\":1,\"instance\":\"jtest\"}\n",
        )
        .expect("the segment");
        fs::set_permissions(&open_segment, fs::Permissions::from_mode(0o644))
            .expect("the loose mode");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        journal.publish(&observation(7, now_ms()));
        journal.stop();

        assert_eq!(
            mode_of(&open_segment),
            0o644,
            "an unsafe entry is never chmoded"
        );
        let text = fs::read_to_string(&open_segment).expect("the segment");
        assert_eq!(text.lines().count(), 1, "an unsafe entry is never written");
        let health = journal.health();
        assert_eq!(health.last_error, Some("unsafe_segment"));
        let (ms, _) = segment_paths(&root)
            .into_iter()
            .find(|(seg_ms, _)| *seg_ms > 1000)
            .expect("a fresh private segment");
        assert!(ms > 1000);
        assert_eq!(mode_of(&root.join(super::segment_name(ms))), 0o600);
    }

    #[test]
    fn journal_recovers_a_truncated_tail() {
        let (_dir, root) = truncated_root();
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        journal.publish(&observation(9, now_ms()));
        journal.stop();

        let health = journal.health();
        assert_eq!(health.last_error, Some("truncated_tail"));
        assert_eq!(health.gaps, 1);
        let broken = fs::read_to_string(root.join("seg-5000.jsonl")).expect("the segment");
        assert!(
            broken.ends_with("\"seq\":8,\"at"),
            "the truncated bytes stay"
        );
        let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
        let lines: Vec<&str> = fresh.lines().collect();
        assert_eq!(lines.len(), 2);
        let gap: Value = serde_json::from_str(lines[0]).expect("the gap");
        assert_eq!(gap["kind"], "gap");
        assert_eq!(gap["seq"], 7);
        assert_eq!(gap["measure"]["afterSeq"], 7);
        assert!(gap["measure"]["lost"].is_null());
        assert_eq!(gap["workspace"], Value::Null);
        assert_eq!(gap["instance"], INSTANCE);
        let line: Value = serde_json::from_str(lines[1]).expect("the line");
        assert_eq!(line["seq"], 9);
    }

    #[test]
    fn immediate_replay_after_startup_sees_recovered_segments() {
        let (_dir, root) = private_root();
        seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(seqs(&page), [1]);
        assert_eq!(page.retained_from, Some(1000));
        journal.stop();
    }

    #[test]
    fn journal_rotates_at_the_byte_cap_and_prunes_closed_segments() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 4096,
            journal_bytes: 256,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        for seq in 1..=10 {
            journal.publish(&json!({
                "kind": "turn_started",
                "seq": seq,
                "atMs": now_ms(),
                "instance": INSTANCE,
                "workspace": Value::Null,
                "pad": "x".repeat(60),
            }));
        }
        journal.stop();

        let paths = segment_paths(&root);
        assert_eq!(paths.len(), 1, "closed segments past the cap are pruned");
        let total: u64 = fs::read_dir(&root)
            .expect("the journal directory")
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
            .map(|metadata| metadata.len())
            .sum();
        assert_eq!(journal.health().retained_bytes, total);
        assert!(total <= 256, "the cap includes the active segment");
        let last = fs::read_to_string(&paths[0].1).expect("the segment");
        assert!(last.contains("\"seq\":10"));
    }

    #[test]
    fn prune_keeps_unremovable_bytes_in_health() {
        let (_dir, root) = private_root();
        let closed = root.join("seg-1000.jsonl");
        fs::write(
            &closed,
            format!("{{\"kind\":\"t\",\"seq\":1}}\n{}", "x".repeat(60)),
        )
        .expect("the closed segment");
        fs::set_permissions(&closed, fs::Permissions::from_mode(0o600)).expect("the mode");
        let newest = root.join("seg-2000.jsonl");
        fs::write(
            &newest,
            format!("{{\"kind\":\"t\",\"seq\":2}}\n{}", "y".repeat(60)),
        )
        .expect("the newest segment");
        fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
        let caps = Caps {
            queue: 256,
            max_line: 4096,
            journal_bytes: 512,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        let seeded = wait_for(|| journal.health().retained_bytes > 0);
        assert!(seeded, "recovery counts the seeded segments");
        let before = journal.health().retained_bytes;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": 3,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(400),
        }));
        journal.stop();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

        let disk: u64 = fs::read_dir(&root)
            .expect("the journal directory")
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
            .filter(|metadata| metadata.is_file())
            .map(|metadata| metadata.len())
            .sum();
        let health = journal.health();
        assert_eq!(health.retained_bytes, disk, "failed removals stay counted");
        assert_eq!(disk, before, "the unremovable segments keep their bytes");
        assert_eq!(health.last_error, Some("write_failed"));
        assert_eq!(health.dropped, 1);
        assert_eq!(segment_paths(&root).len(), 2, "nothing was removed");
    }

    #[test]
    fn journal_prunes_expired_segments() {
        let (_dir, root) = private_root();
        let now = now_ms();
        let old = root.join(format!("seg-{}.jsonl", now - 4 * 24 * 3_600_000));
        let recent = root.join(format!("seg-{}.jsonl", now - 3_600_000));
        fs::write(
            &old,
            "{\"kind\":\"t\",\"seq\":1,\"atMs\":1,\"instance\":\"jtest\"}\n",
        )
        .expect("the old segment");
        fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).expect("the old mode");
        fs::write(
            &recent,
            "{\"kind\":\"t\",\"seq\":2,\"atMs\":1,\"instance\":\"jtest\"}\n",
        )
        .expect("the recent segment");
        fs::set_permissions(&recent, fs::Permissions::from_mode(0o600)).expect("the recent mode");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        journal.stop();

        assert!(!old.exists(), "the expired segment is pruned");
        assert!(recent.exists(), "the recent segment stays");
        assert_eq!(journal.health().retained_from, Some(now - 3_600_000));
    }

    #[test]
    fn unremovable_expired_segment_backs_off_the_expiry_wait() {
        let (_dir, root) = private_root();
        let now = 1_700_000_000_000u64;
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: u64::MAX / 2,
            retention_ms: 3_600_000,
            idle_ceiling: Duration::from_secs(60),
        };
        let expired_ms = now - caps.retention_ms - 1;
        seed_segment(
            &root,
            expired_ms,
            &[row(1, expired_ms, "turn_started", Value::Null)],
        );
        let clock: Clock = Arc::new(move || now);
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        assert!(
            writer.open_segment(now, now),
            "an active segment for appends"
        );
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only root");
        writer.prune(now, 0);
        assert!(root.join(segment_name(expired_ms)).exists());
        let wait = writer.next_wait();
        assert!(
            wait > IDLE_TICK && wait <= Duration::from_secs(60),
            "a failed expiry removal backs off to the idle ceiling, got {wait:?}"
        );
        writer.pending_gap = Some((None, Some(1)));
        assert_eq!(
            writer.next_wait(),
            IDLE_TICK,
            "pending loss keeps its one-second wake under expiry backoff"
        );
        writer.pending_gap = None;
        let sweeps = writer.prune_sweeps;
        assert!(
            writer.append(&row(2, now, "turn_ended", Value::Null).to_string()),
            "the open active segment still accepts appends"
        );
        assert_eq!(
            writer.prune_sweeps, sweeps,
            "expired segments do not scan on append before the retry deadline"
        );
        writer.tick();
        assert_eq!(
            writer.prune_sweeps, sweeps,
            "tick skips expiry scans before the retry deadline"
        );
        writer.last_safety_check = Instant::now() - Duration::from_secs(60);
        writer.tick();
        assert_eq!(
            writer.prune_sweeps,
            sweeps + 1,
            "the idle ceiling deadline retries the failed expiry scan"
        );

        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored root");
        writer.prune(now, 0);
        assert!(!root.join(segment_name(expired_ms)).exists());
        assert_eq!(
            writer.next_wait(),
            Duration::from_secs(60),
            "normal expiry removes the segment and clears the backoff"
        );
    }

    #[test]
    fn invalid_root_backs_off_the_expiry_wait() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        fs::create_dir(&root).expect("the journal directory");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
        let base = 1_700_000_000_000u64;
        let clock_value = Arc::new(Mutex::new(base));
        let clock: Clock = {
            let value = Arc::clone(&clock_value);
            Arc::new(move || *value.lock().expect("the clock"))
        };
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: u64::MAX / 2,
            retention_ms: 3_600_000,
            idle_ceiling: Duration::from_secs(60),
        };
        seed_segment(&root, base, &[row(1, base, "turn_started", Value::Null)]);
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        writer.recover();
        assert_eq!(writer.segments.len(), 1);
        writer.expiry_backoff = true;
        writer.last_safety_check = Instant::now();
        writer.caps.idle_ceiling = Duration::from_secs(7200);
        assert_eq!(
            writer.next_wait(),
            Duration::from_secs(3600),
            "the wakeup stays exact at the expiration boundary"
        );
        writer.expiry_backoff = false;
        writer.caps.idle_ceiling = Duration::from_secs(60);

        let foreign = dir.path().join("elsewhere");
        fs::create_dir(&foreign).expect("the foreign directory");
        fs::set_permissions(&foreign, fs::Permissions::from_mode(0o700)).expect("the mode");
        fs::remove_dir_all(&root).expect("the root is removed");
        symlink(&foreign, &root).expect("the replaced root");
        let later = base + 3_600_000 + 1;
        *clock_value.lock().expect("the clock") = later;
        assert!(!writer.prune(later, 0), "an invalid root cannot prune");
        assert_eq!(
            writer.segments.len(),
            1,
            "an invalid root keeps retained accounting"
        );
        let wait = writer.next_wait();
        assert!(
            wait > IDLE_TICK && wait <= Duration::from_secs(60),
            "an invalid root backs off expiry retries to the idle ceiling, got {wait:?}"
        );
        writer.pending_gap = Some((None, Some(1)));
        assert_eq!(
            writer.next_wait(),
            IDLE_TICK,
            "pending loss keeps its one-second wake under root backoff"
        );
        writer.pending_gap = None;
        let sweeps = writer.prune_sweeps;
        writer.tick();
        assert_eq!(
            writer.prune_sweeps, sweeps,
            "tick skips expiry scans before the retry deadline"
        );
        writer.last_safety_check = Instant::now() - Duration::from_secs(60);
        writer.tick();
        assert_eq!(
            writer.prune_sweeps,
            sweeps + 1,
            "the idle ceiling deadline retries the failed root scan"
        );
    }

    #[test]
    fn journal_rotates_once_on_clock_rollback_across_an_hour() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        // Eight hundred millis into its hour, so one hour back lands in the
        // previous hour.
        let base = 1_700_000_000_000u64;
        let clock_value = Arc::new(Mutex::new(base));
        let clock: Clock = {
            let value = Arc::clone(&clock_value);
            Arc::new(move || *value.lock().expect("the clock"))
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), stable_caps(), clock);
        let on_disk = |seq: u64| {
            let root = root.clone();
            move || {
                journal_lines(&root)
                    .iter()
                    .any(|line| line.contains(&format!("\"seq\":{seq}")))
            }
        };
        journal.publish(&observation(1, base));
        assert!(wait_for(on_disk(1)));
        *clock_value.lock().expect("the clock") = base - 3_600_000;
        journal.publish(&observation(2, base - 3_600_000));
        assert!(wait_for(on_disk(2)));
        journal.publish(&observation(3, base - 3_600_000));
        assert!(wait_for(on_disk(3)));
        assert_eq!(
            segment_paths(&root).len(),
            2,
            "a rollback across an hour rotates once, not on every append"
        );
        *clock_value.lock().expect("the clock") = base + 2 * 3_600_000;
        journal.publish(&observation(4, base + 2 * 3_600_000));
        assert!(wait_for(on_disk(4)));
        journal.stop();

        assert_eq!(segment_paths(&root).len(), 3);
        for (index, (_, path)) in segment_paths(&root).iter().enumerate() {
            let text = fs::read_to_string(path).expect("the segment");
            let seqs: Vec<u64> = text
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter_map(|value| value["seq"].as_u64())
                .collect();
            let expected = match index {
                0 => vec![1],
                1 => vec![2, 3],
                _ => vec![4],
            };
            assert_eq!(seqs, expected, "segment {index}");
        }
    }

    #[test]
    fn reopened_segment_bound_covers_rows_from_before_the_clock_rollback() {
        let (_dir, root) = private_root();
        seed_segment(
            &root,
            20_000,
            &[
                row(1, 20_000, "turn_started", Value::Null),
                row(2, 22_000, "turn_ended", Value::Null),
            ],
        );
        // The previous run reached 22_000; the restarted process sees the
        // clock rolled back to 21_000 and appends into the same segment.
        let clock: Clock = Arc::new(|| 21_000u64);
        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        writer.recover();
        writer.write_line(
            &row(3, 21_000, "turn_started", Value::Null).to_string(),
            Some(3),
        );
        writer.rotate();

        let bound = journal
            .scan
            .get_bound(20_000)
            .expect("the rotated segment publishes a bound");
        assert_eq!(
            bound.max_at_ms, 22_000,
            "the bound keeps the recovered maximum"
        );
        let mut request = replay_request(10);
        request.from = 22_000;
        request.to = 23_000;
        let page = journal.replay(&request).expect("the page");
        assert_eq!(
            seqs(&page),
            [2],
            "a bound built only from the appended row would skip the segment"
        );
    }

    #[test]
    fn hardlinked_recovered_segment_stays_readable_and_never_reopened() {
        let (_dir, root) = private_root();
        seed_segment(
            &root,
            20_000,
            &[row(1, 20_000, "turn_started", Value::Null)],
        );
        let segment = root.join(segment_name(20_000));
        let alias = root.join("linked-segment");
        fs::hard_link(&segment, &alias).expect("the hardlink");
        let before = fs::read_to_string(&segment).expect("the segment");
        let clock: Clock = Arc::new(|| 21_000u64);
        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        writer.recover();
        writer.write_line(
            &row(2, 21_000, "turn_started", Value::Null).to_string(),
            Some(2),
        );

        assert_eq!(
            fs::read_to_string(&segment).expect("the segment"),
            before,
            "a hardlinked segment is never appended to"
        );
        assert_eq!(
            fs::read_to_string(&alias).expect("the alias"),
            before,
            "the alias keeps the original bytes"
        );
        assert_eq!(
            fs::metadata(&segment).expect("the segment").nlink(),
            2,
            "recovery leaves both links in place"
        );
        assert_eq!(journal.health().last_error, Some("unsafe_segment"));
        assert_eq!(journal.health().dropped, 1);
        assert_eq!(writer.pending_gap, Some((None, Some(1))));

        let page = journal.replay(&replay_request(10)).expect("the page");
        assert_eq!(seqs(&page), [1], "a hardlinked segment stays readable");
    }

    #[test]
    fn changed_reopened_segment_still_replays_newer_preexisting_row() {
        let (_dir, root) = private_root();
        seed_segment(
            &root,
            20_000,
            &[
                row(1, 20_000, "turn_started", Value::Null),
                row(2, 22_000, "turn_ended", Value::Null),
            ],
        );
        let clock: Clock = Arc::new(|| 21_000u64);
        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        writer.recover();
        {
            use std::io::Write;

            let mut segment = fs::OpenOptions::new()
                .append(true)
                .open(root.join(segment_name(20_000)))
                .expect("the preexisting segment");
            writeln!(segment, "{}", row(3, 30_000, "turn_ended", Value::Null))
                .expect("the newer preexisting row");
        }
        writer.write_line(
            &row(4, 21_000, "turn_started", Value::Null).to_string(),
            Some(4),
        );
        writer.rotate();

        assert!(
            journal.scan.get_bound(20_000).is_none(),
            "changed preexisting bytes never publish a bound"
        );
        let mut request = replay_request(10);
        request.from = 30_000;
        request.to = 31_000;
        let page = journal.replay(&request).expect("the page");
        assert_eq!(
            seqs(&page),
            [3],
            "a newer row in changed preexisting bytes still replays after rotation"
        );
    }

    #[test]
    fn journal_drops_oversize_lines() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 128,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": 1,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(512),
        }));
        journal.publish(&observation(2, now_ms()));
        journal.stop();

        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 2, "the loss gap precedes the next line");
        let gap: Value = serde_json::from_str(&lines[0]).expect("the gap");
        assert_eq!(gap["kind"], "gap");
        assert!(
            gap["measure"]["afterSeq"].is_null(),
            "no line preceded the loss"
        );
        assert_eq!(gap["measure"]["lost"], 1);
        assert!(lines[1].contains("\"seq\":2"));
        let health = journal.health();
        assert_eq!(health.dropped, 1);
        assert_eq!(health.gaps, 1);
        assert_eq!(health.state, "ok", "an oversize drop is not an error state");
        assert_eq!(health.last_error, None);
    }

    #[test]
    fn oversize_loss_becomes_an_ordered_gap() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 128,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": 1,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(512),
        }));
        journal.publish(&observation(2, now_ms()));
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": 3,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(512),
        }));
        journal.publish(&observation(4, now_ms()));
        journal.stop();

        let lines = journal_lines(&root);
        let kinds: Vec<(String, Value)> = lines
            .iter()
            .filter_map(|line| {
                serde_json::from_str::<Value>(line)
                    .ok()
                    .map(|value| (value["kind"].as_str().expect("a kind").to_owned(), value))
            })
            .collect();
        assert_eq!(
            kinds[0].0, "gap",
            "the unknown-boundary loss precedes the next line"
        );
        assert!(kinds[0].1["measure"]["afterSeq"].is_null());
        assert_eq!(kinds[0].1["measure"]["lost"], 1);
        assert_eq!(kinds[1].0, "turn_started");
        assert_eq!(kinds[1].1["seq"], 2);
        assert_eq!(
            kinds[2].0, "gap",
            "the known-boundary loss precedes the next line"
        );
        assert_eq!(kinds[2].1["measure"]["afterSeq"], 2);
        assert_eq!(kinds[2].1["measure"]["lost"], 1);
        assert_eq!(kinds[3].0, "turn_started");
        assert_eq!(kinds[3].1["seq"], 4);
        let health = journal.health();
        assert_eq!(health.dropped, 2);
        assert_eq!(health.gaps, 2);
    }

    #[test]
    fn writer_failure_collects_loss_into_the_next_ordered_gap() {
        let (_dir, root) = private_root();
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: 128,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&observation(1, now_ms()));
        let appeared = wait_for(|| segment_paths(&root).len() == 1);
        assert!(appeared, "the first line lands");
        // A cap crossing forces rotation, and the read-only directory makes
        // every creation fail, so the next lines are writer-side losses.
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
        journal.publish(&observation(2, now_ms()));
        let degraded = wait_for(|| journal.health().dropped == 1);
        assert!(degraded, "the blocked line is counted");
        journal.publish(&observation(3, now_ms()));
        journal.stop();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

        let health = journal.health();
        assert_eq!(health.dropped, 2, "both blocked lines are counted");
        assert_eq!(health.last_error, Some("write_failed"));
        let lines = journal_lines(&root);
        assert_eq!(
            lines.len(),
            1,
            "the failed writes stayed out of the segment"
        );
        assert!(lines[0].contains("\"seq\":1"));
    }

    #[test]
    fn producer_counts_drops_and_sends_the_gap_before_the_next_line() {
        let scratch = tempfile::tempdir().expect("scratch");
        let caps = Caps {
            queue: 4,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, incoming) = Journal::producer_only(
            INSTANCE,
            Some(scratch.path().to_path_buf()),
            uid(),
            caps,
            real_clock(),
        );
        for seq in 1..=6 {
            journal.publish(&observation(seq, now_ms()));
        }
        assert_eq!(journal.health().dropped, 2);
        let mut received: Vec<Command> = Vec::new();
        for _ in 0..4 {
            received.push(
                incoming
                    .recv_timeout(Duration::from_secs(1))
                    .expect("queued"),
            );
        }
        journal.publish(&observation(7, now_ms()));
        received.push(
            incoming
                .recv_timeout(Duration::from_secs(1))
                .expect("the gap"),
        );
        received.push(
            incoming
                .recv_timeout(Duration::from_secs(1))
                .expect("the line"),
        );

        let seqs: Vec<u64> = received
            .iter()
            .filter_map(|command| match command {
                Command::Line { line, .. } => serde_json::from_str::<Value>(line)
                    .ok()?
                    .get("seq")
                    .and_then(Value::as_u64),
                _ => None,
            })
            .collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 7]);
        match received[4] {
            Command::Gap { after_seq, lost } => {
                assert_eq!(after_seq, Some(4));
                assert_eq!(lost, Some(2));
            }
            _ => panic!("the fifth command is the gap envelope"),
        }
        assert_eq!(journal.health().dropped, 2);
    }

    #[test]
    fn stop_closes_intake_and_ignores_a_late_publish() {
        let scratch = tempfile::tempdir().expect("scratch");
        let caps = Caps {
            queue: 4,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, incoming) = Journal::producer_only(
            INSTANCE,
            Some(scratch.path().to_path_buf()),
            uid(),
            caps,
            real_clock(),
        );
        for seq in 1..=3 {
            journal.publish(&observation(seq, now_ms()));
        }
        journal.stop();
        // Simulate the publish whose availability check preceded the stop:
        // it obtains the producer lock after shutdown started, so the
        // closed flag decides, not the queue. It is ignored: no drop
        // counter, no gap envelope, and no writer wake.
        journal
            .available
            .store(true, std::sync::atomic::Ordering::Relaxed);
        journal.publish(&observation(9, now_ms()));
        assert_eq!(journal.health().dropped, 0);
        let mut seen: Vec<u64> = Vec::new();
        let mut gap: Option<(Option<u64>, Option<u64>)> = None;
        while let Ok(command) = incoming.recv_timeout(Duration::from_millis(200)) {
            match command {
                Command::Line { line, .. } => seen.push(
                    serde_json::from_str::<Value>(&line).expect("the line")["seq"]
                        .as_u64()
                        .expect("the seq"),
                ),
                Command::Gap { after_seq, lost } => gap = Some((after_seq, lost)),
                Command::Stop => panic!("no stop command is queued without a writer"),
            }
        }
        assert_eq!(seen, vec![1, 2, 3]);
        assert_eq!(gap, None);
    }

    #[test]
    fn stop_waits_for_queue_space_without_holding_the_producer_lock() {
        let scratch = tempfile::tempdir().expect("scratch");
        let caps = Caps {
            queue: 4,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, incoming) = Journal::producer_only(
            INSTANCE,
            Some(scratch.path().to_path_buf()),
            uid(),
            caps,
            real_clock(),
        );
        for seq in 1..=4 {
            journal.publish(&observation(seq, now_ms()));
        }

        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let (commands_tx, commands_rx) = std::sync::mpsc::channel::<Vec<Command>>();
        *journal.done.lock().expect("journal done") = Some(done_rx);
        let writer = std::thread::spawn(move || {
            gate_rx.recv().expect("the writer gate");
            let mut commands = Vec::new();
            loop {
                match incoming.recv_timeout(Duration::from_secs(1)) {
                    Ok(Command::Stop) => {
                        commands.push(Command::Stop);
                        break;
                    }
                    Ok(command) => commands.push(command),
                    Err(_) => break,
                }
            }
            let _ = commands_tx.send(commands);
            let _ = done_tx.send(());
        });
        journal
            .handle
            .lock()
            .expect("journal handle")
            .replace(writer);

        let stop_journal = Arc::clone(&journal);
        let stop = std::thread::spawn(move || stop_journal.stop());
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let closed = match journal.producer.try_lock() {
                Ok(producer) => producer.closed,
                Err(_) => false,
            };
            if closed {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "stop holds the producer lock while waiting for queue space"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        journal.available.store(true, Ordering::Relaxed);
        journal.publish(&observation(9, now_ms()));
        assert_eq!(journal.health().dropped, 0);

        gate_tx.send(()).expect("release the writer");
        stop.join().expect("the stop thread");
        let commands = commands_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("the writer commands");
        let mut lines = Vec::new();
        let mut gap = None;
        let mut stops = 0;
        for command in commands {
            match command {
                Command::Line { line, .. } => lines.push(
                    serde_json::from_str::<Value>(&line).expect("the line")["seq"]
                        .as_u64()
                        .expect("the sequence"),
                ),
                Command::Gap { after_seq, lost } => gap = Some((after_seq, lost)),
                Command::Stop => stops += 1,
            }
        }
        assert_eq!(lines, vec![1, 2, 3, 4]);
        assert_eq!(gap, None);
        assert_eq!(stops, 1, "exactly one Stop is queued");
    }

    #[test]
    fn idle_tick_flushes_producer_loss_without_later_traffic() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 4,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        // A real writer thread races the burst: on a loaded host the queue
        // overflows and gap envelopes interleave, on a fast host every
        // line enqueues. Either way the persisted order must satisfy the
        // reader invariant, and no later observation follows the burst.
        for seq in 1..=512 {
            journal.publish(&observation(seq, now_ms()));
        }
        let dropped = journal.health().dropped;
        if dropped > 0 {
            wait_for(|| {
                journal_lines(&root)
                    .iter()
                    .any(|line| line.contains("\"kind\":\"gap\""))
            });
        }
        journal.stop();

        let lines = journal_lines(&root);
        assert_eq!(
            lines.iter().any(|line| line.contains("\"kind\":\"gap\"")),
            dropped > 0,
            "producer loss surfaces exactly as gap envelopes"
        );
        // The reader invariant: a gap loses the run after the last normal
        // line, consecutive gaps with no line between them continue that
        // same run, and the next line continues right after the covered
        // run. A queue-order violation would move a gap's boundary.
        let mut boundary = 0u64;
        let mut covered = 0u64;
        let mut lost = 0u64;
        let mut written = 0u64;
        for line in &lines {
            let value: Value = serde_json::from_str(line).expect("the line");
            if value["kind"] == "gap" {
                assert_eq!(value["measure"]["afterSeq"], boundary, "the gap boundary");
                let run = value["measure"]["lost"].as_u64().unwrap_or(0);
                lost += run;
                covered += run;
            } else {
                assert_eq!(value["seq"], boundary + covered + 1, "the next sequence");
                boundary = value["seq"].as_u64().expect("the sequence");
                covered = 0;
                written += 1;
            }
        }
        assert!(written >= 4, "the queue held at least its cap");
        assert_eq!(lost, dropped, "every line past the queue is reported");
        assert_eq!(boundary + covered, 512, "every sequence is written or lost");
    }

    #[test]
    fn journal_flushes_the_pending_gap_on_the_idle_tick() {
        let (_dir, root) = truncated_root();
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        let appeared = wait_for(|| segment_paths(&root).len() == 2);
        journal.stop();

        assert!(appeared, "the idle tick writes the recovery gap");
        let fresh = fs::read_to_string(fresh_segment(&root)).expect("the segment");
        let gap: Value =
            serde_json::from_str(fresh.lines().next().expect("the gap")).expect("the gap envelope");
        assert_eq!(gap["kind"], "gap");
        assert_eq!(gap["measure"]["afterSeq"], 7);
        assert!(gap["measure"]["lost"].is_null());
    }

    #[test]
    fn journal_stop_flushes_the_queue_in_order() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        for seq in 1..=50 {
            journal.publish(&observation(seq, now_ms()));
        }
        journal.stop();

        let seqs: Vec<u64> = journal_lines(&root)
            .iter()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter_map(|value| value["seq"].as_u64())
            .collect();
        assert_eq!(seqs, (1..=50).collect::<Vec<_>>());
        let health = journal.health();
        assert_eq!(health.state, "ok");
        assert_eq!(health.dropped, 0);
    }

    #[test]
    fn journal_stop_flushes_a_pending_gap_without_lines() {
        let (_dir, root) = truncated_root();
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        );
        journal.stop();

        let fresh = fs::read_to_string(fresh_segment(&root)).expect("the segment");
        let gap: Value =
            serde_json::from_str(fresh.lines().next().expect("the gap")).expect("the gap envelope");
        assert_eq!(gap["kind"], "gap");
        assert_eq!(gap["measure"]["afterSeq"], 7);
        assert_eq!(journal.health().gaps, 1);
    }

    #[test]
    fn a_publish_after_stop_is_ignored_without_a_line() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        for seq in 1..=4 {
            journal.publish(&observation(seq, now_ms()));
        }
        let mut oversized = observation(5, now_ms());
        oversized["payload"] = Value::String("x".repeat(70_000));
        journal.publish(&oversized);
        for seq in 6..=10 {
            journal.publish(&observation(seq, now_ms()));
        }
        journal.stop();
        assert_eq!(journal.health().dropped, 1, "the oversized line is loss");
        // The availability check of this publish preceded the stop, so it
        // reaches the producer lock afterwards: ignored, never counted and
        // never a line or gap behind the drained writer.
        journal
            .available
            .store(true, std::sync::atomic::Ordering::Relaxed);
        journal.publish(&observation(11, now_ms()));
        assert_eq!(
            journal.health().dropped,
            1,
            "the late publish is not counted"
        );
        let mut lines = Vec::new();
        let mut gaps = Vec::new();
        for line in journal_lines(&root) {
            let value: Value = serde_json::from_str(&line).expect("the line");
            if value["kind"] == "gap" {
                gaps.push((
                    value["measure"]["afterSeq"].as_u64(),
                    value["measure"]["lost"].as_u64(),
                ));
            } else {
                lines.push(value["seq"].as_u64().expect("the seq"));
            }
        }
        assert_eq!(lines, vec![1, 2, 3, 4, 6, 7, 8, 9, 10]);
        assert_eq!(
            gaps,
            vec![(Some(4), Some(1))],
            "the accepted loss keeps its place"
        );
    }

    #[test]
    fn journal_degrades_on_storage_failure() {
        let (_dir, root) = private_root();
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(root.clone()),
            uid(),
            Caps::PRODUCTION,
            real_clock(),
        );
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
        journal.publish(&observation(1, now_ms()));
        journal.stop();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

        let health = journal.health();
        assert_eq!(health.state, "degraded");
        assert_eq!(health.last_error, Some("write_failed"));
        assert_eq!(health.dropped, 1);
        assert_eq!(health.retained_bytes, 0);
        assert_eq!(health.retained_from, None);
        assert_eq!(segment_paths(&root).len(), 0);
    }

    #[test]
    fn health_reports_unavailable_without_a_directory() {
        let journal =
            Journal::start_for_test(INSTANCE, None, uid(), Caps::PRODUCTION, real_clock());
        journal.publish(&observation(1, now_ms()));
        journal.stop();

        let health = journal.health();
        assert_eq!(health.state, "unavailable");
        assert_eq!(
            health.last_error, None,
            "a disabled journal is not an error"
        );
        assert_eq!(
            health.value(),
            json!({
                "state": "unavailable",
                "retainedBytes": 0,
                "retainedFrom": Value::Null,
                "lastError": Value::Null,
                "dropped": 0,
                "gaps": 0,
            })
        );
    }

    #[test]
    fn append_reserves_incoming_bytes_against_the_whole_retained_set() {
        let (_dir, root) = private_root();
        let oldest = root.join("seg-1000.jsonl");
        fs::write(&oldest, format!("{}\n", "a".repeat(59))).expect("the oldest segment");
        fs::set_permissions(&oldest, fs::Permissions::from_mode(0o600)).expect("the mode");
        let newest = root.join("seg-2000.jsonl");
        fs::write(&newest, format!("{}\n", "b".repeat(59))).expect("the newest segment");
        fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
        let caps = Caps {
            queue: 256,
            max_line: 4096,
            // The 32-hex test instance widens the padded line, so the cap
            // still holds the newest segment plus one line while the
            // oldest closed segment must make room.
            journal_bytes: 240,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();

        // The active segment keeps room for the line, but the retained
        // total plus the line crosses the cap, so the oldest closed
        // segment goes during the append, without any idle tick.
        writer.write_line(
            &json!({
                "kind": "turn_started",
                "seq": 3,
                "atMs": now_ms(),
                "instance": INSTANCE,
                "workspace": Value::Null,
                "pad": "x".repeat(20),
            })
            .to_string(),
            Some(3),
        );

        let names: Vec<u64> = segment_paths(&root).iter().map(|(ms, _)| *ms).collect();
        assert!(
            !names.contains(&1000),
            "the oldest closed segment made room"
        );
        assert!(names.contains(&2000));
        let total: u64 = fs::read_dir(&root)
            .expect("the journal directory")
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
            .map(|metadata| metadata.len())
            .sum();
        assert!(total <= 240, "the prospective total {total} fits the cap");
        assert_eq!(journal.health().retained_bytes, total);
        let last = fs::read_to_string(fresh_segment(&root)).expect("the segment");
        assert!(last.contains("\"seq\":3"));
    }

    #[test]
    fn append_refuses_a_write_that_cannot_fit() {
        let (_dir, root) = private_root();
        let oldest = root.join("seg-1000.jsonl");
        fs::write(&oldest, format!("{}\n", "a".repeat(59))).expect("the oldest segment");
        fs::set_permissions(&oldest, fs::Permissions::from_mode(0o600)).expect("the mode");
        let newest = root.join("seg-2000.jsonl");
        fs::write(&newest, format!("{}\n", "b".repeat(59))).expect("the newest segment");
        fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
        let caps = Caps {
            queue: 256,
            max_line: 4096,
            journal_bytes: 200,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");

        // No removal can make room, so the write is refused instead of
        // pushing the retained set past the cap.
        writer.write_line(
            &json!({
                "kind": "turn_started",
                "seq": 3,
                "atMs": now_ms(),
                "instance": INSTANCE,
                "workspace": Value::Null,
                "pad": "x".repeat(25),
            })
            .to_string(),
            Some(3),
        );

        assert_eq!(journal.health().dropped, 1, "the refused write is counted");
        assert_eq!(
            segment_paths(&root).len(),
            2,
            "nothing was written or removed"
        );
        let untouched = fs::read_to_string(&newest).expect("the newest segment");
        assert!(
            untouched.contains('b'),
            "the closed segment stays unchanged"
        );

        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");
        writer.write_line(
            &json!({
                "kind": "turn_started",
                "seq": 4,
                "atMs": now_ms(),
                "instance": INSTANCE,
                "workspace": Value::Null,
                "pad": "y".repeat(25),
            })
            .to_string(),
            Some(4),
        );
        let paths = segment_paths(&root);
        let text = fs::read_to_string(&paths.last().expect("the segment").1).expect("the segment");
        assert!(text.contains("\"seq\":4"), "the next write lands");
        assert_eq!(
            journal.health().dropped,
            1,
            "the refusal stays a single loss"
        );
    }

    #[test]
    fn merged_loss_keeps_the_first_boundary_and_the_unknown_count() {
        let (_dir, root) = truncated_unknown_root();
        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();
        assert_eq!(
            writer.pending_gap,
            Some((None, None)),
            "the truncated tail has no known boundary"
        );

        // A producer loss cites a line the writer never persisted: the
        // merged run keeps the unknown boundary and the unknown count.
        writer.receive_gap(Some(9), Some(2));
        writer.write_line(&observation(10, now_ms()).to_string(), Some(10));
        let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
        let lines: Vec<&str> = fresh.lines().collect();
        assert_eq!(lines.len(), 2);
        let gap: Value = serde_json::from_str(lines[0]).expect("the gap");
        assert_eq!(gap["kind"], "gap");
        assert!(
            gap["measure"]["afterSeq"].is_null(),
            "the first boundary wins"
        );
        assert!(
            gap["measure"]["lost"].is_null(),
            "an unknown count stays unknown"
        );
        assert!(lines[1].contains("\"seq\":10"));

        // A later known loss cites the last actual observation.
        writer.receive_gap(Some(10), Some(1));
        writer.write_line(&observation(11, now_ms()).to_string(), Some(11));
        let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
        let lines: Vec<&str> = fresh.lines().collect();
        assert_eq!(lines.len(), 4);
        let gap: Value = serde_json::from_str(lines[2]).expect("the second gap");
        assert_eq!(gap["measure"]["afterSeq"], 10);
        assert_eq!(gap["measure"]["lost"], 1);
        assert!(lines[3].contains("\"seq\":11"));
        assert_eq!(journal.health().gaps, 2);
    }

    #[test]
    fn oversize_is_accounted_in_order_before_the_queue() {
        let scratch = tempfile::tempdir().expect("scratch");
        let caps = Caps {
            queue: 4,
            max_line: 128,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, incoming) = Journal::producer_only(
            INSTANCE,
            Some(scratch.path().to_path_buf()),
            uid(),
            caps,
            real_clock(),
        );
        journal.publish(&observation(1, now_ms()));
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": 2,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(512),
        }));
        journal.publish(&observation(3, now_ms()));

        match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("queued")
        {
            Command::Line { line, .. } => assert!(line.contains("\"seq\":1")),
            _ => panic!("the first observation is queued"),
        }
        let gap = match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("queued")
        {
            Command::Gap { after_seq, lost } => (after_seq, lost),
            _ => panic!("the oversized line never enters the queue"),
        };
        assert_eq!(
            gap,
            (Some(1), Some(1)),
            "the gap names the last enqueued line, not the oversized one"
        );
        match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("the line")
        {
            Command::Line { line, .. } => assert!(line.contains("\"seq\":3")),
            _ => panic!("the observation follows the gap"),
        }
        assert_eq!(journal.health().dropped, 1);
    }

    #[test]
    fn append_never_appends_to_a_name_collision() {
        let (_dir, root) = private_root();
        let fixed = 1_700_000_000_000u64;
        let clock: Clock = {
            let value = fixed;
            Arc::new(move || value)
        };
        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            clock.clone(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, clock);
        writer.recover();

        // The planted entry takes the name the writer is about to choose,
        // after recovery: it is never reopened or appended to.
        let colliding = root.join(super::segment_name(fixed));
        fs::write(&colliding, "{\"kind\":\"t\",\"seq\":1}\n").expect("the planted segment");
        fs::set_permissions(&colliding, fs::Permissions::from_mode(0o600)).expect("the mode");

        writer.write_line(&observation(2, fixed).to_string(), Some(2));

        assert_eq!(
            fs::read_to_string(&colliding).expect("the planted segment"),
            "{\"kind\":\"t\",\"seq\":1}\n",
            "the collision is never appended to"
        );
        assert_eq!(segment_paths(&root).len(), 1);
        assert_eq!(journal.health().last_error, Some("write_failed"));
        assert_eq!(journal.health().dropped, 1);
        assert_eq!(writer.pending_gap, Some((None, Some(1))));
    }

    #[test]
    fn prune_never_follows_a_replaced_root_symlink() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        fs::create_dir(&root).expect("the journal directory");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
        let safe = root.join("seg-1000.jsonl");
        fs::write(&safe, "{\"kind\":\"t\",\"seq\":1}\n").expect("the segment");
        fs::set_permissions(&safe, fs::Permissions::from_mode(0o600)).expect("the mode");
        let foreign = dir.path().join("elsewhere");
        fs::create_dir(&foreign).expect("the foreign directory");
        fs::set_permissions(&foreign, fs::Permissions::from_mode(0o700)).expect("the mode");
        let planted = foreign.join("seg-2000.jsonl");
        fs::write(&planted, "{\"kind\":\"t\",\"seq\":2}\n").expect("the planted segment");
        fs::set_permissions(&planted, fs::Permissions::from_mode(0o600)).expect("the mode");

        let caps = stable_caps();
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();
        fs::remove_file(&safe).expect("the segment is removed");
        fs::remove_dir(&root).expect("the root is removed");
        symlink(&foreign, &root).expect("the replaced root");

        assert!(
            !writer.prune(now_ms(), 0),
            "the replaced root cannot host the retained set"
        );
        assert!(
            planted.exists(),
            "the foreign segment is never followed or removed"
        );
        assert_eq!(journal.health().last_error, Some("unsafe_directory"));
    }

    #[test]
    fn the_idle_tick_flushes_a_known_final_producer_gap() {
        let (_dir, root) = private_root();
        let caps = Caps {
            queue: 2,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );

        // The queue fills with no writer racing, so the stranded loss run
        // is exactly known before the writer starts.
        journal.publish(&observation(1, now_ms()));
        journal.publish(&observation(2, now_ms()));
        for _ in 0..2 {
            match incoming
                .recv_timeout(Duration::from_secs(1))
                .expect("queued")
            {
                Command::Line { .. } => {}
                _ => panic!("the first two commands are plain observations"),
            }
        }
        journal.publish(&observation(3, now_ms()));
        journal.publish(&observation(4, now_ms()));
        journal.publish(&observation(5, now_ms()));
        let stranded = {
            let producer = journal.producer.lock().expect("journal producer");
            (producer.last_seq, producer.pending_lost)
        };
        assert_eq!(
            stranded,
            (Some(4), 1),
            "the final producer gap is known before the writer starts"
        );

        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();
        for _ in 0..2 {
            match incoming
                .recv_timeout(Duration::from_secs(1))
                .expect("queued")
            {
                Command::Line { line, seq } => writer.write_line(&line, seq),
                _ => panic!("the queued commands are plain observations"),
            }
        }
        // The idle tick, exactly as the writer thread runs it each second.
        writer.tick();
        match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("the tick flushes the loss")
        {
            Command::Gap { after_seq, lost } => {
                assert_eq!((after_seq, lost), (Some(4), Some(1)));
                writer.receive_gap(after_seq, lost);
            }
            _ => panic!("the idle tick carries the producer loss"),
        }

        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 3);
        let gap: Value = serde_json::from_str(&lines[2]).expect("the gap envelope");
        assert_eq!(gap["kind"], "gap");
        assert_eq!(gap["measure"]["afterSeq"], 4);
        assert_eq!(gap["measure"]["lost"], 1);
        assert_eq!(journal.health().gaps, 1);
        assert_eq!(journal.health().dropped, 1);
        let settled = journal
            .producer
            .lock()
            .expect("journal producer")
            .pending_lost;
        assert_eq!(settled, 0, "the stranded loss is fully flushed");
    }

    #[test]
    fn producer_gap_past_a_flushed_writer_loss_keeps_the_committed_boundary() {
        let (_dir, root) = private_root();
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: 4096,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_millis(50),
        };
        let (journal, _incoming) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            real_clock(),
        );
        let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
        writer.recover();

        writer.write_line(&observation(1, now_ms()).to_string(), Some(1));
        assert_eq!(writer.last_seq, Some(1), "the first line is committed");

        // The padded line crosses the cap, and the read-only directory
        // refuses the rotation, so line 2 is a writer loss. The idle tick
        // carries its envelope out with the committed boundary.
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
        writer.write_line(
            &json!({
                "kind": "turn_started",
                "seq": 2,
                "atMs": now_ms(),
                "instance": INSTANCE,
                "workspace": Value::Null,
                "pad": "x".repeat(4000),
            })
            .to_string(),
            Some(2),
        );
        assert_eq!(writer.pending_gap, Some((Some(1), Some(1))));
        assert_eq!(writer.last_seq, Some(1), "a loss never commits a sequence");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");
        writer.tick();

        // The producer loss points past the committed boundary: line 3 was
        // enqueued and two later publishes dropped. The new envelope cites
        // the committed line, not the never-persisted 3.
        writer.receive_gap(Some(3), Some(2));

        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 3);
        let writer_gap: Value = serde_json::from_str(&lines[1]).expect("the writer gap");
        assert_eq!(writer_gap["measure"]["afterSeq"], 1);
        assert_eq!(writer_gap["measure"]["lost"], 1);
        let producer_gap: Value = serde_json::from_str(&lines[2]).expect("the producer gap");
        assert_eq!(
            producer_gap["measure"]["afterSeq"], 1,
            "a producer boundary past the committed one cites the committed line"
        );
        assert_eq!(producer_gap["measure"]["lost"], 2);
        assert_eq!(journal.health().gaps, 2);

        // The next observation continues after the concatenated run.
        writer.write_line(&observation(6, now_ms()).to_string(), Some(6));
        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 4);
        assert!(lines[3].contains("\"seq\":6"));
    }

    #[test]
    fn the_active_segment_ages_out_while_idle() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let base = 1_700_000_000_000u64;
        let clock_value = Arc::new(Mutex::new(base));
        let clock: Clock = {
            let value = Arc::clone(&clock_value);
            Arc::new(move || *value.lock().expect("the clock"))
        };
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: u64::MAX / 2,
            retention_ms: 3_600_000,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, clock);
        journal.publish(&observation(1, base));
        assert!(
            wait_for(|| journal_lines(&root)
                .iter()
                .any(|line| line.contains("\"seq\":1"))),
            "the first line lands"
        );

        // Idle with the clock past retention: the tick retires the active
        // segment, and the clean stop leaves nothing retained.
        *clock_value.lock().expect("the clock") = base + 3_600_000 + 1;
        let aged = wait_for(|| journal.health().retained_bytes == 0);
        journal.stop();

        assert!(aged, "the idle tick ages the expired active segment out");
        assert_eq!(
            segment_paths(&root).len(),
            0,
            "the clean stop keeps nothing"
        );
        let health = journal.health();
        assert_eq!(health.retained_bytes, 0);
        assert_eq!(health.retained_from, None);
    }

    #[test]
    fn an_expired_segment_is_not_reopened_after_idle_recovery() {
        let (_dir, root) = private_root();
        let ancient = root.join("seg-1000.jsonl");
        fs::write(
            &ancient,
            "{\"kind\":\"t\",\"seq\":1,\"atMs\":1,\"instance\":\"jtest\"}\n",
        )
        .expect("the ancient segment");
        fs::set_permissions(&ancient, fs::Permissions::from_mode(0o600)).expect("the mode");
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: u64::MAX / 2,
            retention_ms: 3_600_000,
            idle_ceiling: Duration::from_millis(50),
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&observation(2, now_ms()));
        let landed = wait_for(|| {
            journal_lines(&root)
                .iter()
                .any(|line| line.contains("\"seq\":2"))
        });
        journal.stop();

        assert!(landed, "the fresh observation lands after startup aging");
        assert!(!ancient.exists(), "startup prunes the expired segment");
        assert_eq!(
            journal.health().last_error,
            None,
            "the aged target is never reopened as a missing unsafe path"
        );
        let lines = journal_lines(&root);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("\"seq\":2"));
    }

    #[test]
    fn read_tail_rejects_a_fifo_segment_without_blocking() {
        let (_dir, root) = private_root();
        let fifo = root.join("seg-1000.jsonl");
        let raw = CString::new(fifo.as_os_str().as_bytes()).expect("the path");
        // A FIFO is the descriptor type whose plain open would block; the
        // rejection must happen from metadata, before any open.
        unsafe {
            assert_eq!(libc::mkfifo(raw.as_ptr(), 0o600), 0, "the FIFO is created");
        }
        assert_eq!(
            super::read_tail(&fifo, uid()),
            None,
            "a FIFO is never opened"
        );
        assert!(
            !fs::symlink_metadata(&fifo).expect("the path").is_file(),
            "the FIFO stays untouched"
        );
    }

    #[test]
    fn tail_recovery_holds_one_bounded_line_for_oversized_content() {
        let (_dir, root) = private_root();
        let segment = root.join("seg-1000.jsonl");
        let head = "{\"kind\":\"t\",\"seq\":7,\"atMs\":1,\"instance\":\"jtest\"}\n";

        // A complete line far past the reader bound still ends the file
        // cleanly.
        fs::write(&segment, format!("{head}{}\n", "x".repeat(80 << 10)))
            .expect("the oversized line");
        fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
        assert!(matches!(
            super::read_tail(&segment, uid()),
            Some(super::Tail::Complete {
                max_at_ms: Some(1),
                scanned: Some(_),
            })
        ));

        // An oversized crash tail still reports the truncation with the
        // last complete sequence.
        fs::write(&segment, format!("{head}{}", "x".repeat(80 << 10))).expect("the oversized tail");
        assert_eq!(
            super::read_tail(&segment, uid()),
            Some(super::Tail::Truncated { last_seq: Some(7) }),
            "an oversized unterminated tail stays a crash tail"
        );
    }

    #[test]
    fn replay_preserves_and_filters_configured_zcode_controller() {
        let (_dir, root) = private_root();
        let mut zcode_row = row(1, 1010, "tool_call", Value::Null);
        zcode_row["controller"] = json!("zcode");
        let mut other_row = row(2, 1020, "tool_call", Value::Null);
        other_row["controller"] = json!("codex");
        let mut bad_row = row(3, 1030, "tool_call", Value::Null);
        bad_row["controller"] = json!("/usr/bin/host");
        seed_segment(&root, 1000, &[zcode_row, other_row, bad_row]);
        let journal =
            Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
        journal.seed_prefix(1000, 1 << 20);
        let mut req = replay_request(10);
        req.controller = Some("zcode".to_owned());
        let page = journal.replay(&req).expect("replay succeeds");
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["controller"], json!("zcode"));
    }

    #[test]
    fn fast_path_append_skips_prune_sweeps_and_bounds_emission_opens() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 64 << 10,
            journal_bytes: 16 << 20,
            retention_ms: 3_600_000,
            idle_ceiling: Duration::from_secs(60),
        };
        let (done_tx, _done_rx) = std::sync::mpsc::channel();
        let (journal, _rx) = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            caps.clone(),
            Arc::new(|| 1_000_000),
        );
        let mut writer = Writer {
            instance: INSTANCE.to_owned(),
            scan: Arc::clone(&journal.scan),
            caps,
            clock: Arc::new(|| 1_000_000),
            available: Arc::clone(&journal.available),
            status: Arc::clone(&journal.status),
            dropped: Arc::clone(&journal.dropped),
            producer: Arc::clone(&journal.producer),
            done: done_tx,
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
            prune_sweeps: 0,
        };
        writer.recover();
        let sweeps_after_recover = writer.prune_sweeps;
        for seq in 1..=20 {
            writer.write_line(
                &row(seq, 1_000_000 + seq, "turn_ended", json!("ws")).to_string(),
                Some(seq),
            );
        }
        assert_eq!(
            writer.prune_sweeps, sweeps_after_recover,
            "in-hour appends below cap must skip full directory prune sweeps"
        );
        writer.rotate();
        let bound = journal
            .scan
            .get_bound(1_000_000)
            .expect("closed segment publishes verified bounds");
        assert_eq!(bound.max_at_ms, 1_000_020);
        drop(writer);

        // Seed 2,000 rows across 4 segments and verify emission opens each touched segment once.
        let dir2 = tempfile::tempdir().unwrap();
        let root2 = dir2.path().join("journal");
        fs::create_dir_all(&root2).unwrap();
        fs::set_permissions(&root2, fs::Permissions::from_mode(0o700)).unwrap();
        let mut seg_rows: [Vec<Value>; 4] = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for seq in 1..=2000u64 {
            let s = ((seq - 1) / 500) as usize;
            seg_rows[s].push(row(seq, 10_000 + seq, "tool_call", Value::Null));
        }
        for (i, rows) in seg_rows.iter().enumerate() {
            seed_segment(&root2, 10_000 + i as u64 * 1000, rows);
        }
        let replay_journal =
            Journal::producer_only(INSTANCE, Some(root2), uid(), stable_caps(), real_clock()).0;
        replay_journal.seed_prefix(13_000, 1 << 22);
        let mut req = replay_request(2000);
        req.from = 10_000;
        req.to = 20_000;
        let page = replay_journal
            .replay(&req)
            .expect("2000-row replay succeeds");
        let opens = replay_journal.emission_opens.load(Ordering::Relaxed);
        assert!(
            (1..=4).contains(&opens),
            "emission must open each distinct segment at most once, got {opens}"
        );
        assert!(!page.rows.is_empty());
        println!(
            "REPLAY_OPENS | rows={} limit=2000 segments=4 emission_opens={opens}",
            page.rows.len()
        );
    }

    #[test]
    fn replay_verifies_closed_bounds_and_rejects_tamper_and_stale_cache() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("journal");
        fs::create_dir_all(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let old_path = root.join(segment_name(1000));
        seed_segment(&root, 1000, &[row(1, 5000, "tool_call", Value::Null)]);
        seed_segment(&root, 2000, &[row(2, 6000, "tool_call", Value::Null)]);
        let journal = Journal::producer_only(
            INSTANCE,
            Some(root.clone()),
            uid(),
            stable_caps(),
            real_clock(),
        )
        .0;
        let meta = fs::symlink_metadata(&old_path).unwrap();
        // Seed stale bound claiming max_at_ms = 100 while file actually holds 5000,
        // with matching metadata -> skipped; modifying file length invalidates bound.
        journal.scan.set_bound(
            1000,
            super::VerifiedBounds {
                max_at_ms: 100,
                dev: meta.dev(),
                ino: meta.ino(),
                len: meta.len() + 1,
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
            },
        );
        journal.seed_prefix(2000, 1 << 20);
        let mut req = replay_request(10);
        req.from = 4000;
        req.to = 7000;
        let page = journal
            .replay(&req)
            .expect("stale bound invalidated and scanned");
        assert_eq!(page.rows.len(), 2);
        assert!(
            journal.scan.get_bound(1000).is_none(),
            "mismatched bound must be removed"
        );
    }

    #[test]
    fn writer_condvar_wakes_immediately_on_oversized_loss() {
        let dir = tempfile::tempdir().unwrap();
        let caps = Caps {
            queue: 4,
            max_line: 128,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
            idle_ceiling: Duration::from_secs(60),
        };
        let journal = Journal::start_for_test(
            INSTANCE,
            Some(dir.path().join("journal")),
            uid(),
            caps,
            real_clock(),
        );
        let big = json!({
            "kind": "tool_call",
            "atMs": now_ms(),
            "instance": INSTANCE,
            "seq": 1,
            "padding": "x".repeat(256),
        });
        journal.publish(&big);
        let deadline = Instant::now() + Duration::from_millis(500);
        while journal.health().gaps < 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            journal.health().gaps >= 1,
            "oversized loss must wake writer immediately despite 60s idle_ceiling: {:?}",
            journal.health()
        );
        journal.stop();
    }
}
