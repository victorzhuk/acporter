//! The private event journal: append-only JSONL segments of the published
//! observations, with a bounded queue, rotation, retention and a recovery
//! gap for a truncated tail.
//!
//! The collector publishes under its own order lock, so lines reach the
//! writer in sequence order. A full queue counts drops, and one gap
//! envelope for the lost run is enqueued before any later line; the idle
//! tick and the clean stop flush producer loss even without later traffic,
//! so stranded loss is never silent. The writer thread owns the segment
//! files: every name is checked for symlinks, non-regular types, foreign
//! ownership and group-readable modes before it is opened, fresh segments
//! are created exclusively, and the open descriptor is verified after the
//! open. A foreign or otherwise unsafe path is never opened, chmoded,
//! truncated or deleted.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::telemetry::history::{check_private_dir, ensure_private_dir};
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
/// The idle tick runs the pending-gap flush and the prune.
const IDLE_TICK: Duration = Duration::from_secs(1);
const HOUR_MS: u64 = 60 * 60 * 1000;

/// Millis since the epoch, so tests can roll the clock back and forward.
pub(crate) type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The production queue, line, byte and retention limits.
#[derive(Debug, Clone)]
pub(crate) struct Caps {
    pub(crate) queue: usize,
    pub(crate) max_line: usize,
    pub(crate) journal_bytes: u64,
    pub(crate) retention_ms: u64,
}

impl Caps {
    pub(crate) const PRODUCTION: Caps = Caps {
        queue: QUEUE_CAP,
        max_line: MAX_LINE,
        journal_bytes: JOURNAL_BYTES,
        retention_ms: RETENTION_MS,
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

/// Producer-side bookkeeping under the collector's order lock: the queue
/// sender, the last enqueued sequence and the drops waiting for their gap
/// envelope.
struct Producer {
    commands: SyncSender<Command>,
    last_seq: Option<u64>,
    pending_lost: u64,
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
            Err(TrySendError::Full(_)) => false,
            Err(TrySendError::Disconnected(_)) => {
                self.pending_lost = 0;
                true
            }
        }
    }
}

pub(crate) struct Journal {
    available: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    dropped: Arc<AtomicU64>,
    producer: Arc<Mutex<Producer>>,
    /// The serialized-line cap, enforced before a line enters the queue.
    max_line: usize,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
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
    ) -> (Arc<Journal>, Option<Receiver<Command>>) {
        let (commands, incoming) = sync_channel(caps.queue);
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
        }));
        let max_line = caps.max_line;
        let mut writer = Writer {
            instance,
            root: dir,
            uid,
            caps,
            clock,
            available: Arc::clone(&available),
            status: Arc::clone(&status),
            dropped: Arc::clone(&dropped),
            producer: Arc::clone(&producer),
            unavailable: false,
            active: None,
            reopen: None,
            pending_gap: None,
            last_seq: None,
            last_segment_ms: 0,
            rolled_back: false,
        };
        if writer.root.is_none() {
            writer.mark_unavailable(None);
        }
        let mut pending_incoming = Some(incoming);
        let handle = spawn_writer.then(|| {
            let incoming = pending_incoming.take().expect("the journal receiver");
            thread::Builder::new()
                .name("telemetry-journal".into())
                .spawn(move || writer.serve(incoming))
                .expect("the journal writer thread")
        });
        let journal = Arc::new(Journal {
            available,
            status,
            dropped,
            producer,
            max_line,
            handle: Mutex::new(handle),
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
        if line.len() + 1 > self.max_line {
            // The oversized line never enters the queue, so the ordered
            // loss keeps naming the last line that did.
            self.dropped.fetch_add(1, Ordering::Relaxed);
            let mut producer = self.producer.lock().expect("journal producer");
            producer.pending_lost = producer.pending_lost.saturating_add(1);
            return;
        }
        let mut producer = self.producer.lock().expect("journal producer");
        if !producer.flush() {
            // The gap for the older loss is still stuck in a full queue, so
            // this line must not overtake it: record the line as lost too.
            self.dropped.fetch_add(1, Ordering::Relaxed);
            producer.pending_lost = producer.pending_lost.saturating_add(1);
            let mut status = self.status.lock().expect("journal status");
            if status.state != "unavailable" {
                status.state = "degraded";
            }
            status.last_error = Some("queue_full");
            return;
        }
        match producer.commands.try_send(Command::Line { line, seq }) {
            Ok(()) => producer.last_seq = seq,
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                producer.pending_lost = producer.pending_lost.saturating_add(1);
                let mut status = self.status.lock().expect("journal status");
                if status.state != "unavailable" {
                    status.state = "degraded";
                }
                status.last_error = Some("queue_full");
            }
            Err(TrySendError::Disconnected(_)) => {}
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
    /// drain the queue and the pending gap, and joins the writer thread.
    /// Later calls do nothing.
    pub(crate) fn stop(&self) {
        self.available.store(false, Ordering::Relaxed);
        let handle = self.handle.lock().expect("journal handle").take();
        let Some(handle) = handle else {
            return;
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        {
            let mut producer = self.producer.lock().expect("journal producer");
            while !producer.flush() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
            let delivered = loop {
                match producer.commands.try_send(Command::Stop) {
                    Ok(()) => break true,
                    Err(TrySendError::Full(_)) if Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break false,
                }
            };
            drop(producer);
            if delivered {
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
    ) -> (Arc<Journal>, Receiver<Command>) {
        let (journal, incoming) = Self::build(instance.to_owned(), dir, uid, caps, clock, false);
        (journal, incoming.expect("the journal receiver"))
    }
}

/// One open segment and the bytes already in it.
struct Active {
    path: PathBuf,
    file: File,
    /// The clock value this segment belongs to; rotation decisions use it,
    /// while the file name stays monotonic so names never collide.
    stamp_ms: u64,
    bytes: u64,
}

struct Writer {
    instance: String,
    root: Option<PathBuf>,
    uid: u32,
    caps: Caps,
    clock: Clock,
    available: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    dropped: Arc<AtomicU64>,
    producer: Arc<Mutex<Producer>>,
    unavailable: bool,
    active: Option<Active>,
    /// The recovered segment the first append reopens instead of rolling a
    /// fresh name.
    reopen: Option<u64>,
    /// A gap envelope that could not be written yet; writer-side losses
    /// coalesce into it.
    pending_gap: Option<(Option<u64>, Option<u64>)>,
    /// The last sequence persisted to a segment, so a new loss run names
    /// its correct preceding sequence.
    last_seq: Option<u64>,
    /// The highest segment millis used or seen, so names never collide.
    last_segment_ms: u64,
    /// A clock rollback rotates once, then waits for the clock to catch up.
    rolled_back: bool,
}

impl Writer {
    fn serve(mut self, incoming: Receiver<Command>) {
        self.recover();
        loop {
            match incoming.recv_timeout(IDLE_TICK) {
                Ok(Command::Line { line, seq }) => self.write_line(&line, seq),
                Ok(Command::Gap { after_seq, lost }) => self.receive_gap(after_seq, lost),
                Ok(Command::Stop) => {
                    self.drain(&incoming);
                    break;
                }
                Err(RecvTimeoutError::Timeout) => self.tick(),
                Err(RecvTimeoutError::Disconnected) => {
                    self.drain(&incoming);
                    break;
                }
            }
        }
        self.prune((self.clock)(), 0);
    }

    fn recover(&mut self) {
        let Some(root) = self.root.clone() else {
            return;
        };
        // A fresh daemon keeps the directory lazy: recovery only inspects a
        // journal directory that already exists.
        let Ok(metadata) = fs::symlink_metadata(&root) else {
            return;
        };
        if check_private_dir(&metadata, self.uid).is_err() {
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
                if !segment_accepted(&metadata, self.uid) {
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
            self.last_segment_ms = newest;
            match read_tail(&path, self.uid) {
                Some(Tail::Complete) => self.reopen = Some(newest),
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
        self.prune((self.clock)(), 0);
    }

    /// Writes everything already queued, in the order gaps and lines
    /// arrived.
    fn drain(&mut self, incoming: &Receiver<Command>) {
        while let Ok(command) = incoming.try_recv() {
            match command {
                Command::Line { line, seq } => self.write_line(&line, seq),
                Command::Gap { after_seq, lost } => self.receive_gap(after_seq, lost),
                Command::Stop => {}
            }
        }
        self.flush_pending();
    }

    /// Appends one line, rotating first when the hour rolled, the clock
    /// moved backward, or the segment would cross the byte cap. The
    /// incoming bytes are reserved against every safe segment before the
    /// write: after a rotation the closed segment joins the prunable set,
    /// the oldest closed segments go first, and a line that cannot fit is
    /// refused, so bursts without an idle tick still keep the caps.
    fn append(&mut self, line: &str) -> bool {
        let now = (self.clock)();
        let size = line.len() as u64 + 1;
        if !self.open_segment(now, now) {
            return false;
        }
        let behind = self
            .active
            .as_ref()
            .is_some_and(|active| now < active.stamp_ms);
        let rotates = behind && !self.rolled_back
            || self.active.as_ref().is_some_and(|active| {
                active.bytes + size > self.caps.journal_bytes
                    || now / HOUR_MS != active.stamp_ms / HOUR_MS
            });
        if rotates {
            self.rotate();
            if !self.prune(now, size) {
                return false;
            }
            if !self.open_segment(now, now) {
                return false;
            }
        } else {
            if !self.prune(now, size) {
                return false;
            }
            // The prune may have aged the active segment out; a fresh one
            // carries the write.
            if self.active.is_none() && !self.open_segment(now, now) {
                return false;
            }
        }
        if !behind {
            self.rolled_back = false;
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
                let active = self.active.as_mut().expect("the active segment");
                active.bytes += size;
                let mut status = self.status.lock().expect("journal status");
                status.retained_bytes += size;
                if status.state == "degraded" {
                    status.state = "ok";
                }
                true
            }
            Err(_) => {
                // A partial write may have landed bytes: account for what
                // the descriptor reports, then rotate before the next
                // append so it never continues in a broken segment.
                if let Some(active) = self.active.as_ref() {
                    let pre = active.bytes;
                    if let Ok(metadata) = active.file.metadata() {
                        let partial = metadata.len().saturating_sub(pre);
                        if partial > 0 {
                            self.status.lock().expect("journal status").retained_bytes += partial;
                        }
                    }
                }
                self.active = None;
                self.note_error("write_failed");
                false
            }
        }
    }

    fn rotate(&mut self) {
        self.active = None;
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
        let Some(root) = self.root.clone() else {
            return false;
        };
        if ensure_private_dir(&root, self.uid).is_err() {
            self.note_error("unsafe_directory");
            return false;
        }
        let reopen_ms = self.reopen.take();
        let (name_ms, stamp) = match reopen_ms {
            Some(ms) => (ms, ms),
            None => {
                let ms = now.max(self.last_segment_ms.saturating_add(1));
                self.last_segment_ms = ms;
                (ms, stamp)
            }
        };
        let path = root.join(segment_name(name_ms));
        let mut options = OpenOptions::new();
        // O_NONBLOCK keeps a FIFO swapped over the path from blocking the
        // open; regular files ignore it.
        options
            .append(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
        let file = if reopen_ms.is_some() {
            match fs::symlink_metadata(&path) {
                Ok(metadata) if segment_accepted(&metadata, self.uid) => options.open(&path),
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
        self.finish_open(file, path, name_ms, stamp)
    }

    /// Verifies the open descriptor and takes the segment into use.
    fn finish_open(&mut self, file: File, path: PathBuf, name_ms: u64, stamp: u64) -> bool {
        let Ok(metadata) = file.metadata() else {
            self.note_error("write_failed");
            return false;
        };
        if !segment_accepted(&metadata, self.uid) {
            self.note_error("unsafe_segment");
            return false;
        }
        let bytes = metadata.len();
        self.active = Some(Active {
            path,
            file,
            stamp_ms: stamp,
            bytes,
        });
        let mut status = self.status.lock().expect("journal status");
        status.retained_from = Some(match status.retained_from {
            Some(from) => from.min(name_ms),
            None => name_ms,
        });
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
        let Some(root) = self.root.clone() else {
            return true;
        };
        match fs::symlink_metadata(&root) {
            Ok(metadata) if check_private_dir(&metadata, self.uid).is_ok() => {}
            Ok(_) => {
                self.note_error("unsafe_directory");
                return false;
            }
            Err(_) => {}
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
        if let Ok(entries) = fs::read_dir(&root) {
            for entry in entries.flatten() {
                let Some(ms) = parse_segment_name(&entry.file_name().to_string_lossy()) else {
                    continue;
                };
                let path = entry.path();
                let Ok(metadata) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if !segment_accepted(&metadata, self.uid) {
                    continue;
                }
                if active_path.as_ref() == Some(&path) {
                    retained.push((ms, path, metadata.len()));
                    continue;
                }
                if ms < cutoff && fs::remove_file(&path).is_ok() {
                    if self.reopen.as_ref() == Some(&ms) {
                        self.reopen = None;
                    }
                    continue;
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
                if self.reopen.as_ref() == Some(&ms) {
                    self.reopen = None;
                }
                retained.remove(index);
                total -= len;
            } else {
                index += 1;
            }
        }
        let mut status = self.status.lock().expect("journal status");
        status.retained_bytes = total;
        status.retained_from = retained.first().map(|(ms, _, _)| *ms);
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
    Complete,
    Truncated { last_seq: Option<u64> },
}

/// Reads one segment and reports whether its last line is complete, with
/// the last complete sequence number. The path is vetted before the open
/// and the descriptor after it, so an unsafe type — including one swapped
/// in as a FIFO — is rejected without ever blocking. The scan holds at
/// most one bounded line, and the crash-tail behavior is unchanged.
fn read_tail(path: &Path, uid: u32) -> Option<Tail> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return None;
    };
    if !segment_accepted(&metadata, uid) {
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
    if !segment_accepted(&metadata, uid) {
        return None;
    }
    let mut reader = BufReader::new(file);
    let mut last_seq = None;
    let mut complete = false;
    let mut saw_line = false;
    let scanned = scan_lines(&mut reader, MAX_LINE, |bytes| {
        saw_line = true;
        complete = true;
        let text = String::from_utf8_lossy(bytes);
        if let Ok(value) = serde_json::from_str::<Value>(text.trim_end()) {
            if let Some(seq) = value.get("seq").and_then(Value::as_u64) {
                last_seq = Some(seq);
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
    if !saw_line || complete {
        Some(Tail::Complete)
    } else {
        Some(Tail::Truncated { last_seq })
    }
}

/// Walks newline-terminated lines with a bounded buffer: `line` receives
/// each complete line without its newline, and the return value says
/// whether the stream ends mid-line. A line past `max` bytes is discarded
/// in chunks, never buffered whole, and is reported once as an empty
/// slice. A replay consumer shares this reader, so no scan can grow with
/// the file content.
fn scan_lines<R: BufRead>(
    reader: &mut R,
    max: usize,
    mut line: impl FnMut(&[u8]),
) -> std::io::Result<bool> {
    let mut held: Vec<u8> = Vec::new();
    let mut overflow = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(overflow || !held.is_empty());
        }
        let consumed;
        match available.iter().position(|byte| *byte == b'\n') {
            Some(offset) => {
                consumed = offset + 1;
                if overflow {
                    overflow = false;
                } else {
                    held.extend_from_slice(&available[..offset]);
                    line(&held);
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
                        line(&[]);
                    }
                }
            }
        }
        reader.consume(consumed);
    }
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

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::fs;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use serde_json::{Value, json};

    use super::{Caps, Clock, Command, Journal, Writer, real_clock};
    use crate::endpoint::current_uid;

    const INSTANCE: &str = "jtest";

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|since| since.as_millis() as u64)
            .unwrap_or(0)
    }

    fn observation(seq: u64, at_ms: u64) -> Value {
        json!({
            "kind": "turn_began",
            "seq": seq,
            "atMs": at_ms,
            "instance": INSTANCE,
            "workspace": Value::Null,
        })
    }

    fn uid() -> u32 {
        current_uid().expect("the user identity")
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
    fn driven_writer(journal: &Journal, root: PathBuf, caps: Caps, clock: Clock) -> Writer {
        Writer {
            instance: INSTANCE.to_owned(),
            root: Some(root),
            uid: uid(),
            caps,
            clock,
            available: Arc::clone(&journal.available),
            status: Arc::clone(&journal.status),
            dropped: Arc::clone(&journal.dropped),
            producer: Arc::clone(&journal.producer),
            unavailable: false,
            active: None,
            reopen: None,
            pending_gap: None,
            last_seq: None,
            last_segment_ms: 0,
            rolled_back: false,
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
        assert_eq!(line["kind"], "turn_began");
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
    fn journal_rotates_at_the_byte_cap_and_prunes_closed_segments() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 4096,
            journal_bytes: 256,
            retention_ms: u64::MAX / 2,
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        for seq in 1..=10 {
            journal.publish(&json!({
                "kind": "turn_began",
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
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        let seeded = wait_for(|| journal.health().retained_bytes > 0);
        assert!(seeded, "recovery counts the seeded segments");
        let before = journal.health().retained_bytes;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
        journal.publish(&json!({
            "kind": "turn_began",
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
    fn journal_drops_oversize_lines() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 256,
            max_line: 128,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&json!({
            "kind": "turn_began",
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
        };
        let journal =
            Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
        journal.publish(&json!({
            "kind": "turn_began",
            "seq": 1,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(512),
        }));
        journal.publish(&observation(2, now_ms()));
        journal.publish(&json!({
            "kind": "turn_began",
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
        assert_eq!(kinds[1].0, "turn_began");
        assert_eq!(kinds[1].1["seq"], 2);
        assert_eq!(
            kinds[2].0, "gap",
            "the known-boundary loss precedes the next line"
        );
        assert_eq!(kinds[2].1["measure"]["afterSeq"], 2);
        assert_eq!(kinds[2].1["measure"]["lost"], 1);
        assert_eq!(kinds[3].0, "turn_began");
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
    fn idle_tick_flushes_producer_loss_without_later_traffic() {
        let dir = tempfile::tempdir().expect("scratch");
        let root = dir.path().join("journal");
        let caps = Caps {
            queue: 4,
            max_line: 4096,
            journal_bytes: u64::MAX / 2,
            retention_ms: u64::MAX / 2,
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
            journal_bytes: 200,
            retention_ms: u64::MAX / 2,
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
                "kind": "turn_began",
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
        assert!(total <= 200, "the prospective total {total} fits the cap");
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
                "kind": "turn_began",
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
                "kind": "turn_began",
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
            "kind": "turn_began",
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
                "kind": "turn_began",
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
        assert_eq!(
            super::read_tail(&segment, uid()),
            Some(super::Tail::Complete)
        );

        // An oversized crash tail still reports the truncation with the
        // last complete sequence.
        fs::write(&segment, format!("{head}{}", "x".repeat(80 << 10))).expect("the oversized tail");
        assert_eq!(
            super::read_tail(&segment, uid()),
            Some(super::Tail::Truncated { last_seq: Some(7) }),
            "an oversized unterminated tail stays a crash tail"
        );
    }
}
