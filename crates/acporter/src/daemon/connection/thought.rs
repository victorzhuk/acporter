use std::collections::BTreeMap;
use std::io;
use std::os::unix::net::UnixStream;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, PoisonError, TryLockError};
use std::thread;
use std::time::Instant;

use session::acp::Update;

use crate::ipc;

use super::wire::WriteMode;
use super::{Connection, Op, THOUGHT_COALESCE, THOUGHT_RETRY, lock};

pub(super) struct ThoughtBuf {
    pub(super) live: bool,
    pub(super) buf: String,
    pub(super) buf_chars: usize,
    pub(super) deadline: Option<Instant>,
    last_emit: Option<Instant>,
}

pub(super) struct ThoughtSlot {
    pub(super) buf: Mutex<ThoughtBuf>,
}

impl ThoughtSlot {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(ThoughtBuf {
                live: true,
                buf: String::new(),
                buf_chars: 0,
                deadline: None,
                last_emit: None,
            }),
        })
    }
}

type FlusherJob = Box<dyn FnOnce() + Send>;

struct FlusherState {
    stopping: bool,
    next_seq: u64,
    queue: BTreeMap<(Instant, u64), FlusherJob>,
}

/// Single daemon-wide timer thread that flushes trailing buffered `Thought`
/// chunks once their coalesce window elapses. A thought flush acquires
/// `Connection::writer` before `ThoughtSlot::buf` and releases the slot
/// before any socket I/O; `ThoughtFlusher::state` is a leaf lock.
pub(in crate::daemon) struct ThoughtFlusher {
    state: Arc<(Mutex<FlusherState>, Condvar)>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl ThoughtFlusher {
    pub(in crate::daemon) fn start() -> io::Result<Self> {
        let state = Arc::new((
            Mutex::new(FlusherState {
                stopping: false,
                next_seq: 0,
                queue: BTreeMap::new(),
            }),
            Condvar::new(),
        ));
        let shared = Arc::clone(&state);
        let handle = thread::Builder::new()
            .name("thought-flusher".to_owned())
            .spawn(move || Self::run(&shared))?;
        Ok(Self {
            state,
            worker: Mutex::new(Some(handle)),
        })
    }

    fn schedule(&self, deadline: Instant, job: FlusherJob) {
        let (mutex, cv) = &*self.state;
        let mut state = lock(mutex);
        if state.stopping {
            return;
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        state.queue.insert((deadline, seq), job);
        cv.notify_one();
    }

    fn run(shared: &(Mutex<FlusherState>, Condvar)) {
        let (mutex, cv) = shared;
        loop {
            let job = {
                let mut state = lock(mutex);
                loop {
                    if state.stopping {
                        state.queue.clear();
                        return;
                    }
                    let Some((&(deadline, _), _)) = state.queue.iter().next() else {
                        state = cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                        continue;
                    };
                    let now = Instant::now();
                    if deadline <= now {
                        let (_, job) = state.queue.pop_first().expect("non-empty queue");
                        break job;
                    }
                    let (next, _) = cv
                        .wait_timeout(state, deadline - now)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = next;
                }
            };
            job();
        }
    }

    pub(in crate::daemon) fn stop(&self) {
        {
            let (mutex, cv) = &*self.state;
            let mut state = lock(mutex);
            state.stopping = true;
            state.queue.clear();
            cv.notify_all();
        }
        if let Some(handle) = lock(&self.worker).take() {
            let _ = handle.join();
        }
    }
}

pub(in crate::daemon) fn route_update(
    progress: bool,
    update: Update,
    on_thought: impl FnOnce(String),
    on_other: impl FnOnce(Update),
) {
    if !progress {
        return;
    }
    match update {
        Update::Message { .. } => {}
        Update::Thought { text } => on_thought(text),
        other => on_other(other),
    }
}

fn thought_frame(id: u64, text: &str) -> Option<String> {
    ipc::update(
        id,
        &Update::Thought {
            text: text.to_owned(),
        },
    )
}

fn emit_thought_chunk(
    connection: &Connection,
    op: &Op,
    id: u64,
    writer: &mut UnixStream,
    text: &str,
    mode: WriteMode,
) -> io::Result<()> {
    let Some(frame) = thought_frame(id, text) else {
        return Ok(());
    };
    connection.write_locked(writer, &frame, op.class(), mode)
}

fn schedule_thought_timer(
    connection: &Arc<Connection>,
    op: &Arc<Op>,
    id: u64,
    token: Instant,
    at: Instant,
) {
    let conn_weak = Arc::downgrade(connection);
    let op_weak = Arc::downgrade(op);
    connection.shared.thought_flusher.schedule(
        at,
        Box::new(move || {
            let (Some(connection), Some(op)) = (conn_weak.upgrade(), op_weak.upgrade()) else {
                return;
            };
            flush_thought_timer(&connection, &op, id, token);
        }),
    );
}

fn flush_thought_timer(connection: &Arc<Connection>, op: &Arc<Op>, id: u64, token: Instant) {
    if connection.dead.load(Ordering::Acquire) {
        return;
    }
    let now = Instant::now();
    let retry_at = flush_thought_due_locked(
        &op.thought,
        &connection.writer,
        token,
        now,
        |writer, text| {
            let _ = emit_thought_chunk(connection, op, id, writer, text, WriteMode::Nonblocking);
        },
    );
    if let Some(retry_at) = retry_at
        && !connection.dead.load(Ordering::Acquire)
    {
        schedule_thought_timer(connection, op, id, token, retry_at);
    }
}

/// Flushes a thought due for `token` under a nonblocking writer attempt. A
/// busy writer leaves the slot untouched and returns the bounded retry
/// deadline; a stale token matches nothing and schedules no retry.
pub(super) fn flush_thought_due_locked<W>(
    thought: &ThoughtSlot,
    writer: &Mutex<W>,
    token: Instant,
    now: Instant,
    mut emit: impl FnMut(&mut W, &str),
) -> Option<Instant> {
    let mut writer = match writer.try_lock() {
        Ok(writer) => writer,
        Err(TryLockError::WouldBlock) => {
            return thought_due(thought, token, now).then_some(now + THOUGHT_RETRY);
        }
        Err(TryLockError::Poisoned(poison)) => poison.into_inner(),
    };
    if let Some(pending) = take_thought_if_due(thought, Some(token), now) {
        emit(&mut writer, &pending);
    }
    None
}

fn thought_due(thought: &ThoughtSlot, token: Instant, now: Instant) -> bool {
    let slot = lock(&thought.buf);
    thought_buf_due(&slot, Some(token), now)
}

fn thought_buf_due(slot: &ThoughtBuf, token: Option<Instant>, now: Instant) -> bool {
    let Some(deadline) = slot.deadline else {
        return false;
    };
    if !slot.live || slot.buf.is_empty() || now < deadline {
        return false;
    }
    token.is_none_or(|token| token == deadline)
}

fn take_thought_if_due(
    thought: &ThoughtSlot,
    token: Option<Instant>,
    now: Instant,
) -> Option<String> {
    let mut slot = lock(&thought.buf);
    if !thought_buf_due(&slot, token, now) {
        return None;
    }
    let pending = std::mem::take(&mut slot.buf);
    slot.buf_chars = 0;
    slot.deadline = None;
    slot.last_emit = Some(now);
    Some(pending)
}

pub(in crate::daemon) fn push_thought(
    connection: &Arc<Connection>,
    op: &Arc<Op>,
    id: u64,
    raw: &str,
    now: Instant,
) {
    let mut writer = lock(&connection.writer);
    let schedule_at = push_thought_snapshot(&op.thought, raw, now, |text| {
        let _ = emit_thought_chunk(connection, op, id, &mut writer, text, WriteMode::Blocking);
    });
    drop(writer);
    if let Some(deadline) = schedule_at {
        schedule_thought_timer(connection, op, id, deadline, deadline);
    }
}

pub(super) fn push_thought_snapshot(
    thought: &ThoughtSlot,
    raw: &str,
    now: Instant,
    mut emit: impl FnMut(&str),
) -> Option<Instant> {
    let chunk: &str = match raw.char_indices().nth(ipc::UPDATE_TEXT_CUT) {
        Some((byte, _)) => &raw[..byte],
        None => raw,
    };
    if chunk.is_empty() {
        return None;
    }
    let chunk_chars = chunk.chars().count();
    let mut direct = None;
    let mut first = None;
    let mut second = None;
    let mut schedule_at = None;
    {
        let mut slot = lock(&thought.buf);
        if !slot.live {
            return None;
        }
        let idle = slot
            .last_emit
            .is_none_or(|last| now.saturating_duration_since(last) >= THOUGHT_COALESCE);
        if slot.buf.is_empty() && idle {
            direct = Some(chunk);
            slot.last_emit = Some(now);
            slot.deadline = None;
        } else {
            if slot.buf_chars + chunk_chars > ipc::UPDATE_TEXT_CUT {
                first = Some(std::mem::take(&mut slot.buf));
                slot.buf_chars = 0;
                slot.deadline = None;
                slot.last_emit = Some(now);
            }
            slot.buf.push_str(chunk);
            slot.buf_chars += chunk_chars;
            if slot.buf_chars == ipc::UPDATE_TEXT_CUT {
                second = Some(std::mem::take(&mut slot.buf));
                slot.buf_chars = 0;
                slot.deadline = None;
                slot.last_emit = Some(now);
            } else if slot.deadline.is_none() {
                let deadline = now + THOUGHT_COALESCE;
                slot.deadline = Some(deadline);
                schedule_at = Some(deadline);
            }
        }
    }
    if let Some(text) = direct {
        emit(text);
    }
    if let Some(text) = first {
        emit(&text);
    }
    if let Some(text) = second {
        emit(&text);
    }
    schedule_at
}

#[cfg(test)]
pub(super) fn push_thought_with(
    flusher: &ThoughtFlusher,
    thought: &ThoughtSlot,
    raw: &str,
    now: Instant,
    emit: impl FnMut(&str),
    on_due: impl FnOnce() + Send + 'static,
) {
    if let Some(deadline) = push_thought_snapshot(thought, raw, now, emit) {
        flusher.schedule(deadline, Box::new(on_due));
    }
}

#[cfg(test)]
pub(super) fn flush_thought_if_due_with(
    thought: &ThoughtSlot,
    now: Instant,
    mut emit: impl FnMut(&str),
) {
    if let Some(pending) = take_thought_if_due(thought, None, now) {
        emit(&pending);
    }
}

pub(in crate::daemon) fn flush_thought_now(
    connection: &Connection,
    op: &Op,
    id: u64,
    now: Instant,
) {
    let mut writer = lock(&connection.writer);
    flush_thought_now_with(&op.thought, now, |text| {
        let _ = emit_thought_chunk(connection, op, id, &mut writer, text, WriteMode::Blocking);
    });
}

pub(super) fn flush_thought_now_with(
    thought: &ThoughtSlot,
    now: Instant,
    mut emit: impl FnMut(&str),
) {
    let pending = {
        let mut slot = lock(&thought.buf);
        if !slot.live || slot.buf.is_empty() {
            slot.deadline = None;
            return;
        }
        let pending = std::mem::take(&mut slot.buf);
        slot.buf_chars = 0;
        slot.deadline = None;
        slot.last_emit = Some(now);
        pending
    };
    emit(&pending);
}

pub(super) fn finish_thought(connection: &Connection, op: &Op, id: u64, flush: bool, now: Instant) {
    let mut writer = lock(&connection.writer);
    finish_thought_with(&op.thought, flush, now, |text| {
        let _ = emit_thought_chunk(connection, op, id, &mut writer, text, WriteMode::Blocking);
    });
}

pub(super) fn finish_thought_with(
    thought: &ThoughtSlot,
    flush: bool,
    now: Instant,
    mut emit: impl FnMut(&str),
) {
    let pending = {
        let mut slot = lock(&thought.buf);
        if !flush {
            slot.live = false;
            slot.buf.clear();
            slot.buf_chars = 0;
            slot.deadline = None;
            return;
        }
        let should_emit = slot.live && !slot.buf.is_empty();
        let pending = if should_emit {
            Some(std::mem::take(&mut slot.buf))
        } else {
            slot.buf.clear();
            None
        };
        slot.live = false;
        slot.buf_chars = 0;
        slot.deadline = None;
        if should_emit {
            slot.last_emit = Some(now);
        }
        pending
    };
    if let Some(pending) = pending {
        emit(&pending);
    }
}
