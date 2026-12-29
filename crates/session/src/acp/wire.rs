use std::cell::Cell;
use std::io::{self, BufRead, BufReader, ErrorKind, Read};
use std::os::unix::io::AsRawFd;
use std::process::{ChildStderr, ChildStdin, ChildStdout};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};
use std::time::Instant;

use serde_json::Value;

use crate::observe::{Direction, Transfer, TransferSink};

use super::{DIAGNOSTIC_BYTES, MAX_LINE, MESSAGE_CUT, Outcome, Shared};

pub(super) enum Event {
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

/// Exclusive receive access held by an exchange while its request frame is
/// written, plus the non-notification frames set aside for after the write.
pub(super) struct Prefetch<'a> {
    pub(super) rx: &'a Receiver<Event>,
    pub(super) deferred: &'a mut Vec<Event>,
}

#[derive(Default)]
pub(super) struct WriteProgress {
    pub(super) written: usize,
    pub(super) retries: u32,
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

pub(super) fn parse_line(line: &str, received: Instant) -> Option<Event> {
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
            result: Err((code, super::cut(message, MESSAGE_CUT))),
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

pub(super) fn spawn_reader(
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

pub(super) fn spawn_stderr_reader(shared: Arc<Shared>, stderr: ChildStderr) {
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
