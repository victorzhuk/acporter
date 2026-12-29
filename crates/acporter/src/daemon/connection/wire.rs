use std::io::{self, ErrorKind, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::time::Instant;

use serde_json::Value;

use crate::ipc::{self, Input};
use crate::telemetry::{Collector, Link, Operation, Traffic, Way};

use super::Class;

/// Whether one frame write waits for socket space or severs on backpressure.
#[derive(Clone, Copy)]
pub(super) enum WriteMode {
    Blocking,
    Nonblocking,
}

pub(super) fn parse_line(line: &str) -> Result<(Input, bool), &'static str> {
    let value: Value = serde_json::from_str(line).map_err(|_| "request must be a JSON object")?;
    if ipc::repeated_key(line) {
        return Err(match value.get("op").and_then(Value::as_str) {
            Some("spawn") => "a spawn field repeats",
            _ => "a field repeats",
        });
    }
    ipc::parse_with_progress(&value)
}

/// Writes the frame bytes in bounded steps and counts the bytes that
/// reached the stream. A blocked write counts one backpressure event and
/// returns the bytes written so far. `EINTR` retries stop at `eintr_cutoff`
/// when set; partial progress and the error stay visible.
pub(super) fn counted_write(
    bytes: &[u8],
    writer: &mut UnixStream,
    backpressure: &dyn Fn(),
) -> (usize, io::Result<()>) {
    counted_write_with(bytes, |chunk| writer.write(chunk), None, backpressure)
}

pub(super) fn counted_write_with(
    bytes: &[u8],
    mut write: impl FnMut(&[u8]) -> io::Result<usize>,
    eintr_cutoff: Option<Instant>,
    backpressure: &dyn Fn(),
) -> (usize, io::Result<()>) {
    let mut written = 0usize;
    loop {
        match write(&bytes[written..]) {
            Ok(0) => return (written, Err(io::Error::from(ErrorKind::WriteZero))),
            Ok(count) => {
                written += count;
                if written == bytes.len() {
                    return (written, Ok(()));
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {
                if eintr_cutoff.is_some_and(|cutoff| Instant::now() >= cutoff) {
                    return (written, Err(error));
                }
            }
            Err(error) => {
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) {
                    backpressure();
                }
                return (written, Err(error));
            }
        }
    }
}

/// Only a nonblocking zero-byte `WouldBlock` leaves the connection usable;
/// partial framing and fatal socket errors still sever it.
pub(super) fn write_failure_is_fatal(mode: WriteMode, written: usize, error: &io::Error) -> bool {
    !(matches!(mode, WriteMode::Nonblocking)
        && written == 0
        && error.kind() == ErrorKind::WouldBlock)
}

pub(super) fn send_nonblocking(writer: &UnixStream, bytes: &[u8]) -> io::Result<usize> {
    // SAFETY: the pointer and length borrow the live `bytes` slice for the
    // duration of the syscall.
    let sent = unsafe {
        libc::send(
            writer.as_raw_fd(),
            bytes.as_ptr().cast(),
            bytes.len(),
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent >= 0 {
        return Ok(sent as usize);
    }
    Err(io::Error::last_os_error())
}

/// Reports the outbound lengths of one frame: workload traffic under its
/// operation, unclassified traffic in the daemon scope, handshake and
/// observation frames counting nothing.
pub(super) fn report_out(collector: &Collector, class: &Class, written: usize, complete: bool) {
    let (op, key, source, agent, controller) = match class {
        Class::Handshake | Class::Observation => return,
        Class::Unclassified => (Operation::Unclassified, None, None, None, None),
        Class::Workload {
            op,
            key,
            source,
            agent,
            controller,
        } => (
            *op,
            key.as_deref(),
            source.as_deref(),
            agent.as_deref(),
            controller.as_deref(),
        ),
    };
    collector.traffic(
        Link::Ipc,
        Way::Out,
        op,
        key,
        source,
        agent,
        controller,
        Traffic {
            bytes: written as u64,
            frames: u64::from(complete),
        },
    );
}

/// A blocked write counts one IPC backpressure event for workload and
/// unclassified traffic; handshake and observation frames never do.
pub(super) fn counts_backpressure(class: &Class) -> bool {
    matches!(class, Class::Workload { .. } | Class::Unclassified)
}
