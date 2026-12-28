//! The agy native swarm board mirror: `swarm` serves the daemon's live
//! telemetry as the NDJSON documents the swarm sidecar renders, and
//! `swarm-setup` anchors an agy conversation to that mirror. Mirror output
//! carries lifecycle facts only: never session handles, full paths,
//! prompts, or answers.

use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::ffi::{CString, OsString};
use std::fs;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use crate::cli;
use crate::client::{CallError, Client, Failure, Frame, Op};
use crate::endpoint;
use crate::help;
use crate::ipc::Request;
use crate::telemetry;

const BACKEND: &str = "acporter";
const BOARD_LABEL: &str = "acporter";
const BOARD_CLI_ENV: &str = "ACPORTER_SWARM_CLI";
const DAEMON_SCOPE_SEED: &str = "acporter-daemon";
const RING_CAP: usize = 500;
const SETUP_READ_MAX: usize = 64 * 1024;
const SETUP_LOCK_NAME: &str = ".remote_board.json.lock";
const CONNECT: Duration = Duration::from_secs(2);
const CALL: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(5);
const DEBOUNCE: Duration = Duration::from_millis(75);
const IDLE_RECONCILE: Duration = Duration::from_secs(30);
const EVENT_QUEUE_CAP: usize = 256;
const OBSERVE_WAIT: Duration = Duration::from_secs(60);

pub(crate) fn run(name: &str, args: &[OsString]) -> Result<(), (i32, String)> {
    if name == "swarm" {
        viewer(args)
    } else {
        setup(name, args)
    }
}

/// The deterministic daemon-scope swarm id: the workspace key of a fixed
/// seed, so the anchor survives daemon restarts.
pub(crate) fn daemon_swarm_id() -> String {
    telemetry::workspace_key(Path::new(DAEMON_SCOPE_SEED))
}

/// The parsed arguments of `acporter swarm`: ids stay borrowed text,
/// flag operands (`--db <PATH>`) are consumed as native OS strings and
/// never decoded.
struct ViewerArgs<'a> {
    watch_mode: bool,
    roster: bool,
    ids: Vec<&'a str>,
}

fn parse_viewer(args: &[OsString]) -> Result<ViewerArgs<'_>, (i32, String)> {
    let usage = || (2, help::usage_error("swarm"));
    let mut parsed = ViewerArgs {
        watch_mode: false,
        roster: false,
        ids: Vec::new(),
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.to_str() {
            Some("--json") => {}
            Some("--watch") if !parsed.watch_mode => parsed.watch_mode = true,
            Some("--roster-only") if !parsed.roster => parsed.roster = true,
            Some("--db") => {
                iter.next().ok_or_else(usage)?;
            }
            Some(flag) if flag.starts_with('-') => return Err(usage()),
            Some(id) => parsed.ids.push(id),
            None => return Err(usage()),
        }
    }
    if (parsed.watch_mode && parsed.roster)
        || parsed.ids.is_empty()
        || (!parsed.roster && parsed.ids.len() != 1)
    {
        return Err(usage());
    }
    Ok(parsed)
}

fn viewer(args: &[OsString]) -> Result<(), (i32, String)> {
    let parsed = parse_viewer(args)?;
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    if parsed.roster {
        roster_only(&socket, &parsed.ids)
    } else {
        watch(&socket, parsed.ids[0])
    }
}

fn roster_only(socket: &Path, ids: &[&str]) -> Result<(), (i32, String)> {
    let client = connect(socket)?;
    let snapshot = client
        .call(Request::Snapshot { cwd: None }, CALL)
        .map_err(call_error)?;
    let daemon_id = daemon_swarm_id();
    let mut out = io::stdout().lock();
    for id in ids {
        if let Some(doc) = roster_doc(&snapshot, id, &daemon_id)
            && write_line(&mut out, &doc).is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

fn connect(socket: &Path) -> Result<Client, (i32, String)> {
    Client::connect(socket, CONNECT)
        .map_err(|error| (1, format!("cannot connect to the daemon: {error}")))
}

fn call_error(error: CallError) -> (i32, String) {
    (1, format!("daemon request failed: {error}"))
}

enum WatchEvent {
    Observation { conn: u64, value: Value },
    ObserveEnded(u64),
    Snapshot { conn: u64, seq: u64, value: Value },
    SnapshotEnded { conn: u64, seq: u64 },
}

enum Activity {
    Ready,
    Timeout,
    Writable,
    Eof,
    StdoutClosed,
}

enum WaitOutcome {
    Event(WatchEvent),
    Timeout,
    Writable,
    Exit,
}

/// Self-pipe that wakes the watcher on queued frames and stdin EOF.
struct Wake {
    read: OwnedFd,
    write: OwnedFd,
}

impl Wake {
    fn new() -> io::Result<Wake> {
        let mut fds = [0; 2];
        // SAFETY: `fds` has space for the two descriptors `pipe2` writes.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `pipe2` succeeded and returned two fresh owned descriptors.
        let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        // SAFETY: `pipe2` succeeded and returned two fresh owned descriptors.
        let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        Ok(Wake { read, write })
    }

    fn read_fd(&self) -> RawFd {
        self.read.as_raw_fd()
    }

    fn notify(&self) {
        let byte = 1u8;
        let pointer = (&byte as *const u8).cast();
        // SAFETY: `write` is this pipe's nonblocking write end and `pointer`
        // stays valid for the call.
        let _ = unsafe { libc::write(self.write.as_raw_fd(), pointer, 1) };
    }

    fn drain(&self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: `read` is this pipe's nonblocking read end and `buf`
            // is writable.
            let read =
                unsafe { libc::read(self.read.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if read <= 0 {
                break;
            }
        }
    }
}

fn is_lifecycle_observation(kind: &str) -> bool {
    matches!(
        kind,
        "worker_started"
            | "worker_ready"
            | "turn_started"
            | "turn_ended"
            | "permission_wait"
            | "permission_decided"
            | "worker_closed"
    )
}

fn send_event(tx: &mpsc::SyncSender<WatchEvent>, wake: &Wake, event: WatchEvent) -> bool {
    let sent = tx.send(event).is_ok();
    wake.notify();
    sent
}

fn spawn_observe_forwarder(
    op: Op,
    conn: u64,
    tx: mpsc::SyncSender<WatchEvent>,
    wake: Arc<Wake>,
) -> io::Result<()> {
    thread::Builder::new()
        .name("swarm-observe".to_owned())
        .spawn(move || {
            loop {
                match op.next(OBSERVE_WAIT) {
                    Ok(Some(Frame::Observation(value))) => {
                        if !send_event(&tx, &wake, WatchEvent::Observation { conn, value }) {
                            return;
                        }
                    }
                    Ok(Some(Frame::Error { .. })) => {
                        let _ = send_event(&tx, &wake, WatchEvent::ObserveEnded(conn));
                        return;
                    }
                    Ok(Some(_)) | Ok(None) => {}
                    Err(Failure::Closed | Failure::Io(_)) => {
                        let _ = send_event(&tx, &wake, WatchEvent::ObserveEnded(conn));
                        return;
                    }
                }
            }
        })
        .map(|_| ())
}

fn spawn_snapshot_forwarder(
    op: Op,
    conn: u64,
    seq: u64,
    tx: mpsc::SyncSender<WatchEvent>,
    wake: Arc<Wake>,
) -> io::Result<()> {
    thread::Builder::new()
        .name("swarm-snapshot".to_owned())
        .spawn(move || {
            loop {
                match op.next(CALL) {
                    Ok(Some(Frame::Ok(value))) => {
                        let _ = send_event(&tx, &wake, WatchEvent::Snapshot { conn, seq, value });
                        return;
                    }
                    Ok(Some(Frame::Error { .. })) | Ok(None) => {
                        let _ = send_event(&tx, &wake, WatchEvent::SnapshotEnded { conn, seq });
                        return;
                    }
                    Ok(Some(_)) => {}
                    Err(Failure::Closed | Failure::Io(_)) => {
                        let _ = send_event(&tx, &wake, WatchEvent::SnapshotEnded { conn, seq });
                        return;
                    }
                }
            }
        })
        .map(|_| ())
}

fn request_snapshot(
    client: &Client,
    conn: u64,
    seq: u64,
    tx: &mpsc::SyncSender<WatchEvent>,
    wake: &Arc<Wake>,
) -> Option<(u64, Instant)> {
    let op = client.request(Request::Snapshot { cwd: None }).ok()?;
    spawn_snapshot_forwarder(op, conn, seq, tx.clone(), Arc::clone(wake)).ok()?;
    Some((seq, Instant::now() + CALL))
}

fn poll_activity(
    deadline: Option<Instant>,
    wake: &Wake,
    eof: &AtomicBool,
    writable: bool,
) -> Activity {
    loop {
        if eof.load(Ordering::Acquire) {
            return Activity::Eof;
        }
        let timeout = match deadline {
            Some(at) => {
                let remaining = at.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    0
                } else {
                    remaining.as_millis().clamp(1, i32::MAX as u128) as i32
                }
            }
            None => -1,
        };
        let mut fds = [
            libc::pollfd {
                fd: libc::STDOUT_FILENO,
                events: if writable { libc::POLLOUT } else { 0 },
                revents: 0,
            },
            libc::pollfd {
                fd: wake.read_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: `fds` is a valid two-element pollfd array for the call.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Activity::StdoutClosed;
        }
        if fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return Activity::StdoutClosed;
        }
        if fds[1].revents & libc::POLLIN != 0 {
            wake.drain();
        }
        if ready == 0 {
            return Activity::Timeout;
        }
        if eof.load(Ordering::Acquire) {
            return Activity::Eof;
        }
        if writable && fds[0].revents & libc::POLLOUT != 0 {
            return Activity::Writable;
        }
        return Activity::Ready;
    }
}

fn wait_next_event(
    rx: &mpsc::Receiver<WatchEvent>,
    wake: &Wake,
    eof: &AtomicBool,
    deadline: Instant,
    writable: bool,
) -> WaitOutcome {
    loop {
        if eof.load(Ordering::Acquire) {
            return WaitOutcome::Exit;
        }
        match rx.try_recv() {
            Ok(event) => return WaitOutcome::Event(event),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => return WaitOutcome::Exit,
        }
        match poll_activity(Some(deadline), wake, eof, writable) {
            Activity::Ready => {}
            Activity::Timeout => return WaitOutcome::Timeout,
            Activity::Writable => return WaitOutcome::Writable,
            Activity::Eof | Activity::StdoutClosed => return WaitOutcome::Exit,
        }
    }
}

fn wait_reconnect(
    rx: &mpsc::Receiver<WatchEvent>,
    wake: &Wake,
    eof: &AtomicBool,
    delay: Duration,
    out: &mut WatchOut,
) -> bool {
    let deadline = Instant::now() + delay;
    loop {
        if eof.load(Ordering::Acquire) {
            return true;
        }
        if out.flush().is_err() {
            return true;
        }
        if Instant::now() >= deadline {
            return matches!(
                poll_activity(Some(deadline), wake, eof, out.has_pending()),
                Activity::Eof | Activity::StdoutClosed
            );
        }
        match wait_next_event(rx, wake, eof, deadline, out.has_pending()) {
            WaitOutcome::Event(_) | WaitOutcome::Writable => {}
            WaitOutcome::Timeout => return false,
            WaitOutcome::Exit => return true,
        }
    }
}

struct ConnectReply {
    sender: Option<mpsc::Sender<Option<Client>>>,
    wake: Arc<Wake>,
}

impl ConnectReply {
    fn send(mut self, result: Option<Client>) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(result);
        }
        self.wake.notify();
    }
}

impl Drop for ConnectReply {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(None);
            self.wake.notify();
        }
    }
}

fn start_connect(socket: &Path, wake: Arc<Wake>) -> io::Result<mpsc::Receiver<Option<Client>>> {
    let (tx, rx) = mpsc::channel();
    let socket = socket.to_path_buf();
    thread::Builder::new()
        .name("swarm-connect".to_owned())
        .spawn(move || {
            let reply = ConnectReply {
                sender: Some(tx),
                wake,
            };
            let result = Client::connect_bounded(&socket, Instant::now() + CONNECT).ok();
            reply.send(result);
        })?;
    Ok(rx)
}

fn wait_connect(
    connect_rx: &mpsc::Receiver<Option<Client>>,
    stale_rx: &mpsc::Receiver<WatchEvent>,
    wake: &Wake,
    eof: &AtomicBool,
    out: &mut WatchOut,
) -> Option<Option<Client>> {
    loop {
        if eof.load(Ordering::Acquire) {
            return None;
        }
        if out.flush().is_err() {
            return None;
        }
        match connect_rx.try_recv() {
            Ok(result) => return Some(result),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => return Some(None),
        }
        while stale_rx.try_recv().is_ok() {}
        match poll_activity(None, wake, eof, out.has_pending()) {
            Activity::Ready | Activity::Timeout | Activity::Writable => {}
            Activity::Eof | Activity::StdoutClosed => return None,
        }
    }
}

/// Streams documents until stdin closes: a full document on every
/// (re)connect and resync, deltas after it. Lifecycle observations trigger
/// debounced snapshot refreshes; idle watches reconcile every 30 seconds.
fn watch(socket: &Path, id: &str) -> Result<(), (i32, String)> {
    let daemon_id = daemon_swarm_id();
    let wake = Wake::new().map_err(|error| (1, format!("poll failed: {error}")))?;
    let wake = Arc::new(wake);
    let eof = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel::<WatchEvent>(EVENT_QUEUE_CAP);
    let stdin_eof = Arc::clone(&eof);
    let stdin_wake = Arc::clone(&wake);
    thread::Builder::new()
        .name("swarm-stdin".to_owned())
        .spawn(move || {
            let mut stdin = io::stdin().lock();
            let mut buf = [0_u8; 4096];
            loop {
                match stdin.read(&mut buf) {
                    Ok(0) => break,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                    Ok(_) => {}
                }
            }
            stdin_eof.store(true, Ordering::Release);
            stdin_wake.notify();
        })
        .map_err(|error| (1, format!("cannot read stdin: {error}")))?;
    let mut watcher = Watcher::new(id.to_owned(), daemon_id);
    let mut client: Option<Client> = None;
    let mut conn_id = 0u64;
    let mut min_gen = 0u64;
    let mut in_flight: Option<(u64, Instant)> = None;
    let mut debounce_due: Option<Instant> = None;
    let mut pending_refresh = false;
    let mut reconnect_pending = false;
    let mut backoff = RETRY;
    let mut next_reconcile = Instant::now() + IDLE_RECONCILE;
    let mut out = match WatchOut::new() {
        Ok(out) => out,
        Err(_) => return Ok(()),
    };
    loop {
        if eof.load(Ordering::Acquire) {
            return Ok(());
        }
        if out.flush().is_err() {
            return Ok(());
        }
        if client.as_ref().is_some_and(|stream| !stream.is_alive()) {
            client = None;
            reconnect_pending = true;
        }
        if client.is_none() {
            in_flight = None;
            debounce_due = None;
            pending_refresh = false;
            if reconnect_pending {
                reconnect_pending = false;
                let delay = backoff;
                backoff = backoff.saturating_mul(2).min(BACKOFF_MAX);
                if wait_reconnect(&rx, &wake, &eof, delay, &mut out) {
                    return Ok(());
                }
            }
            while rx.try_recv().is_ok() {}
            let connect_rx = match start_connect(socket, Arc::clone(&wake)) {
                Ok(connect_rx) => connect_rx,
                Err(_) => {
                    reconnect_pending = true;
                    continue;
                }
            };
            let Some(result) = wait_connect(&connect_rx, &rx, &wake, &eof, &mut out) else {
                return Ok(());
            };
            let Some(stream) = result else {
                reconnect_pending = true;
                continue;
            };
            conn_id += 1;
            watcher.require_snapshot();
            let Ok(observe_op) = stream.request(Request::Observe { cwd: None }) else {
                reconnect_pending = true;
                continue;
            };
            let spawned =
                spawn_observe_forwarder(observe_op, conn_id, tx.clone(), Arc::clone(&wake));
            if spawned.is_err() {
                reconnect_pending = true;
                continue;
            }
            min_gen += 1;
            let Some(flight) = request_snapshot(&stream, conn_id, min_gen, &tx, &wake) else {
                reconnect_pending = true;
                continue;
            };
            in_flight = Some(flight);
            next_reconcile = Instant::now() + IDLE_RECONCILE;
            client = Some(stream);
        }
        if !out.has_pending()
            && let Some(doc) = watcher.take_emit()
        {
            out.queue(&doc);
            if out.flush().is_err() {
                return Ok(());
            }
        }
        let now = Instant::now();
        if let Some((_, deadline)) = in_flight
            && now >= deadline
        {
            client = None;
            reconnect_pending = true;
            continue;
        }
        if in_flight.is_none()
            && (debounce_due.is_some_and(|at| now >= at) || now >= next_reconcile)
        {
            debounce_due = None;
            pending_refresh = false;
            min_gen += 1;
            if let Some(stream) = client.as_ref() {
                in_flight = request_snapshot(stream, conn_id, min_gen, &tx, &wake);
                if in_flight.is_none() {
                    client = None;
                    reconnect_pending = true;
                    continue;
                }
            }
            next_reconcile = now + IDLE_RECONCILE;
            continue;
        }
        let mut wake_at = next_reconcile;
        if let Some(at) = debounce_due {
            wake_at = wake_at.min(at);
        }
        if let Some((_, deadline)) = in_flight {
            wake_at = wake_at.min(deadline);
        }
        match wait_next_event(&rx, &wake, &eof, wake_at, out.has_pending()) {
            WaitOutcome::Exit => return Ok(()),
            WaitOutcome::Timeout | WaitOutcome::Writable => {}
            WaitOutcome::Event(WatchEvent::Observation { conn, value }) => {
                if conn == conn_id {
                    let kind = value["kind"].as_str().unwrap_or_default();
                    let heard = watcher.hears(kind, &value);
                    if watcher.observation(&value) {
                        min_gen += 1;
                        debounce_due = None;
                        pending_refresh = false;
                        if let Some(stream) = client.as_ref() {
                            in_flight = request_snapshot(stream, conn_id, min_gen, &tx, &wake);
                            if in_flight.is_none() {
                                client = None;
                                reconnect_pending = true;
                            }
                        }
                        next_reconcile = Instant::now() + IDLE_RECONCILE;
                    } else if heard && is_lifecycle_observation(kind) {
                        if in_flight.is_some() {
                            pending_refresh = true;
                        } else if debounce_due.is_none() {
                            debounce_due = Some(Instant::now() + DEBOUNCE);
                        }
                    }
                }
            }
            WaitOutcome::Event(WatchEvent::ObserveEnded(conn)) => {
                if conn == conn_id {
                    client = None;
                    reconnect_pending = true;
                }
            }
            WaitOutcome::Event(WatchEvent::Snapshot { conn, seq, value }) => {
                if conn == conn_id && seq >= min_gen {
                    if watcher.apply(&value) {
                        backoff = RETRY;
                        in_flight = None;
                        next_reconcile = Instant::now() + IDLE_RECONCILE;
                        if pending_refresh {
                            pending_refresh = false;
                            if debounce_due.is_none() {
                                debounce_due = Some(Instant::now() + DEBOUNCE);
                            }
                        }
                    } else {
                        in_flight = None;
                        client = None;
                        reconnect_pending = true;
                    }
                }
            }
            WaitOutcome::Event(WatchEvent::SnapshotEnded { conn, seq }) => {
                if conn == conn_id && seq >= min_gen {
                    client = None;
                    reconnect_pending = true;
                }
            }
        }
    }
}

/// The rows of one requested swarm scope: every worker for the daemon
/// scope, the workspace's rows for a workspace key, nothing when the
/// requested id is not (yet) a workspace of the daemon.
fn scope_rows<'s>(snapshot: &'s Value, id: &str, daemon_id: &str) -> Option<Vec<&'s Value>> {
    let workers = snapshot["workers"].as_array()?;
    if id == daemon_id {
        return Some(workers.iter().collect());
    }
    let present = snapshot["workspaces"]
        .as_array()?
        .iter()
        .any(|entry| entry["key"].as_str() == Some(id));
    if !present {
        return None;
    }
    Some(
        workers
            .iter()
            .filter(|row| row["workspace"].as_str() == Some(id))
            .collect(),
    )
}

fn roster_doc(snapshot: &Value, id: &str, daemon_id: &str) -> Option<Value> {
    let rows = scope_rows(snapshot, id, daemon_id)?;
    let now = now_rfc3339();
    let mut members = Map::new();
    for row in rows {
        if let Some((name, member)) = member_from_row(row) {
            let mut member = member;
            member.updated_at = now.clone();
            members.insert(name, member.json());
        }
    }
    Some(json!({ "swarm_id": id, "members": Value::Object(members) }))
}

fn write_line(out: &mut impl Write, doc: &Value) -> io::Result<()> {
    let mut line = serde_json::to_string(doc).expect("a document serializes");
    line.push('\n');
    out.write_all(line.as_bytes())?;
    out.flush()
}

/// The watch output: one serialized document at a time, written through a
/// temporarily nonblocking stdout whose inherited flags return before
/// every wait.
struct WatchOut {
    flags: libc::c_int,
    pending: Option<(Vec<u8>, usize)>,
}

impl WatchOut {
    fn new() -> io::Result<WatchOut> {
        // SAFETY: F_GETFL reads the flags of the valid stdout descriptor.
        let flags = unsafe { libc::fcntl(libc::STDOUT_FILENO, libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(WatchOut {
            flags,
            pending: None,
        })
    }

    fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    fn queue(&mut self, doc: &Value) {
        let mut line = serde_json::to_string(doc).expect("a document serializes");
        line.push('\n');
        self.pending = Some((line.into_bytes(), 0));
    }

    /// Writes what stdout accepts without blocking. Returns whether the
    /// pending document still has unwritten bytes.
    fn flush(&mut self) -> io::Result<bool> {
        let flags = self.flags;
        let Some((bytes, pos)) = self.pending.as_mut() else {
            return Ok(false);
        };
        if flags & libc::O_NONBLOCK == 0 {
            // SAFETY: STDOUT_FILENO is valid and the flags are the
            // inherited ones just read.
            if unsafe { libc::fcntl(libc::STDOUT_FILENO, libc::F_SETFL, flags | libc::O_NONBLOCK) }
                < 0
            {
                let error = io::Error::last_os_error();
                restore_stdout_flags(flags);
                return Err(error);
            }
        }
        let mut error = None;
        while *pos < bytes.len() {
            let rest = &bytes[*pos..];
            // SAFETY: `rest` is readable memory and STDOUT_FILENO is a
            // valid descriptor.
            let written =
                unsafe { libc::write(libc::STDOUT_FILENO, rest.as_ptr().cast(), rest.len()) };
            if written > 0 {
                *pos += written as usize;
                continue;
            }
            if written == 0 {
                error = Some(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "stdout write returned zero",
                ));
                break;
            }
            let failure = io::Error::last_os_error();
            match failure.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => break,
                _ => {
                    error = Some(failure);
                    break;
                }
            }
        }
        let complete = *pos >= bytes.len();
        restore_stdout_flags(flags);
        if let Some(error) = error {
            return Err(error);
        }
        if complete {
            self.pending = None;
            Ok(false)
        } else {
            Ok(true)
        }
    }
}

impl Drop for WatchOut {
    fn drop(&mut self) {
        restore_stdout_flags(self.flags);
    }
}

fn restore_stdout_flags(flags: libc::c_int) {
    // SAFETY: STDOUT_FILENO is valid and `flags` came from F_GETFL.
    let _ = unsafe { libc::fcntl(libc::STDOUT_FILENO, libc::F_SETFL, flags) };
}

/// One member of the roster: the fields the board renders. `updated_at`
/// only moves when a stable field moves, so unchanged snapshots emit
/// nothing.
#[derive(Clone, Debug)]
struct Member {
    phase: String,
    controller: Option<String>,
    model: String,
    updated_at: String,
}

impl Member {
    fn stable_eq(&self, other: &Member) -> bool {
        self.phase == other.phase
            && self.controller == other.controller
            && self.model == other.model
    }

    fn with_updated_at(mut self, updated_at: String) -> Member {
        self.updated_at = updated_at;
        self
    }

    /// The board wakes a working member for new mentions and leaves an
    /// idle one asleep; an unknown phase stays on the safe side.
    fn wake_mode(&self) -> &'static str {
        match self.phase.as_str() {
            "STARTING" | "BUSY" | "PERMISSION" => "working",
            _ => "mentions",
        }
    }

    fn json(&self) -> Value {
        json!({
            "conversation_id": "",
            "role": "worker",
            "wake_mode": self.wake_mode(),
            "phase": self.phase,
            "model": self.model,
            "killed": false,
            "owner_kind": "AGENT",
            "owner_label": BOARD_LABEL,
            "controller": self.controller,
            "updated_at": self.updated_at,
        })
    }
}

/// One mirror post: a lifecycle fact, never a prompt or an answer.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Message {
    seq: u64,
    agent: String,
    text: String,
    time: String,
}

impl Message {
    fn json(&self) -> Value {
        json!({
            "seq": self.seq,
            "agent": self.agent,
            "text": self.text,
            "time": self.time,
        })
    }
}

/// The member name of a worker: the source scopes it and the id keeps
/// source-less workers distinct.
fn name_of(source: Option<&str>, worker: u64) -> String {
    match source {
        Some(source) => format!("{source}-{worker}"),
        None => format!("worker-{worker}"),
    }
}

fn member_from_row(row: &Value) -> Option<(String, Member)> {
    let id = row["id"].as_u64()?;
    let name = name_of(row["source"].as_str(), id);
    let phase = if row["permissionWaitMs"].is_u64() {
        "PERMISSION".to_owned()
    } else {
        row["state"]
            .as_str()
            .map(|state| state.to_ascii_uppercase())
            .unwrap_or_else(|| "RUNNING".to_owned())
    };
    Some((
        name,
        Member {
            phase,
            controller: row["controller"].as_str().map(str::to_owned),
            model: row["model"]
                .as_str()
                .filter(|label| session::supervisor::valid_identity_label(label))
                .unwrap_or_default()
                .to_owned(),
            updated_at: String::new(),
        },
    ))
}

struct Watcher {
    swarm_id: String,
    daemon_id: String,
    title: String,
    instance: Option<String>,
    members: BTreeMap<String, Member>,
    labels: BTreeMap<String, String>,
    ring: VecDeque<Message>,
    next_seq: u64,
    head: u64,
    emitted_head: u64,
    dropped_since_emit: bool,
    dirty: bool,
    pending_full: bool,
    snapshot_ready: bool,
}

impl Watcher {
    fn new(swarm_id: String, daemon_id: String) -> Watcher {
        Watcher {
            swarm_id,
            daemon_id,
            title: "acporter".to_owned(),
            instance: None,
            members: BTreeMap::new(),
            labels: BTreeMap::new(),
            ring: VecDeque::new(),
            next_seq: 1,
            head: 0,
            emitted_head: 0,
            dropped_since_emit: false,
            dirty: false,
            pending_full: true,
            snapshot_ready: false,
        }
    }

    fn require_snapshot(&mut self) {
        self.pending_full = true;
        self.snapshot_ready = false;
    }

    /// Returns true if an observation invalidates a pending snapshot request.
    fn observation(&mut self, value: &Value) -> bool {
        let kind = value["kind"].as_str().unwrap_or_default();
        if !self.hears(kind, value) {
            return false;
        }
        let measure = &value["measure"];
        match kind {
            "gap" => {
                let lost = measure["lost"].as_u64().unwrap_or(0);
                self.push("acporter", format!("observation gap: {lost} events"));
                self.require_snapshot();
                return true;
            }
            "capacity" => self.push("acporter", "spawn refused: capacity".to_owned()),
            "busy" => {
                let agent = self.agent_of(value);
                self.push(&agent, "turn refused: busy".to_owned());
            }
            "backpressure" => {
                let agent = self.agent_of(value);
                self.push(&agent, "worker backpressure".to_owned());
            }
            "worker_started" => {
                let agent = self.agent_of(value);
                let label = self.label_of(value);
                self.push(&agent, format!("starting in {label}"));
            }
            "worker_ready" => {
                let agent = self.agent_of(value);
                let ms = measure["elapsedMs"].as_u64().unwrap_or(0);
                self.push(&agent, format!("ready ({ms} ms)"));
            }
            "turn_started" => {
                let agent = self.agent_of(value);
                let text = if measure["warm"] == Value::Bool(true) {
                    "warm turn started"
                } else {
                    "first turn started"
                };
                self.push(&agent, text.to_owned());
            }
            "first_answer" => {
                let agent = self.agent_of(value);
                let ms = measure["elapsedMs"].as_u64().unwrap_or(0);
                self.push(&agent, format!("first answer after {ms} ms"));
            }
            "permission_wait" => {
                let agent = self.agent_of(value);
                self.push(&agent, "waiting for permission".to_owned());
            }
            "permission_decided" => {
                let agent = self.agent_of(value);
                let ms = measure["elapsedMs"].as_u64().unwrap_or(0);
                self.push(&agent, format!("permission decided ({ms} ms)"));
            }
            "tool_call" => {
                let agent = self.agent_of(value);
                let tool = &value["tool"];
                let kind = tool["kind"].as_str().unwrap_or("unknown");
                let status = tool["status"].as_str().unwrap_or("unknown");
                self.push(&agent, format!("tool {kind} {status}"));
            }
            "turn_ended" => {
                let agent = self.agent_of(value);
                let ms = measure["elapsedMs"].as_u64().unwrap_or(0);
                let outcome = value["outcome"].as_str().unwrap_or("unknown");
                self.push(&agent, format!("[done] {outcome} after {ms} ms"));
            }
            "worker_closed" => {
                let agent = self.agent_of(value);
                let expected = measure["expected"].as_bool().unwrap_or(false);
                let oom = measure["oom"].as_bool().unwrap_or(false);
                self.push(&agent, format!("closed (expected={expected}, oom={oom})"));
            }
            "deadline_expired" => {
                let agent = self.agent_of(value);
                let phase = value["outcome"].as_str().unwrap_or("unknown");
                self.push(&agent, format!("[stall] {phase} deadline expired"));
            }
            _ => {}
        }
        false
    }

    /// Whether this watcher posts the observation: gap and capacity are
    /// daemon-wide and reach every scope, a worker-scoped event reaches
    /// the daemon scope and its own workspace only, so an unresolved
    /// watch stays empty until its workspace exists.
    fn hears(&self, kind: &str, value: &Value) -> bool {
        if kind == "gap" || kind == "capacity" {
            return true;
        }
        self.swarm_id == self.daemon_id
            || value["workspace"].as_str() == Some(self.swarm_id.as_str())
    }

    /// The member name of an observation: capacity and gap posts have no
    /// worker and speak as the daemon itself.
    fn agent_of(&self, value: &Value) -> String {
        match value["worker"].as_u64() {
            Some(worker) => name_of(value["source"].as_str(), worker),
            None => "acporter".to_owned(),
        }
    }

    fn label_of(&self, value: &Value) -> String {
        value["workspace"]
            .as_str()
            .and_then(|key| self.labels.get(key).cloned())
            .unwrap_or_else(|| "-".to_owned())
    }

    fn push(&mut self, agent: &str, text: String) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.head = seq;
        self.ring.push_back(Message {
            seq,
            agent: agent.to_owned(),
            text,
            time: now_rfc3339(),
        });
        while self.ring.len() > RING_CAP {
            let dropped = self.ring.pop_front().expect("the ring is not empty");
            if dropped.seq > self.emitted_head {
                self.dropped_since_emit = true;
            }
        }
        self.dirty = true;
    }

    /// Folds one snapshot into the roster. Member changes move only the
    /// members that changed, so an unchanged snapshot marks nothing dirty.
    /// Returns false without touching state when `workers` is not an array.
    fn apply(&mut self, snapshot: &Value) -> bool {
        if !snapshot["workers"].is_array() {
            return false;
        }
        self.snapshot_ready = true;
        let instance = snapshot["instance"].as_str().map(str::to_owned);
        if self.instance.as_ref() != instance.as_ref() {
            self.instance = instance;
            self.members.clear();
            self.labels.clear();
            self.ring.clear();
            self.next_seq = 1;
            self.head = 0;
            self.emitted_head = 0;
            self.dropped_since_emit = false;
            self.pending_full = true;
        }
        if let Some(workspaces) = snapshot["workspaces"].as_array() {
            for entry in workspaces {
                if let (Some(key), Some(label)) = (entry["key"].as_str(), entry["label"].as_str()) {
                    self.labels.insert(key.to_owned(), label.to_owned());
                }
            }
        }
        let title = match scope_rows(snapshot, &self.swarm_id, &self.daemon_id) {
            Some(_) if self.swarm_id == self.daemon_id => {
                "acporter \u{2014} all workspaces".to_owned()
            }
            Some(_) => format!(
                "acporter \u{2014} {}",
                self.labels
                    .get(&self.swarm_id)
                    .cloned()
                    .unwrap_or_else(|| self.swarm_id.clone())
            ),
            None => "acporter".to_owned(),
        };
        if self.title != title {
            self.title = title;
            self.dirty = true;
        }
        let mut next = BTreeMap::new();
        if let Some(rows) = scope_rows(snapshot, &self.swarm_id, &self.daemon_id) {
            for row in rows {
                if let Some((name, member)) = member_from_row(row) {
                    next.insert(name, member);
                }
            }
        }
        let now = now_rfc3339();
        let mut members = BTreeMap::new();
        for (name, member) in next {
            let kept = match self.members.get(&name) {
                Some(old) if old.stable_eq(&member) => {
                    member.with_updated_at(old.updated_at.clone())
                }
                _ => member.with_updated_at(now.clone()),
            };
            members.insert(name, kept);
        }
        let changed = members.len() != self.members.len()
            || members.iter().zip(self.members.iter()).any(
                |((name, member), (old_name, old_member))| {
                    name != old_name || !member.stable_eq(old_member)
                },
            );
        if changed {
            self.members = members;
            self.dirty = true;
        }
        true
    }

    /// The next document to print, if the mirror moved: a full document on
    /// (re)connect, resync, or a dropped delta; a delta otherwise.
    fn take_emit(&mut self) -> Option<Value> {
        if self.pending_full {
            if !self.snapshot_ready {
                return None;
            }
            self.pending_full = false;
            self.dirty = false;
            self.dropped_since_emit = false;
            self.emitted_head = self.head;
            return Some(self.full_doc());
        }
        if !self.dirty {
            return None;
        }
        self.dirty = false;
        if self.dropped_since_emit {
            self.dropped_since_emit = false;
            self.emitted_head = self.head;
            return Some(self.full_doc());
        }
        let since = self.emitted_head;
        self.emitted_head = self.head;
        Some(self.delta_doc(since))
    }

    fn members_json(&self) -> Value {
        Value::Object(
            self.members
                .iter()
                .map(|(name, member)| (name.clone(), member.json()))
                .collect(),
        )
    }

    fn full_doc(&self) -> Value {
        json!({
            "version": 1,
            "swarm_id": self.swarm_id,
            "title": self.title,
            "head": self.head,
            "since": 0,
            "members": self.members_json(),
            "messages": self.ring.iter().map(Message::json).collect::<Vec<_>>(),
        })
    }

    fn delta_doc(&self, since: u64) -> Value {
        json!({
            "version": 1,
            "swarm_id": self.swarm_id,
            "title": self.title,
            "head": self.head,
            "since": since,
            "members": self.members_json(),
            "messages": self
                .ring
                .iter()
                .filter(|message| message.seq > since)
                .map(Message::json)
                .collect::<Vec<_>>(),
        })
    }
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|delta| delta.as_millis())
        .unwrap_or(0)
}

fn now_rfc3339() -> String {
    telemetry::rfc3339(now_millis())
}

fn is_swarm_id(id: &str) -> bool {
    id.len() >= 8 && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

/// The parsed arguments of `acporter swarm-setup`: the conversation id is
/// borrowed text, the app data directory stays a native path.
struct SetupArgs<'a> {
    conversation: Option<&'a str>,
    app_data: Option<PathBuf>,
}

fn parse_setup<'a>(name: &str, args: &'a [OsString]) -> Result<SetupArgs<'a>, (i32, String)> {
    let usage = || (2, help::usage_error(name));
    let mut parsed = SetupArgs {
        conversation: None,
        app_data: None,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.to_str() {
            Some("--conversation") => {
                if parsed.conversation.is_some() {
                    return Err(usage());
                }
                parsed.conversation =
                    Some(iter.next().and_then(|arg| arg.to_str()).ok_or_else(usage)?);
            }
            Some("--app-data-dir") => {
                if parsed.app_data.is_some() {
                    return Err(usage());
                }
                parsed.app_data = Some(PathBuf::from(iter.next().ok_or_else(usage)?));
            }
            _ => return Err(usage()),
        }
    }
    Ok(parsed)
}

/// Anchors an agy conversation to the acporter swarm and installs the
/// remote board definition. Existing local swarms and foreign files are
/// refused; an owned board definition is updated only where this build
/// moved.
fn setup(name: &str, args: &[OsString]) -> Result<(), (i32, String)> {
    let parsed = parse_setup(name, args)?;
    let Some(id) = parsed.conversation else {
        return Err((2, help::usage_error(name)));
    };
    if !is_swarm_id(id) {
        return Err((
            2,
            format!("invalid conversation id '{id}'. {}", help::usage(name)),
        ));
    }
    let app = match parsed.app_data {
        Some(dir) => dir,
        None => {
            let Some(home) = env::var_os("HOME") else {
                return Err((
                    1,
                    "cannot resolve the app data directory: HOME is not set".to_owned(),
                ));
            };
            PathBuf::from(home).join(".gemini").join("antigravity-cli")
        }
    };
    let brain = app.join("brain").join(id);
    let swarm_dir = brain.join(".system_generated").join("swarm");
    let swarm_id = daemon_swarm_id();
    let anchor = swarm_dir.join("swarm.json");
    let board_dir = app
        .join("builtin")
        .join("plugins")
        .join("swarm")
        .join("sidecars")
        .join("swarm_board");
    let board = board_dir.join("remote_board.json");
    let exe = env::current_exe()
        .map_err(|error| (1, format!("cannot resolve the binary path: {error}")))?;
    let exe = exe
        .to_str()
        .ok_or_else(|| {
            (
                1,
                format!(
                    "cannot resolve the binary path: {} is not valid UTF-8",
                    exe.display()
                ),
            )
        })?
        .to_owned();

    let Some(app_fd) = open_root_dir(&app)? else {
        return Err((1, format!("conversation not found: {}", brain.display())));
    };
    let Some((brain_fd, _)) = open_dirs(&app_fd, &app, &["brain", id])? else {
        return Err((1, format!("conversation not found: {}", brain.display())));
    };
    verify_anchor(&brain_fd, &brain, &swarm_dir, &anchor, &swarm_id)?;
    let (board_dir_fd, _) = ensure_dirs(
        &app_fd,
        &app,
        &["builtin", "plugins", "swarm", "sidecars", "swarm_board"],
    )?;
    let _lock = lock_setup(&board_dir_fd, &board_dir)?;

    let (anchor_dir, anchor_exists) =
        verify_anchor(&brain_fd, &brain, &swarm_dir, &anchor, &swarm_id)?;
    let board_value = read_json_at(&board_dir_fd, "remote_board.json", &board)?;
    if board_value
        .as_ref()
        .is_some_and(|value| !owned_board(value))
    {
        return Err((
            1,
            format!(
                "refusing: {} holds a foreign board definition",
                board.display()
            ),
        ));
    }
    let mut anchor_written = false;
    if !anchor_exists {
        let swarm_fd = match anchor_dir {
            Some(dir) => dir,
            None => ensure_dirs(&brain_fd, &brain, &[".system_generated", "swarm"])?.0,
        };
        create_owned_at(
            &swarm_fd,
            "swarm.json",
            &anchor,
            &format!(
                "{}\n",
                serde_json::to_string_pretty(&json!({
                    "version": 1,
                    "backend": BACKEND,
                    "swarm_id": swarm_id,
                }))
                .expect("the anchor serializes")
            ),
        )?;
        anchor_written = true;
    }
    let mut board_written = false;
    let mut board_updated = false;
    match &board_value {
        None => {
            create_owned_at(
                &board_dir_fd,
                "remote_board.json",
                &board,
                &format!(
                    "{}\n",
                    serde_json::to_string_pretty(&json!({
                        "backend": BACKEND,
                        "label": BOARD_LABEL,
                        "cli": [exe],
                        "cli_env": BOARD_CLI_ENV,
                    }))
                    .expect("the board definition serializes")
                ),
            )?;
            board_written = true;
        }
        Some(current) => {
            let lists_this_exe = current["cli"]
                .as_array()
                .is_some_and(|cli| cli.len() == 1 && cli[0].as_str() == Some(exe.as_str()));
            if !lists_this_exe {
                let mut updated = current.clone();
                updated["cli"] = json!([exe]);
                rewrite_owned_at(
                    &board_dir_fd,
                    "remote_board.json",
                    &board,
                    &format!(
                        "{}\n",
                        serde_json::to_string_pretty(&updated)
                            .expect("the board definition serializes")
                    ),
                    current,
                )?;
                board_updated = true;
            }
        }
    }
    cli::print_result(&setup_report(
        &swarm_id,
        anchor_written,
        board_written,
        board_updated,
    ))
}

/// The setup summary: the three board branches, with the sidecar restart
/// note whenever the board moved under a possibly running agy. The report
/// names the direct watch commands and the agy 1.5.20 backend rejection; it
/// never promises the agy board hotkey works.
fn setup_report(
    swarm_id: &str,
    anchor_written: bool,
    board_written: bool,
    board_updated: bool,
) -> String {
    let board = if board_written {
        "written"
    } else if board_updated {
        "updated"
    } else {
        "unchanged"
    };
    let restart = if board_written || board_updated {
        " (restart agy if its Swarm sidecar was already running)"
    } else {
        ""
    };
    format!(
        "swarm id: {swarm_id}\nanchor: {}\nboard: {board}\nwatch: acporter swarm --json --watch {swarm_id}\nself-check: acporter swarm --json --roster-only {swarm_id}\nnative board: agy 1.5.20 rejects this backend; the watch commands above are the supported path.{restart}",
        if anchor_written {
            "written"
        } else {
            "unchanged"
        }
    )
}

fn c_name(name: &str, path: &Path) -> Result<CString, (i32, String)> {
    CString::new(name).map_err(|_| {
        (
            1,
            format!("cannot access {}: the path contains NUL", path.display()),
        )
    })
}

fn open_root_dir(path: &Path) -> Result<Option<fs::File>, (i32, String)> {
    let name = CString::new(path.as_os_str().as_encoded_bytes()).map_err(|_| {
        (
            1,
            format!("cannot access {}: the path contains NUL", path.display()),
        )
    })?;
    let fd = unsafe {
        // SAFETY: `name` is NUL-terminated and outlives the call.
        libc::open(
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let error = io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOENT) => Ok(None),
            _ => Err((1, format!("cannot read {}: {error}", path.display()))),
        };
    }
    // SAFETY: `fd` is a fresh descriptor owned by this function.
    Ok(Some(unsafe { fs::File::from_raw_fd(fd) }))
}

/// Opens one descendant directory below a pinned parent without ever
/// following a symlink. A missing component is `Ok(None)`.
fn open_child(
    parent: &fs::File,
    component: &str,
    path: &Path,
) -> Result<Option<fs::File>, (i32, String)> {
    let name = c_name(component, path)?;
    let fd = unsafe {
        // SAFETY: `parent` is an open directory descriptor and `name` is
        // NUL-terminated.
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let error = io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOENT) => Ok(None),
            Some(libc::ELOOP) | Some(libc::ENOTDIR) => Err((
                1,
                format!("refusing: {} is not a directory", path.display()),
            )),
            _ => Err((1, format!("cannot read {}: {error}", path.display()))),
        };
    }
    // SAFETY: `fd` is a fresh descriptor owned by this function.
    Ok(Some(unsafe { fs::File::from_raw_fd(fd) }))
}

fn open_dirs(
    parent: &fs::File,
    base: &Path,
    names: &[&str],
) -> Result<Option<(fs::File, PathBuf)>, (i32, String)> {
    let mut parent = parent
        .try_clone()
        .map_err(|error| (1, format!("cannot access {}: {error}", base.display())))?;
    let mut current = base.to_path_buf();
    for name in names {
        current = current.join(name);
        match open_child(&parent, name, &current)? {
            Some(child) => parent = child,
            None => return Ok(None),
        }
    }
    Ok(Some((parent, current)))
}

fn ensure_dirs(
    parent: &fs::File,
    base: &Path,
    names: &[&str],
) -> Result<(fs::File, PathBuf), (i32, String)> {
    let mut parent = parent
        .try_clone()
        .map_err(|error| (1, format!("cannot access {}: {error}", base.display())))?;
    let mut current = base.to_path_buf();
    for name in names {
        current = current.join(name);
        parent = match open_child(&parent, name, &current)? {
            Some(child) => child,
            None => {
                let cname = c_name(name, &current)?;
                let made = unsafe {
                    // SAFETY: `parent` is an open directory descriptor and
                    // `cname` is a NUL-terminated single component.
                    libc::mkdirat(parent.as_raw_fd(), cname.as_ptr(), 0o700)
                };
                if made != 0 {
                    let error = io::Error::last_os_error();
                    if error.raw_os_error() != Some(libc::EEXIST) {
                        return Err((1, format!("cannot create {}: {error}", current.display())));
                    }
                }
                open_child(&parent, name, &current)?.ok_or_else(|| {
                    (
                        1,
                        format!("cannot create {}: it disappeared", current.display()),
                    )
                })?
            }
        };
    }
    Ok((parent, current))
}

struct SetupLock {
    _file: fs::File,
}

/// Holds the exclusive setup lock beside the board definition for the
/// rest of the run. The lock file is opened relative to the pinned board
/// directory without following symlinks.
fn lock_setup(board_dir: &fs::File, board_dir_path: &Path) -> Result<SetupLock, (i32, String)> {
    let lock_path = board_dir_path.join(SETUP_LOCK_NAME);
    let name = c_name(SETUP_LOCK_NAME, &lock_path)?;
    let fd = unsafe {
        // SAFETY: `board_dir` is an open directory descriptor and `name`
        // is NUL-terminated.
        libc::openat(
            board_dir.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600 as libc::mode_t,
        )
    };
    if fd < 0 {
        let error = io::Error::last_os_error();
        return Err((1, format!("cannot lock {}: {error}", lock_path.display())));
    }
    // SAFETY: `fd` is a fresh descriptor owned by this function.
    let file = unsafe { fs::File::from_raw_fd(fd) };
    let metadata = file
        .metadata()
        .map_err(|error| (1, format!("cannot lock {}: {error}", lock_path.display())))?;
    if !metadata.is_file() {
        return Err((
            1,
            format!("refusing: {} is not a regular file", lock_path.display()),
        ));
    }
    let uid = endpoint::current_uid()
        .map_err(|error| (1, format!("cannot read the user identity ({error})")))?;
    if metadata.uid() != uid {
        return Err((
            1,
            format!("refusing: {} is owned by another user", lock_path.display()),
        ));
    }
    file.lock()
        .map_err(|error| (1, format!("cannot lock {}: {error}", lock_path.display())))?;
    Ok(SetupLock { _file: file })
}

/// Checks the conversation's swarm side for a local swarm or a foreign
/// anchor through pinned descriptors. Setup runs this before creating the
/// sidecar directory and again under the setup lock.
fn verify_anchor(
    brain_fd: &fs::File,
    brain: &Path,
    swarm_dir: &Path,
    anchor: &Path,
    swarm_id: &str,
) -> Result<(Option<fs::File>, bool), (i32, String)> {
    let anchor_dir =
        open_dirs(brain_fd, brain, &[".system_generated", "swarm"])?.map(|(dir, _)| dir);
    let members = swarm_dir.join("members.json");
    if let Some(swarm_fd) = &anchor_dir
        && members_present(swarm_fd.as_raw_fd(), &members)?
    {
        return Err((
            1,
            format!(
                "refusing: {} holds a local swarm (members.json)",
                swarm_dir.display()
            ),
        ));
    }
    let anchor_value = match &anchor_dir {
        Some(swarm_fd) => read_json_at(swarm_fd, "swarm.json", anchor)?,
        None => None,
    };
    if anchor_value
        .as_ref()
        .is_some_and(|value| !matches_anchor(value, swarm_id))
    {
        return Err((
            1,
            format!(
                "refusing: {} holds a foreign swarm anchor",
                anchor.display()
            ),
        ));
    }
    Ok((anchor_dir, anchor_value.is_some()))
}

fn members_present(parent: RawFd, path: &Path) -> Result<bool, (i32, String)> {
    let name = c_name("members.json", path)?;
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    let found = unsafe {
        // SAFETY: `parent` is a directory descriptor and `stat` points to
        // writable storage for the call.
        libc::fstatat(parent, name.as_ptr(), &mut stat, libc::AT_SYMLINK_NOFOLLOW)
    };
    if found == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ENOENT) => Ok(false),
        _ => Err((1, format!("cannot read {}: {error}", path.display()))),
    }
}

fn matches_anchor(value: &Value, swarm_id: &str) -> bool {
    value["backend"].as_str() == Some(BACKEND) && value["swarm_id"].as_str() == Some(swarm_id)
}

/// A board definition acporter may maintain: this backend and CLI env,
/// whoever built the binary that wrote it.
fn owned_board(value: &Value) -> bool {
    value["backend"].as_str() == Some(BACKEND) && value["cli_env"].as_str() == Some(BOARD_CLI_ENV)
}

fn read_json_at(
    parent: &fs::File,
    name: &str,
    path: &Path,
) -> Result<Option<Value>, (i32, String)> {
    let cname = c_name(name, path)?;
    let fd = unsafe {
        // SAFETY: `parent` is an open directory descriptor and `cname` is
        // NUL-terminated.
        libc::openat(
            parent.as_raw_fd(),
            cname.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let error = io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOENT) => Ok(None),
            Some(libc::ELOOP) => Err((
                1,
                format!("refusing: {} is not a regular file", path.display()),
            )),
            _ => Err((1, format!("cannot read {}: {error}", path.display()))),
        };
    }
    // SAFETY: `fd` is a fresh descriptor owned by this function.
    let file = unsafe { fs::File::from_raw_fd(fd) };
    // The descriptor, not the path, decides what was opened: a swap for a
    // FIFO or directory is still refused, and O_NONBLOCK keeps the open
    // itself from waiting on a FIFO.
    if !file
        .metadata()
        .map_err(|error| (1, format!("cannot read {}: {error}", path.display())))?
        .is_file()
    {
        return Err((
            1,
            format!("refusing: {} is not a regular file", path.display()),
        ));
    }
    let mut bytes = Vec::new();
    file.take((SETUP_READ_MAX + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| (1, format!("cannot read {}: {error}", path.display())))?;
    if bytes.len() > SETUP_READ_MAX {
        return Err((
            1,
            format!("cannot read {}: file exceeds 64 KiB", path.display()),
        ));
    }
    let text = String::from_utf8(bytes)
        .map_err(|error| (1, format!("cannot read {}: {error}", path.display())))?;
    let value: Value = serde_json::from_str(&text)
        .map_err(|error| (1, format!("cannot parse {}: {error}", path.display())))?;
    Ok(Some(value))
}

fn create_temp_at(parent: &fs::File, path: &Path) -> Result<(fs::File, String), (i32, String)> {
    let token = session::random_hex(8).ok_or_else(|| {
        (
            1,
            format!(
                "cannot create a temporary file beside {}: no random bytes are available",
                path.display()
            ),
        )
    })?;
    let name = format!(".remote_board.json.{token}.tmp");
    let cname = c_name(&name, path)?;
    let fd = unsafe {
        // SAFETY: `parent` is an open directory descriptor and `cname` is
        // NUL-terminated.
        libc::openat(
            parent.as_raw_fd(),
            cname.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600 as libc::mode_t,
        )
    };
    if fd < 0 {
        let error = io::Error::last_os_error();
        return Err((
            1,
            format!(
                "cannot create a temporary file beside {}: {error}",
                path.display()
            ),
        ));
    }
    // SAFETY: `fd` is a fresh descriptor owned by this function.
    let file = unsafe { fs::File::from_raw_fd(fd) };
    if unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0 {
        let error = io::Error::last_os_error();
        unlink_temp(parent, &cname);
        return Err((
            1,
            format!(
                "cannot create a temporary file beside {}: {error}",
                path.display()
            ),
        ));
    }
    Ok((file, name))
}

fn unlink_temp(parent: &fs::File, name: &CString) {
    let _ = unsafe {
        // SAFETY: `parent` is an open directory descriptor and `name` is
        // NUL-terminated.
        libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0)
    };
}

fn write_temp_at(
    parent: &fs::File,
    path: &Path,
    text: &str,
    verb: &str,
) -> Result<CString, (i32, String)> {
    let (mut temp, temp_name) = create_temp_at(parent, path)?;
    let temp_name = c_name(&temp_name, path)?;
    let written = temp
        .write_all(text.as_bytes())
        .and_then(|()| temp.sync_all());
    drop(temp);
    if let Err(error) = written {
        unlink_temp(parent, &temp_name);
        return Err((1, format!("cannot {verb} {}: {error}", path.display())));
    }
    Ok(temp_name)
}

/// Publishes an initial definition from a synced private temp file without
/// clobbering a destination another writer created.
fn create_owned_at(
    parent: &fs::File,
    name: &str,
    path: &Path,
    text: &str,
) -> Result<(), (i32, String)> {
    let target = c_name(name, path)?;
    let temp_name = write_temp_at(parent, path, text, "create")?;
    let published = unsafe {
        // SAFETY: both names are NUL-terminated single components and both
        // descriptors refer to the same pinned directory.
        // The bundled musl libc does not export the renameat2 wrapper.
        libc::syscall(
            libc::SYS_renameat2,
            parent.as_raw_fd(),
            temp_name.as_ptr(),
            parent.as_raw_fd(),
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if published != 0 {
        let error = io::Error::last_os_error();
        unlink_temp(parent, &temp_name);
        return Err((1, format!("cannot create {}: {error}", path.display())));
    }
    Ok(())
}

/// Replaces an owned definition with a sibling atomic rename: the temp
/// file is exclusive and private, the pinned parent never traverses a
/// symlink, and the current content must still be the value setup
/// validated before the rename.
fn rewrite_owned_at(
    parent: &fs::File,
    name: &str,
    path: &Path,
    text: &str,
    validated: &Value,
) -> Result<(), (i32, String)> {
    let target = c_name(name, path)?;
    let temp_name = write_temp_at(parent, path, text, "update")?;
    let current = match read_json_at(parent, name, path) {
        Ok(Some(value)) => value,
        Ok(None) => {
            unlink_temp(parent, &temp_name);
            return Err((
                1,
                format!("refusing: {} changed under setup", path.display()),
            ));
        }
        Err(error) => {
            unlink_temp(parent, &temp_name);
            return Err(error);
        }
    };
    if &current != validated {
        unlink_temp(parent, &temp_name);
        return Err((
            1,
            format!("refusing: {} changed under setup", path.display()),
        ));
    }
    let renamed = unsafe {
        // SAFETY: both names are NUL-terminated single components and both
        // descriptors refer to the same pinned directory.
        libc::renameat(
            parent.as_raw_fd(),
            temp_name.as_ptr(),
            parent.as_raw_fd(),
            target.as_ptr(),
        )
    };
    if renamed != 0 {
        let error = io::Error::last_os_error();
        unlink_temp(parent, &temp_name);
        return Err((1, format!("cannot update {}: {error}", path.display())));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn dir_handle(path: &Path) -> fs::File {
        open_root_dir(path)
            .expect("the directory opens")
            .expect("the directory exists")
    }

    fn raw_members_errno(parent: RawFd) -> Option<i32> {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        let found = unsafe {
            // SAFETY: `parent` is an open directory descriptor and `stat`
            // points to writable storage for the call.
            libc::fstatat(
                parent,
                c"members.json".as_ptr(),
                &mut stat,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if found == 0 {
            None
        } else {
            io::Error::last_os_error().raw_os_error()
        }
    }

    fn workspace_entry() -> Value {
        json!({ "key": "aaaa1111", "label": "proj/main" })
    }

    fn snapshot(instance: &str, workers: Value) -> Value {
        json!({
            "v": 1,
            "instance": instance,
            "workers": workers,
            "workspaces": [workspace_entry()],
        })
    }

    fn worker(id: u64, source: Value, state: &str, controller: Value) -> Value {
        json!({
            "id": id,
            "source": source,
            "workspace": "aaaa1111",
            "label": "proj/main",
            "controller": controller,
            "model": Value::Null,
            "state": state,
            "turnAgeMs": Value::Null,
            "permissionWaitMs": Value::Null,
            "lastActivityMs": Value::Null,
            "lastOutcome": Value::Null,
            "resources": {},
        })
    }

    fn observation(kind: &str, worker: Value, measure: Value, outcome: Value) -> Value {
        json!({
            "kind": kind,
            "worker": worker,
            "source": if worker.is_u64() { json!("peer") } else { Value::Null },
            "workspace": "aaaa1111",
            "measure": measure,
            "outcome": outcome,
            "tool": Value::Null,
        })
    }

    fn observation_from_row(kind: &str, worker: u64, measure: Value, outcome: Value) -> Value {
        json!({
            "kind": kind,
            "worker": worker,
            "source": Value::Null,
            "workspace": "aaaa1111",
            "measure": measure,
            "outcome": outcome,
            "tool": Value::Null,
        })
    }

    fn source_less(kind: &str, worker: u64) -> Value {
        observation_from_row(kind, worker, json!({}), Value::Null)
    }

    #[test]
    fn members_follow_the_snapshot() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        let mut waiting = worker(3, json!("dsh"), "idle", Value::Null);
        waiting["permissionWaitMs"] = json!(500);
        let mut modeled = worker(1, json!("peer"), "busy", json!("agy"));
        modeled["model"] = json!("Gemini 3.8 Flash");
        let mut legacy = worker(4, json!("agy"), "busy", json!("omp"));
        legacy["model"] = json!("models/gemini-3.8-flash");
        let mut blank = worker(5, json!("dsh"), "starting", Value::Null);
        blank["model"] = json!("");
        let rows = json!([
            modeled,
            worker(2, Value::Null, "starting", Value::Null),
            waiting,
            legacy,
            blank,
        ]);
        watcher.apply(&snapshot("i1", rows));
        let doc = watcher.take_emit().expect("the first document is full");
        assert_eq!(doc["since"], json!(0));
        let members = doc["members"].as_object().expect("members is an object");
        assert_eq!(members.len(), 5, "{members:?}");
        assert_eq!(members["peer-1"]["phase"], json!("BUSY"));
        assert_eq!(members["peer-1"]["controller"], json!("agy"));
        assert_eq!(members["peer-1"]["model"], json!("Gemini 3.8 Flash"));
        assert_eq!(members["worker-2"]["phase"], json!("STARTING"));
        assert_eq!(members["worker-2"]["controller"], Value::Null);
        assert_eq!(members["worker-2"]["model"], json!(""));
        assert_eq!(members["dsh-3"]["phase"], json!("PERMISSION"));
        assert_eq!(members["dsh-3"]["controller"], Value::Null);
        assert_eq!(members["dsh-3"]["model"], json!(""));
        assert_eq!(members["agy-4"]["model"], json!(""), "{members:?}");
        assert_eq!(members["dsh-5"]["model"], json!(""), "{members:?}");
        for member in members.values() {
            assert_eq!(member["role"], json!("worker"));
            assert_eq!(member["wake_mode"], json!("working"), "{member}");
            assert_eq!(member["killed"], json!(false));
            assert_eq!(member["owner_kind"], json!("AGENT"));
            assert_eq!(member["owner_label"], json!("acporter"), "{member}");
            assert_eq!(member["conversation_id"], json!(""));
            assert!(
                member["updated_at"]
                    .as_str()
                    .is_some_and(|at| at.ends_with('Z'))
            );
        }
    }

    #[test]
    fn unchanged_snapshots_emit_nothing() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        let snap = snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", json!("omp"))]),
        );
        watcher.apply(&snap);
        let full = watcher.take_emit().expect("the first document is full");
        assert_eq!(full["since"], json!(0));
        assert_eq!(full["messages"], json!([]));
        watcher.apply(&snap);
        assert!(
            watcher.take_emit().is_none(),
            "an unchanged snapshot emits nothing"
        );
        watcher.observation(&observation(
            "turn_ended",
            json!(1),
            json!({ "elapsedMs": 900 }),
            json!("end_turn"),
        ));
        let delta = watcher.take_emit().expect("the message emits a delta");
        assert_eq!(delta["since"], json!(0));
        assert_eq!(delta["head"], json!(1));
        let messages = delta["messages"].as_array().expect("messages is a list");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["seq"], json!(1));
        assert_eq!(messages[0]["agent"], json!("peer-1"));
        assert_eq!(messages[0]["text"], json!("[done] end_turn after 900 ms"));
        watcher.apply(&snap);
        assert!(
            watcher.take_emit().is_none(),
            "the roster is still unchanged"
        );
    }

    #[test]
    fn a_model_change_moves_the_member_and_unchanged_models_emit_nothing() {
        const PRIOR: &str = "2026-01-01T00:00:00Z";
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", Value::Null)]),
        ));
        watcher
            .members
            .get_mut("peer-1")
            .expect("the roster holds the worker")
            .updated_at = PRIOR.to_owned();
        let full = watcher.take_emit().expect("the first document is full");
        assert_eq!(full["members"]["peer-1"]["model"], json!(""));
        assert_eq!(full["members"]["peer-1"]["updated_at"], json!(PRIOR));

        let mut named = worker(1, json!("peer"), "idle", Value::Null);
        named["model"] = json!("Gemini 3.8 Flash");
        watcher.apply(&snapshot("i1", json!([named])));
        let delta = watcher.take_emit().expect("a model change emits a delta");
        let member = &delta["members"]["peer-1"];
        assert_eq!(member["model"], json!("Gemini 3.8 Flash"));
        assert_ne!(
            member["updated_at"],
            json!(PRIOR),
            "the move stamps a fresh time: {member}"
        );
        assert!(
            member["updated_at"]
                .as_str()
                .is_some_and(|at| at.ends_with('Z')),
            "the member moved: {member}"
        );

        watcher.apply(&snapshot("i1", json!([named])));
        assert!(
            watcher.take_emit().is_none(),
            "an unchanged model emits nothing"
        );
    }

    #[test]
    fn observations_map_to_allowlisted_messages() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", Value::Null)]),
        ));
        watcher.take_emit();
        let cases = [
            (
                observation("worker_started", json!(1), json!({}), Value::Null),
                ("peer-1", "starting in proj/main"),
            ),
            (
                observation(
                    "worker_ready",
                    json!(1),
                    json!({ "elapsedMs": 120 }),
                    Value::Null,
                ),
                ("peer-1", "ready (120 ms)"),
            ),
            (
                observation(
                    "turn_started",
                    json!(1),
                    json!({ "warm": true }),
                    Value::Null,
                ),
                ("peer-1", "warm turn started"),
            ),
            (
                observation(
                    "turn_started",
                    json!(1),
                    json!({ "warm": false }),
                    Value::Null,
                ),
                ("peer-1", "first turn started"),
            ),
            (
                observation(
                    "first_answer",
                    json!(1),
                    json!({ "elapsedMs": 300 }),
                    Value::Null,
                ),
                ("peer-1", "first answer after 300 ms"),
            ),
            (
                observation("permission_wait", json!(1), json!({}), Value::Null),
                ("peer-1", "waiting for permission"),
            ),
            (
                observation(
                    "permission_decided",
                    json!(1),
                    json!({ "elapsedMs": 40 }),
                    Value::Null,
                ),
                ("peer-1", "permission decided (40 ms)"),
            ),
            (
                json!({
                    "kind": "tool_call",
                    "worker": 1,
                    "source": "peer",
                    "workspace": "aaaa1111",
                    "measure": {},
                    "outcome": Value::Null,
                    "tool": { "key": "t1", "kind": "read", "status": "completed" },
                }),
                ("peer-1", "tool read completed"),
            ),
            (
                observation("backpressure", json!(1), json!({}), Value::Null),
                ("peer-1", "worker backpressure"),
            ),
            (
                observation("busy", json!(1), json!({}), Value::Null),
                ("peer-1", "turn refused: busy"),
            ),
            (
                observation(
                    "worker_closed",
                    json!(1),
                    json!({ "expected": true, "oom": false }),
                    Value::Null,
                ),
                ("peer-1", "closed (expected=true, oom=false)"),
            ),
            (
                observation(
                    "deadline_expired",
                    json!(1),
                    json!({ "elapsedMs": 1 }),
                    json!("turn"),
                ),
                ("peer-1", "[stall] turn deadline expired"),
            ),
            (
                observation("capacity", Value::Null, json!({}), Value::Null),
                ("acporter", "spawn refused: capacity"),
            ),
            (
                json!({
                    "kind": "gap",
                    "worker": Value::Null,
                    "source": Value::Null,
                    "workspace": Value::Null,
                    "measure": { "afterSeq": 3, "lost": 2 },
                    "outcome": Value::Null,
                    "tool": Value::Null,
                }),
                ("acporter", "observation gap: 2 events"),
            ),
        ];
        for (value, (agent, text)) in cases {
            let head = watcher.head;
            watcher.observation(&value);
            if value["kind"] == json!("gap") {
                watcher.apply(&snapshot(
                    "i1",
                    json!([worker(1, json!("peer"), "idle", Value::Null)]),
                ));
            }
            let doc = watcher.take_emit().expect("every mapped observation emits");
            if value["kind"] == json!("gap") {
                assert_eq!(doc["since"], json!(0), "a gap emits a full document");
                let all = doc["messages"].as_array().expect("messages is a list");
                assert_eq!(all.len(), usize::try_from(head + 1).unwrap(), "{value}");
                let last = all.last().expect("the gap post is the newest");
                assert_eq!(last["agent"], json!(agent), "{value}");
                assert_eq!(last["text"], json!(text), "{value}");
            } else {
                assert_eq!(doc["since"], json!(head), "{value}");
                assert_eq!(doc["head"], json!(head + 1), "{value}");
                let messages = doc["messages"].as_array().expect("messages is a list");
                assert_eq!(messages.len(), 1, "{value}");
                assert_eq!(messages[0]["agent"], json!(agent), "{value}");
                assert_eq!(messages[0]["text"], json!(text), "{value}");
            }
            assert!(doc["head"].is_u64());
            assert!(
                doc["messages"]
                    .as_array()
                    .expect("messages is a list")
                    .iter()
                    .all(|m| m["time"].as_str().is_some_and(|t| t.ends_with('Z')))
            );
            watcher.take_emit();
        }
        let unknown = observation("brand_new_kind", json!(1), json!({}), Value::Null);
        let head = watcher.head;
        watcher.observation(&unknown);
        assert!(watcher.take_emit().is_none(), "unknown kinds stay silent");
        assert_eq!(watcher.head, head);
    }

    #[test]
    fn busy_members_wake_the_board_and_idle_ones_do_not() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([
                worker(1, json!("peer"), "idle", Value::Null),
                worker(2, json!("peer"), "busy", Value::Null),
                worker(3, json!("peer"), "quantum", Value::Null),
            ]),
        ));
        let doc = watcher.take_emit().expect("the first document is full");
        let members = doc["members"].as_object().expect("members is an object");
        assert_eq!(members["peer-1"]["wake_mode"], json!("mentions"));
        assert_eq!(members["peer-1"]["phase"], json!("IDLE"));
        assert_eq!(members["peer-2"]["wake_mode"], json!("working"));
        assert_eq!(
            members["peer-3"]["wake_mode"],
            json!("mentions"),
            "an unknown state wakes on mentions"
        );
        assert_eq!(
            members["peer-3"]["phase"],
            json!("QUANTUM"),
            "the phase stays the raw state"
        );
    }

    #[test]
    fn controller_stays_data_and_the_owner_stays_one_machine() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", json!("omp"))]),
        ));
        let doc = watcher.take_emit().expect("the first document is full");
        let members = doc["members"].as_object().expect("members is an object");
        assert_eq!(members["peer-1"]["owner_label"], json!("acporter"));
        assert_eq!(members["peer-1"]["controller"], json!("omp"));
        watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", Value::Null)]),
        ));
        let doc = watcher
            .take_emit()
            .expect("a controller change alone is a delta");
        let members = doc["members"].as_object().expect("members is an object");
        assert_eq!(members["peer-1"]["controller"], Value::Null);
        assert_eq!(members["peer-1"]["owner_label"], json!("acporter"));
    }

    #[test]
    fn source_less_workers_stay_distinct() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([
                worker(1, Value::Null, "busy", Value::Null),
                worker(2, Value::Null, "idle", Value::Null),
            ]),
        ));
        let doc = watcher.take_emit().expect("the first document is full");
        let members = doc["members"].as_object().expect("members is an object");
        assert!(members.contains_key("worker-1"), "{members:?}");
        assert!(members.contains_key("worker-2"), "{members:?}");
        watcher.observation(&source_less("busy", 1));
        let delta = watcher.take_emit().expect("the busy post emits");
        assert_eq!(
            delta["messages"][0]["agent"],
            json!("worker-1"),
            "the first source-less worker is its own author"
        );
        watcher.observation(&observation_from_row(
            "turn_ended",
            2,
            json!({ "elapsedMs": 5 }),
            json!("end_turn"),
        ));
        let delta = watcher.take_emit().expect("the done post emits");
        assert_eq!(
            delta["messages"][0]["agent"],
            json!("worker-2"),
            "the second source-less worker is its own author"
        );
    }

    #[test]
    fn the_setup_report_names_the_three_board_branches() {
        let written = setup_report("abc12345", true, true, false);
        assert!(written.contains("board: written"), "{written}");
        assert!(
            written.contains("restart agy if its Swarm sidecar"),
            "{written}"
        );
        assert!(written.contains("self-check: acporter swarm --json --roster-only abc12345"));
        assert!(
            written.contains("watch: acporter swarm --json --watch abc12345"),
            "{written}"
        );
        assert!(
            written.contains("native board: agy 1.5.20 rejects this backend"),
            "{written}"
        );
        assert!(
            !written.contains("Alt+S"),
            "the report promises no hotkey success: {written}"
        );
        let updated = setup_report("abc12345", false, false, true);
        assert!(updated.contains("board: updated"), "{updated}");
        assert!(
            updated.contains("restart agy if its Swarm sidecar"),
            "{updated}"
        );
        assert!(!updated.contains("Alt+S"), "{updated}");
        let unchanged = setup_report("abc12345", false, false, false);
        assert!(unchanged.contains("board: unchanged"), "{unchanged}");
        assert!(
            !unchanged.contains("restart agy"),
            "an unchanged board keeps the plain open note: {unchanged}"
        );
        assert!(
            !unchanged.contains("Alt+S"),
            "the report promises no hotkey success: {unchanged}"
        );
    }

    #[test]
    fn first_creates_are_exclusive_and_private() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let path = dir.path().join("swarm.json");
        create_owned_at(&dir_fd, "swarm.json", &path, "first\n")
            .expect("the first create succeeds");
        let mode = fs::metadata(&path)
            .expect("the file exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "a first create is user-private");
        let (code, race_message) = create_owned_at(&dir_fd, "swarm.json", &path, "second\n")
            .expect_err("a competing create fails");
        assert_eq!(code, 1);
        assert!(race_message.contains("cannot create"), "{race_message}");
        assert_eq!(
            fs::read_to_string(&path).expect("the file reads"),
            "first\n",
            "the competing create leaves the file untouched"
        );
        assert_eq!(
            fs::read_dir(dir.path())
                .expect("the scratch dir reads")
                .count(),
            1,
            "a refused create leaves no staged file"
        );
        let link = dir.path().join("link.json");
        std::os::unix::fs::symlink(dir.path().join("missing"), &link).expect("the symlink is made");
        let (code, link_message) = create_owned_at(&dir_fd, "link.json", &link, "x\n")
            .expect_err("a create never writes through a symlink");
        assert_eq!(code, 1);
        assert!(link_message.contains("cannot create"), "{link_message}");
        assert!(
            !dir.path().join("missing").exists(),
            "the symlink target stays absent"
        );
        assert_eq!(
            fs::read_dir(dir.path())
                .expect("the scratch dir reads")
                .count(),
            2,
            "a refused symlink create leaves no staged file"
        );
    }

    #[test]
    fn setup_creates_new_directories_private_and_keeps_existing_modes() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let existing = dir.path().join("existing");
        fs::create_dir(&existing).expect("the existing dir is made");
        fs::set_permissions(&existing, fs::Permissions::from_mode(0o755))
            .expect("the existing dir mode is set");
        let (_, made) = ensure_dirs(&dir_fd, dir.path(), &["existing", "fresh", "leaf"])
            .expect("the new directories are created");
        assert_eq!(made, existing.join("fresh").join("leaf"));
        let existing_mode = fs::metadata(&existing)
            .expect("the existing dir metadata reads")
            .permissions()
            .mode();
        assert_eq!(
            existing_mode & 0o777,
            0o755,
            "an existing directory keeps its mode"
        );
        for path in [existing.join("fresh"), existing.join("fresh").join("leaf")] {
            let mode = fs::metadata(&path)
                .expect("the new dir metadata reads")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700, "a new setup directory is private");
        }
    }

    #[test]
    fn setup_reads_refuse_unsafe_and_oversized_files() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());

        let link = dir.path().join("dangling.json");
        std::os::unix::fs::symlink(dir.path().join("missing"), &link).expect("the symlink is made");
        let (code, message) = read_json_at(&dir_fd, "dangling.json", &link)
            .expect_err("a dangling symlink is refused");
        assert_eq!(code, 1);
        assert!(message.contains("is not a regular file"), "{message}");
        assert!(
            !dir.path().join("missing").exists(),
            "nothing is written through the symlink"
        );

        let fifo = dir.path().join("pipe.json");
        let path = CString::new(fifo.as_os_str().as_encoded_bytes()).expect("the path has no NUL");
        // SAFETY: `path` is a NUL-terminated string that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        let (code, message) =
            read_json_at(&dir_fd, "pipe.json", &fifo).expect_err("a FIFO is refused");
        assert_eq!(code, 1);
        assert!(message.contains("is not a regular file"), "{message}");

        let folder = dir.path().join("folder.json");
        fs::create_dir(&folder).expect("the directory is made");
        let (code, message) =
            read_json_at(&dir_fd, "folder.json", &folder).expect_err("a directory is refused");
        assert_eq!(code, 1);
        assert!(message.contains("is not a regular file"), "{message}");

        let exact = format!("{}{{}}", " ".repeat(SETUP_READ_MAX - 2));
        let max = dir.path().join("max.json");
        fs::write(&max, &exact).expect("the file is written");
        assert_eq!(
            read_json_at(&dir_fd, "max.json", &max).expect("the largest accepted file parses"),
            Some(json!({})),
            "a file of exactly 64 KiB parses"
        );
        let big = dir.path().join("big.json");
        fs::write(&big, format!("{exact} ")).expect("the file is written");
        let (_, message) =
            read_json_at(&dir_fd, "big.json", &big).expect_err("an oversized file is refused");
        assert!(message.contains("file exceeds 64 KiB"), "{message}");

        // The byte count precedes the decode, so oversized invalid
        // UTF-8 is still the size refusal.
        let big_invalid = dir.path().join("big-invalid.json");
        let mut bytes = vec![b' '; SETUP_READ_MAX + 1];
        bytes.push(0xFF);
        fs::write(&big_invalid, &bytes).expect("the file is written");
        let (_, message) = read_json_at(&dir_fd, "big-invalid.json", &big_invalid)
            .expect_err("oversized invalid UTF-8 is refused");
        assert!(message.contains("file exceeds 64 KiB"), "{message}");

        assert_eq!(
            read_json_at(&dir_fd, "absent.json", &dir.path().join("absent.json"))
                .expect("a missing path is absent"),
            None
        );
    }

    #[test]
    fn a_rewritten_board_must_still_be_the_validated_one() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let path = dir.path().join("remote_board.json");
        let validated = json!({
            "backend": "acporter",
            "label": "acporter",
            "cli": ["/usr/local/bin/acporter-old"],
            "cli_env": "ACPORTER_SWARM_CLI",
        });
        fs::write(
            &path,
            format!(
                "{}\n",
                serde_json::to_string_pretty(&validated).expect("the board serializes")
            ),
        )
        .expect("the board is written");
        let value =
            read_json_at(&dir_fd, "remote_board.json", &path).expect("the validated board parses");
        let validated = value.as_ref().expect("the board is present");

        // An ordinary regular file swaps in before the rewrite.
        let replacement_text = format!(
            "{}\n",
            serde_json::to_string_pretty(&json!({
                "backend": "acporter",
                "label": "acporter",
                "cli": ["/usr/local/bin/acporter-new"],
                "cli_env": "ACPORTER_SWARM_CLI",
            }))
            .expect("the board serializes")
        );
        fs::write(&path, &replacement_text).expect("the replacement is written");
        let next = json!({
            "backend": "acporter",
            "label": "acporter",
            "cli": ["/usr/local/bin/acporter"],
            "cli_env": "ACPORTER_SWARM_CLI",
        });
        let (code, message) = rewrite_owned_at(
            &dir_fd,
            "remote_board.json",
            &path,
            &format!(
                "{}\n",
                serde_json::to_string_pretty(&next).expect("the board serializes")
            ),
            validated,
        )
        .expect_err("a changed replacement is refused");
        assert_eq!(code, 1);
        assert!(message.contains("changed under setup"), "{message}");
        assert_eq!(
            fs::read_to_string(&path).expect("the replacement reads"),
            replacement_text,
            "the replacement bytes stay untouched"
        );
        assert_eq!(
            fs::read_dir(dir.path())
                .expect("the scratch dir reads")
                .count(),
            1,
            "a failed rewrite leaves no temporary file"
        );

        // The validated content itself rewrites cleanly.
        let on_disk: Value =
            serde_json::from_str(&replacement_text).expect("the replacement parses");
        let next_text = format!(
            "{}\n",
            serde_json::to_string_pretty(&next).expect("the board serializes")
        );
        rewrite_owned_at(&dir_fd, "remote_board.json", &path, &next_text, &on_disk)
            .expect("the validated board rewrites");
        assert_eq!(
            fs::read_to_string(&path).expect("the board reads"),
            next_text
        );
    }

    #[test]
    fn setup_shortened_board_rewrites_for_old_and_fresh_readers() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let path = dir.path().join("remote_board.json");
        let long = json!({
            "backend": "acporter",
            "label": "acporter",
            "cli": ["/usr/local/bin/acporter-with-a-very-long-installed-name"],
            "cli_env": "ACPORTER_SWARM_CLI",
        });
        let long_text = format!(
            "{}\n",
            serde_json::to_string_pretty(&long).expect("the board serializes")
        );
        fs::write(&path, &long_text).expect("the board is written");
        let mut old_reader = fs::File::open(&path).expect("the old reader opens");
        let short = json!({
            "backend": "acporter",
            "label": "acporter",
            "cli": ["/x"],
            "cli_env": "ACPORTER_SWARM_CLI",
        });
        let short_text = format!(
            "{}\n",
            serde_json::to_string_pretty(&short).expect("the board serializes")
        );
        assert!(short_text.len() < long_text.len());

        rewrite_owned_at(&dir_fd, "remote_board.json", &path, &short_text, &long)
            .expect("the board rewrites");

        let mut old_text = String::new();
        old_reader
            .read_to_string(&mut old_text)
            .expect("the old reader reads");
        assert_eq!(
            old_text, long_text,
            "the old open reader sees the old complete JSON"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&old_text).expect("the old JSON parses"),
            long
        );
        let fresh_text = fs::read_to_string(&path).expect("the fresh reader reads");
        assert_eq!(
            fresh_text, short_text,
            "a fresh reader sees the new complete JSON"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&fresh_text).expect("the new JSON parses"),
            short
        );
        assert_eq!(
            fs::read_dir(dir.path())
                .expect("the scratch dir reads")
                .count(),
            1,
            "the rewrite leaves no temporary file"
        );
    }

    #[test]
    fn setup_initial_board_publication_is_no_clobber() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let path = dir.path().join("remote_board.json");
        create_owned_at(&dir_fd, "remote_board.json", &path, "first\n")
            .expect("an absent board publishes");
        assert_eq!(
            fs::read_to_string(&path).expect("the board reads"),
            "first\n"
        );
        let mode = fs::metadata(&path)
            .expect("the board exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "the published board is user-private");

        let (code, message) = create_owned_at(&dir_fd, "remote_board.json", &path, "second\n")
            .expect_err("a competing destination is not clobbered");
        assert_eq!(code, 1);
        assert!(message.contains("cannot create"), "{message}");
        assert_eq!(
            fs::read_to_string(&path).expect("the board reads"),
            "first\n",
            "the competing destination stays untouched"
        );
        assert_eq!(
            fs::read_dir(dir.path())
                .expect("the scratch dir reads")
                .count(),
            1,
            "a refused publication leaves no temporary file"
        );
    }

    #[test]
    fn setup_rejects_symlinked_ancestors() {
        let chains: [&[&str]; 9] = [
            &["brain"],
            &["brain", "abcd1234"],
            &["brain", "abcd1234", ".system_generated"],
            &["brain", "abcd1234", ".system_generated", "swarm"],
            &["builtin"],
            &["builtin", "plugins"],
            &["builtin", "plugins", "swarm"],
            &["builtin", "plugins", "swarm", "sidecars"],
            &["builtin", "plugins", "swarm", "sidecars", "swarm_board"],
        ];
        for chain in chains {
            let app = tempfile::tempdir().expect("a scratch dir");
            let app_fd = dir_handle(app.path());
            let target = app.path().join("target");
            fs::create_dir(&target).expect("the symlink target is made");
            let mut path = app.path().to_path_buf();
            for component in &chain[..chain.len() - 1] {
                path = path.join(component);
                fs::create_dir(&path).expect("the ancestor is made");
            }
            let link = path.join(chain[chain.len() - 1]);
            std::os::unix::fs::symlink(&target, &link).expect("the symlink is made");
            let (code, message) = open_dirs(&app_fd, app.path(), chain)
                .expect_err("a symlinked ancestor is refused while reading");
            assert_eq!(code, 1);
            assert!(message.contains("is not a directory"), "{message}");
            let (code, message) = ensure_dirs(&app_fd, app.path(), chain)
                .expect_err("a symlinked ancestor is refused while creating");
            assert_eq!(code, 1);
            assert!(message.contains("is not a directory"), "{message}");
            assert_eq!(
                fs::read_dir(&target).expect("the target reads").count(),
                0,
                "nothing traverses the symlink: {chain:?}"
            );
        }

        // The full setup path refuses both anchor and board symlinks
        // before writing either JSON file.
        for board_side in [false, true] {
            let app = tempfile::tempdir().expect("a scratch dir");
            let target = app.path().join("target");
            fs::create_dir(&target).expect("the symlink target is made");
            let brain = app.path().join("brain").join("abcd1234");
            fs::create_dir_all(&brain).expect("the conversation dir is made");
            if board_side {
                std::os::unix::fs::symlink(&target, app.path().join("builtin"))
                    .expect("the symlink is made");
            } else {
                std::os::unix::fs::symlink(&target, brain.join(".system_generated"))
                    .expect("the symlink is made");
            }
            let args = [
                OsString::from("--app-data-dir"),
                app.path().as_os_str().to_owned(),
                OsString::from("--conversation"),
                OsString::from("abcd1234"),
            ];
            let (code, message) =
                setup("swarm-setup", &args).expect_err("setup refuses the symlinked ancestor");
            assert_eq!(code, 1);
            assert!(message.contains("is not a directory"), "{message}");
            let board = app
                .path()
                .join("builtin/plugins/swarm/sidecars/swarm_board/remote_board.json");
            assert!(!board.exists(), "a refused setup writes no board");
            if !board_side {
                assert!(
                    !app.path().join("builtin").exists(),
                    "an anchor-only unsafe case creates no sidecar directories"
                );
            }
            assert_eq!(
                fs::read_dir(&target).expect("the target reads").count(),
                0,
                "nothing traverses the symlink"
            );
        }
    }

    #[test]
    fn members_lookup_failures_refuse_setup() {
        let dir = tempfile::tempdir().expect("a scratch dir");
        let dir_fd = dir_handle(dir.path());
        let members = dir.path().join("members.json");
        assert!(
            !members_present(dir_fd.as_raw_fd(), &members)
                .expect("a missing members.json is absent")
        );
        fs::write(&members, "[]").expect("members.json is written");
        assert!(members_present(dir_fd.as_raw_fd(), &members).expect("members.json is present"));
        fs::remove_file(&members).expect("members.json is removed");
        std::os::unix::fs::symlink(dir.path().join("missing"), &members)
            .expect("the members symlink is made");
        assert!(
            members_present(dir_fd.as_raw_fd(), &members)
                .expect("a symlinked members.json is present")
        );

        let plain = dir.path().join("plain");
        fs::write(&plain, "").expect("the plain file is written");
        let plain = fs::File::open(&plain).expect("the plain file opens");
        let (code, message) = members_present(plain.as_raw_fd(), &members)
            .expect_err("a lookup failure other than NotFound is refused");
        assert_eq!(code, 1);
        assert!(message.contains("cannot read"), "{message}");

        // Descriptor-relative lookup through a directory without search
        // permission returns EACCES for an unprivileged process.
        let sealed = dir.path().join("sealed");
        fs::create_dir(&sealed).expect("the sealed directory is made");
        let sealed_members = sealed.join("members.json");
        fs::write(&sealed_members, "[]").expect("the sealed members.json is written");
        let sealed_fd = dir_handle(&sealed);
        let sealed_mode = fs::metadata(&sealed)
            .expect("the sealed directory metadata reads")
            .permissions()
            .mode();
        fs::set_permissions(&sealed, fs::Permissions::from_mode(sealed_mode & !0o111))
            .expect("the directory search permission is removed");
        let denied = members_present(sealed_fd.as_raw_fd(), &sealed_members);
        let raw = raw_members_errno(sealed_fd.as_raw_fd());
        fs::set_permissions(&sealed, fs::Permissions::from_mode(sealed_mode))
            .expect("the directory search permission is restored");
        if let Some(errno) = raw {
            assert_eq!(errno, libc::EACCES, "the restricted lookup is EACCES");
            let (code, message) = denied.expect_err("an EACCES lookup is refused");
            assert_eq!(code, 1);
            assert!(message.contains("cannot read"), "{message}");
        }
    }

    #[test]
    fn a_gap_falls_back_to_a_full_document_after_refresh() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot("i1", json!([])));
        watcher.take_emit();
        watcher.observation(&observation(
            "turn_ended",
            json!(1),
            json!({ "elapsedMs": 5 }),
            json!("end_turn"),
        ));
        watcher.take_emit();
        watcher.observation(&json!({
            "kind": "gap",
            "worker": Value::Null,
            "source": Value::Null,
            "workspace": Value::Null,
            "measure": { "afterSeq": 1, "lost": 1 },
            "outcome": Value::Null,
            "tool": Value::Null,
        }));
        assert!(
            watcher.take_emit().is_none(),
            "a gap waits for a new snapshot"
        );
        watcher.apply(&snapshot(
            "i1",
            json!([worker(2, json!("peer"), "idle", Value::Null)]),
        ));
        let doc = watcher.take_emit().expect("a gap emits");
        assert_eq!(doc["since"], json!(0), "the gap document is full");
        assert!(doc["members"].get("peer-2").is_some(), "{doc}");
        let all = doc["messages"].as_array().expect("messages is a list");
        assert_eq!(all.len(), 2, "the ring survives a gap: {all:?}");
    }

    #[test]
    fn an_instance_change_resets_the_stream() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", Value::Null)]),
        ));
        watcher.take_emit();
        watcher.observation(&observation(
            "turn_ended",
            json!(1),
            json!({ "elapsedMs": 5 }),
            json!("end_turn"),
        ));
        assert!(watcher.take_emit().is_some());
        let mut restarted = snapshot("i2", json!([worker(9, json!("dsh"), "busy", Value::Null)]));
        restarted["workspaces"] = json!([{ "key": "aaaa1111" }]);
        watcher.apply(&restarted);
        let doc = watcher
            .take_emit()
            .expect("the restart emits a full document");
        assert_eq!(doc["since"], json!(0));
        assert_eq!(
            doc["messages"],
            json!([]),
            "the ring resets with the instance"
        );
        let members = doc["members"].as_object().expect("members is an object");
        assert!(members.contains_key("dsh-9"), "{members:?}");
        assert!(!members.contains_key("peer-1"), "{members:?}");
        assert_eq!(doc["head"], json!(0));
        assert!(
            watcher.labels.is_empty(),
            "the old workspace labels are dropped"
        );
        assert_eq!(
            doc["title"],
            json!("acporter \u{2014} aaaa1111"),
            "the old workspace label is not reused"
        );
    }

    #[test]
    fn malformed_snapshot_preserves_state() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        assert!(watcher.apply(&snapshot(
            "i1",
            json!([worker(1, json!("peer"), "idle", Value::Null)]),
        )));
        watcher.take_emit();
        watcher.observation(&observation(
            "turn_ended",
            json!(1),
            json!({ "elapsedMs": 5 }),
            json!("end_turn"),
        ));
        watcher.take_emit();
        let labels = watcher.labels.clone();
        let ring = watcher.ring.clone();
        let title = watcher.title.clone();
        assert!(!watcher.apply(&snapshot("i2", Value::Null)));
        assert!(!watcher.apply(&snapshot("i2", json!({}))));
        assert_eq!(watcher.instance.as_deref(), Some("i1"));
        assert_eq!(watcher.title, title);
        assert_eq!(watcher.labels, labels);
        assert_eq!(watcher.ring, ring);
        assert_eq!(watcher.members.len(), 1);
        assert!(watcher.members.contains_key("peer-1"));
        assert!(
            watcher.take_emit().is_none(),
            "a refused snapshot emits nothing"
        );
        let mut fresh = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        assert!(!fresh.apply(&snapshot("i1", Value::Null)));
        assert!(!fresh.snapshot_ready);
        assert!(
            fresh.take_emit().is_none(),
            "a refused first snapshot waits"
        );
    }

    #[test]
    fn the_ring_keeps_the_last_500_messages() {
        let mut watcher = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        watcher.apply(&snapshot("i1", json!([])));
        watcher.take_emit();
        let busy = observation("busy", json!(1), json!({}), Value::Null);
        for _ in 0..(RING_CAP + 2) {
            watcher.observation(&busy);
        }
        assert_eq!(watcher.ring.len(), RING_CAP);
        assert_eq!(watcher.ring.front().expect("the ring is full").seq, 3);
        assert!(
            watcher.dropped_since_emit,
            "a dropped message forces a full document"
        );
        let doc = watcher.take_emit().expect("the drop emits");
        assert_eq!(doc["since"], json!(0), "the dropped tail emits as full");
        let all = doc["messages"].as_array().expect("messages is a list");
        assert_eq!(all.len(), RING_CAP);
        assert_eq!(all[0]["seq"], json!(3));
    }

    #[test]
    fn roster_documents_cover_scopes() {
        let daemon_id = daemon_swarm_id();
        let mut foreign_workspace = worker(2, json!("dsh"), "busy", Value::Null);
        foreign_workspace["workspace"] = json!("bbbb2222");
        let snap = snapshot(
            "i1",
            json!([
                worker(1, json!("peer"), "idle", json!("omp")),
                foreign_workspace
            ]),
        );
        let daemon = roster_doc(&snap, &daemon_id, &daemon_id).expect("the daemon scope resolves");
        assert_eq!(daemon["members"].as_object().expect("members").len(), 2);
        let workspace = roster_doc(&snap, "aaaa1111", &daemon_id).expect("the workspace resolves");
        let members = workspace["members"].as_object().expect("members");
        assert_eq!(members.len(), 1);
        assert!(members.contains_key("peer-1"));
        assert!(
            roster_doc(&snap, "cccc3333", &daemon_id).is_none(),
            "an unknown id resolves nothing"
        );
    }

    fn observation_from(workspace: &str, kind: &str, worker: Value) -> Value {
        json!({
            "kind": kind,
            "worker": worker,
            "source": if worker.is_u64() { json!("peer") } else { Value::Null },
            "workspace": workspace,
            "measure": {},
            "outcome": Value::Null,
            "tool": Value::Null,
        })
    }

    fn gap() -> Value {
        json!({
            "kind": "gap",
            "worker": Value::Null,
            "source": Value::Null,
            "workspace": Value::Null,
            "measure": { "afterSeq": 1, "lost": 1 },
            "outcome": Value::Null,
            "tool": Value::Null,
        })
    }

    /// A workspace watch hears only its own workspace, the daemon scope
    /// hears every worker-scoped event, an unresolved watch stays empty
    /// until its workspace exists, and gap and capacity stay daemon-wide.
    #[test]
    fn observations_stay_within_their_scope() {
        let mut own = Watcher::new("aaaa1111".to_owned(), "d".to_owned());
        own.apply(&snapshot("i1", json!([])));
        own.take_emit();
        own.observation(&observation_from("bbbb2222", "turn_ended", json!(1)));
        assert!(
            own.ring.is_empty() && own.take_emit().is_none(),
            "a foreign workspace post is dropped"
        );
        own.observation(&observation_from("aaaa1111", "turn_ended", json!(1)));
        assert_eq!(own.ring.len(), 1, "its own workspace is heard");
        own.observation(&observation_from("bbbb2222", "capacity", Value::Null));
        own.observation(&gap());
        assert_eq!(
            own.ring.len(),
            3,
            "capacity and gap reach every scope: {:?}",
            own.ring
        );

        let mut all = Watcher::new("d".to_owned(), "d".to_owned());
        all.apply(&snapshot("i1", json!([])));
        all.take_emit();
        all.observation(&observation_from("bbbb2222", "turn_ended", json!(1)));
        assert_eq!(all.ring.len(), 1, "the daemon scope hears every workspace");

        let mut late = Watcher::new("cccc3333".to_owned(), "d".to_owned());
        late.apply(&snapshot("i1", json!([])));
        late.take_emit();
        late.observation(&observation_from("aaaa1111", "turn_ended", json!(1)));
        assert!(
            late.ring.is_empty() && late.take_emit().is_none(),
            "another workspace's events stay out"
        );
        late.observation(&observation_from("cccc3333", "turn_ended", json!(1)));
        let doc = late
            .take_emit()
            .expect("its own workspace resolves the watch");
        let messages = doc["messages"].as_array().expect("messages is a list");
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(messages[0]["agent"], json!("peer-1"));
    }

    #[test]
    fn multiple_ids_are_roster_only() {
        let two = [OsString::from("abcd1234"), OsString::from("efgh5678")];
        assert!(
            matches!(parse_viewer(&two), Err((2, _))),
            "implicit watch refuses two ids"
        );
        let watch = [
            OsString::from("--watch"),
            OsString::from("abcd1234"),
            OsString::from("efgh5678"),
        ];
        assert!(
            matches!(parse_viewer(&watch), Err((2, _))),
            "explicit watch refuses two ids"
        );
        let both = [
            OsString::from("--watch"),
            OsString::from("--roster-only"),
            OsString::from("abcd1234"),
        ];
        assert!(
            matches!(parse_viewer(&both), Err((2, _))),
            "watch and roster-only stay incompatible"
        );
        let roster = [
            OsString::from("--json"),
            OsString::from("--roster-only"),
            OsString::from("abcd1234"),
            OsString::from("efgh5678"),
        ];
        let parsed = parse_viewer(&roster).expect("roster-only accepts multiple ids");
        assert!(parsed.roster && !parsed.watch_mode);
        assert_eq!(parsed.ids, ["abcd1234", "efgh5678"]);
    }

    /// `--db` and `--app-data-dir` operands stay native OS strings: a
    /// non-UTF-8 path parses, a non-UTF-8 id is refused.
    #[test]
    fn arguments_keep_paths_native_and_refuse_non_text_ids() {
        use std::os::unix::ffi::OsStringExt;

        let native = OsString::from_vec(b"\xff\xfe/data".to_vec());
        let viewer_args = [
            OsString::from("--json"),
            OsString::from("--db"),
            native.clone(),
            OsString::from("abcd1234"),
        ];
        let viewer = parse_viewer(&viewer_args).expect("a native --db operand parses");
        assert!(!viewer.watch_mode && !viewer.roster);
        assert_eq!(viewer.ids, ["abcd1234"]);
        let foreign = [native.clone()];
        assert!(
            matches!(parse_viewer(&foreign), Err((2, _))),
            "a non-UTF-8 id is a usage error"
        );
        let bare_db = [OsString::from("--db")];
        assert!(
            matches!(parse_viewer(&bare_db), Err((2, _))),
            "a missing --db operand is a usage error"
        );

        let setup_args = [
            OsString::from("--app-data-dir"),
            native.clone(),
            OsString::from("--conversation"),
            OsString::from("abcd1234"),
        ];
        let setup = parse_setup("swarm-setup", &setup_args).expect("a native app data dir parses");
        assert_eq!(setup.app_data.as_deref(), Some(Path::new(&native)));
        assert_eq!(setup.conversation, Some("abcd1234"));
    }

    #[test]
    fn stdin_eof_wins_over_a_full_event_queue() {
        let (tx, rx) = mpsc::sync_channel(EVENT_QUEUE_CAP);
        let event = || WatchEvent::Observation {
            conn: 1,
            value: observation("capacity", Value::Null, json!({}), Value::Null),
        };
        for _ in 0..EVENT_QUEUE_CAP {
            assert!(tx.try_send(event()).is_ok(), "the event queue has room");
        }
        assert!(
            tx.try_send(event()).is_err(),
            "the extra event proves the queue is full"
        );
        let wake = Wake::new().expect("the wake pipe opens");
        let eof = AtomicBool::new(false);
        eof.store(true, Ordering::Release);
        wake.notify();
        let outcome = wait_next_event(&rx, &wake, &eof, Instant::now() + CALL, false);
        assert!(matches!(outcome, WaitOutcome::Exit));
        let remaining: Vec<WatchEvent> = rx.try_iter().collect();
        assert_eq!(remaining.len(), EVENT_QUEUE_CAP);
    }
}
