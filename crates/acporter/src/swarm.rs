//! The agy native swarm board mirror: `swarm` serves the daemon's live
//! telemetry as the NDJSON documents the swarm sidecar renders, and
//! `swarm-setup` anchors an agy conversation to that mirror. Mirror output
//! carries lifecycle facts only: never session handles, full paths,
//! prompts, or answers.

use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Seek, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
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
const CONNECT: Duration = Duration::from_secs(2);
const CALL: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(1);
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
        || (parsed.watch_mode && parsed.ids.len() != 1)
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
    StdinEof,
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

fn spawn_observe_forwarder(op: Op, conn: u64, tx: mpsc::SyncSender<WatchEvent>) {
    thread::spawn(move || {
        loop {
            match op.next(OBSERVE_WAIT) {
                Ok(Some(Frame::Observation(value))) => {
                    if tx.send(WatchEvent::Observation { conn, value }).is_err() {
                        return;
                    }
                }
                Ok(Some(Frame::Error { .. })) => {
                    let _ = tx.send(WatchEvent::ObserveEnded(conn));
                    return;
                }
                Ok(Some(_)) | Ok(None) => {}
                Err(Failure::Closed | Failure::Io(_)) => {
                    let _ = tx.send(WatchEvent::ObserveEnded(conn));
                    return;
                }
            }
        }
    });
}

fn spawn_snapshot_forwarder(op: Op, conn: u64, seq: u64, tx: mpsc::SyncSender<WatchEvent>) {
    thread::spawn(move || {
        loop {
            match op.next(CALL) {
                Ok(Some(Frame::Ok(value))) => {
                    let _ = tx.send(WatchEvent::Snapshot { conn, seq, value });
                    return;
                }
                Ok(Some(Frame::Error { .. })) | Ok(None) => {
                    let _ = tx.send(WatchEvent::SnapshotEnded { conn, seq });
                    return;
                }
                Ok(Some(_)) => {}
                Err(Failure::Closed | Failure::Io(_)) => {
                    let _ = tx.send(WatchEvent::SnapshotEnded { conn, seq });
                    return;
                }
            }
        }
    });
}

fn request_snapshot(
    client: &Client,
    conn: u64,
    seq: u64,
    tx: &mpsc::SyncSender<WatchEvent>,
) -> Option<(u64, Instant)> {
    let op = client.request(Request::Snapshot { cwd: None }).ok()?;
    spawn_snapshot_forwarder(op, conn, seq, tx.clone());
    Some((seq, Instant::now() + CALL))
}

fn wait_reconnect_or_eof(rx: &mpsc::Receiver<WatchEvent>, delay: Duration) -> bool {
    let deadline = Instant::now() + delay;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        match rx.recv_timeout(left) {
            Ok(WatchEvent::StdinEof) | Err(mpsc::RecvTimeoutError::Disconnected) => return true,
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => return false,
        }
    }
}

/// Streams documents until stdin closes: a full document on every
/// (re)connect and resync, deltas after it. Lifecycle observations trigger
/// debounced snapshot refreshes; idle watches reconcile every 30 seconds.
fn watch(socket: &Path, id: &str) -> Result<(), (i32, String)> {
    let daemon_id = daemon_swarm_id();
    let (tx, rx) = mpsc::sync_channel::<WatchEvent>(EVENT_QUEUE_CAP);
    let stdin_tx = tx.clone();
    thread::spawn(move || {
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
        let _ = stdin_tx.send(WatchEvent::StdinEof);
    });
    let mut watcher = Watcher::new(id.to_owned(), daemon_id);
    let mut client: Option<Client> = None;
    let mut conn_id = 0u64;
    let mut min_gen = 0u64;
    let mut in_flight: Option<(u64, Instant)> = None;
    let mut debounce_due: Option<Instant> = None;
    let mut pending_refresh = false;
    let mut next_reconcile = Instant::now() + IDLE_RECONCILE;
    let mut out = io::stdout().lock();
    loop {
        if !client.as_ref().is_some_and(Client::is_alive) {
            client = None;
            in_flight = None;
            debounce_due = None;
            pending_refresh = false;
            match Client::connect(socket, CONNECT) {
                Ok(stream) => {
                    conn_id += 1;
                    watcher.require_snapshot();
                    let Ok(observe_op) = stream.request(Request::Observe { cwd: None }) else {
                        if wait_reconnect_or_eof(&rx, RETRY) {
                            return Ok(());
                        }
                        continue;
                    };
                    spawn_observe_forwarder(observe_op, conn_id, tx.clone());
                    min_gen += 1;
                    in_flight = request_snapshot(&stream, conn_id, min_gen, &tx);
                    if in_flight.is_none() {
                        if wait_reconnect_or_eof(&rx, RETRY) {
                            return Ok(());
                        }
                        continue;
                    }
                    next_reconcile = Instant::now() + IDLE_RECONCILE;
                    client = Some(stream);
                }
                Err(_) => {
                    if wait_reconnect_or_eof(&rx, RETRY) {
                        return Ok(());
                    }
                    continue;
                }
            }
        }
        if let Some(doc) = watcher.take_emit()
            && write_line(&mut out, &doc).is_err()
        {
            return Ok(());
        }
        let now = Instant::now();
        if let Some((_, deadline)) = in_flight
            && now >= deadline
        {
            client = None;
            continue;
        }
        if in_flight.is_none()
            && (debounce_due.is_some_and(|at| now >= at) || now >= next_reconcile)
        {
            debounce_due = None;
            pending_refresh = false;
            min_gen += 1;
            if let Some(stream) = client.as_ref() {
                in_flight = request_snapshot(stream, conn_id, min_gen, &tx);
                if in_flight.is_none() {
                    client = None;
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
        let wait = wake_at.saturating_duration_since(Instant::now());
        match rx.recv_timeout(wait) {
            Ok(WatchEvent::StdinEof) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Ok(());
            }
            Ok(WatchEvent::Observation { conn, value }) if conn == conn_id => {
                let kind = value["kind"].as_str().unwrap_or_default();
                let heard = watcher.hears(kind, &value);
                if watcher.observation(&value) {
                    min_gen += 1;
                    debounce_due = None;
                    pending_refresh = false;
                    if let Some(stream) = client.as_ref() {
                        in_flight = request_snapshot(stream, conn_id, min_gen, &tx);
                        if in_flight.is_none() {
                            client = None;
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
            Ok(WatchEvent::ObserveEnded(conn)) if conn == conn_id => {
                client = None;
            }
            Ok(WatchEvent::Snapshot { conn, seq, value })
                if conn == conn_id && seq >= min_gen =>
            {
                watcher.apply(&value);
                in_flight = None;
                next_reconcile = Instant::now() + IDLE_RECONCILE;
                if pending_refresh {
                    pending_refresh = false;
                    if debounce_due.is_none() {
                        debounce_due = Some(Instant::now() + DEBOUNCE);
                    }
                }
            }
            Ok(WatchEvent::SnapshotEnded { conn, seq })
                if conn == conn_id && seq >= min_gen =>
            {
                client = None;
            }
            Ok(_) | Err(mpsc::RecvTimeoutError::Timeout) => {}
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
    fn apply(&mut self, snapshot: &Value) {
        self.snapshot_ready = true;
        let instance = snapshot["instance"].as_str().map(str::to_owned);
        if self.instance.as_ref() != instance.as_ref() {
            self.instance = instance;
            self.members.clear();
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
    if !brain.is_dir() {
        return Err((1, format!("conversation not found: {}", brain.display())));
    }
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
    let exe = exe.to_string_lossy().into_owned();

    let members = swarm_dir.join("members.json");
    if fs::symlink_metadata(&members).is_ok() {
        return Err((
            1,
            format!(
                "refusing: {} holds a local swarm (members.json)",
                swarm_dir.display()
            ),
        ));
    }
    let anchor_value = read_json(&anchor)?;
    if anchor_value.is_some() && !matches_anchor(anchor_value.as_ref().unwrap(), &swarm_id) {
        return Err((
            1,
            format!(
                "refusing: {} holds a foreign swarm anchor",
                anchor.display()
            ),
        ));
    }
    let board_value = read_json(&board)?;
    if board_value.is_some() && !owned_board(board_value.as_ref().unwrap()) {
        return Err((
            1,
            format!(
                "refusing: {} holds a foreign board definition",
                board.display()
            ),
        ));
    }
    let mut anchor_written = false;
    if anchor_value.is_none() {
        fs::create_dir_all(&swarm_dir)
            .map_err(|error| (1, format!("cannot create {}: {error}", swarm_dir.display())))?;
        create_new_file(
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
    if board_value.is_none() {
        fs::create_dir_all(&board_dir)
            .map_err(|error| (1, format!("cannot create {}: {error}", board_dir.display())))?;
        create_new_file(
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
    } else {
        let current = board_value.as_ref().expect("the board was read");
        let lists_this_exe = current["cli"]
            .as_array()
            .is_some_and(|cli| cli.len() == 1 && cli[0].as_str() == Some(exe.as_str()));
        if !lists_this_exe {
            let mut updated = current.clone();
            updated["cli"] = json!([exe]);
            rewrite_owned(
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

fn read_json(path: &Path) -> Result<Option<Value>, (i32, String)> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err((1, format!("cannot read {}: {error}", path.display()))),
    };
    if !metadata.is_file() {
        return Err((
            1,
            format!("refusing: {} is not a regular file", path.display()),
        ));
    }
    let file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)
    {
        Ok(file) => file,
        // The entry vanished or was swapped for a symlink between the
        // metadata check and the open.
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) if error.raw_os_error() == Some(libc::ELOOP) => {
            return Err((
                1,
                format!("refusing: {} is not a regular file", path.display()),
            ));
        }
        Err(error) => return Err((1, format!("cannot read {}: {error}", path.display()))),
    };
    // The descriptor, not the path, decides what was opened: a swap for a
    // FIFO or directory after the check is still refused, and O_NONBLOCK
    // keeps the open itself from waiting on a FIFO.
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

fn matches_anchor(value: &Value, swarm_id: &str) -> bool {
    value["backend"].as_str() == Some(BACKEND) && value["swarm_id"].as_str() == Some(swarm_id)
}

/// A board definition acporter may maintain: this backend and CLI env,
/// whoever built the binary that wrote it.
fn owned_board(value: &Value) -> bool {
    value["backend"].as_str() == Some(BACKEND) && value["cli_env"].as_str() == Some(BOARD_CLI_ENV)
}

/// Creates a file that must not exist yet, readable and writable only by
/// the user. A competing file wins and stays untouched.
fn create_new_file(path: &Path, text: &str) -> Result<(), (i32, String)> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| (1, format!("cannot create {}: {error}", path.display())))?;
    file.write_all(text.as_bytes())
        .map_err(|error| (1, format!("cannot create {}: {error}", path.display())))
}

/// Rewrites an owned definition in place: the open never follows a
/// symlink planted at the path, the descriptor must still be a regular
/// file, and its current content must still be the value setup validated
/// before any byte is touched.
fn rewrite_owned(path: &Path, text: &str, validated: &Value) -> Result<(), (i32, String)> {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))?;
    if !file
        .metadata()
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))?
        .is_file()
    {
        return Err((
            1,
            format!("refusing: {} is not a regular file", path.display()),
        ));
    }
    let mut bytes = Vec::new();
    (&file)
        .take((SETUP_READ_MAX + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))?;
    let unchanged = bytes.len() <= SETUP_READ_MAX
        && String::from_utf8(bytes)
            .ok()
            .and_then(|current| serde_json::from_str::<Value>(&current).ok())
            .is_some_and(|current| &current == validated);
    if !unchanged {
        return Err((
            1,
            format!("refusing: {} changed under setup", path.display()),
        ));
    }
    file.rewind()
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))?;
    file.write_all(text.as_bytes())
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))?;
    file.set_len(text.len() as u64)
        .map_err(|error| (1, format!("cannot update {}: {error}", path.display())))
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::os::unix::fs::PermissionsExt;

    use super::*;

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
        let path = dir.path().join("swarm.json");
        create_new_file(&path, "first\n").expect("the first create succeeds");
        let mode = fs::metadata(&path)
            .expect("the file exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "a first create is user-private");
        let (_, race_message) =
            create_new_file(&path, "second\n").expect_err("a competing create fails");
        assert!(race_message.contains("cannot create"), "{race_message}");
        assert_eq!(
            fs::read_to_string(&path).expect("the file reads"),
            "first\n",
            "the competing create leaves the file untouched"
        );
        let link = dir.path().join("link.json");
        std::os::unix::fs::symlink(dir.path().join("missing"), &link).expect("the symlink is made");
        assert!(
            create_new_file(&link, "x\n").is_err(),
            "a create never writes through a symlink"
        );
        assert!(
            !dir.path().join("missing").exists(),
            "the symlink target stays absent"
        );
    }

    #[test]
    fn setup_reads_refuse_unsafe_and_oversized_files() {
        let dir = tempfile::tempdir().expect("a scratch dir");

        let link = dir.path().join("dangling.json");
        std::os::unix::fs::symlink(dir.path().join("missing"), &link).expect("the symlink is made");
        let (code, message) = read_json(&link).expect_err("a dangling symlink is refused");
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
        let (code, message) = read_json(&fifo).expect_err("a FIFO is refused");
        assert_eq!(code, 1);
        assert!(message.contains("is not a regular file"), "{message}");

        let folder = dir.path().join("folder.json");
        fs::create_dir(&folder).expect("the directory is made");
        let (code, message) = read_json(&folder).expect_err("a directory is refused");
        assert_eq!(code, 1);
        assert!(message.contains("is not a regular file"), "{message}");

        let exact = format!("{}{{}}", " ".repeat(SETUP_READ_MAX - 2));
        let max = dir.path().join("max.json");
        fs::write(&max, &exact).expect("the file is written");
        assert_eq!(
            read_json(&max).expect("the largest accepted file parses"),
            Some(json!({})),
            "a file of exactly 64 KiB parses"
        );
        let big = dir.path().join("big.json");
        fs::write(&big, format!("{exact} ")).expect("the file is written");
        let (_, message) = read_json(&big).expect_err("an oversized file is refused");
        assert!(message.contains("file exceeds 64 KiB"), "{message}");

        // The byte count precedes the decode, so oversized invalid
        // UTF-8 is still the size refusal.
        let big_invalid = dir.path().join("big-invalid.json");
        let mut bytes = vec![b' '; SETUP_READ_MAX + 1];
        bytes.push(0xFF);
        fs::write(&big_invalid, &bytes).expect("the file is written");
        let (_, message) = read_json(&big_invalid).expect_err("oversized invalid UTF-8 is refused");
        assert!(message.contains("file exceeds 64 KiB"), "{message}");

        assert_eq!(
            read_json(&dir.path().join("absent.json")).expect("a missing path is absent"),
            None
        );
    }

    #[test]
    fn a_rewritten_board_must_still_be_the_validated_one() {
        let dir = tempfile::tempdir().expect("a scratch dir");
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
        let value = read_json(&path).expect("the validated board parses");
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
        let (code, message) = rewrite_owned(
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

        // The validated content itself rewrites cleanly.
        let on_disk: Value =
            serde_json::from_str(&replacement_text).expect("the replacement parses");
        let next_text = format!(
            "{}\n",
            serde_json::to_string_pretty(&next).expect("the board serializes")
        );
        rewrite_owned(&path, &next_text, &on_disk).expect("the validated board rewrites");
        assert_eq!(
            fs::read_to_string(&path).expect("the board reads"),
            next_text
        );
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
        watcher.apply(&snapshot(
            "i2",
            json!([worker(9, json!("dsh"), "busy", Value::Null)]),
        ));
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
}
