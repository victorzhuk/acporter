//! Hermetic ACP client tests against the acp_peer fixture.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use serde_json::Value;

use session::acp::{
    AcpError, Agent, Cost, Decision, PermissionOption, Prompted, StartupIdentity, TurnSink,
    TurnUsage, Update,
};
use session::registry::{Pick, Selection};

const LIMIT: Duration = Duration::from_secs(20);

#[test]
fn a_reply_queued_before_the_write_returns_is_kept() {
    let active = Arc::new(Mutex::new(Weak::<Agent>::new()));
    let transfers: session::observe::TransferSink = Arc::new({
        let active = Arc::clone(&active);
        move |transfer: session::observe::Transfer| {
            if transfer.direction == session::observe::Direction::Out {
                let agent = active.lock().unwrap().upgrade().expect("reply agent");
                assert!(agent.wait_end(Duration::from_secs(3)), "peer did not exit");
            }
        }
    });
    let mut child = Command::new("/bin/sh")
        .args([
            "-c",
            r#"IFS= read -r line && printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'"#,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start one-shot ACP peer");
    let agent = Arc::new(Agent::from_child(&mut child, transfers).expect("agent over peer pipes"));
    *active.lock().unwrap() = Arc::downgrade(&agent);
    let result = agent.initialize(Duration::from_secs(5), &|| false);
    assert!(child.wait().expect("reap peer").success());
    assert_eq!(result.expect("queued initialize response"), 1);
}

struct Peer {
    home: tempfile::TempDir,
    child: Child,
    agent: Arc<Agent>,
}

impl Peer {
    fn start(token: bool) -> Peer {
        Self::start_with_transfers(token, session::observe::discard_transfers())
    }

    fn start_with_transfers(token: bool, transfers: session::observe::TransferSink) -> Peer {
        let home = tempfile::tempdir().expect("peer home tempdir");
        let mut command = Command::new(env!("CARGO_BIN_EXE_acp_peer"));
        command
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if token {
            command.env("ACP_PEER_TOKEN", "t");
        }
        command.env("ACP_PEER_HOME", home.path());
        command.env("ACP_PEER_WIRE", home.path().join("wire.log"));
        let mut child = command.spawn().expect("spawn acp_peer");
        let agent =
            Arc::new(Agent::from_child(&mut child, transfers).expect("agent over the peer pipes"));
        Peer { home, child, agent }
    }

    fn home(&self) -> &Path {
        self.home.path()
    }

    fn session(&self) -> String {
        self.agent.initialize(LIMIT, &|| false).expect("initialize");
        let cwd = self.home().to_path_buf();
        self.agent
            .new_session(&cwd, LIMIT, &|| false)
            .expect("session/new")
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Default)]
struct Record {
    updates: Vec<Update>,
    permissions: Vec<session::acp::Permission>,
    decide: Option<Decision>,
}

impl TurnSink for Record {
    fn update(&mut self, update: Update) {
        self.updates.push(update);
    }

    fn permission(
        &mut self,
        request: session::acp::Permission,
        _cancelled: &dyn Fn() -> bool,
    ) -> Decision {
        self.permissions.push(request);
        self.decide.clone().unwrap_or(Decision::Cancel)
    }
}

fn prompt(
    agent: &Agent,
    session_id: &str,
    text: &str,
    sink: &mut dyn TurnSink,
) -> Result<String, AcpError> {
    agent.prompt(session_id, text, sink, LIMIT, &|| false)
}

#[test]
fn two_turns_reach_one_worker() {
    let peer = Peer::start(true);
    assert_eq!(
        peer.agent.initialize(LIMIT, &|| false).expect("initialize"),
        1
    );
    let cwd = peer.home().to_path_buf();
    let session_id = peer
        .agent
        .new_session(&cwd, LIMIT, &|| false)
        .expect("session/new");
    assert!(
        session_id.starts_with("peer-"),
        "unexpected session id {session_id}"
    );
    let mut sink = Record::default();
    let first = prompt(&peer.agent, &session_id, "echo", &mut sink).expect("first turn");
    let second = prompt(&peer.agent, &session_id, "echo", &mut sink).expect("second turn");
    assert_eq!(first, "end_turn");
    assert_eq!(second, "end_turn");
}

#[test]
fn notifications_arrive_as_typed_updates_in_order() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop = prompt(&peer.agent, &session_id, "notify", &mut sink).expect("notify turn");
    assert_eq!(stop, "end_turn");
    assert_eq!(
        sink.updates,
        vec![
            Update::Message {
                text: "hello ".to_string()
            },
            Update::Message {
                text: "world".to_string()
            },
            Update::Thought {
                text: "thinking".to_string()
            },
            Update::ToolCall {
                id: "call_1".to_string(),
                title: Some("List files".to_string()),
                kind: Some("execute".to_string()),
                status: Some("pending".to_string()),
            },
            Update::ToolCall {
                id: "call_1".to_string(),
                title: None,
                kind: None,
                status: Some("completed".to_string()),
            },
            Update::Other {
                kind: "future_kind".to_string()
            },
        ]
    );
}

#[test]
fn permission_request_gets_one_decision() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record {
        decide: Some(Decision::Select("reject".to_string())),
        ..Record::default()
    };
    let stop = prompt(&peer.agent, &session_id, "permission", &mut sink).expect("permission turn");
    assert_eq!(stop, "end_turn");
    assert_eq!(sink.permissions.len(), 1);
    let request = &sink.permissions[0];
    assert_eq!(request.tool_call_id, "call_2");
    assert_eq!(request.title, "Run tests");
    assert_eq!(
        request.options,
        vec![
            PermissionOption {
                id: "allow".to_string(),
                name: "Allow".to_string(),
                kind: "allow_once".to_string(),
            },
            PermissionOption {
                id: "reject".to_string(),
                name: "Reject".to_string(),
                kind: "reject_once".to_string(),
            },
        ]
    );
    let written = fs::read_to_string(peer.home().join("permission.txt")).expect("permission.txt");
    assert_eq!(written, "selected:reject\n");
}

#[test]
fn permission_defaults_to_cancel() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop = prompt(&peer.agent, &session_id, "permission", &mut sink).expect("permission turn");
    assert_eq!(stop, "cancelled");
    let written = fs::read_to_string(peer.home().join("permission.txt")).expect("permission.txt");
    assert_eq!(written, "cancelled:\n");
}

#[test]
fn unsupported_agent_request_is_refused() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop =
        prompt(&peer.agent, &session_id, "unsupported", &mut sink).expect("unsupported turn");
    assert_eq!(stop, "end_turn");
    let raw = fs::read_to_string(peer.home().join("unsupported.txt")).expect("unsupported.txt");
    let answer: serde_json::Value = serde_json::from_str(&raw).expect("the answer is JSON");
    assert_eq!(answer["id"], "fs-1");
    assert_eq!(answer["error"]["code"], -32601);
}

#[test]
fn worker_stderr_does_not_block_the_turn() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop =
        prompt(&peer.agent, &session_id, "echo-stderr flood", &mut sink).expect("flood turn");
    assert_eq!(stop, "end_turn");
    let diagnostics = peer.agent.diagnostics();
    assert_eq!(diagnostics.len(), 4096);
    assert!(diagnostics.iter().all(|byte| *byte == b'S'));
}

#[test]
fn worker_error_is_typed() {
    let peer = Peer::start(false);
    peer.agent
        .initialize(LIMIT, &|| false)
        .expect("initialize without a token");
    let cwd = peer.home().to_path_buf();
    match peer.agent.new_session(&cwd, LIMIT, &|| false) {
        Err(AcpError::Rpc { code, .. }) => assert_eq!(code, -32000),
        other => panic!("expected Rpc, got {other:?}"),
    }
}

#[test]
fn turn_deadline_and_worker_exit_are_typed() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let timed_out = peer.agent.prompt(
        &session_id,
        "slow 5000",
        &mut sink,
        Duration::from_millis(300),
        &|| false,
    );
    assert!(
        matches!(timed_out, Err(AcpError::Timeout)),
        "expected Timeout, got {timed_out:?}"
    );

    let fresh = Peer::start(true);
    let fresh_id = fresh.session();
    let closed = prompt(&fresh.agent, &fresh_id, "exit 3", &mut sink);
    assert!(
        matches!(closed, Err(AcpError::Closed)),
        "expected Closed, got {closed:?}"
    );
}

#[test]
fn dropping_the_agent_closes_the_worker_input() {
    let home = tempfile::tempdir().expect("peer home tempdir");
    let mut command = Command::new(env!("CARGO_BIN_EXE_acp_peer"));
    command
        .env_clear()
        .env("ACP_PEER_TOKEN", "t")
        .env("ACP_PEER_HOME", home.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn acp_peer");
    let agent = Agent::from_child(&mut child, session::observe::discard_transfers())
        .expect("agent over the peer pipes");
    assert_eq!(agent.initialize(LIMIT, &|| false).expect("initialize"), 1);
    drop(agent);
    let deadline = Instant::now() + Duration::from_secs(5);
    let exited = loop {
        match child.try_wait().expect("wait probe") {
            Some(status) => break Some(status),
            None if Instant::now() >= deadline => break None,
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    };
    let status = exited.expect("the peer exited after the agent dropped");
    assert!(status.success(), "the peer exited with {status}");
}

#[test]
fn a_blocked_write_ends_at_the_deadline() {
    let peer = Peer::start(true);
    assert_eq!(
        peer.agent.initialize(LIMIT, &|| false).expect("initialize"),
        1
    );
    let cwd = peer.home().to_path_buf();
    let session_id = peer
        .agent
        .new_session(&cwd, LIMIT, &|| false)
        .expect("session/new");

    let slow = {
        let agent = Arc::clone(&peer.agent);
        let session_id = session_id.clone();
        std::thread::spawn(move || {
            let mut sink = Record::default();
            agent.prompt(
                &session_id,
                "slow 600000",
                &mut sink,
                Duration::from_millis(300),
                &|| false,
            )
        })
    };
    let hung = slow.join().expect("slow turn thread");
    assert!(
        matches!(hung, Err(AcpError::Timeout)),
        "expected Timeout, got {hung:?}"
    );

    let flood = {
        let agent = Arc::clone(&peer.agent);
        let session_id = session_id.clone();
        std::thread::spawn(move || {
            let prompt = format!("junk {}", "x".repeat(256 * 1024));
            let mut sink = Record::default();
            let started = Instant::now();
            let result = agent.prompt(
                &session_id,
                &prompt,
                &mut sink,
                Duration::from_secs(5),
                &|| false,
            );
            (started.elapsed(), result)
        })
    };
    let (elapsed, flooded) = flood.join().expect("flood turn thread");
    assert!(
        matches!(flooded, Err(AcpError::Timeout)),
        "expected Timeout, got {flooded:?}"
    );
    assert!(
        elapsed < Duration::from_secs(8),
        "the blocked write took {elapsed:?}"
    );
}

#[test]
fn from_child_requires_piped_stdio_before_taking_any_pipe() {
    let mut command = Command::new(env!("CARGO_BIN_EXE_acp_peer"));
    command
        .env_clear()
        .env("ACP_PEER_TOKEN", "t")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn acp_peer");
    let error = match Agent::from_child(&mut child, session::observe::discard_transfers()) {
        Err(error) => error,
        Ok(_) => panic!("a null stdin was accepted"),
    };
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "worker stdio must be piped");
    assert!(child.stdout.is_some(), "stdout stayed with the child");
    assert!(child.stderr.is_some(), "stderr stayed with the child");
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn unknown_session_is_refused_by_the_peer() {
    let peer = Peer::start(true);
    let _known = peer.session();
    let mut sink = Record::default();
    let refused = prompt(&peer.agent, "peer-0-1", "echo", &mut sink);
    match refused {
        Err(AcpError::Rpc { code, message }) => {
            assert_eq!(code, -32000);
            assert_eq!(message, "Unknown session");
        }
        other => panic!("expected Rpc, got {other:?}"),
    }
}

#[test]
fn oversize_worker_line_reports_its_cause() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let overflow = prompt(&peer.agent, &session_id, "oversize", &mut sink);
    match overflow {
        Err(AcpError::Protocol { reason }) => assert_eq!(reason, "a line exceeds 1 MiB"),
        other => panic!("expected Protocol, got {other:?}"),
    }
}

#[test]
fn late_notifications_are_dropped_before_the_next_turn() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let timed_out = peer.agent.prompt(
        &session_id,
        "late 400",
        &mut sink,
        Duration::from_millis(200),
        &|| false,
    );
    assert!(
        matches!(timed_out, Err(AcpError::Timeout)),
        "expected Timeout, got {timed_out:?}"
    );
    std::thread::sleep(Duration::from_millis(700));
    let mut fresh = Record::default();
    let stop = prompt(&peer.agent, &session_id, "echo", &mut fresh).expect("echo turn");
    assert_eq!(stop, "end_turn");
    assert!(
        fresh.updates.is_empty(),
        "stale updates reached the sink: {:?}",
        fresh.updates
    );
}

#[test]
fn unwritable_permission_reply_fails_the_turn() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let failed = peer.agent.prompt(
        &session_id,
        "permission-closed",
        &mut sink,
        Duration::from_secs(1),
        &|| false,
    );
    match failed {
        Err(AcpError::Io { source }) => assert_eq!(source.kind(), ErrorKind::BrokenPipe),
        other => panic!("expected Io, got {other:?}"),
    }
}

struct BlockingSink {
    asked: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl TurnSink for BlockingSink {
    fn permission(
        &mut self,
        _request: session::acp::Permission,
        _cancelled: &dyn Fn() -> bool,
    ) -> Decision {
        // The blocked callback pins the first call inside `serve`, which
        // proves it still holds the receive queue.
        let _ = self.asked.send(());
        let _ = self.release.recv();
        Decision::Cancel
    }
}

#[test]
fn a_second_call_times_out_while_the_first_holds_the_worker() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let (asked, asked_recv) = std::sync::mpsc::channel();
    let (release, release_recv) = std::sync::mpsc::channel();
    let turn = {
        let agent = Arc::clone(&peer.agent);
        let session_id = session_id.clone();
        std::thread::spawn(move || {
            let mut sink = BlockingSink {
                asked,
                release: release_recv,
            };
            agent.prompt(
                &session_id,
                "permission-closed",
                &mut sink,
                Duration::from_secs(20),
                &|| false,
            )
        })
    };
    asked_recv
        .recv_timeout(Duration::from_secs(5))
        .expect("the first turn reached the permission request");
    let second = peer.agent.initialize(Duration::from_millis(200), &|| false);
    assert!(
        matches!(second, Err(AcpError::Timeout)),
        "expected Timeout, got {second:?}"
    );
    assert!(
        !turn.is_finished(),
        "the first turn ended before the second timed out"
    );
    release.send(()).expect("release the first turn");
    let finished = turn.join().expect("turn thread");
    assert!(
        matches!(
            &finished,
            Err(AcpError::Io { source }) if source.kind() == ErrorKind::BrokenPipe
        ),
        "expected BrokenPipe, got {finished:?}"
    );
}

struct CancelledSink {
    seen: std::sync::mpsc::Sender<()>,
}

impl TurnSink for CancelledSink {
    fn permission(
        &mut self,
        _request: session::acp::Permission,
        cancelled: &dyn Fn() -> bool,
    ) -> Decision {
        let _ = self.seen.send(());
        while !cancelled() {
            std::thread::sleep(Duration::from_millis(2));
        }
        Decision::Cancel
    }
}

#[test]
fn permission_wait_stops_once_cancelled() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let (seen, seen_recv) = std::sync::mpsc::channel();
    let flag = Arc::new(AtomicBool::new(false));
    let turn = {
        let agent = Arc::clone(&peer.agent);
        let session_id = session_id.clone();
        let flag = Arc::clone(&flag);
        std::thread::spawn(move || {
            let mut sink = CancelledSink { seen };
            agent.prompt(&session_id, "permission", &mut sink, LIMIT, &|| {
                flag.load(Ordering::Acquire)
            })
        })
    };
    seen_recv
        .recv_timeout(Duration::from_secs(5))
        .expect("the permission request reached the sink");
    flag.store(true, Ordering::Release);
    let closed = turn.join().expect("turn thread");
    assert!(
        matches!(closed, Err(AcpError::Closed)),
        "expected Closed, got {closed:?}"
    );
    let mut written = String::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while written != "cancelled:\n" && Instant::now() < deadline {
        written = fs::read_to_string(peer.home().join("permission.txt")).unwrap_or_default();
        if written != "cancelled:\n" {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(written, "cancelled:\n");
}

#[test]
fn user_chunks_are_not_answer_text() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop = prompt(&peer.agent, &session_id, "reply hi", &mut sink).expect("reply turn");
    assert_eq!(stop, "end_turn");
    assert_eq!(
        sink.updates,
        vec![
            Update::Other {
                kind: "user_message_chunk".to_string(),
            },
            Update::Message {
                text: "hi".to_string(),
            },
        ]
    );
}

fn transfer_recorder() -> (
    session::observe::TransferSink,
    Arc<std::sync::Mutex<Vec<session::observe::Transfer>>>,
) {
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = {
        let log = Arc::clone(&log);
        Arc::new(move |transfer: session::observe::Transfer| log.lock().unwrap().push(transfer))
            as session::observe::TransferSink
    };
    (sink, log)
}

fn wire_totals(text: &str) -> (u64, u64, u64, u64) {
    let mut totals = (0u64, 0u64, 0u64, 0u64);
    for line in text.lines() {
        let mut words = line.split_whitespace();
        let parsed = (words.next(), words.next(), words.next(), words.next());
        let (Some(direction), Some(bytes), Some(frames), None) = parsed else {
            panic!("malformed wire log line {line:?}");
        };
        let (Ok(bytes), Ok(frames)) = (bytes.parse::<u64>(), frames.parse::<u64>()) else {
            panic!("malformed wire log line {line:?}");
        };
        match direction {
            "in" => {
                totals.0 += bytes;
                totals.1 += frames;
            }
            "out" => {
                totals.2 += bytes;
                totals.3 += frames;
            }
            other => panic!("unknown wire direction {other:?}"),
        }
    }
    totals
}

fn transfer_totals(
    entries: &[session::observe::Transfer],
    direction: session::observe::Direction,
) -> (u64, u64) {
    entries
        .iter()
        .filter(|transfer| transfer.direction == direction)
        .fold((0u64, 0u64), |(bytes, frames), transfer| {
            (bytes + transfer.bytes, frames + transfer.frames)
        })
}

#[test]
fn transfers_match_the_peer_wire_log() {
    let (transfers, log) = transfer_recorder();
    let peer = Peer::start_with_transfers(true, transfers);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "notify", &mut sink).expect("notify turn");
    prompt(&peer.agent, &session_id, "split", &mut sink).expect("split turn");
    prompt(&peer.agent, &session_id, "reply x", &mut sink).expect("reply turn");
    let wire = fs::read_to_string(peer.home().join("wire.log")).expect("wire log");
    let (in_bytes, in_frames, out_bytes, out_frames) = wire_totals(&wire);
    let entries = log.lock().unwrap().clone();
    let (agent_in_bytes, agent_in_frames) =
        transfer_totals(&entries, session::observe::Direction::In);
    let (agent_out_bytes, agent_out_frames) =
        transfer_totals(&entries, session::observe::Direction::Out);
    assert_eq!(
        agent_in_bytes, out_bytes,
        "in bytes must match the wire out bytes"
    );
    assert_eq!(
        agent_in_frames, out_frames,
        "in frames must match the wire out frames"
    );
    assert_eq!(
        agent_out_bytes, in_bytes,
        "out bytes must match the wire in bytes"
    );
    assert_eq!(
        agent_out_frames, in_frames,
        "out frames must match the wire in frames"
    );
    assert!(
        entries.iter().all(|transfer| transfer.retries == 0),
        "an uncontended wire recorded retries: {entries:?}"
    );
}

#[test]
fn split_frames_count_once_and_partial_frames_count_bytes_only() {
    let (transfers, log) = transfer_recorder();
    let peer = Peer::start_with_transfers(true, transfers);
    let session_id = peer.session();
    let seen_split = Arc::new(std::sync::Mutex::new(None));
    let mut sink = SplitProbe {
        log: Arc::clone(&log),
        seen: Arc::clone(&seen_split),
    };
    let baseline = log.lock().unwrap().len();
    prompt(&peer.agent, &session_id, "split", &mut sink).expect("split turn");
    let seen = seen_split
        .lock()
        .unwrap()
        .clone()
        .expect("the split text reached the sink");
    let at_split: Vec<_> = seen[baseline..]
        .iter()
        .filter(|transfer| transfer.direction == session::observe::Direction::In)
        .collect();
    assert_eq!(
        at_split.len(),
        1,
        "the three split pieces must travel as one transfer: {at_split:?}"
    );
    assert_eq!(at_split[0].frames, 1, "a complete line is one frame");

    let baseline = log.lock().unwrap().len();
    let overflow = prompt(&peer.agent, &session_id, "oversize", &mut sink);
    match overflow {
        Err(AcpError::Protocol { reason }) => assert_eq!(reason, "a line exceeds 1 MiB"),
        other => panic!("expected Protocol, got {other:?}"),
    }
    let entries = log.lock().unwrap()[baseline..].to_vec();
    let (bytes, frames) = transfer_totals(&entries, session::observe::Direction::In);
    assert_eq!(
        frames, 0,
        "an unterminated payload carries no frame: {entries:?}"
    );
    assert!(
        (1048576 - 8191..=1048576).contains(&bytes),
        "overflow bytes {bytes} outside the partial line window"
    );
}

struct SplitProbe {
    log: Arc<std::sync::Mutex<Vec<session::observe::Transfer>>>,
    seen: Arc<std::sync::Mutex<Option<Vec<session::observe::Transfer>>>>,
}

impl TurnSink for SplitProbe {
    fn update(&mut self, update: Update) {
        if let Update::Message { text } = &update
            && text == "split"
        {
            *self.seen.lock().unwrap() = Some(self.log.lock().unwrap().clone());
        }
    }
}

/// Starts a token-bearing peer that advertises the given configuration:
/// `pairs` carry the fixture's `ACP_PEER_*` advertising values.
fn start_with_pairs(pairs: &[(&str, &str)]) -> Peer {
    let home = tempfile::tempdir().expect("peer home tempdir");
    let mut command = Command::new(env!("CARGO_BIN_EXE_acp_peer"));
    command
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.env("ACP_PEER_TOKEN", "t");
    command.env("ACP_PEER_HOME", home.path());
    command.env("ACP_PEER_WIRE", home.path().join("wire.log"));
    for (name, value) in pairs {
        command.env(name, value);
    }
    let mut child = command.spawn().expect("spawn acp_peer");
    let agent = Arc::new(
        Agent::from_child(&mut child, session::observe::discard_transfers())
            .expect("agent over the peer pipes"),
    );
    Peer { home, child, agent }
}

fn open_with_role(peer: &Peer, role: &str) -> Result<String, AcpError> {
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let cwd = peer.home().to_path_buf();
    peer.agent
        .new_session_with_role(&cwd, Some(role), LIMIT, &|| false)
        .map(|(id, _)| id)
}

fn refusal_reason(peer: &Peer, role: &str) -> &'static str {
    match open_with_role(peer, role) {
        Err(AcpError::Protocol { reason }) => reason,
        other => panic!("expected a Protocol refusal, got {other:?}"),
    }
}

fn ends_turn(peer: &Peer, session: &str) -> bool {
    let sink = &mut Record::default();
    matches!(prompt(&peer.agent, session, "notify", sink), Ok(stop) if stop == "end_turn")
}

#[test]
fn an_advertised_role_value_is_selected_before_prompting() {
    let peer = start_with_pairs(&[("ACP_PEER_ROLES", "z-architect,standard")]);
    let session = open_with_role(&peer, "z-architect").expect("the advertised role is selected");
    assert!(session.starts_with("peer-"));
    assert!(ends_turn(&peer, &session), "the confirmed role still turns");
    assert_eq!(
        fs::read_to_string(peer.home().join("prompts.log")).expect("the prompt log"),
        format!("{session} 1\n"),
        "the prompt follows the confirmed selection"
    );
}

#[test]
fn an_advertised_meta_model_name_is_selected_before_prompting() {
    let peer = start_with_pairs(&[("ACP_PEER_META_MODELS", "architect=opaque,fast=mini")]);
    let session = open_with_role(&peer, "architect").expect("the meta model is selected");
    assert!(
        ends_turn(&peer, &session),
        "the meta model selection still turns"
    );
    assert_eq!(
        fs::read_to_string(peer.home().join("prompts.log")).expect("the prompt log"),
        format!("{session} 1\n")
    );
}

#[test]
fn a_flat_model_name_selects_its_advertised_value_before_prompting() {
    let peer = start_with_pairs(&[("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3.8-flash")]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, startup) = peer
        .agent
        .new_session_with_role(peer.home(), Some("Gemini 3.8 Flash"), LIMIT, &|| false)
        .expect("the flat model is selected");
    assert_eq!(
        startup.model.as_ref().map(|option| option.name.as_deref()),
        Some(Some("Gemini 3.8 Flash"))
    );
    assert_eq!(
        startup.model.as_ref().map(|option| option.value.as_str()),
        Some("gemini-3.8-flash")
    );
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "model gemini-3.8-flash\n",
        "the selection applies the exact advertised flat value under the model config id"
    );
    assert!(
        ends_turn(&peer, &session),
        "the flat model selection still turns"
    );
    assert_eq!(
        fs::read_to_string(peer.home().join("prompts.log")).expect("the prompt log"),
        format!("{session} 1\n"),
        "the prompt follows the confirmed flat selection"
    );
}

#[test]
fn a_confirmed_model_selection_reports_only_the_model_config() {
    let meta = start_with_pairs(&[("ACP_PEER_META_MODELS", "architect=opaque,fast=mini")]);
    meta.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (_, startup) = meta
        .agent
        .new_session_with_role(meta.home(), Some("fast"), LIMIT, &|| false)
        .expect("the meta model is selected");
    assert_eq!(
        startup.model.as_ref().map(|option| option.name.as_deref()),
        Some(Some("fast"))
    );

    let roles = start_with_pairs(&[("ACP_PEER_ROLES", "z-architect,standard")]);
    roles
        .agent
        .initialize(LIMIT, &|| false)
        .expect("initialize");
    let (_, startup) = roles
        .agent
        .new_session_with_role(roles.home(), Some("z-architect"), LIMIT, &|| false)
        .expect("the role is selected");
    assert_eq!(startup.model, None);
    assert_eq!(
        startup.role.as_ref().map(|option| option.value.as_str()),
        Some("z-architect")
    );
}

#[test]
fn an_unavailable_role_is_refused_without_selection() {
    let peer = start_with_pairs(&[]);
    assert_eq!(
        refusal_reason(&peer, "z-architect"),
        "requested role unavailable"
    );
}

#[test]
fn an_advertised_mode_control_is_never_selected_as_a_role() {
    let peer = start_with_pairs(&[("ACP_PEER_MODES", "z-architect=agent-full-access")]);
    assert_eq!(
        refusal_reason(&peer, "z-architect"),
        "requested role unavailable"
    );
    assert!(
        !peer.home().join("config.log").exists(),
        "a refused mode selection sends no config selection"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "a refused mode selection prompts nothing"
    );
}

#[test]
fn an_advertised_permission_control_is_never_selected_as_a_role() {
    let peer = start_with_pairs(&[("ACP_PEER_PERMISSIONS", "z-architect=full-access")]);
    assert_eq!(
        refusal_reason(&peer, "z-architect"),
        "requested role unavailable"
    );
    assert!(
        !peer.home().join("config.log").exists(),
        "a refused permission selection sends no config selection"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "a refused permission selection prompts nothing"
    );
}

#[test]
fn an_unconfirmed_role_value_is_refused_for_both_configs() {
    let role_peer = start_with_pairs(&[
        ("ACP_PEER_ROLES", "z-architect"),
        ("ACP_PEER_UNCONFIRMED", "1"),
    ]);
    assert_eq!(
        refusal_reason(&role_peer, "z-architect"),
        "requested role was not confirmed"
    );
    let model_peer = start_with_pairs(&[
        ("ACP_PEER_META_MODELS", "architect=opaque"),
        ("ACP_PEER_UNCONFIRMED", "1"),
    ]);
    assert_eq!(
        refusal_reason(&model_peer, "architect"),
        "requested role was not confirmed"
    );
    let flat_peer = start_with_pairs(&[
        ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3.8-flash"),
        ("ACP_PEER_UNCONFIRMED", "1"),
    ]);
    assert_eq!(
        refusal_reason(&flat_peer, "Gemini 3.8 Flash"),
        "requested role was not confirmed"
    );
    for peer in [&role_peer, &model_peer, &flat_peer] {
        assert!(
            !peer.home().join("prompts.log").exists(),
            "a refused selection prompts nothing"
        );
    }
}

#[test]
fn an_empty_advertised_value_never_qualifies() {
    let peer = start_with_pairs(&[("ACP_PEER_META_MODELS", "broken=")]);
    assert_eq!(
        refusal_reason(&peer, "broken"),
        "requested role unavailable"
    );
}

#[test]
fn a_grouped_role_value_selects_and_publishes_the_leaf() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_CONTROLS",
        r#"[{"id": "role", "options": [
            {"name": "Modes", "options": [
                {"value": "z-architect", "name": "Architect"},
                {"value": "standard", "name": "Standard"}
            ]}
        ]}]"#,
    )]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, startup) = peer
        .agent
        .new_session_with_role(peer.home(), Some("z-architect"), LIMIT, &|| false)
        .expect("the grouped role value is selected");
    let role = startup
        .role
        .as_ref()
        .expect("the grouped leaf publishes the role");
    assert_eq!(role.control_id, "role");
    assert_eq!(role.value, "z-architect");
    assert_eq!(role.name.as_deref(), Some("Architect"));
    assert_eq!(startup.model, None);
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "role z-architect\n"
    );
    assert!(
        ends_turn(&peer, &session),
        "the confirmed grouped role still turns"
    );
}

#[test]
fn an_ambiguous_grouped_role_value_still_selects_without_provenance() {
    let peer = start_with_pairs(&[
        (
            "ACP_PEER_CONTROLS",
            r#"[{"id": "role", "options": [
            {"name": "Modes", "options": [
                {"value": "z-architect", "name": "First"},
                {"value": "z-architect", "name": "Second"}
            ]}
        ]}]"#,
        ),
        ("ACP_PEER_OMIT_OPTIONS", "1"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, startup) = peer
        .agent
        .new_session_with_role(peer.home(), Some("z-architect"), LIMIT, &|| false)
        .expect("the ambiguous tier still selects and confirms");
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "role z-architect\n",
        "the first leaf of the ambiguous tier is selected"
    );
    assert_eq!(
        startup.role, None,
        "an ambiguous raw match publishes no fallback provenance"
    );
    assert!(
        ends_turn(&peer, &session),
        "the confirmed ambiguous selection still turns"
    );
}

#[test]
fn an_ambiguous_final_options_list_still_publishes_nothing() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_CONTROLS",
        r#"[{"id": "role", "options": [
            {"name": "Modes", "options": [
                {"value": "z-architect", "name": "First"},
                {"value": "z-architect", "name": "Second"}
            ]}
        ]}]"#,
    )]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (_, startup) = peer
        .agent
        .new_session_with_role(peer.home(), Some("z-architect"), LIMIT, &|| false)
        .expect("the ambiguous tier still selects and confirms");
    assert_eq!(
        startup.role, None,
        "an ambiguous final options list cannot prove the label"
    );
}

#[test]
fn plain_sessions_still_open_without_a_role() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3.8-flash"),
        ("ACP_PEER_MODES", "z-architect=agent-full-access"),
        ("ACP_PEER_PERMISSIONS", "z-architect=full-access"),
    ]);
    let session = peer.session();
    assert!(session.starts_with("peer-"));
    assert!(
        !peer.home().join("config.log").exists(),
        "a role-free spawn changes no source configuration"
    );
    assert!(ends_turn(&peer, &session), "a role-free spawn still turns");
    assert_eq!(
        fs::read_to_string(peer.home().join("prompts.log")).expect("the prompt log"),
        format!("{session} 1\n")
    );
}

#[test]
fn a_launch_default_resolves_without_any_selection() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash"),
        ("ACP_PEER_DEFAULTS", "model=gemini-3-8-flash"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, startup) = peer
        .agent
        .new_session_with_role(peer.home(), None, LIMIT, &|| false)
        .expect("the launch default resolves");
    assert_eq!(
        startup.model.as_ref().map(|option| option.name.as_deref()),
        Some(Some("Gemini 3.8 Flash"))
    );
    assert_eq!(
        startup.model.as_ref().map(|option| option.value.as_str()),
        Some("gemini-3-8-flash")
    );
    assert_eq!(
        startup.role.as_ref().map(|option| option.value.as_str()),
        None,
        "no other slot resolves without a selection"
    );
    assert!(
        !peer.home().join("config.log").exists(),
        "a launch default sends no config selection"
    );
    assert!(ends_turn(&peer, &session));
}

#[test]
fn a_default_needs_one_unique_advertised_option() {
    let peer = start_with_pairs(&[
        (
            "ACP_PEER_CONTROLS",
            r#"[{"id": "model", "options": null},
                {"id": "effort", "options": [
                    {"name": "A", "value": "x"},
                    {"name": "B", "value": "x"}
                ]}]"#,
        ),
        ("ACP_PEER_DEFAULTS", "model=opaque,effort=x"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (_, startup) = peer
        .agent
        .new_session_with_role(peer.home(), None, LIMIT, &|| false)
        .expect("the session opens");
    assert_eq!(
        startup.model, None,
        "a default without advertised options stays unresolved"
    );
    assert_eq!(
        startup.effort, None,
        "a default matching two advertised options stays unresolved"
    );
}

#[test]
fn an_option_less_confirmation_falls_back_to_the_applied_selection() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash"),
        ("ACP_PEER_OMIT_OPTIONS", "1"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, startup) = peer
        .agent
        .new_session_with_role(peer.home(), Some("Gemini 3.8 Flash"), LIMIT, &|| false)
        .expect("the option-less reply still confirms");
    let model = startup
        .model
        .as_ref()
        .expect("the applied selection travels without options");
    assert_eq!(model.control_id, "model");
    assert_eq!(model.value, "gemini-3-8-flash");
    assert_eq!(model.name.as_deref(), Some("Gemini 3.8 Flash"));
    assert_eq!(startup.role, None);
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "model gemini-3-8-flash\n"
    );
    assert!(ends_turn(&peer, &session), "the confirmed selection turns");
}

#[test]
fn an_option_less_stale_value_still_refuses() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash"),
        ("ACP_PEER_OMIT_OPTIONS", "1"),
        ("ACP_PEER_UNCONFIRMED", "1"),
    ]);
    assert_eq!(
        refusal_reason(&peer, "Gemini 3.8 Flash"),
        "requested role was not confirmed",
        "a stale option-less value cannot fall back"
    );
}

const MODE_AND_EFFORT_CONTROLS: &str = r#"[
    {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
    {"id": "reasoning_effort", "options": [{"name": "High", "value": "high"}]}
]"#;

fn mode_and_effort_bundle() -> Vec<Selection> {
    vec![
        Selection {
            id: "mode".to_owned(),
            pick: Pick::Name("Read-only".to_owned()),
        },
        Selection {
            id: "reasoning_effort".to_owned(),
            pick: Pick::Name("High".to_owned()),
        },
    ]
}

fn open_bundle(peer: &Peer, bundle: &[Selection]) -> Result<(String, StartupIdentity), AcpError> {
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    peer.agent
        .new_session_with_bundle(peer.home(), bundle, None, LIMIT, &|| false)
}

#[test]
fn a_bundle_applies_in_order_and_each_answer_reports_it() {
    let peer = start_with_pairs(&[("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS)]);
    let (session, startup) =
        open_bundle(&peer, &mode_and_effort_bundle()).expect("the advertised bundle is applied");
    assert_eq!(startup.model, None, "a mode bundle publishes no model");
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "mode read-only\nreasoning_effort high\n",
        "the bundle applies in the configured order"
    );
    let mut sink = Record::default();
    let stop = prompt(&peer.agent, &session, "notify", &mut sink).expect("notify turn");
    assert_eq!(stop, "end_turn");
    assert_eq!(
        sink.updates,
        vec![
            Update::Message {
                text: "hello ".to_string()
            },
            Update::Message {
                text: "world".to_string()
            },
            Update::Thought {
                text: "thinking".to_string()
            },
            Update::ToolCall {
                id: "call_1".to_string(),
                title: Some("List files".to_string()),
                kind: Some("execute".to_string()),
                status: Some("pending".to_string()),
            },
            Update::ToolCall {
                id: "call_1".to_string(),
                title: None,
                kind: None,
                status: Some("completed".to_string()),
            },
            Update::Other {
                kind: "future_kind".to_string()
            },
            Update::Message {
                text: "config:mode=read-only;config:reasoning_effort=high;".to_string()
            },
        ],
        "the answer reports the applied selections in order before the reply"
    );
}

#[test]
fn a_bundle_reports_applied_slots_and_the_untouched_default_from_the_final_reply() {
    let peer = start_with_pairs(&[
        (
            "ACP_PEER_CONTROLS",
            r#"[
    {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
    {"id": "reasoning_effort", "options": [{"name": "High", "value": "high"}]},
    {"id": "model", "options": [
        {"name": "Gemini 3.8 Flash", "value": "gemini-3-8-flash"},
        {"name": "Other", "value": "other"}
    ]}
]"#,
        ),
        ("ACP_PEER_DEFAULTS", "model=gemini-3-8-flash"),
    ]);
    let (session, startup) =
        open_bundle(&peer, &mode_and_effort_bundle()).expect("the bundle applies");
    let mode = startup
        .mode
        .as_ref()
        .expect("the applied mode stays active");
    assert_eq!(mode.control_id, "mode");
    assert_eq!(mode.value, "read-only");
    let effort = startup
        .effort
        .as_ref()
        .expect("the applied effort stays active");
    assert_eq!(effort.control_id, "reasoning_effort");
    assert_eq!(effort.value, "high");
    let model = startup
        .model
        .as_ref()
        .expect("the untouched default resolves from the final reply");
    assert_eq!(model.control_id, "model");
    assert_eq!(model.value, "gemini-3-8-flash");
    assert_eq!(model.name.as_deref(), Some("Gemini 3.8 Flash"));
    assert_eq!(startup.role, None);
    assert!(
        ends_turn(&peer, &session),
        "the confirmed bundle still turns"
    );
}

#[test]
fn a_later_selection_matches_the_fresh_control_state() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
        (
            "ACP_PEER_ROTATED_CONTROLS",
            r#"[{"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
                {"id": "reasoning_effort", "options": [{"name": "High", "value": "high-rotated"}]}]"#,
        ),
    ]);
    let (session, _) = open_bundle(&peer, &mode_and_effort_bundle())
        .expect("the rotated state confirms the bundle");
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "mode read-only\nreasoning_effort high-rotated\n",
        "the second selection matches the first apply reply, not the launch list"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "opening a bundle sends no prompt"
    );
    let _ = session;
}

#[test]
fn a_later_apply_invalidates_an_earlier_selection() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
        ("ACP_PEER_INVALIDATES_EARLIER", "1"),
    ]);
    let refused = open_bundle(&peer, &mode_and_effort_bundle());
    match refused {
        Err(AcpError::Protocol { reason }) => {
            assert_eq!(reason, "requested selection was not confirmed");
        }
        other => panic!("expected an unconfirmed bundle, got {other:?}"),
    }
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "mode read-only\nreasoning_effort high\n",
        "both selections applied before the confirmation refused"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "an invalidated bundle prompts nothing"
    );
}

#[test]
fn a_grouped_catalog_pick_selects_and_publishes_its_leaf() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_CONTROLS",
        r#"[{"id": "model", "options": [
            {"group": "@meta", "options": [
                {"name": "architect", "value": "opaque"},
                {"name": "fast", "value": "mini"}
            ]}
        ]}]"#,
    )]);
    let bundle = vec![Selection {
        id: "model".to_owned(),
        pick: Pick::Name("architect".to_owned()),
    }];
    let (session, startup) = open_bundle(&peer, &bundle).expect("the grouped catalog pick applies");
    let model = startup
        .model
        .as_ref()
        .expect("the grouped leaf publishes the model");
    assert_eq!(model.control_id, "model");
    assert_eq!(model.value, "opaque");
    assert_eq!(model.name.as_deref(), Some("architect"));
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "model opaque\n"
    );
    assert!(
        ends_turn(&peer, &session),
        "the confirmed grouped pick still turns"
    );
}

#[test]
fn a_catalog_name_matching_a_group_and_its_child_selects_the_child() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_CONTROLS",
        r#"[{"id": "model", "options": [
            {"name": "Gemini 3.8 Flash", "options": [
                {"name": "Gemini 3.8 Flash", "value": "gemini-3-8-flash"}
            ]}
        ]}]"#,
    )]);
    let bundle = vec![Selection {
        id: "model".to_owned(),
        pick: Pick::Name("Gemini 3.8 Flash".to_owned()),
    }];
    let (_, startup) =
        open_bundle(&peer, &bundle).expect("a group container is not a selectable option");
    assert_eq!(
        startup.model.as_ref().map(|option| option.value.as_str()),
        Some("gemini-3-8-flash")
    );
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "model gemini-3-8-flash\n"
    );
}

#[test]
fn an_ambiguous_catalog_pick_is_refused_without_selection() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_CONTROLS",
        r#"[{"id": "model", "options": [
            {"group": "@meta", "options": [{"name": "Same", "value": "one"}]},
            {"group": "other", "options": [{"name": "Same", "value": "two"}]}
        ]}]"#,
    )]);
    let bundle = vec![Selection {
        id: "model".to_owned(),
        pick: Pick::Name("Same".to_owned()),
    }];
    match open_bundle(&peer, &bundle) {
        Err(AcpError::Protocol { reason }) => {
            assert_eq!(reason, "the selection is ambiguous");
        }
        other => panic!("expected an ambiguous refusal, got {other:?}"),
    }
    assert!(
        !peer.home().join("config.log").exists(),
        "an ambiguous pick sends no config selection"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "an ambiguous pick prompts nothing"
    );
}

#[test]
fn a_duplicated_final_control_refuses_the_bundle() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
        (
            "ACP_PEER_ROTATED_CONTROLS",
            r#"[{"id": "mode", "currentValue": "read-only"},
                {"id": "mode", "options": [{"name": "Read-only", "value": "read-only"}]},
                {"id": "reasoning_effort", "options": [{"name": "High", "value": "high"}]}]"#,
        ),
    ]);
    let refused = open_bundle(&peer, &mode_and_effort_bundle());
    match refused {
        Err(AcpError::Protocol { reason }) => {
            assert_eq!(reason, "requested selection was not confirmed");
        }
        other => panic!("expected an unconfirmed bundle, got {other:?}"),
    }
    assert_eq!(
        fs::read_to_string(peer.home().join("config.log")).expect("the config log"),
        "mode read-only\nreasoning_effort high\n",
        "both selections applied before the confirmation refused"
    );
    assert!(
        !peer.home().join("prompts.log").exists(),
        "a duplicated final control prompts nothing"
    );
}

/// Starts a peer whose requests land in a transcript file inside its own
/// home; returns the peer and that transcript's path.
fn start_transcribing(pairs: &[(&str, &str)]) -> (Peer, std::path::PathBuf) {
    let home = tempfile::tempdir().expect("peer home tempdir");
    let transcript = home.path().join("transcript.jsonl");
    let mut command = Command::new(env!("CARGO_BIN_EXE_acp_peer"));
    command
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.env("ACP_PEER_TOKEN", "t");
    command.env("ACP_PEER_HOME", home.path());
    command.env("ACP_PEER_WIRE", home.path().join("wire.log"));
    command.env("ACP_PEER_TRANSCRIPT", &transcript);
    for (name, value) in pairs {
        command.env(name, value);
    }
    let mut child = command.spawn().expect("spawn acp_peer");
    let agent = Arc::new(
        Agent::from_child(&mut child, session::observe::discard_transfers())
            .expect("agent over the peer pipes"),
    );
    (Peer { home, child, agent }, transcript)
}

fn transcript_entries(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .expect("the transcript exists")
        .lines()
        .map(|line| serde_json::from_str(line).expect("transcript lines are JSON"))
        .collect()
}

fn transcribed(entries: &[Value], method: &str) -> Value {
    entries
        .iter()
        .find(|entry| entry["method"] == method)
        .unwrap_or_else(|| panic!("no transcribed {method} request"))
        .clone()
}

#[test]
fn initialize_requests_the_pinned_version() {
    let (peer, transcript) = start_transcribing(&[]);
    assert_eq!(
        peer.agent.initialize(LIMIT, &|| false).expect("initialize"),
        1
    );
    let entries = transcript_entries(&transcript);
    assert_eq!(entries.len(), 1, "initialize is the first request");
    assert_eq!(entries[0]["method"], "initialize");
    assert_eq!(entries[0]["params"]["protocolVersion"], 1);
    assert_eq!(entries[0]["params"]["clientInfo"]["name"], "acporter");
}

#[test]
fn capabilities_follow_the_worker() {
    let plain = Peer::start(true);
    assert!(!plain.agent.session_capability("systemPrompt"));
    plain
        .agent
        .initialize(LIMIT, &|| false)
        .expect("initialize");
    assert!(
        !plain.agent.session_capability("systemPrompt"),
        "an unadvertised capability stays absent"
    );

    let bare = start_with_pairs(&[("ACP_PEER_SYSTEM_PROMPT", "1")]);
    bare.agent.initialize(LIMIT, &|| false).expect("initialize");
    assert!(bare.agent.session_capability("systemPrompt"));
    assert!(!bare.agent.session_capability("routes"));

    let mode = start_with_pairs(&[("ACP_PEER_SYSTEM_PROMPT", "mode")]);
    mode.agent.initialize(LIMIT, &|| false).expect("initialize");
    assert!(mode.agent.session_capability("systemPrompt"));
}

#[test]
fn another_version_fails_before_session_new() {
    let (peer, transcript) = start_transcribing(&[("ACP_PEER_VERSION", "2")]);
    let failed = peer.agent.initialize(LIMIT, &|| false);
    match failed {
        Err(AcpError::ProtocolVersion {
            requested,
            returned,
        }) => {
            assert_eq!(requested, 1);
            assert_eq!(returned, "2");
        }
        other => panic!("expected a version mismatch, got {other:?}"),
    }
    let entries = transcript_entries(&transcript);
    assert_eq!(entries.len(), 1, "no session/new follows a version refusal");
    assert_eq!(entries[0]["method"], "initialize");
}

#[test]
fn an_initialize_rejection_reports_the_code() {
    let peer = start_with_pairs(&[("ACP_PEER_INITIALIZE_ERROR", "-32022")]);
    let refused = peer.agent.initialize(LIMIT, &|| false);
    match refused {
        Err(AcpError::Rpc { code, .. }) => assert_eq!(code, -32022),
        other => panic!("expected an Rpc rejection, got {other:?}"),
    }
}

#[test]
fn a_body_reaches_session_new_as_one_append_block() {
    const BODY: &str = "  first line\n\tsecond line é — keep whitespace  ";
    let (peer, transcript) = start_transcribing(&[
        ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ("ACP_PEER_ROLES", "standard"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let (session, _) = peer
        .agent
        .new_session_with_bundle(peer.home(), &[], Some(BODY), LIMIT, &|| false)
        .expect("the body-bearing session opens");
    assert!(session.starts_with("peer-"));
    let created = transcribed(&transcript_entries(&transcript), "session/new");
    assert_eq!(
        created["params"],
        serde_json::json!({
            "cwd": peer.home().to_string_lossy(),
            "mcpServers": [],
            "systemPrompt": {
                "mode": "append",
                "content": [{"type": "text", "text": BODY}],
            },
        }),
        "the body travels as one append text block, whitespace and multibyte preserved"
    );
}

#[test]
fn an_fx_worker_receives_the_body_as_one_text_block() {
    const BODY: &str = "  fx role body\n\tsecond line é — keep whitespace  ";
    let (peer, transcript) = start_transcribing(&[
        ("ACP_PEER_SYSTEM_PROMPT", "fx"),
        ("ACP_PEER_ROLES", "standard"),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    assert!(peer.agent.session_capability("systemPrompt"));
    let (session, _) = peer
        .agent
        .new_session_with_bundle(peer.home(), &[], Some(BODY), LIMIT, &|| false)
        .expect("the fx worker opens the body-bearing session");
    assert!(session.starts_with("peer-"));
    let created = transcribed(&transcript_entries(&transcript), "session/new");
    assert_eq!(
        created["params"],
        serde_json::json!({
            "cwd": peer.home().to_string_lossy(),
            "mcpServers": [],
            "systemPrompt": [{"type": "text", "text": BODY}],
        }),
        "fx reads the bare content array, whitespace and multibyte preserved"
    );
}

#[test]
fn no_body_keeps_todays_session_new_params() {
    let (peer, transcript) = start_transcribing(&[]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    peer.agent
        .new_session(peer.home(), LIMIT, &|| false)
        .expect("session/new");
    let created = transcribed(&transcript_entries(&transcript), "session/new");
    assert_eq!(
        created["params"],
        serde_json::json!({
            "cwd": peer.home().to_string_lossy(),
            "mcpServers": [],
        }),
    );
    assert!(created["params"].get("systemPrompt").is_none());
}

#[test]
fn a_rejected_body_reports_only_the_code() {
    const BODY: &str = "MARK_BODY_3f91 role text";
    const LITERAL: &str = "MARK_LITERAL_9a04";
    let peer = start_with_pairs(&[
        ("ACP_PEER_SYSTEM_PROMPT", "1"),
        ("ACP_PEER_SESSION_ERROR", "-32602"),
        ("ACP_PEER_LITERAL", LITERAL),
    ]);
    peer.agent.initialize(LIMIT, &|| false).expect("initialize");
    let refused = peer
        .agent
        .new_session_with_bundle(peer.home(), &[], Some(BODY), LIMIT, &|| false);
    match refused {
        Err(error @ AcpError::SessionRejected { code }) => {
            assert_eq!(code, -32602);
            let text = error.to_string();
            assert_eq!(text, "the worker rejected session creation: -32602");
            assert!(
                !text.contains(BODY) && !text.contains(LITERAL),
                "the error carries submitted text: {text}"
            );
        }
        other => panic!("expected a session rejection, got {other:?}"),
    }
    let diagnostics = String::from_utf8(peer.agent.diagnostics()).expect("diagnostics are utf-8");
    assert!(!diagnostics.contains(BODY));
    assert!(!diagnostics.contains(LITERAL));
}

#[test]
fn bundle_refusals_keep_their_errors() {
    let unconfirmed = start_with_pairs(&[
        ("ACP_PEER_CONTROLS", MODE_AND_EFFORT_CONTROLS),
        ("ACP_PEER_UNCONFIRMED", "1"),
    ]);
    unconfirmed
        .agent
        .initialize(LIMIT, &|| false)
        .expect("initialize");
    let refused = unconfirmed.agent.new_session_with_bundle(
        unconfirmed.home(),
        &mode_and_effort_bundle(),
        Some("body"),
        LIMIT,
        &|| false,
    );
    match refused {
        Err(AcpError::Protocol { reason }) => {
            assert_eq!(reason, "requested selection was not confirmed");
        }
        other => panic!("expected the bundle refusal, got {other:?}"),
    }

    let rejected = start_with_pairs(&[("ACP_PEER_SESSION_ERROR", "-32000")]);
    rejected
        .agent
        .initialize(LIMIT, &|| false)
        .expect("initialize");
    let refused =
        rejected
            .agent
            .new_session_with_bundle(rejected.home(), &[], None, LIMIT, &|| false);
    match refused {
        Err(AcpError::Rpc { code, .. }) => assert_eq!(code, -32000),
        other => panic!("expected a plain Rpc refusal, got {other:?}"),
    }
}

const ONE_USAGE_UPDATE: &str = r#"[{"sessionUpdate": "usage_update", "used": 120, "size": 4096, "cost": {"amount": 1.5, "currency": "USD"}}]"#;
const PLAIN_USAGE_UPDATE: &str = r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100}]"#;

#[test]
fn usage_updates_supply_context_and_cost() {
    let peer = start_with_pairs(&[("ACP_PEER_USAGE", ONE_USAGE_UPDATE)]);
    let session_id = peer.session();
    let mut sink = Record::default();
    let stop = prompt(&peer.agent, &session_id, "usage", &mut sink).expect("usage turn");
    assert_eq!(stop, "end_turn");
    let prompted = peer.agent.last_prompt();
    assert!(
        prompted.first_update.is_some(),
        "the message chunk marks the first update"
    );
    assert_eq!(
        prompted.usage,
        Some(TurnUsage {
            context_used: 120,
            context_size: 4096,
            cost: Some(Cost {
                amount: serde_json::Number::from_f64(1.5).expect("finite"),
                currency: "USD".into(),
            }),
        }),
    );
}

#[test]
fn cost_is_retained_per_session() {
    let peer = start_with_pairs(&[
        (
            "ACP_PEER_USAGE",
            r#"[{"sessionUpdate": "usage_update", "used": 10, "size": 100, "cost": {"amount": 2, "currency": "EUR"}}]"#,
        ),
        (
            "ACP_PEER_USAGE_LATER",
            r#"[{"sessionUpdate": "usage_update", "used": 20, "size": 200, "cost": null}]"#,
        ),
    ]);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "usage", &mut sink).expect("first turn");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 10,
            context_size: 100,
            cost: Some(Cost {
                amount: serde_json::Number::from(2),
                currency: "EUR".into(),
            }),
        }),
    );
    prompt(&peer.agent, &session_id, "usage", &mut sink).expect("second turn");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 20,
            context_size: 200,
            cost: Some(Cost {
                amount: serde_json::Number::from(2),
                currency: "EUR".into(),
            }),
        }),
        "a null cost keeps the session's last cost"
    );
}

#[test]
fn a_turn_without_usage_reports_none() {
    let peer = Peer::start(true);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "notify", &mut sink).expect("notify turn");
    let prompted = peer.agent.last_prompt();
    assert!(prompted.first_update.is_some());
    assert_eq!(prompted.usage, None);
}

#[test]
fn foreign_or_malformed_usage_is_ignored() {
    let malformed = serde_json::json!([
        {"sessionUpdate": "usage_update", "used": -1, "size": 100},
        {"sessionUpdate": "usage_update", "used": 10, "size": 1.5},
        {"sessionUpdate": "usage_update", "used": 10, "size": 1e30},
        {
            "sessionUpdate": "usage_update",
            "used": 10,
            "size": 100,
            "cost": {"amount": 1, "currency": "U".repeat(65)},
        },
        {
            "sessionUpdate": "usage_update",
            "used": 10,
            "size": 100,
            "cost": "USD",
        },
        {
            "sessionUpdate": "usage_update",
            "used": 10,
            "size": 100,
            "cost": {"amount": "1", "currency": "USD"},
        },
    ])
    .to_string();
    let peer = start_with_pairs(&[("ACP_PEER_USAGE", malformed.as_str())]);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "usage", &mut sink).expect("usage turn");
    let prompted = peer.agent.last_prompt();
    assert!(prompted.first_update.is_some());
    assert_eq!(prompted.usage, None, "every malformed update is ignored");

    let foreign = start_with_pairs(&[
        ("ACP_PEER_USAGE", PLAIN_USAGE_UPDATE),
        ("ACP_PEER_USAGE_SESSION", "foreign"),
    ]);
    let session_id = foreign.session();
    let mut sink = Record::default();
    prompt(&foreign.agent, &session_id, "usage", &mut sink).expect("usage turn");
    assert_eq!(
        foreign.agent.last_prompt().usage,
        None,
        "a foreign session never counts"
    );

    let missing = start_with_pairs(&[
        ("ACP_PEER_USAGE", PLAIN_USAGE_UPDATE),
        ("ACP_PEER_USAGE_SESSION", "missing"),
    ]);
    let session_id = missing.session();
    let mut sink = Record::default();
    prompt(&missing.agent, &session_id, "usage", &mut sink).expect("usage turn");
    assert_eq!(
        missing.agent.last_prompt().usage,
        None,
        "a missing session never counts"
    );
}

#[test]
fn pre_prompt_and_late_updates_do_not_count() {
    let pre = start_with_pairs(&[
        ("ACP_PEER_USAGE", PLAIN_USAGE_UPDATE),
        ("ACP_PEER_USAGE_WHEN", "pre"),
    ]);
    let session_id = pre.session();
    let mut sink = Record::default();
    prompt(&pre.agent, &session_id, "usage", &mut sink).expect("usage turn");
    let prompted = pre.agent.last_prompt();
    assert!(prompted.first_update.is_some());
    assert_eq!(prompted.usage, None, "a pre-prompt update never counts");

    let post = start_with_pairs(&[
        ("ACP_PEER_USAGE", PLAIN_USAGE_UPDATE),
        ("ACP_PEER_USAGE_WHEN", "post"),
    ]);
    let session_id = post.session();
    let mut sink = Record::default();
    prompt(&post.agent, &session_id, "usage", &mut sink).expect("usage turn");
    let prompted = post.agent.last_prompt();
    assert!(prompted.first_update.is_some());
    assert_eq!(prompted.usage, None, "a late update never counts");
}

#[test]
fn first_update_follows_message_thought_and_tool() {
    let peer = Peer::start(true);
    let session_id = peer.session();

    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "usage", &mut sink).expect("message turn");
    assert!(
        peer.agent.last_prompt().first_update.is_some(),
        "a message marks the first update"
    );

    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "silent", &mut sink).expect("silent turn");
    assert_eq!(
        peer.agent.last_prompt().first_update,
        None,
        "a plan update is no activity"
    );

    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "notify", &mut sink).expect("notify turn");
    assert!(
        peer.agent.last_prompt().first_update.is_some(),
        "thought and tool updates mark activity"
    );

    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "flood 1", &mut sink).expect("thought turn");
    assert!(
        peer.agent.last_prompt().first_update.is_some(),
        "a thought chunk alone marks activity"
    );

    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "tools 1", &mut sink).expect("tool turn");
    assert!(
        peer.agent.last_prompt().first_update.is_some(),
        "a tool call alone marks activity"
    );
}

#[test]
fn a_full_width_currency_with_zero_counts_is_valid() {
    let wide = format!(
        r#"[{{"sessionUpdate": "usage_update", "used": 0, "size": 0, "cost": {{"amount": 0, "currency": "{}"}}}}]"#,
        "c".repeat(64),
    );
    let peer = start_with_pairs(&[("ACP_PEER_USAGE", wide.as_str())]);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "usage", &mut sink).expect("usage turn");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 0,
            context_size: 0,
            cost: Some(Cost {
                amount: serde_json::Number::from(0),
                currency: "c".repeat(64),
            }),
        }),
        "a 64-byte currency with zero counts is a valid update",
    );

    let credits = start_with_pairs(&[(
        "ACP_PEER_USAGE",
        r#"[{"sessionUpdate": "usage_update", "used": 5, "size": 50, "cost": {"amount": 2, "currency": "credits"}}]"#,
    )]);
    let session_id = credits.session();
    let mut sink = Record::default();
    prompt(&credits.agent, &session_id, "usage", &mut sink).expect("usage turn");
    assert_eq!(
        credits.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 5,
            context_size: 50,
            cost: Some(Cost {
                amount: serde_json::Number::from(2),
                currency: "credits".into(),
            }),
        }),
        "a non-monetary unit projects like a currency",
    );
}

#[test]
fn usage_alone_never_counts_as_activity() {
    let peer = start_with_pairs(&[(
        "ACP_PEER_USAGE",
        r#"[{"sessionUpdate": "usage_update", "used": 7, "size": 70}]"#,
    )]);
    let session_id = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &session_id, "silent", &mut sink).expect("silent turn");
    let prompted = peer.agent.last_prompt();
    assert_eq!(
        prompted,
        Prompted {
            first_update: None,
            usage: Some(TurnUsage {
                context_used: 7,
                context_size: 70,
                cost: None,
            }),
        },
        "usage and metadata never mark activity"
    );
}

#[test]
fn a_new_session_starts_with_an_empty_cost_store() {
    const NULL_COST: &str =
        r#"[{"sessionUpdate": "usage_update", "used": 20, "size": 200, "cost": null}]"#;
    const COSTED: &str = r#"[{"sessionUpdate": "usage_update", "used": 30, "size": 300, "cost": {"amount": 3, "currency": "JPY"}}]"#;
    let peer = start_with_pairs(&[
        ("ACP_PEER_USAGE", NULL_COST),
        ("ACP_PEER_USAGE_LATER", COSTED),
    ]);
    let first = peer.session();
    let mut sink = Record::default();
    prompt(&peer.agent, &first, "usage", &mut sink).expect("first turn of the first session");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 20,
            context_size: 200,
            cost: None,
        }),
        "the store starts empty, so a null cost reports null",
    );
    prompt(&peer.agent, &first, "usage", &mut sink).expect("second turn of the first session");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 30,
            context_size: 300,
            cost: Some(Cost {
                amount: serde_json::Number::from(3),
                currency: "JPY".into(),
            }),
        }),
        "the explicit cost lands in the session's store",
    );

    let second = peer
        .agent
        .new_session(peer.home(), LIMIT, &|| false)
        .expect("the second session opens");
    let mut sink = Record::default();
    prompt(&peer.agent, &second, "usage", &mut sink).expect("first turn of the second session");
    assert_eq!(
        peer.agent.last_prompt().usage,
        Some(TurnUsage {
            context_used: 20,
            context_size: 200,
            cost: None,
        }),
        "the new session does not retain the previous session's cost",
    );
}

#[test]
fn an_update_queued_midwrite_never_counts() {
    let peer = start_with_pairs(&[
        ("ACP_PEER_USAGE", PLAIN_USAGE_UPDATE),
        ("ACP_PEER_USAGE_ON_PARTIAL", "1"),
    ]);
    let session_id = peer.session();
    let mut sink = Record::default();
    let large = format!("junk {}", "x".repeat(256 * 1024));
    let stop =
        prompt(&peer.agent, &session_id, &large, &mut sink).expect("the large turn completes");
    assert_eq!(stop, "end_turn");
    let prompted = peer.agent.last_prompt();
    assert_eq!(
        prompted.usage, None,
        "an update that queued while the request was being written predates it",
    );
    assert_eq!(
        prompted.first_update, None,
        "the dropped update is not turn activity either",
    );
}
