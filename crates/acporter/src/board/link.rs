use std::{
    path::PathBuf,
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::{Duration, Instant},
};

use crate::{
    client::{Client, Failure, Frame as Reply, Op},
    ipc::Request,
};

use super::{
    data::{
        PEER_ERROR_MAX_CHARS, PeerMessageResult, PeerOutcome, clean, clean_bounded,
        parse_peer_send_outcome,
    },
    model::{
        ControlBinding, Demand, Model, PageDemand, PeerBinding, SourceFilter, WorkspaceFilter,
        unix_now_ms,
    },
};

const CONNECT: Duration = Duration::from_secs(2);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(2);
const PEERS_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn feed_request(cwd: Option<String>, cursor: Option<String>) -> Request {
    let limit = cursor.is_none().then_some(60);
    Request::History {
        cwd,
        workspace: None,
        source: None,
        agent: None,
        controller: None,
        from: None,
        to: None,
        cursor,
        limit,
    }
}

/// The selectors of one history request: a workspace-scoped board names its
/// directory, `--all` names the chosen workspace key or nothing at all.
fn history_selector(model: &Model, cwd: Option<&str>) -> (Option<String>, Option<String>) {
    match cwd {
        Some(path) => (Some(path.to_owned()), None),
        None => match &model.history.filter.workspace {
            WorkspaceFilter::All => (None, None),
            WorkspaceFilter::Key(key) => (None, Some(key.clone())),
        },
    }
}

/// The connection to the daemon with its in-flight operations: one
/// snapshot, one history page, at most one worker control operation, one
/// peer list request, and at most one peer message request.
pub(super) struct Link {
    client: Option<Client>,
    socket: PathBuf,
    connect_attempt: u64,
    connecting: Option<Receiver<(u64, Result<Client, String>)>>,
    snapshot: Option<(Op, Instant)>,
    feed: Option<Op>,
    feed_generation: u64,
    page: Option<Op>,
    page_generation: u64,
    control: Option<(ControlBinding, ControlKind, Op)>,
    peers_list: Option<(u64, u64, Op, Instant)>,
    peer_send: Option<(PeerBinding, Op)>,
}

/// The worker control operation a `Link::control` slot carries.
enum ControlKind {
    Interrupt,
    Kill,
    Message,
}

impl Link {
    pub(super) fn new(socket: PathBuf) -> Self {
        Self {
            client: None,
            socket,
            connect_attempt: 0,
            connecting: None,
            snapshot: None,
            feed: None,
            feed_generation: 0,
            page: None,
            page_generation: 0,
            control: None,
            peers_list: None,
            peer_send: None,
        }
    }

    pub(super) fn has_in_flight(&self) -> bool {
        self.connecting.is_some()
            || self.snapshot.is_some()
            || self.feed.is_some()
            || self.page.is_some()
            || self.control.is_some()
            || self.peers_list.is_some()
            || self.peer_send.is_some()
    }

    pub(super) fn connect(&mut self, model: &mut Model, now: Instant) {
        if self.connecting.is_some() {
            return;
        }
        self.connect_attempt = self.connect_attempt.wrapping_add(1);
        let attempt = self.connect_attempt;
        let socket = self.socket.clone();
        let (tx, rx) = mpsc::sync_channel(1);
        model.connection.pending_connect = true;
        match thread::Builder::new().spawn(move || {
            let result = Client::connect_bounded(&socket, Instant::now() + CONNECT)
                .map_err(|error| error.to_string());
            let _ = tx.send((attempt, result));
        }) {
            Ok(_) => self.connecting = Some(rx),
            Err(error) => {
                self.accept_connect_result(model, attempt, Err(error.to_string()), now);
            }
        }
    }

    fn accept_connect_result(
        &mut self,
        model: &mut Model,
        attempt: u64,
        result: Result<Client, String>,
        now: Instant,
    ) -> bool {
        if attempt != self.connect_attempt {
            return false;
        }
        match result {
            Ok(client) => {
                model.control.available = client.worker_control();
                model.peers.available = client.peer_messaging();
                self.client = Some(client);
                self.snapshot = None;
                self.feed = None;
                self.page = None;
                self.peers_list = None;
                self.peer_send = None;
                model.connected(now);
            }
            Err(error) => model.connect_failed(error, now),
        }
        true
    }

    pub(super) fn send(
        &mut self,
        model: &mut Model,
        demand: Demand,
        cwd: Option<String>,
        now: Instant,
    ) {
        let Some(client) = self.client.as_ref() else {
            return;
        };
        let kind = match &demand {
            Demand::Interrupt(worker) => Some((ControlKind::Interrupt, *worker)),
            Demand::Kill(worker) => Some((ControlKind::Kill, *worker)),
            Demand::Message(worker, _) => Some((ControlKind::Message, *worker)),
            _ => None,
        };
        if let Some((kind, worker)) = kind {
            if self.control.is_some() {
                model.control_refused_busy(worker);
                return;
            }
            let request = match &demand {
                Demand::Interrupt(_) => Request::Interrupt {
                    cwd: cwd.clone(),
                    worker,
                },
                Demand::Kill(_) => Request::Kill {
                    cwd: cwd.clone(),
                    worker,
                },
                Demand::Message(_, prompt) => Request::Message {
                    cwd: cwd.clone(),
                    worker,
                    prompt: prompt.clone(),
                },
                _ => return,
            };
            match client.request(request) {
                Ok(op) => {
                    let interrupt = matches!(kind, ControlKind::Interrupt);
                    let binding = ControlBinding {
                        generation: model.connection.control_generation,
                        instance: model.live.instance.clone(),
                        worker,
                    };
                    self.control = Some((binding, kind, op));
                    model.control_dispatched(worker);
                    if interrupt {
                        model.control.note = Some((worker, "interrupt sent".to_owned()));
                    }
                }
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
            return;
        }
        if let Demand::Peers = demand {
            match client.request(Request::Peers { cwd, fleet: None }) {
                Ok(op) => {
                    self.peers_list = Some((
                        model.peers.view_generation,
                        model.connection.control_generation,
                        op,
                        now + PEERS_TIMEOUT,
                    ));
                }
                Err(Failure::Io(error)) if error.kind() == std::io::ErrorKind::Unsupported => {
                    model.peers.available = false;
                    model.peers.pending_list = false;
                    model.peers_fault("unsupported", &error.to_string());
                }
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
            return;
        }
        if let Demand::PeerSend(binding, prompt) = demand {
            if self.peer_send.is_some() {
                model.peer_send_refused_busy();
                return;
            }
            match client.request(Request::PeerSend {
                cwd,
                fleet: None,
                peer: binding.peer_ref.clone(),
                prompt,
                wait_seconds: None,
            }) {
                Ok(op) => {
                    self.peer_send = Some((binding.clone(), op));
                    model.peer_send_dispatched(binding);
                }
                Err(Failure::Io(error)) if error.kind() == std::io::ErrorKind::Unsupported => {
                    model.peers.available = false;
                    model.apply_peer_send_result(
                        &binding,
                        PeerMessageResult::Error {
                            code: "unsupported".to_owned(),
                            message: clean_bounded(&error.to_string(), PEER_ERROR_MAX_CHARS),
                        },
                    );
                }
                Err(Failure::Io(_)) => {
                    model.peers.pending_send = Some(binding);
                    self.failed(model);
                }
                Err(Failure::Closed) => self.failed(model),
            }
            return;
        }
        if let Demand::Feed = demand {
            // The Main findings feed always reads the launch scope: the
            // workspace board names its directory, `--all` reads all.
            let request = feed_request(cwd, model.live.feed_cursor.clone());
            match client.request(request) {
                Ok(op) => {
                    self.feed_generation = model.connection.control_generation;
                    self.feed = Some(op);
                }
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
            return;
        }
        let source = match &model.history.filter.source {
            SourceFilter::All => None,
            SourceFilter::Name(name) => Some(name.clone()),
        };
        let cursor = match &demand {
            Demand::Page(PageDemand::Cursor(token)) => Some(token.clone()),
            _ => None,
        };
        let request = match &demand {
            Demand::Snapshot => Request::Snapshot { cwd },
            Demand::Page(page) => {
                let (page_cwd, page_workspace) = history_selector(model, cwd.as_deref());
                match page {
                    PageDemand::Newest => Request::History {
                        cwd: page_cwd,
                        workspace: page_workspace,
                        source,
                        agent: None,
                        controller: None,
                        from: None,
                        to: None,
                        cursor,
                        limit: Some(60),
                    },
                    PageDemand::Cursor(_) => Request::History {
                        cwd: page_cwd,
                        workspace: page_workspace,
                        source,
                        agent: None,
                        controller: None,
                        from: None,
                        to: None,
                        cursor,
                        limit: None,
                    },
                }
            }
            _ => return,
        };
        let sent = client.request(request);
        match sent {
            Ok(op) => match &demand {
                Demand::Snapshot => self.snapshot = Some((op, now + SNAPSHOT_TIMEOUT)),
                Demand::Page(_) => {
                    self.page_generation = model.connection.generation;
                    self.page = Some(op);
                }
                _ => {}
            },
            Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
        }
    }

    /// Polls every in-flight op once. The snapshot drains first: an
    /// accepted snapshot that replaces the daemon instance retires the
    /// old instance's control op before any of its frames render or
    /// block a fresh one.
    pub(super) fn drain(&mut self, model: &mut Model, now: Instant) -> bool {
        let mut changed = false;
        if let Some(rx) = self.connecting.take() {
            match rx.try_recv() {
                Ok((attempt, result)) => {
                    if self.accept_connect_result(model, attempt, result, now) {
                        changed = true;
                    }
                }
                Err(TryRecvError::Empty) => self.connecting = Some(rx),
                Err(TryRecvError::Disconnected) => {
                    changed |= self.accept_connect_result(
                        model,
                        self.connect_attempt,
                        Err("connection attempt ended unexpectedly".to_owned()),
                        now,
                    );
                }
            }
        }
        if let Some((op, deadline)) = self.snapshot.take() {
            if now >= deadline {
                model.connection.pending_snapshot = false;
                model.connection.snapshot_error = Some("snapshot timed out".to_owned());
                model.snapshot_invalid();
                changed = true;
            } else {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Ok(value))) => {
                        let had_instance = !model.live.instance.is_empty();
                        model.connection.pending_snapshot = false;
                        if model.apply_snapshot(&value, now) {
                            self.control = None;
                            if had_instance {
                                if self.peer_send.as_ref().is_some_and(|(binding, _)| {
                                    binding.instance != model.live.instance
                                }) {
                                    self.peer_send = None;
                                }
                            } else if let Some((binding, _)) = self.peer_send.as_mut()
                                && binding.instance.is_empty()
                            {
                                binding.instance = model.live.instance.clone();
                            }
                        }
                        changed = true;
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.connection.pending_snapshot = false;
                        model.snapshot_refused(&message);
                        changed = true;
                    }
                    Ok(Some(_)) | Ok(None) => self.snapshot = Some((op, deadline)),
                    Err(Failure::Closed | Failure::Io(_)) => {
                        self.failed(model);
                        changed = true;
                    }
                }
            }
        }
        if self
            .feed
            .as_ref()
            .is_some_and(|_| self.feed_generation != model.connection.control_generation)
        {
            self.feed = None;
            model.connection.pending_feed = false;
            changed = true;
        }
        if self.feed.is_some() {
            let op = self.feed.take().expect("the feed op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.connection.pending_feed = false;
                    model.apply_feed(self.feed_generation, &value);
                    changed = true;
                }
                Ok(Some(Reply::Error { message, .. })) => {
                    model.connection.pending_feed = false;
                    model.feed_fault(&message);
                    changed = true;
                }
                Ok(Some(_)) | Ok(None) => self.feed = Some(op),
                Err(Failure::Closed | Failure::Io(_)) => {
                    self.failed(model);
                    changed = true;
                }
            }
        }
        if self.control.is_some() {
            let (binding, kind, op) = self.control.take().expect("the control op is pending");
            // A late reply of an older connection or daemon instance
            // cannot touch the current notes or activity.
            if binding.generation == model.connection.control_generation
                && binding.instance == model.live.instance
            {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Update(value))) => {
                        model.control.activity = Some(activity_text(&value));
                        self.control = Some((binding, kind, op));
                        changed = true;
                    }
                    Ok(Some(Reply::Permission {
                        action, request, ..
                    })) => {
                        let declined = op.decide(&action, &request.decline()).is_ok();
                        if declined {
                            let note = "permission declined (approve via CLI)".to_owned();
                            model.control.permission_note = Some((binding.worker, note.clone()));
                            model.control.note = Some((binding.worker, note));
                            changed = true;
                        }
                        self.control = Some((binding, kind, op));
                    }
                    Ok(Some(Reply::Ok(value))) => {
                        model.control.target = None;
                        changed = true;
                        match kind {
                            ControlKind::Message => {
                                let stop = value
                                    .get("stopReason")
                                    .and_then(serde_json::Value::as_str)
                                    .map(clean)
                                    .unwrap_or_else(|| "-".into());
                                let answer = value
                                    .get("answer")
                                    .and_then(serde_json::Value::as_str)
                                    .map(|text| clean(text).chars().take(200).collect::<String>())
                                    .filter(|text| !text.is_empty())
                                    .unwrap_or_else(|| "(no answer)".to_owned());
                                let outcome = format!("turn: {stop} — {answer}");
                                let note =
                                    compose_note(&mut model.control.permission_note, outcome);
                                model.control.note = Some((binding.worker, note));
                            }
                            ControlKind::Kill => {
                                let note = compose_note(
                                    &mut model.control.permission_note,
                                    "closed".to_owned(),
                                );
                                model.control.note = Some((binding.worker, note));
                            }
                            ControlKind::Interrupt => {
                                let note = compose_note(
                                    &mut model.control.permission_note,
                                    "interrupted".to_owned(),
                                );
                                model.control.note = Some((binding.worker, note));
                            }
                        }
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.control.target = None;
                        changed = true;
                        let note = compose_note(
                            &mut model.control.permission_note,
                            format!("control failed: {}", clean(&message)),
                        );
                        model.control.note = Some((binding.worker, note));
                    }
                    Ok(Some(_)) | Ok(None) => self.control = Some((binding, kind, op)),
                    Err(Failure::Closed | Failure::Io(_)) => {
                        model.control.target = None;
                        self.failed(model);
                        changed = true;
                    }
                }
            }
        }
        if self
            .peers_list
            .as_ref()
            .is_some_and(|(view_gen, conn_gen, _, _)| {
                *view_gen != model.peers.view_generation
                    || *conn_gen != model.connection.control_generation
            })
        {
            self.peers_list = None;
            changed = true;
        }
        if let Some((view_gen, conn_gen, op, deadline)) = self.peers_list.take() {
            if now >= deadline {
                model.peers.pending_list = false;
                model.peers_fault("timeout", "peer list timed out");
                changed = true;
            } else {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Ok(value))) => {
                        model.peers.pending_list = false;
                        model.apply_peers(view_gen, conn_gen, &value, unix_now_ms());
                        changed = true;
                    }
                    Ok(Some(Reply::Error { code, message })) => {
                        model.peers.pending_list = false;
                        model.peers_fault(&code, &message);
                        changed = true;
                    }
                    Ok(Some(_)) | Ok(None) => {
                        self.peers_list = Some((view_gen, conn_gen, op, deadline));
                    }
                    Err(Failure::Closed | Failure::Io(_)) => {
                        self.failed(model);
                        changed = true;
                    }
                }
            }
        }
        if let Some((binding, op)) = self.peer_send.take()
            && binding.generation == model.connection.control_generation
            && binding.instance == model.live.instance
        {
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    let outcome = parse_peer_send_outcome(&value).unwrap_or_else(|| {
                        PeerOutcome::Unconfirmed {
                            reason: "unknown".to_owned(),
                            warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
                        }
                    });
                    model.apply_peer_send_result(&binding, PeerMessageResult::Outcome(outcome));
                    changed = true;
                }
                Ok(Some(Reply::Error { code, message })) => {
                    model.apply_peer_send_result(
                        &binding,
                        PeerMessageResult::Error {
                            code: clean(&code),
                            message: clean_bounded(&message, PEER_ERROR_MAX_CHARS),
                        },
                    );
                    changed = true;
                }
                Ok(Some(_)) | Ok(None) => {
                    self.peer_send = Some((binding, op));
                }
                Err(Failure::Closed | Failure::Io(_)) => {
                    self.failed(model);
                    changed = true;
                }
            }
        }
        if self
            .page
            .as_ref()
            .is_some_and(|_| self.page_generation != model.connection.generation)
        {
            self.page = None;
            model.connection.pending_page = false;
            changed = true;
        }
        if self.page.is_some() {
            let op = self.page.take().expect("the op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.connection.pending_page = false;
                    model.apply_page(self.page_generation, &value);
                    changed = true;
                }
                Ok(Some(Reply::Error { code, message })) => {
                    model.connection.pending_page = false;
                    model.page_fault(&code, &message);
                    changed = true;
                }
                Ok(Some(_)) | Ok(None) => self.page = Some(op),
                Err(Failure::Closed | Failure::Io(_)) => {
                    self.failed(model);
                    changed = true;
                }
            }
        }
        changed
    }

    fn failed(&mut self, model: &mut Model) {
        self.client = None;
        self.snapshot = None;
        self.feed = None;
        self.page = None;
        self.control = None;
        self.peers_list = None;
        self.peer_send = None;
        model.connection_lost(Instant::now());
    }
}

/// The board's progress line of one turn update, mapped like the CLI's
/// stderr progress and cut to the activity budget.
fn activity_text(value: &serde_json::Value) -> String {
    let text = match value.get("kind").and_then(serde_json::Value::as_str) {
        Some("thought") => format!(
            "Thought: {}",
            value
                .get("text")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
        ),
        Some("tool_call") => {
            let label = value
                .get("title")
                .and_then(serde_json::Value::as_str)
                .or_else(|| value.get("toolCallId").and_then(serde_json::Value::as_str))
                .unwrap_or_default();
            match value.get("status").and_then(serde_json::Value::as_str) {
                Some(status) => format!("Tool: {label} [{status}]"),
                None => format!("Tool: {label}"),
            }
        }
        Some(kind) => value
            .get("text")
            .and_then(serde_json::Value::as_str)
            .map(|text| format!("{kind}: {text}"))
            .unwrap_or_else(|| kind.to_owned()),
        None => String::new(),
    };
    clean(&text).chars().take(256).collect()
}

/// Keeps a permission refusal note visible next to the final outcome of
/// the same control operation.
fn compose_note(permission: &mut Option<(u64, String)>, outcome: String) -> String {
    match permission.take() {
        Some((_, note)) => format!("{note}; {outcome}"),
        None => outcome,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{
        model::SNAPSHOT_EVERY,
        tests::{binding, f8, key},
    };
    use ratatui::crossterm::event::KeyCode;
    use serde_json::{Value, json};

    #[test]
    fn history_selector_names_the_chosen_workspace_in_all_mode() {
        let mut model = Model::new(true);
        assert_eq!(
            history_selector(&model, Some("/ws")),
            (Some("/ws".to_owned()), None)
        );
        assert_eq!(history_selector(&model, None), (None, None));
        model.history.filter.workspace = WorkspaceFilter::Key("key".to_owned());
        assert_eq!(
            history_selector(&model, None),
            (None, Some("key".to_owned()))
        );
    }

    #[test]
    fn snapshot_timeout_drops_unsent_controls_and_retries() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("board.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(CONNECT)).unwrap();
            stream.set_write_timeout(Some(CONNECT)).unwrap();
            let mut reader = FrameReader::new(&stream).unwrap();
            let frame = reader.read_frame().unwrap().unwrap();
            let hello: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(hello["op"], "hello");
            let hello = ipc::hello_reply(REVISION, false, true, false, false, false);
            ipc::write_frame(&stream, &hello).unwrap();
            (stream, reader)
        });
        let mut link = Link::new(socket);
        let mut model = Model::new(false);
        let now = Instant::now();
        link.connect(&mut model, now);
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_connect && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.connection.connected, "async connect finishes");
        let (stream, mut reader) = peer.join().unwrap();
        let mut request_id = |op: &str| {
            let frame = reader.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(value["op"], op);
            value["id"].as_u64().unwrap()
        };
        let accept_snapshot = |link: &mut Link, model: &mut Model, now| {
            let deadline = Instant::now() + CONNECT;
            while model.connection.pending_snapshot && Instant::now() < deadline {
                link.drain(model, now);
                thread::sleep(Duration::from_millis(5));
            }
            assert!(
                model.connection.snapshot_fresh,
                "a valid snapshot restores controls"
            );
            assert!(
                !model.connection.pending_snapshot,
                "the fresh request completed"
            );
        };

        assert!(model.due_requests(now).contains(&Demand::Snapshot));
        link.send(&mut model, Demand::Snapshot, None, now);
        let id = request_id("snapshot");
        ipc::write_frame(&stream, &ipc::ok(id, f8())).unwrap();
        accept_snapshot(&mut link, &mut model, now);

        link.send(&mut model, Demand::Interrupt(7), None, now);
        request_id("interrupt");
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 9)));

        let next = now + SNAPSHOT_EVERY;
        assert!(model.due_requests(next).contains(&Demand::Snapshot));
        link.send(&mut model, Demand::Snapshot, None, next);
        let expired = request_id("snapshot");

        let after = next + SNAPSHOT_TIMEOUT;
        link.drain(&mut model, after);
        assert!(
            !model.connection.snapshot_fresh,
            "a stalled reply revokes freshness"
        );
        assert_eq!(model.control.confirm_kill, None, "the armed kill expires");
        assert!(link.control.is_some(), "the sent interrupt survives");
        model.handle(key(KeyCode::Char('y')));
        let demands = model.due_requests(after);
        assert!(!demands.contains(&Demand::Kill(9)));
        assert!(demands.contains(&Demand::Snapshot), "the board retries");

        link.send(&mut model, Demand::Snapshot, None, after);
        let fresh = request_id("snapshot");
        let mut stale = f8();
        stale["instance"] = json!("stale");
        ipc::write_frame(&stream, &ipc::ok(expired, stale)).unwrap();
        ipc::write_frame(&stream, &ipc::ok(fresh, f8())).unwrap();
        accept_snapshot(&mut link, &mut model, after);
        assert!(link.control.is_some(), "the late reply was discarded");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 9)));
    }

    #[test]
    fn feed_continuation_omits_limit_and_validates_with_ipc_parse() {
        let initial = feed_request(None, None);
        let init_val: serde_json::Value =
            serde_json::from_str(&initial.frame(1)).expect("initial frame parses");
        assert_eq!(init_val["limit"], json!(60));
        assert!(crate::ipc::parse(&init_val).is_ok());

        let cont = feed_request(None, Some("tok-1".to_owned()));
        let cont_val: serde_json::Value =
            serde_json::from_str(&cont.frame(2)).expect("continuation frame parses");
        assert_eq!(cont_val["cursor"], json!("tok-1"));
        assert!(cont_val.get("from").is_none());
        assert!(cont_val.get("to").is_none());
        assert!(cont_val.get("limit").is_none());
        assert!(crate::ipc::parse(&cont_val).is_ok());
    }

    #[test]
    fn stale_connect_result_is_ignored_and_only_one_attempt_runs() {
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("stalled.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let mut link = Link::new(socket);
        let mut model = Model::new(false);
        let now = Instant::now();

        link.connect(&mut model, now);
        let first_attempt = link.connect_attempt;
        assert!(link.has_in_flight());
        assert!(model.connection.pending_connect);
        assert!(model.due_requests(now + Duration::from_secs(10)).is_empty());

        link.connect(&mut model, now);
        assert_eq!(link.connect_attempt, first_attempt);

        assert!(!link.accept_connect_result(
            &mut model,
            first_attempt.wrapping_sub(1),
            Err("stale error".to_owned()),
            now,
        ));
        assert!(model.connection.pending_connect);
        assert_eq!(model.connection.connect_error, None);
        assert!(!model.connection.connected);

        let (_stream, _) = listener.accept().unwrap();
        let mut completed = false;
        let deadline = Instant::now() + CONNECT + Duration::from_secs(1);
        while Instant::now() < deadline {
            if link.drain(&mut model, now) {
                completed = true;
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert!(completed, "stalled handshake terminates at CONNECT");
        assert!(!model.connection.pending_connect);
        assert!(!model.connection.connected);
        assert!(model.connection.connect_error.is_some());
    }

    #[test]
    fn peer_list_timeout_late_response_and_concurrent_worker_kill() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("peers.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(CONNECT)).unwrap();
            stream.set_write_timeout(Some(CONNECT)).unwrap();
            let mut reader = FrameReader::new(&stream).unwrap();
            let frame = reader.read_frame().unwrap().unwrap();
            let hello: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(hello["op"], "hello");
            let hello = ipc::hello_reply_capabilities(
                REVISION, false, true, false, false, false, false, true,
            );
            ipc::write_frame(&stream, &hello).unwrap();
            (stream, reader)
        });

        let mut link = Link::new(socket);
        let mut model = Model::new(false);
        let now = Instant::now();
        link.connect(&mut model, now);
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_connect && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.connection.connected);
        assert!(model.peers.available);
        let (stream, mut reader) = peer.join().unwrap();
        let mut read_op = |expected: &str| {
            let frame = reader.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(value["op"], expected, "got frame {value}");
            value["id"].as_u64().unwrap()
        };

        // Snapshot first so worker control and instance binding are ready.
        assert!(model.due_requests(now).contains(&Demand::Snapshot));
        link.send(&mut model, Demand::Snapshot, None, now);
        let snap_id = read_op("snapshot");
        ipc::write_frame(&stream, &ipc::ok(snap_id, f8())).unwrap();
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_snapshot && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.connection.snapshot_fresh);

        // Open peers, send peers request, time it out, and verify late reply is ignored.
        model.open_peers();
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Peers));
        link.send(&mut model, Demand::Peers, None, now);
        let timed_out_id = read_op("peers");
        link.drain(&mut model, now + PEERS_TIMEOUT);
        assert!(!model.peers.fresh);
        assert!(model.peers.error.as_deref().unwrap().contains("timeout"));

        model.open_peers();
        assert!(model.due_requests(now).contains(&Demand::Peers));
        link.send(&mut model, Demand::Peers, None, now);
        let fresh_id = read_op("peers");
        ipc::write_frame(
            &stream,
            &ipc::ok(
                timed_out_id,
                json!({"peers": [{"peer": "p-stale", "status": "idle", "title": "stale"}]}),
            ),
        )
        .unwrap();
        ipc::write_frame(
            &stream,
            &ipc::ok(
                fresh_id,
                json!({"peers": [{"peer": "p-live", "status": "working", "title": "live"}]}),
            ),
        )
        .unwrap();
        let deadline = Instant::now() + CONNECT;
        while model.peers.pending_list && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.peers.fresh);
        assert_eq!(model.peers.rows.len(), 1);
        assert_eq!(model.peers.rows[0].peer_ref.as_deref(), Some("p-live"));

        // Send a peer message and immediately send a worker kill while peer-send waits.
        let binding = model.peer_message_gate().expect("peer message enabled");
        link.send(
            &mut model,
            Demand::PeerSend(binding.clone(), "hello peer".to_owned()),
            None,
            now,
        );
        let peer_send_id = read_op("peer-send");
        assert!(link.peer_send.is_some());
        link.send(&mut model, Demand::Kill(7), None, now);
        let kill_id = read_op("kill");
        assert!(link.control.is_some());
        ipc::write_frame(&stream, &ipc::ok(kill_id, json!({}))).unwrap();
        let deadline = Instant::now() + CONNECT;
        while link.control.is_some() && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(model.control.note, Some((7, "closed".to_owned())));
        assert!(link.peer_send.is_some(), "peer wait stays independent");

        // Close peers, deliver peer reply, verify result appears without resending.
        model.close_peers();
        ipc::write_frame(
            &stream,
            &ipc::ok(
                peer_send_id,
                json!({"outcome": "replied", "reply": "done", "truncated": false}),
            ),
        )
        .unwrap();
        let deadline = Instant::now() + CONNECT;
        while link.peer_send.is_some() && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(model.peers.pending_send, None);
        assert_eq!(
            model.peers.last_result.as_ref().map(|r| &r.result),
            Some(&PeerMessageResult::Outcome(PeerOutcome::Replied {
                reply: "done".to_owned(),
                truncated: false
            }))
        );

        // Disconnect while another peer-send waits sets uncertain warning and clears reply.
        model.open_peers();
        assert!(model.due_requests(now).contains(&Demand::Peers));
        link.send(&mut model, Demand::Peers, None, now);
        let list_id = read_op("peers");
        ipc::write_frame(
            &stream,
            &ipc::ok(
                list_id,
                json!({"peers": [{"peer": "p-live", "status": "working", "title": "live"}]}),
            ),
        )
        .unwrap();
        let deadline = Instant::now() + CONNECT;
        while model.peers.pending_list && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        let binding2 = model.peer_message_gate().expect("peer message enabled");
        link.send(
            &mut model,
            Demand::PeerSend(binding2, "second".to_owned()),
            None,
            now,
        );
        let _second_id = read_op("peer-send");
        drop(reader);
        drop(stream);
        let deadline = Instant::now() + CONNECT;
        while model.connection.connected && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!model.connection.connected);
        assert!(model.peers.last_result.is_none());
        assert!(model.peers.disconnect_warning.is_some());
    }
}
