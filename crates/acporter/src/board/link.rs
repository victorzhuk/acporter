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
const FEED_TIMEOUT: Duration = Duration::from_secs(2);
const PAGE_TIMEOUT: Duration = Duration::from_secs(2);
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
    feed: Option<(Op, Instant)>,
    feed_generation: u64,
    page: Option<(Op, Instant)>,
    page_generation: u64,
    control: Option<(ControlBinding, ControlKind, Op)>,
    decline_failure: Option<String>,
    deferred_failure: bool,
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
            decline_failure: None,
            deferred_failure: false,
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
                self.decline_failure = None;
                self.deferred_failure = false;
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
                    self.feed = Some((op, now + FEED_TIMEOUT));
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
                    self.page = Some((op, now + PAGE_TIMEOUT));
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
                loop {
                    match op.next(Duration::ZERO) {
                        Ok(Some(Reply::Ok(value))) => {
                            let had_instance = !model.live.instance.is_empty();
                            let first_snapshot = !model.connection.instance_confirmed;
                            model.connection.pending_snapshot = false;
                            if model.apply_snapshot(&value, now) {
                                self.control = None;
                                self.decline_failure = None;
                                if first_snapshot {
                                    if self.peer_send.as_ref().is_some_and(|(binding, _)| {
                                        binding.generation != model.connection.control_generation
                                    }) {
                                        self.peer_send = None;
                                    } else if let Some((binding, _)) = self.peer_send.as_mut() {
                                        binding.instance = model.live.instance.clone();
                                    }
                                } else if had_instance {
                                    if self.peer_send.as_ref().is_some_and(|(binding, _)| {
                                        binding.generation != model.connection.control_generation
                                            || binding.instance != model.live.instance
                                    }) {
                                        self.peer_send = None;
                                    }
                                } else if self.peer_send.as_ref().is_some_and(|(binding, _)| {
                                    binding.generation != model.connection.control_generation
                                }) {
                                    self.peer_send = None;
                                } else if let Some((binding, _)) = self.peer_send.as_mut()
                                    && binding.instance.is_empty()
                                {
                                    binding.instance = model.live.instance.clone();
                                }
                            }
                            changed = true;
                            break;
                        }
                        Ok(Some(Reply::Error { message, .. })) => {
                            model.connection.pending_snapshot = false;
                            model.snapshot_refused(&message);
                            changed = true;
                            break;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => {
                            self.snapshot = Some((op, deadline));
                            break;
                        }
                        Err(Failure::Closed | Failure::Io(_)) => {
                            self.deferred_failure = true;
                            changed = true;
                            break;
                        }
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
            model.live.feed_staged.clear();
            changed = true;
        }
        if let Some((op, deadline)) = self.feed.take() {
            loop {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Ok(value))) => {
                        model.connection.pending_feed = false;
                        model.apply_feed(self.feed_generation, &value);
                        changed = true;
                        break;
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.connection.pending_feed = false;
                        model.feed_fault(&message);
                        changed = true;
                        break;
                    }
                    Ok(Some(_)) => continue,
                    Ok(None) => {
                        if now >= deadline {
                            model.connection.pending_feed = false;
                            model.feed_fault("timed out");
                            changed = true;
                        } else {
                            self.feed = Some((op, deadline));
                        }
                        break;
                    }
                    Err(Failure::Closed | Failure::Io(_)) => {
                        self.deferred_failure = true;
                        changed = true;
                        break;
                    }
                }
            }
        }
        changed |= self.drain_control(model);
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
                loop {
                    match op.next(Duration::ZERO) {
                        Ok(Some(Reply::Ok(value))) => {
                            model.peers.pending_list = false;
                            model.apply_peers(view_gen, conn_gen, &value, unix_now_ms());
                            changed = true;
                            break;
                        }
                        Ok(Some(Reply::Error { code, message })) => {
                            model.peers.pending_list = false;
                            model.peers_fault(&code, &message);
                            changed = true;
                            break;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => {
                            self.peers_list = Some((view_gen, conn_gen, op, deadline));
                            break;
                        }
                        Err(Failure::Closed | Failure::Io(_)) => {
                            self.deferred_failure = true;
                            changed = true;
                            break;
                        }
                    }
                }
            }
        }
        if let Some((binding, op)) = self.peer_send.take()
            && binding.generation == model.connection.control_generation
            && binding.instance == model.live.instance
        {
            loop {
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
                        break;
                    }
                    Ok(Some(Reply::Error { code, message })) => {
                        model.apply_peer_send_result(
                            &binding,
                            PeerMessageResult::Error {
                                code: clean_bounded(&code, PEER_ERROR_MAX_CHARS),
                                message: clean_bounded(&message, PEER_ERROR_MAX_CHARS),
                            },
                        );
                        changed = true;
                        break;
                    }
                    Ok(Some(_)) => continue,
                    Ok(None) => {
                        self.peer_send = Some((binding, op));
                        break;
                    }
                    Err(Failure::Closed | Failure::Io(_)) => {
                        self.deferred_failure = true;
                        changed = true;
                        break;
                    }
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
        if let Some((op, deadline)) = self.page.take() {
            loop {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Ok(value))) => {
                        model.connection.pending_page = false;
                        model.apply_page(self.page_generation, &value);
                        changed = true;
                        break;
                    }
                    Ok(Some(Reply::Error { code, message })) => {
                        model.connection.pending_page = false;
                        model.page_fault(&code, &message);
                        changed = true;
                        break;
                    }
                    Ok(Some(_)) => continue,
                    Ok(None) => {
                        if now >= deadline {
                            model.connection.pending_page = false;
                            model.page_fault("timeout", "page timed out");
                            changed = true;
                        } else {
                            self.page = Some((op, deadline));
                        }
                        break;
                    }
                    Err(Failure::Closed | Failure::Io(_)) => {
                        self.deferred_failure = true;
                        changed = true;
                        break;
                    }
                }
            }
        }
        if self.deferred_failure {
            self.failed(model);
            changed = true;
        }
        changed
    }

    /// Polls the one in-flight control operation once. A permission frame is
    /// answered with a decline only. While a transport closure is pending, a
    /// following terminal frame cannot erase a recorded decline failure.
    fn drain_control(&mut self, model: &mut Model) -> bool {
        let mut changed = false;
        let Some((binding, kind, op)) = self.control.take() else {
            return changed;
        };
        // A late reply of an older connection or daemon instance
        // cannot touch the current notes or activity.
        if binding.generation == model.connection.control_generation
            && binding.instance == model.live.instance
        {
            loop {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Update(value))) => {
                        model.control.activity = Some(activity_text(&value));
                        changed = true;
                    }
                    Ok(Some(Reply::Permission {
                        action, request, ..
                    })) => {
                        let note = match op.decide(&action, &request.decline()) {
                            Ok(()) => {
                                self.decline_failure = None;
                                "permission declined (approve via CLI)".to_owned()
                            }
                            Err(error) => {
                                let note = format!(
                                    "permission decline failed: {}",
                                    clean_bounded(&error.to_string(), PEER_ERROR_MAX_CHARS)
                                );
                                self.decline_failure = Some(note.clone());
                                note
                            }
                        };
                        model.control.permission_note = Some((binding.worker, note.clone()));
                        model.control.note = Some((binding.worker, note));
                        changed = true;
                    }
                    Ok(Some(Reply::Ok(value))) => {
                        model.control.target = None;
                        if !self.deferred_failure
                            && self.client.as_ref().is_none_or(Client::is_alive)
                        {
                            self.decline_failure = None;
                        }
                        changed = true;
                        match &kind {
                            ControlKind::Message => {
                                let stop = value
                                    .get("stopReason")
                                    .and_then(serde_json::Value::as_str)
                                    .map(|stop| clean_bounded(stop, PEER_ERROR_MAX_CHARS))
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
                        break;
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.control.target = None;
                        if !self.deferred_failure
                            && self.client.as_ref().is_none_or(Client::is_alive)
                        {
                            self.decline_failure = None;
                        }
                        changed = true;
                        let note = compose_note(
                            &mut model.control.permission_note,
                            format!(
                                "control failed: {}",
                                clean_bounded(&message, PEER_ERROR_MAX_CHARS)
                            ),
                        );
                        model.control.note = Some((binding.worker, note));
                        break;
                    }
                    Ok(Some(_)) => continue,
                    Ok(None) => {
                        self.control = Some((binding, kind, op));
                        break;
                    }
                    Err(Failure::Closed | Failure::Io(_)) => {
                        model.control.target = None;
                        self.deferred_failure = true;
                        changed = true;
                        break;
                    }
                }
            }
        } else {
            self.decline_failure = None;
        }
        changed
    }

    fn failed(&mut self, model: &mut Model) {
        if self.client.is_none() {
            self.deferred_failure = false;
            return;
        }
        self.deferred_failure = true;
        self.drain_control(model);
        self.deferred_failure = false;
        self.client = None;
        self.snapshot = None;
        self.feed = None;
        self.page = None;
        self.control = None;
        self.peers_list = None;
        self.peer_send = None;
        model.connection_lost(Instant::now());
        if let Some(failure) = self.decline_failure.take() {
            model.connection.connect_error = Some(failure);
        }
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
        tests::{binding, f8, key, page_value},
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
    fn feed_and_page_deadlines_ignore_stale_generations_and_fault_in_place() {
        use std::{os::unix::net::UnixListener, sync::mpsc, thread};

        use crate::{
            board::model::FindingsState,
            ipc::{self, FrameReader, REVISION},
        };

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("deadlines.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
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
            let frame = reader.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            ipc::write_frame(&stream, &ipc::ok(value["id"].as_u64().unwrap(), f8())).unwrap();
            for _ in 0..4 {
                assert!(reader.read_frame().unwrap().is_some());
            }
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv();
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
        model.connection.pending_snapshot = true;
        link.send(&mut model, Demand::Snapshot, None, now);
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_snapshot && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.connection.snapshot_fresh);

        let control_generation = model.connection.control_generation;
        let generation = model.connection.generation;
        model.connection.pending_feed = true;
        model.connection.pending_page = true;
        link.send(&mut model, Demand::Feed, None, now);
        link.send(&mut model, Demand::Page(PageDemand::Newest), None, now);
        model.connection.control_generation = control_generation - 1;
        model.connection.generation = generation - 1;
        link.drain(&mut model, now + FEED_TIMEOUT.max(PAGE_TIMEOUT));
        assert!(link.feed.is_none() && link.page.is_none());
        assert!(!model.connection.pending_feed && !model.connection.pending_page);
        assert_eq!(
            model.live.main_findings_state,
            FindingsState::Loading,
            "a stale feed reply is dropped without a fault"
        );
        assert!(model.live.main_findings_error.is_none());
        assert!(model.history.page_error.is_none());
        assert!(model.connection.connected);

        model.connection.control_generation = control_generation;
        model.connection.generation = generation;
        model.connection.pending_feed = true;
        model.connection.pending_page = true;
        link.send(&mut model, Demand::Feed, None, now);
        link.send(&mut model, Demand::Page(PageDemand::Newest), None, now);
        ready_rx
            .recv_timeout(CONNECT)
            .expect("the peer read all requests");
        link.drain(&mut model, now + FEED_TIMEOUT.max(PAGE_TIMEOUT));
        assert!(model.connection.connected, "timeouts keep the connection");
        assert!(!model.connection.pending_feed);
        assert!(!model.connection.pending_page);
        assert!(link.feed.is_none() && link.page.is_none());
        assert_eq!(model.live.main_findings_state, FindingsState::Failed);
        assert!(
            model
                .live
                .main_findings_error
                .as_deref()
                .is_some_and(|error| error.contains("timed out")),
            "{:?}",
            model.live.main_findings_error
        );
        assert!(
            model
                .history
                .page_error
                .as_deref()
                .is_some_and(|error| error.contains("timed out")),
            "{:?}",
            model.history.page_error
        );
        let _ = release_tx.send(());
        peer.join().unwrap();
    }

    #[test]
    fn queued_control_frames_drain_in_one_cycle() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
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
        assert!(model.control.available, "worker control is advertised");
        let (stream, mut reader) = peer.join().unwrap();
        let mut read_frame = || -> Value {
            let frame = reader.read_frame().unwrap().unwrap();
            serde_json::from_str(&frame).unwrap()
        };

        link.send(
            &mut model,
            Demand::Message(7, "notify".to_owned()),
            None,
            now,
        );
        let request = read_frame();
        assert_eq!(request["op"], "message");
        let control_id = request["id"].as_u64().unwrap();

        let extra = link
            .client
            .as_ref()
            .expect("connected client")
            .request(Request::Snapshot { cwd: None })
            .expect("later op submits");
        let request = read_frame();
        assert_eq!(request["op"], "snapshot");
        let extra_id = request["id"].as_u64().unwrap();

        for step in 0..256 {
            let update = json!({
                "id": control_id,
                "update": {"kind": "thought", "text": format!("step {step}")},
            });
            ipc::write_frame(&stream, &format!("{update}\n")).unwrap();
        }
        let permission = json!({
            "id": control_id,
            "permission": {
                "action": "p1",
                "toolCallId": "t1",
                "title": "tool",
                "options": [],
                "expiresInMs": 1000,
            },
        });
        ipc::write_frame(&stream, &format!("{permission}\n")).unwrap();
        ipc::write_frame(
            &stream,
            &ipc::ok(
                control_id,
                json!({"stopReason": "end_turn", "answer": "done"}),
            ),
        )
        .unwrap();
        ipc::write_frame(&stream, &ipc::ok(extra_id, json!({}))).unwrap();
        let later = extra
            .next(Duration::from_secs(5))
            .expect("later op frame")
            .expect("later reply arrives");
        assert!(matches!(&later, Reply::Ok(_)), "{later:?}");
        assert!(link.control.is_some(), "control waits for one drain");

        assert!(link.drain(&mut model, now));
        assert!(link.control.is_none(), "terminal frame completes control");
        assert_eq!(
            model.control.activity.as_deref(),
            Some("Thought: step 255"),
            "the last queued update is visible after one drain"
        );
        assert_eq!(
            model.control.note,
            Some((
                7,
                "permission declined (approve via CLI); turn: end_turn — done".to_owned()
            )),
            "the decline and Message outcome land in one drain"
        );

        let decision = read_frame();
        assert_eq!(decision["id"], json!(control_id));
        assert_eq!(decision["op"], "decision");
        assert_eq!(decision["action"], "p1");
        assert_eq!(decision["decision"], "cancel");
    }

    #[test]
    fn ready_feed_and_history_replies_win_a_delayed_drain() {
        use std::{os::unix::net::UnixListener, sync::mpsc, thread};

        use crate::{
            board::model::FindingsState,
            ipc::{self, FrameReader, REVISION},
        };

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("ready.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (release_tx, release_rx) = mpsc::channel();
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
            let mut read_frame = || -> Value {
                let frame = reader.read_frame().unwrap().unwrap();
                serde_json::from_str(&frame).unwrap()
            };
            let feed = read_frame();
            assert_eq!(feed["op"], "history");
            let history = read_frame();
            assert_eq!(history["op"], "history");
            let barrier = read_frame();
            assert_eq!(barrier["op"], "snapshot");
            let feed_id = feed["id"].as_u64().unwrap();
            let history_id = history["id"].as_u64().unwrap();
            let barrier_id = barrier["id"].as_u64().unwrap();
            ipc::write_frame(
                &stream,
                &ipc::ok(feed_id, page_value(600, 660, None, "feed_ready")),
            )
            .unwrap();
            ipc::write_frame(
                &stream,
                &ipc::ok(
                    history_id,
                    page_value(600, 660, Some("tok"), "history_ready"),
                ),
            )
            .unwrap();
            ipc::write_frame(&stream, &ipc::ok(barrier_id, json!({}))).unwrap();
            let _ = release_rx.recv();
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

        model.connection.pending_feed = true;
        model.connection.pending_page = true;
        link.send(&mut model, Demand::Feed, None, now);
        link.send(&mut model, Demand::Page(PageDemand::Newest), None, now);
        let barrier = link
            .client
            .as_ref()
            .expect("connected client")
            .request(Request::Snapshot { cwd: None })
            .expect("barrier submits");
        let later = barrier
            .next(Duration::from_secs(5))
            .expect("barrier frame")
            .expect("barrier reply arrives");
        assert!(matches!(&later, Reply::Ok(_)), "{later:?}");

        assert!(link.drain(
            &mut model,
            now + FEED_TIMEOUT.max(PAGE_TIMEOUT) + Duration::from_secs(1),
        ));
        assert!(model.connection.connected);
        assert!(!model.connection.pending_feed);
        assert!(!model.connection.pending_page);
        assert!(link.feed.is_none() && link.page.is_none());
        assert_eq!(model.live.main_findings_state, FindingsState::Ready);
        assert!(model.live.main_findings_error.is_none());
        assert_eq!(
            model
                .live
                .main_findings
                .first()
                .map(|finding| finding.rule.as_str()),
            Some("feed_ready")
        );
        assert!(model.history.page_error.is_none());
        assert_eq!(
            model
                .history
                .page
                .as_ref()
                .map(|page| (page.from, page.to, page.cursor.as_deref())),
            Some((600, 660, Some("tok")))
        );
        let _ = release_tx.send(());
        peer.join().unwrap();
    }

    #[test]
    fn decline_failure_survives_transport_closure_cleanup() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("decline.sock");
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
            let frame = reader.read_frame().unwrap().unwrap();
            let snapshot: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(snapshot["op"], "snapshot");
            let frame = reader.read_frame().unwrap().unwrap();
            let request: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(request["op"], "message");
            let control_id = request["id"].as_u64().unwrap();
            let permission = json!({
                "id": control_id,
                "permission": {
                    "action": "p1",
                    "toolCallId": "t1",
                    "title": "tool",
                    "options": [],
                    "expiresInMs": 1000,
                },
            });
            ipc::write_frame(&stream, &format!("{permission}\n")).unwrap();
            drop(stream);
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
        assert!(model.due_requests(now).contains(&Demand::Snapshot));
        link.send(&mut model, Demand::Snapshot, None, now);
        link.send(
            &mut model,
            Demand::Message(7, "notify".to_owned()),
            None,
            now,
        );
        peer.join().unwrap();
        let deadline = Instant::now() + CONNECT;
        while link.client.as_ref().is_some_and(|client| client.is_alive())
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            link.client
                .as_ref()
                .is_some_and(|client| !client.is_alive()),
            "the peer closure reaches the client"
        );
        let deadline = Instant::now() + CONNECT;
        while model.connection.connected && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!model.connection.connected);
        assert!(link.client.is_none());
        assert!(link.snapshot.is_none());
        assert!(link.control.is_none());
        assert!(model.control.note.is_none());
        assert!(model.control.permission_note.is_none());
        let failure = model
            .connection
            .connect_error
            .as_deref()
            .expect("the decline failure survives cleanup");
        assert!(
            failure.starts_with("permission decline failed: "),
            "{failure}"
        );
        assert!(
            failure.chars().count()
                <= "permission decline failed: ".chars().count() + PEER_ERROR_MAX_CHARS
        );
        assert!(
            crate::board::view::layout::status_lines(&model)
                .iter()
                .any(|line| line.contains(failure)),
            "the connection status renders the failure after cleanup"
        );
    }

    #[test]
    fn later_history_closure_cleanup_declines_queued_permission_once() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("later-decline.sock");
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
            let mut read_frame = || -> Value {
                let frame = reader.read_frame().unwrap().unwrap();
                serde_json::from_str(&frame).unwrap()
            };
            let history = read_frame();
            assert_eq!(history["op"], "history");
            let request = read_frame();
            assert_eq!(request["op"], "message");
            let control_id = request["id"].as_u64().unwrap();
            let permission = json!({
                "id": control_id,
                "permission": {
                    "action": "p1",
                    "toolCallId": "t1",
                    "title": "tool",
                    "options": [],
                    "expiresInMs": 1000,
                },
            });
            ipc::write_frame(&stream, &format!("{permission}\n")).unwrap();
            ipc::write_frame(
                &stream,
                &ipc::ok(
                    control_id,
                    json!({"stopReason": "end_turn", "answer": "done"}),
                ),
            )
            .unwrap();
            drop(stream);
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
        model.connection.pending_page = true;
        link.send(&mut model, Demand::Page(PageDemand::Newest), None, now);
        link.send(
            &mut model,
            Demand::Message(7, "notify".to_owned()),
            None,
            now,
        );
        peer.join().unwrap();
        let deadline = Instant::now() + CONNECT;
        while link.client.as_ref().is_some_and(|client| client.is_alive())
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            link.client
                .as_ref()
                .is_some_and(|client| !client.is_alive()),
            "the peer closure reaches the client"
        );
        assert!(link.control.is_some() && link.page.is_some());
        let generation = model.connection.generation;
        let peers_generation = model.peers.view_generation;

        // The shared cleanup boundary drains the queued permission decline
        // and terminal before clearing every slot and losing the failure.
        link.failed(&mut model);
        assert!(!model.connection.connected);
        assert!(link.client.is_none());
        assert!(link.control.is_none());
        assert!(link.page.is_none());
        assert!(!model.connection.pending_page);
        assert_eq!(model.connection.generation, generation);
        assert!(model.control.note.is_none());
        assert!(model.control.permission_note.is_none());
        let failure = model
            .connection
            .connect_error
            .as_deref()
            .expect("the queued decline failure survives the terminal frame");
        assert!(
            failure.starts_with("permission decline failed: "),
            "{failure}"
        );
        assert!(
            failure.chars().count()
                <= "permission decline failed: ".chars().count() + PEER_ERROR_MAX_CHARS
        );
        assert!(
            crate::board::view::layout::status_lines(&model)
                .iter()
                .any(|line| line.contains(failure)),
            "the connection status renders the failure after cleanup"
        );
        assert!(!link.drain(&mut model, now + Duration::from_secs(1)));
        assert_eq!(
            model.peers.view_generation,
            peers_generation + 1,
            "disconnect cleanup invalidates the Peers view once"
        );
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

    #[test]
    fn reconnect_peer_send_survives_first_snapshot_instance_change() {
        use std::{os::unix::net::UnixListener, thread};

        use crate::ipc::{self, FrameReader, REVISION};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("reconnect.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let first_peer = thread::spawn(move || {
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
            (stream, reader, listener)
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
        let (stream, mut reader, listener) = first_peer.join().unwrap();
        let mut read_op = |expected: &str| {
            let frame = reader.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(value["op"], expected, "got frame {value}");
            value["id"].as_u64().unwrap()
        };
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
        assert_eq!(model.live.instance, "a1");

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
        let old_binding = model.peer_message_gate().expect("fresh peer");
        link.send(
            &mut model,
            Demand::PeerSend(old_binding, "old".to_owned()),
            None,
            now,
        );
        let _old_id = read_op("peer-send");
        assert!(link.peer_send.is_some());
        drop(reader);
        drop(stream);
        let deadline = Instant::now() + CONNECT;
        while model.connection.connected && Instant::now() < deadline {
            link.drain(&mut model, now);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!model.connection.connected);
        assert!(model.peers.disconnect_warning.is_some());

        let second_peer = thread::spawn(move || {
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
        let reconnect_at = now + Duration::from_secs(1);
        link.connect(&mut model, reconnect_at);
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_connect && Instant::now() < deadline {
            link.drain(&mut model, reconnect_at);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.connection.connected);
        assert!(!model.connection.instance_confirmed);
        assert_eq!(
            model.live.instance, "a1",
            "the cached instance stays until a snapshot"
        );
        let (stream2, mut reader2) = second_peer.join().unwrap();
        let mut read_op2 = |expected: &str| {
            let frame = reader2.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(value["op"], expected, "got frame {value}");
            value["id"].as_u64().unwrap()
        };
        let due = model.due_requests(reconnect_at);
        assert!(due.contains(&Demand::Snapshot), "{due:?}");
        assert!(due.contains(&Demand::Peers), "{due:?}");
        link.send(&mut model, Demand::Snapshot, None, reconnect_at);
        let snap_id = read_op2("snapshot");
        link.send(&mut model, Demand::Peers, None, reconnect_at);
        let list_id = read_op2("peers");
        ipc::write_frame(
            &stream2,
            &ipc::ok(
                list_id,
                json!({"peers": [{"peer": "p-live", "status": "working", "title": "live"}]}),
            ),
        )
        .unwrap();
        let deadline = Instant::now() + CONNECT;
        while model.peers.pending_list && Instant::now() < deadline {
            link.drain(&mut model, reconnect_at);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(model.peers.fresh);
        let binding = model
            .peer_message_gate()
            .expect("fresh peer after reconnect");
        assert_eq!(
            binding.instance, "a1",
            "the binding uses the cached instance"
        );
        assert_eq!(binding.generation, model.connection.control_generation);
        link.send(
            &mut model,
            Demand::PeerSend(binding, "hello".to_owned()),
            None,
            reconnect_at,
        );
        let send_id = read_op2("peer-send");
        assert!(link.peer_send.is_some());
        assert!(model.peers.pending_send.is_some());
        assert!(model.peers.disconnect_warning.is_none());

        let mut snap = f8();
        snap["instance"] = json!("b2");
        ipc::write_frame(&stream2, &ipc::ok(snap_id, snap)).unwrap();
        let deadline = Instant::now() + CONNECT;
        while model.connection.pending_snapshot && Instant::now() < deadline {
            link.drain(&mut model, reconnect_at);
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(model.live.instance, "b2");
        assert!(model.connection.snapshot_fresh);
        assert!(model.connection.instance_confirmed);
        assert!(
            model.peers.disconnect_warning.is_none(),
            "the first snapshot must not mark a fresh peer send unconfirmed"
        );
        assert_eq!(
            model
                .peers
                .pending_send
                .as_ref()
                .map(|binding| (binding.generation, binding.instance.as_str())),
            Some((model.connection.control_generation, "b2"))
        );
        assert_eq!(
            link.peer_send
                .as_ref()
                .map(|(binding, _)| (binding.generation, binding.instance.as_str())),
            Some((model.connection.control_generation, "b2"))
        );

        ipc::write_frame(
            &stream2,
            &ipc::ok(
                send_id,
                json!({"outcome": "replied", "reply": "done", "truncated": false}),
            ),
        )
        .unwrap();
        let deadline = Instant::now() + CONNECT;
        while link.peer_send.is_some() && Instant::now() < deadline {
            link.drain(&mut model, reconnect_at);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(link.peer_send.is_none());
        assert!(model.peers.pending_send.is_none());
        assert!(model.peers.disconnect_warning.is_none());
        assert_eq!(
            model
                .peers
                .last_result
                .as_ref()
                .map(|record| &record.result),
            Some(&PeerMessageResult::Outcome(PeerOutcome::Replied {
                reply: "done".to_owned(),
                truncated: false,
            }))
        );
    }
}
