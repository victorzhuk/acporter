use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use serde_json::{Value, json};

use crate::ipc;
use crate::telemetry::{self, Scope, history, journal};

use super::{
    Class, Connection, Op, SubscriberGuard, invalid_workspace, lock, now_millis, unknown_workspace,
};

impl Connection {
    /// One snapshot reply shared by both audiences: the operator shape,
    /// or the analyst's fail-closed projection of it.
    pub(super) fn reply_snapshot(self: &Arc<Self>, id: u64, cwd: Option<&str>, analyst: bool) {
        let resolved = if analyst {
            self.shared.collector.resolve(cwd)
        } else {
            self.shared.collector.scope(cwd)
        };
        let scope = match resolved {
            Ok(scope) => scope,
            Err(()) => {
                let _ = self.write(&invalid_workspace(id), Class::Observation);
                return;
            }
        };
        let snapshot = if analyst {
            self.shared.collector.analyst_snapshot(&scope)
        } else {
            self.shared.collector.snapshot(&scope)
        };
        let _ = self.write(&ipc::ok(id, snapshot), Class::Observation);
    }

    /// One history reply shared by both audiences; the analyst gets the
    /// masked page and a static unavailable code.
    pub(super) fn reply_history(self: &Arc<Self>, id: u64, read: HistoryRead) {
        let HistoryRead {
            cwd,
            workspace,
            source,
            agent,
            controller,
            from,
            to,
            cursor,
            limit,
            analyst,
        } = read;
        let key = match workspace.as_deref() {
            Some(key) => {
                if !self.shared.collector.known_workspace(key) {
                    let _ = self.write(&unknown_workspace(id), Class::Observation);
                    return;
                }
                Some(key.to_owned())
            }
            None => {
                let resolved = if analyst {
                    self.shared.collector.resolve(cwd.as_deref())
                } else {
                    self.shared.collector.scope(cwd.as_deref())
                };
                match resolved {
                    Ok(Scope::Workspace { key, .. }) => Some(key),
                    Ok(Scope::Daemon) => None,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                }
            }
        };
        let query = match cursor {
            Some(cursor) => history::Query::Next {
                cursor,
                cwd_key: key.clone(),
                source,
                agent,
                controller,
            },
            None => history::Query::First {
                partition: match key {
                    Some(key) => history::Partition::Workspace(key),
                    None => history::Partition::Daemon,
                },
                source,
                agent,
                controller,
                from,
                to,
                limit,
            },
        };
        let result = if analyst {
            self.shared
                .collector
                .history(query)
                .map(|value| ipc::ok(id, self.shared.collector.analyst_history_page(value)))
        } else {
            self.shared.collector.history_frame(id, query)
        };
        let reply = match result {
            Ok(frame) => frame,
            Err(history::HistoryError::ForeignCursor) => ipc::error(
                Some(id),
                "foreign_cursor",
                "the cursor belongs to another scope, filter or daemon instance",
            ),
            Err(history::HistoryError::ExpiredCursor) => ipc::error(
                Some(id),
                "expired_cursor",
                "retention removed the page this cursor points to; start a fresh query",
            ),
            Err(history::HistoryError::Unavailable) => {
                let message = if analyst {
                    "history storage is unavailable".to_owned()
                } else {
                    self.shared
                        .collector
                        .history_last_error()
                        .unwrap_or_else(|| "history storage is unavailable".to_owned())
                };
                ipc::error(Some(id), "history_unavailable", &message)
            }
        };
        let _ = self.write(&reply, Class::Observation);
    }

    /// One events page: the scan is bounded by the frozen committed
    /// prefix, the cursor binds to the scope and every filter, and the
    /// reply carries only content-free rows plus gap coverage.
    pub(super) fn reply_events(self: &Arc<Self>, id: u64, read: EventsRead) {
        let EventsRead {
            cwd,
            workspace,
            from,
            to,
            source,
            agent,
            controller,
            instance,
            worker,
            kind,
            limit,
            cursor,
        } = read;
        let cwd_text = match cwd.as_deref().map(Path::new) {
            None => None,
            Some(path) => path.to_str(),
        };
        let key = match workspace.as_deref() {
            Some(key) => {
                if !self.shared.collector.known_workspace(key) {
                    let _ = self.write(&unknown_workspace(id), Class::Observation);
                    return;
                }
                Some(key.to_owned())
            }
            None => {
                if cwd.is_some() && cwd_text.is_none() {
                    let _ = self.write(&invalid_workspace(id), Class::Observation);
                    return;
                }
                // Events are an analyst surface: resolution never
                // registers the workspace.
                match self.shared.collector.resolve(cwd_text) {
                    Ok(Scope::Workspace { key, .. }) => Some(key),
                    Ok(Scope::Daemon) => None,
                    Err(()) => {
                        let _ = self.write(&invalid_workspace(id), Class::Observation);
                        return;
                    }
                }
            }
        };
        let cursors = self.shared.collector.cursors();
        let mut request = journal::ReplayRequest {
            from,
            to: to.unwrap_or_else(now_millis),
            key,
            source,
            agent,
            controller,
            instance,
            worker,
            kind,
            limit: limit.clamp(1, crate::ipc::EVENTS_MAX_LIMIT) as usize,
            prefix: None,
            resume: None,
            floor: 0,
        };
        // A first page with the default `to` still owes the window rule,
        // and the check runs before any scan.
        if cursor.is_none()
            && let Some(message) = ipc::window_error(request.from, request.to)
        {
            let _ = self.write(
                &ipc::error(Some(id), "invalid_request", message),
                Class::Observation,
            );
            return;
        }
        if let Some(token) = cursor.as_deref() {
            let binding = history::Binding {
                operation: history::Operation::Events,
                key: request.key.as_deref(),
                source: request.source.as_deref(),
                agent: request.agent.as_deref(),
                controller: request.controller.as_deref(),
                instance: request.instance.as_deref(),
                worker: request.worker,
                kind: request.kind.as_deref(),
            };
            let taken = lock(&cursors).take(token, &binding);
            let stored = match taken {
                Ok(stored) => stored,
                Err(history::HistoryError::ForeignCursor) => {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "foreign_cursor",
                            "the cursor belongs to another scope, filter or daemon instance",
                        ),
                        Class::Observation,
                    );
                    return;
                }
                Err(_) => {
                    let _ = self.write(
                        &ipc::error(
                            Some(id),
                            "expired_cursor",
                            "retention removed the page this cursor points to; start a fresh query",
                        ),
                        Class::Observation,
                    );
                    return;
                }
            };
            request.from = stored.from;
            request.to = stored.to;
            request.prefix = Some(stored.prefix);
            request.resume = stored.position;
            request.floor = stored.floor;
            request.limit = stored.limit as usize;
        }
        let page = match self.shared.collector.replay(&request) {
            Ok(page) => page,
            Err(journal::ReplayError::Unavailable) => {
                let _ = self.write(
                    &ipc::error(
                        Some(id),
                        "journal_unavailable",
                        "the event journal is unavailable",
                    ),
                    Class::Observation,
                );
                return;
            }
            Err(journal::ReplayError::ExpiredCursor) => {
                // Without a cursor an expired view can only mean storage
                // failed behind the scan; a continuation keeps its code.
                let (code, message) = if cursor.is_none() {
                    ("journal_unavailable", "the event journal is unavailable")
                } else {
                    (
                        "expired_cursor",
                        "retention removed the page this cursor points to; start a fresh query",
                    )
                };
                let _ = self.write(&ipc::error(Some(id), code, message), Class::Observation);
                return;
            }
        };
        let workspace_value = match &request.key {
            None => Value::Null,
            Some(key) => telemetry::analyst_workspace(key),
        };
        let continuation = match page.position.as_ref() {
            Some(position) if page.floor > 0 => {
                let cursor = history::Cursor {
                    operation: history::Operation::Events,
                    key: request.key.clone(),
                    source: request.source.clone(),
                    agent: request.agent.clone(),
                    controller: request.controller.clone(),
                    instance: request.instance.clone(),
                    worker: request.worker,
                    kind: request.kind.clone(),
                    from: request.from,
                    to: request.to,
                    prefix: page.prefix,
                    floor: page.floor,
                    limit: request.limit as u64,
                    position: Some(position.clone()),
                    history: None,
                };
                lock(&cursors).insert(cursor)
            }
            _ => None,
        };
        let reply = ipc::ok(
            id,
            json!({
                "v": 1,
                "workspace": workspace_value,
                "from": request.from,
                "to": request.to,
                "retainedFrom": page.retained_from,
                "events": page.rows,
                "cursor": continuation,
                "coverage": { "gaps": page.gaps, "lost": page.lost },
            }),
        );
        let _ = self.write(&reply, Class::Observation);
    }

    /// Streams observations to one subscriber until the connection dies,
    /// the operation is aborted, or the collector drops the stream.
    pub(super) fn observe(
        self: Arc<Self>,
        id: u64,
        op: Arc<Op>,
        _subscriber: SubscriberGuard,
        receiver: Receiver<Value>,
    ) {
        loop {
            if self.dead.load(Ordering::Acquire) || op.abort.load(Ordering::Acquire) {
                break;
            }
            match receiver.recv_timeout(Duration::from_secs(1)) {
                Ok(value) => {
                    if self.dead.load(Ordering::Acquire) || op.abort.load(Ordering::Acquire) {
                        break;
                    }
                    if self
                        .write(&ipc::observation(id, &value), Class::Observation)
                        .is_err()
                    {
                        break;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

/// One history read shared by the operator and analyst requests; the
/// flag only selects the projection.
pub(super) struct HistoryRead {
    cwd: Option<String>,
    workspace: Option<String>,
    source: Option<String>,
    agent: Option<String>,
    controller: Option<String>,
    from: Option<u64>,
    to: Option<u64>,
    cursor: Option<String>,
    limit: Option<u64>,
    analyst: bool,
}

impl HistoryRead {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        cwd: Option<String>,
        workspace: Option<String>,
        source: Option<String>,
        agent: Option<String>,
        controller: Option<String>,
        from: Option<u64>,
        to: Option<u64>,
        cursor: Option<String>,
        limit: Option<u64>,
        analyst: bool,
    ) -> Self {
        Self {
            cwd,
            workspace,
            source,
            agent,
            controller,
            from,
            to,
            cursor,
            limit,
            analyst,
        }
    }
}

/// One events request resolved to its scope, filters and window; the
/// projection is content-free, so no analyst flag exists.
pub(super) struct EventsRead {
    pub(super) cwd: Option<PathBuf>,
    pub(super) workspace: Option<String>,
    pub(super) from: u64,
    pub(super) to: Option<u64>,
    pub(super) source: Option<String>,
    pub(super) agent: Option<String>,
    pub(super) controller: Option<String>,
    pub(super) instance: Option<String>,
    pub(super) worker: Option<u64>,
    pub(super) kind: Option<String>,
    pub(super) limit: u64,
    pub(super) cursor: Option<String>,
}
