use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use super::{
    data::{
        PEER_ERROR_MAX_CHARS, Page, PeerMessageResult, clean_bounded, parse_page, parse_peers,
        parse_snapshot,
    },
    editor::TextEditor,
    model::{
        Action, BACKOFF, Demand, FEED_MAX_PAGES, FindingsState, Focus, HeaderSelection,
        InspectorLayout, InspectorSplit, MainLine, MainSort, Model, PAGE_EVERY, PEERS_EVERY,
        PageDemand, PageKind, PeerBinding, PeerDisconnectWarning, PeerResultRecord, PeersLoadState,
        SNAPSHOT_EVERY, SourceFilter, StateFilter, TREND_SECONDS, TextFilterSession, View,
        WorkspaceFilter, unix_now_ms,
    },
    view::format::hhmm,
};

impl Model {
    pub(super) fn resize(&mut self, width: u16, height: u16) {
        self.size = Some((width, height));
        if self.main_layout().is_some() && !self.findings_focusable() {
            self.main.focus = Focus::Workers;
        }
        if self.help.open {
            let max = super::view::help::help_max_scroll(self, width, height);
            self.help.scroll = self.help.scroll.min(max);
        }
        self.sync_inspector_scroll();
        self.sync_peer_detail_scroll();
    }

    pub(super) fn connected(&mut self, now: Instant) {
        self.connection.connected = true;
        self.connection.generation += 1;
        self.connection.control_generation += 1;
        self.connection.snapshot_fresh = false;
        self.connection.instance_confirmed = false;
        self.discard_controls();
        self.connection.pending_connect = false;
        self.connection.pending_snapshot = false;
        self.connection.pending_page = false;
        self.connection.pending_feed = false;
        self.live.feed_cursor = None;
        self.live.feed_pages = 0;
        self.live.feed_staged.clear();
        self.history.want_page = Some(PageDemand::Newest);
        self.connection.connect_error = None;
        self.connection.snapshot_error = None;
        self.connection.next_snapshot = Some(now);
        self.connection.next_feed = Some(now);
        self.connection.next_page = Some(now);
        self.connection.next_connect = None;
        self.connection.backoff = 0;
        self.connection.stale_for = None;
        self.peers.view_generation += 1;
        self.peers.fresh = false;
        self.peers.pending_list = false;
        self.peers.next_refresh = None;
        self.discard_unsent_peer_message();
        self.peers.pending_send = None;
        self.peers.last_result = None;
        if self.view == View::Peers {
            self.peers.stale = !self.peers.rows.is_empty();
            if self.peers.available {
                self.peers.want_list = true;
                self.peers.load_state = PeersLoadState::Loading;
                self.peers.error = None;
            } else {
                self.peers.want_list = false;
                self.peers.load_state = PeersLoadState::Failed;
                self.peers.error = Some(
                    "peer messaging unavailable: enable [backends.omp-mesh] or upgrade the daemon"
                        .to_owned(),
                );
            }
        } else {
            self.peers.want_list = false;
        }
    }

    pub(super) fn connect_failed(&mut self, message: String, now: Instant) {
        self.connection.connected = false;
        self.connection.pending_connect = false;
        self.connection.connect_error = Some(format!(
            "daemon: {}",
            clean_bounded(&message, PEER_ERROR_MAX_CHARS)
        ));
        self.schedule_reconnect(now);
    }

    pub(super) fn connection_lost(&mut self, now: Instant) {
        self.connection.connected = false;
        self.connection.pending_connect = false;
        self.connection.snapshot_fresh = false;
        self.discard_controls();
        self.connection.connect_error = None;
        self.connection.snapshot_error = None;
        self.connection.pending_feed = false;
        self.live.feed_staged.clear();
        if !self.live.main_findings.is_empty() {
            self.live.main_findings_stale = true;
        }
        self.peers.view_generation += 1;
        self.peers.fresh = false;
        self.peers.want_list = false;
        self.peers.pending_list = false;
        self.peers.next_refresh = None;
        if !self.peers.rows.is_empty() {
            self.peers.stale = true;
        }
        self.discard_unsent_peer_message();
        self.peers.last_result = None;
        if let Some(pending) = self.peers.pending_send.take() {
            self.peers.disconnect_warning = Some(PeerDisconnectWarning {
                peer_ref: pending.peer_ref,
                label: pending.label,
                warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
            });
        }
        self.schedule_reconnect(now);
    }

    fn schedule_reconnect(&mut self, now: Instant) {
        self.connection.pending_snapshot = false;
        self.connection.pending_page = false;
        self.connection.pending_feed = false;
        let delay = BACKOFF[self.connection.backoff];
        self.connection.backoff = (self.connection.backoff + 1).min(BACKOFF.len() - 1);
        self.connection.next_connect = Some(now + delay);
        self.connection.stale_for = self
            .connection
            .last_live
            .map(|at| now.checked_duration_since(at).unwrap_or_default());
    }

    /// Drops every pending control: each one belongs to the connection it
    /// was armed on, and a recurring worker number never revives it.
    fn discard_controls(&mut self) {
        self.discard_unsent_controls();
        self.control.target = None;
        self.control.activity = None;
        self.control.permission_note = None;
        self.control.note = None;
    }

    /// Drops the controls that have not reached the link yet: the armed
    /// kill, the message editor, and the queued demand.
    fn discard_unsent_controls(&mut self) {
        self.control.due = None;
        self.control.confirm_kill = None;
        self.control.input = None;
        self.control.input_binding = None;
    }

    fn discard_unsent_peer_message(&mut self) {
        self.peers.input = None;
        self.peers.input_binding = None;
        self.peers.due_send = None;
    }

    fn peers_instance_replaced(&mut self) {
        self.peers.view_generation += 1;
        self.peers.fresh = false;
        self.peers.pending_list = false;
        self.peers.next_refresh = None;
        self.peers.stale = !self.peers.rows.is_empty();
        self.peers.last_result = None;
        self.discard_unsent_peer_message();
        if let Some(pending) = self.peers.pending_send.take() {
            self.peers.disconnect_warning = Some(PeerDisconnectWarning {
                peer_ref: pending.peer_ref,
                label: pending.label,
                warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
            });
        }
        if self.view == View::Peers && self.peers.available {
            self.peers.want_list = true;
            self.peers.load_state = PeersLoadState::Loading;
            self.peers.error = None;
        }
    }

    /// Adopts the first confirmed instance for peer bindings created on this
    /// connection. Matching generations may still carry the instance cached
    /// before reconnect; stale generations die.
    fn adopt_peer_bindings(&mut self, instance: &str) {
        let generation = self.connection.control_generation;
        if self
            .peers
            .input_binding
            .as_ref()
            .is_some_and(|binding| binding.generation != generation)
        {
            self.peers.input_binding = None;
            self.peers.input = None;
        } else if let Some(binding) = self.peers.input_binding.as_mut() {
            binding.instance = instance.to_owned();
        }
        if self
            .peers
            .due_send
            .as_ref()
            .is_some_and(|(binding, _)| binding.generation != generation)
        {
            self.peers.due_send = None;
        } else if let Some((binding, _)) = self.peers.due_send.as_mut() {
            binding.instance = instance.to_owned();
        }
        if self
            .peers
            .pending_send
            .as_ref()
            .is_some_and(|binding| binding.generation != generation)
        {
            self.peers.pending_send = None;
        } else if let Some(binding) = self.peers.pending_send.as_mut() {
            binding.instance = instance.to_owned();
        }
        if self
            .peers
            .last_result
            .as_ref()
            .is_some_and(|record| record.binding.generation != generation)
        {
            self.peers.last_result = None;
        } else if let Some(record) = self.peers.last_result.as_mut() {
            record.binding.instance = instance.to_owned();
        }
    }

    /// With an invalid or missing snapshot reply, the cached rows stay for
    /// display, but freshness is revoked and the unsent controls die,
    /// because they may no longer address a live worker. An operation
    /// already in flight keeps its notes and its target.
    pub(super) fn snapshot_invalid(&mut self) {
        self.connection.snapshot_fresh = false;
        self.discard_unsent_controls();
    }

    pub(super) fn next_due(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut consider = |at: Option<Instant>| {
            if let Some(at) = at {
                earliest = Some(earliest.map_or(at, |best| best.min(at)));
            }
        };
        if !self.connection.connected {
            if !self.connection.pending_connect {
                consider(self.connection.next_connect);
            }
            return earliest;
        }
        if !self.connection.pending_snapshot {
            consider(self.connection.next_snapshot);
        }
        if self.control.due.is_some() || self.peers.due_send.is_some() {
            return Some(now);
        }
        if self.peers.available && self.view == View::Peers && !self.peers.pending_list {
            if self.peers.want_list {
                return Some(now);
            }
            consider(self.peers.next_refresh);
        }
        if !self.connection.pending_feed {
            if self.live.feed_cursor.is_some() {
                if self.live.feed_pages < FEED_MAX_PAGES {
                    return Some(now);
                }
            } else {
                consider(self.connection.next_feed);
            }
        }
        if !self.connection.pending_page {
            if self.history.want_page.is_some() {
                return Some(now);
            }
            if self.view == View::History && self.history.page_kind == PageKind::Newest {
                consider(self.connection.next_page);
            }
        }
        earliest
    }

    pub(super) fn tick(&mut self, now: Instant) -> bool {
        self.tick_at(now, unix_now_ms())
    }

    pub(super) fn tick_at(&mut self, now: Instant, now_unix_ms: u64) -> bool {
        let prev_stale = self.connection.stale_for.map(|d| d.as_secs());
        self.connection.stale_for = if self.connection.connected {
            None
        } else {
            self.connection
                .last_live
                .map(|at| now.checked_duration_since(at).unwrap_or_default())
        };
        let next_stale = self.connection.stale_for.map(|d| d.as_secs());
        let prev_rate = self.live.rate;
        self.live.rate = self.turns_per_minute(now);
        let peer_sec_changed = if self.view == View::Peers && !self.peers.rows.is_empty() {
            let changed = (self.peers.now_unix_ms / 1000) != (now_unix_ms / 1000);
            self.peers.now_unix_ms = now_unix_ms;
            changed
        } else {
            false
        };
        prev_stale != next_stale || prev_rate != self.live.rate || peer_sec_changed
    }

    /// Applies one accepted snapshot and reports whether it replaced the
    /// previous daemon instance, so the caller retires that instance's
    /// in-flight control op before any of its frames render.
    pub(super) fn apply_snapshot(&mut self, value: &serde_json::Value, now: Instant) -> bool {
        let Some(parsed) = parse_snapshot(value) else {
            self.connection.snapshot_error =
                Some("snapshot malformed: required fields are missing".to_owned());
            self.snapshot_invalid();
            return false;
        };
        let had_instance = !self.live.instance.is_empty();
        let replaced = parsed.instance != self.live.instance;
        let first_snapshot = !self.connection.instance_confirmed;
        if replaced {
            self.live.series.clear();
            self.main.selection = None;
            self.main.header = None;
            self.control.note = None;
            self.control.activity = None;
            self.discard_controls();
            if first_snapshot {
                self.adopt_peer_bindings(&parsed.instance);
            } else if had_instance {
                self.peers_instance_replaced();
            } else {
                self.adopt_peer_bindings(&parsed.instance);
            }
        } else if first_snapshot {
            self.adopt_peer_bindings(&parsed.instance);
        } else if parsed.turns_completed < self.live.turns_completed {
            self.live.series.clear();
        }
        self.live.instance = parsed.instance;
        self.live.scope_label = parsed.scope_label;
        self.live.sample_age_ms = parsed.sample_age_ms;
        self.live.slots = parsed.slots;
        self.live.rows = parsed.rows;
        self.live.turns_completed = parsed.turns_completed;
        self.live.traffic = parsed.traffic;
        self.live.history_state = parsed.history_state;
        self.live.history_error = parsed.history_error;
        self.live.exporter = parsed.exporter;
        self.live.engines = parsed.engines;
        self.live.known_workspaces = parsed.workspaces;
        self.live.sources = parsed.sources;
        self.connection.snapshot_error = None;
        self.connection.last_live = Some(now);
        if let Some(completed) = parsed.turns_completed {
            self.live.series.push_back((now, completed));
        }
        self.trim_series(now);
        self.connection.snapshot_fresh = true;
        self.connection.instance_confirmed = true;
        if !replaced {
            self.revalidate_unsent_bindings();
        }
        if first_snapshot {
            self.revalidate_unsent_peer_binding();
        }
        self.resolve_selection();
        self.sync_inspector_scroll();
        replaced
    }

    /// Drops unsent controls whose worker the accepted same-instance
    /// snapshot no longer lists: an editor or prompt must not keep
    /// consuming keys for a lost target. A row that merely moves keeps
    /// its binding.
    fn revalidate_unsent_bindings(&mut self) {
        if self
            .control
            .confirm_kill
            .as_ref()
            .is_some_and(|binding| !self.binding_valid(binding))
        {
            self.control.confirm_kill = None;
        }
        if self
            .control
            .input_binding
            .as_ref()
            .is_some_and(|binding| !self.binding_valid(binding))
        {
            self.control.input = None;
            self.control.input_binding = None;
        }
        if self
            .control
            .due
            .as_ref()
            .is_some_and(|(binding, _)| !self.binding_valid(binding))
        {
            self.control.due = None;
        }
    }

    fn trim_series(&mut self, now: Instant) {
        let Some(deadline) = now.checked_sub(Duration::from_secs(TREND_SECONDS)) else {
            return;
        };
        let mut keep = 0;
        for (index, (at, _)) in self.live.series.iter().enumerate() {
            if *at <= deadline {
                keep = index + 1;
            } else {
                break;
            }
        }
        for _ in 0..keep.saturating_sub(1) {
            self.live.series.pop_front();
        }
    }

    /// Keeps the cursor stable across refreshes, filters and folds: an
    /// operator-chosen controller header keeps its line; otherwise the
    /// selected worker keeps the cursor while it stays visible, parks on
    /// its controller header only while a still-matching worker's group
    /// is folded, and otherwise falls back to the first visible waiting
    /// row, then the first visible row; an empty table clears the
    /// selection.
    fn resolve_selection(&mut self) {
        let present = self.controller_names();
        self.main.folded.retain(|name| present.contains(name));
        let lines = self.visible_lines();
        let kept = self
            .main
            .selection
            .as_ref()
            .filter(|(instance, _)| instance == &self.live.instance)
            .and_then(|(_, id)| self.live.rows.iter().position(|row| row.id == *id));
        if let Some(chosen) = self.main.header.take() {
            let header_line = lines
                .iter()
                .position(|line| matches!(line, MainLine::Header(name) if *name == chosen.name));
            let restore = chosen.parked
                && kept.is_some_and(|row_index| {
                    lines
                        .iter()
                        .any(|line| matches!(line, MainLine::Worker(index) if *index == row_index))
                });
            if let (Some(cursor), false) = (header_line, restore) {
                self.main.header = Some(chosen);
                self.main.worker_cursor = cursor;
                return;
            }
        }
        if let Some(row_index) = kept {
            if let Some(cursor) = lines
                .iter()
                .position(|line| matches!(line, MainLine::Worker(index) if *index == row_index))
            {
                self.main.header = None;
                self.main.worker_cursor = cursor;
                return;
            }
            let row = &self.live.rows[row_index];
            let labels = self.workspace_labels();
            let multi = self.controller_names().len() > 1;
            let controller = self
                .main
                .filter
                .matches(row, &labels, multi)
                .then(|| Self::bucket_of(row));
            if let Some(controller) = controller
                && let Some(cursor) = lines
                    .iter()
                    .position(|line| matches!(line, MainLine::Header(name) if *name == controller))
            {
                self.main.header = Some(HeaderSelection {
                    name: controller,
                    parked: true,
                });
                self.main.worker_cursor = cursor;
                return;
            }
        }
        let picked = lines
            .iter()
            .position(|line| {
                matches!(line, MainLine::Worker(index) if self.live.rows[*index].wait_ms.is_some())
            })
            .or_else(|| lines.iter().position(|line| matches!(line, MainLine::Worker(_))));
        match picked {
            Some(cursor) => {
                self.main.header = None;
                if let Some(MainLine::Worker(index)) = lines.get(cursor) {
                    self.main.selection =
                        Some((self.live.instance.clone(), self.live.rows[*index].id));
                }
                self.main.worker_cursor = cursor;
            }
            None => {
                self.main.selection = None;
                self.main.header = None;
                self.main.worker_cursor = 0;
            }
        }
    }

    /// Applies a History page reply; a reply of a superseded generation
    /// is dropped. The Main findings feed never touches this state.
    pub(super) fn apply_page(&mut self, generation: u64, value: &serde_json::Value) -> bool {
        if generation != self.connection.generation {
            return false;
        }
        let Some(parsed) = parse_page(value) else {
            self.history.page_error = Some("history: malformed page reply".to_owned());
            return true;
        };
        self.history.page = Some(Page {
            from: parsed.from,
            to: parsed.to,
            cursor: parsed.cursor,
            rows: parsed.rows,
        });
        self.history.page_error = None;
        true
    }

    /// Applies a Main findings feed reply: the newest 60-minute launch
    /// scope, independent of the History selectors. A window that outgrows
    /// one page continues on its own cursor until the final page or the
    /// page bound, and a malformed reply fails like any other feed fault.
    pub(super) fn apply_feed(&mut self, generation: u64, value: &serde_json::Value) {
        if generation != self.connection.control_generation {
            return;
        }
        let continuation = self.live.feed_cursor.take();
        let envelope = value
            .get("findings")
            .is_some_and(serde_json::Value::is_array);
        let Some(parsed) = envelope.then_some(value).and_then(parse_page) else {
            self.feed_fault("malformed reply");
            return;
        };
        match continuation {
            Some(_) => self.live.feed_staged.extend(parsed.findings),
            None => {
                self.live.feed_staged = parsed.findings;
                self.live.feed_pages = 0;
            }
        }
        self.live.feed_pages += 1;
        let had_cursor = parsed.cursor.is_some();
        let more = parsed
            .cursor
            .filter(|_| self.live.feed_pages < FEED_MAX_PAGES);
        if more.is_some() {
            if self.live.main_findings_state != FindingsState::Ready {
                self.live.main_findings_state = FindingsState::Loading;
            }
            self.live.feed_cursor = more;
        } else {
            self.live.main_findings = std::mem::take(&mut self.live.feed_staged);
            self.live.feed_cursor = None;
            self.live.main_findings_stale = false;
            self.live.main_findings_error = None;
            if had_cursor {
                self.live.main_findings_stale = true;
                self.live.main_findings_error = Some(format!(
                    "findings feed truncated after {} pages",
                    self.live.feed_pages
                ));
            }
            self.live.main_findings_state = FindingsState::Ready;
        }
        self.main.finding_cursor = self
            .main
            .finding_cursor
            .min(self.live.main_findings.len().saturating_sub(1));
        if !self.findings_focusable() {
            self.main.focus = Focus::Workers;
        }
        self.sync_inspector_scroll();
        self.sync_peer_detail_scroll();
    }

    pub(super) fn feed_fault(&mut self, message: &str) {
        self.live.main_findings_state = FindingsState::Failed;
        self.live.main_findings_error = Some(format!(
            "findings feed: {}",
            clean_bounded(message, PEER_ERROR_MAX_CHARS)
        ));
        self.live.feed_cursor = None;
        self.live.feed_pages = 0;
        self.live.feed_staged.clear();
        if !self.findings_focusable() {
            self.main.focus = Focus::Workers;
        }
        if !self.live.main_findings.is_empty() {
            self.live.main_findings_stale = true;
        }
    }

    pub(super) fn page_fault(&mut self, code: &str, message: &str) {
        if code == "expired_cursor" || code == "foreign_cursor" {
            let (from, to) = self
                .history
                .page
                .as_ref()
                .map(|page| (page.from, page.to))
                .unwrap_or((0, 0));
            let span = to.saturating_sub(from);
            let before = from.saturating_sub(span);
            self.history.page_note = Some(format!(
                "History page {}..{} UTC unavailable ({}); showing the newest page",
                hhmm(before),
                hhmm(from),
                clean_bounded(code, PEER_ERROR_MAX_CHARS),
            ));
            self.history.want_page = Some(PageDemand::Newest);
        } else {
            let name = code.strip_prefix("history_").unwrap_or(code);
            self.history.page_error = Some(format!(
                "history {}: {}",
                clean_bounded(name, PEER_ERROR_MAX_CHARS),
                clean_bounded(message, PEER_ERROR_MAX_CHARS),
            ));
        }
    }

    pub(super) fn snapshot_refused(&mut self, message: &str) {
        self.connection.snapshot_error = Some(format!(
            "snapshot refused: {}",
            clean_bounded(message, PEER_ERROR_MAX_CHARS)
        ));
        self.snapshot_invalid();
    }

    pub(super) fn due_requests(&mut self, now: Instant) -> Vec<Demand> {
        let mut due = Vec::new();
        if !self.connection.connected {
            if !self.connection.pending_connect
                && self.connection.next_connect.is_some_and(|at| now >= at)
            {
                self.connection.next_connect = None;
                self.connection.pending_connect = true;
                due.push(Demand::Connect);
            }
            return due;
        }
        if !self.connection.pending_snapshot
            && self.connection.next_snapshot.is_some_and(|at| now >= at)
        {
            self.connection.next_snapshot = Some(now + SNAPSHOT_EVERY);
            self.connection.pending_snapshot = true;
            due.push(Demand::Snapshot);
        }
        if let Some((binding, demand)) = self.control.due.take()
            && self.binding_valid(&binding)
        {
            due.push(demand);
        }
        if self.peers.available
            && self.view == View::Peers
            && !self.peers.pending_list
            && (self.peers.want_list || self.peers.next_refresh.is_some_and(|at| now >= at))
        {
            self.peers.want_list = false;
            self.peers.pending_list = true;
            self.peers.next_refresh = Some(now + PEERS_EVERY);
            due.push(Demand::Peers);
        }
        if let Some((binding, prompt)) = self.peers.due_send.take()
            && self.peer_binding_valid(&binding)
            && self.peers.pending_send.is_none()
        {
            due.push(Demand::PeerSend(binding, prompt));
        }
        if !self.connection.pending_feed
            && self.live.feed_cursor.is_some()
            && self.live.feed_pages < FEED_MAX_PAGES
        {
            self.connection.pending_feed = true;
            due.push(Demand::Feed);
        } else if !self.connection.pending_feed
            && self.live.feed_cursor.is_none()
            && self.connection.next_feed.is_some_and(|at| now >= at)
        {
            self.connection.next_feed = Some(now + PAGE_EVERY);
            self.connection.pending_feed = true;
            self.live.feed_pages = 0;
            self.live.feed_staged.clear();
            due.push(Demand::Feed);
        }
        if !self.connection.pending_page
            && self.history.want_page.is_none()
            && self.view == View::History
            && self.history.page_kind == PageKind::Newest
            && self.connection.next_page.is_some_and(|at| now >= at)
        {
            self.history.want_page = Some(PageDemand::Newest);
        }
        if !self.connection.pending_page
            && let Some(demand) = self.history.want_page.take()
        {
            self.history.page_kind = match demand {
                PageDemand::Newest => PageKind::Newest,
                PageDemand::Cursor(_) => PageKind::Older,
            };
            if demand == PageDemand::Newest {
                self.connection.next_page = Some(now + PAGE_EVERY);
            }
            self.connection.pending_page = true;
            due.push(Demand::Page(demand));
        }
        due
    }

    pub(super) fn handle_paste(&mut self, text: &str) {
        if self.control.confirm_kill.is_some() {
            return;
        }
        if let Some(editor) = self.control.input.as_mut() {
            editor.insert_paste(text);
            return;
        }
        if let Some(editor) = self.peers.input.as_mut() {
            editor.insert_paste(text);
            return;
        }
        if let Some(session) = self.main.filter_session.as_mut() {
            session.editor.insert_paste(text);
            self.main.filter.text = session.editor.text().to_owned();
            self.resolve_selection();
            self.sync_inspector_scroll();
        }
    }

    pub(super) fn handle(&mut self, key: KeyEvent) -> Action {
        if key.kind != KeyEventKind::Press {
            return Action::None;
        }
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Action::Quit;
        }
        self.main.feedback = None;
        self.peers.feedback = None;
        let code = key.code;
        // The kill confirmation handles every key before the shortcut
        // filter: only a plain y confirms, any modified key cancels
        // instead of leaving the kill armed, and the quit keys stay quit.
        if self.control.confirm_kill.is_some() {
            let plain = key.modifiers.is_empty();
            return match code {
                KeyCode::Char('y') if plain => {
                    let binding = self
                        .control
                        .confirm_kill
                        .take()
                        .expect("the confirmation is armed");
                    let worker = binding.worker;
                    self.control.due = Some((binding, Demand::Kill(worker)));
                    Action::None
                }
                KeyCode::Char('q') if plain => Action::Quit,
                _ => {
                    self.control.confirm_kill = None;
                    Action::None
                }
            };
        }
        if matches!(code, KeyCode::Char(_))
            && !key.modifiers.is_empty()
            && key.modifiers != KeyModifiers::SHIFT
        {
            return Action::None;
        }
        // Editors swallow every key before navigation or shortcuts see it.
        if self.control.input.is_some() {
            self.handle_input(code);
            return Action::None;
        }
        if self.peers.input.is_some() {
            self.handle_peer_input(code);
            return Action::None;
        }
        if self.main.filter_session.is_some() {
            self.handle_filter_input(code);
            return Action::None;
        }
        if code == KeyCode::Char('q') {
            return Action::Quit;
        }
        if self.help.open {
            self.handle_help(code);
            return Action::None;
        }
        if code == KeyCode::Char('?') {
            self.help.open = true;
            self.help.scroll = 0;
            return Action::None;
        }
        if code == KeyCode::Esc {
            self.history.page_note = None;
        }
        match self.view {
            View::Main => self.handle_main(code),
            View::Peers => self.handle_peers(code),
            View::History => self.handle_history(code),
        }
        Action::None
    }

    fn handle_help(&mut self, code: KeyCode) {
        let (width, height) = self.size.unwrap_or((80, 24));
        let max = super::view::help::help_max_scroll(self, width, height);
        let page = height.saturating_sub(3).max(1);
        match code {
            KeyCode::Esc | KeyCode::Char('?') => self.help.open = false,
            KeyCode::Up => self.help.scroll = self.help.scroll.saturating_sub(1),
            KeyCode::Down => self.help.scroll = self.help.scroll.saturating_add(1).min(max),
            KeyCode::PageUp => self.help.scroll = self.help.scroll.saturating_sub(page),
            KeyCode::PageDown => {
                self.help.scroll = self.help.scroll.saturating_add(page).min(max);
            }
            KeyCode::Home => self.help.scroll = 0,
            KeyCode::End => self.help.scroll = max,
            _ => {}
        }
    }

    /// The message editor: every key edits until `Esc` cancels or `Enter`
    /// submits, and submitting revalidates the binding before queuing.
    fn handle_input(&mut self, code: KeyCode) {
        if self.control.input.is_none() {
            return;
        }
        match code {
            KeyCode::Esc => {
                self.control.input = None;
                self.control.input_binding = None;
            }
            KeyCode::Enter => {
                let prompt = self
                    .control
                    .input
                    .take()
                    .map(TextEditor::into_text)
                    .unwrap_or_default();
                let binding = self.control.input_binding.take();
                if !prompt.is_empty()
                    && let Some(binding) = binding
                    && self.binding_valid(&binding)
                {
                    let worker = binding.worker;
                    self.control.due = Some((binding, Demand::Message(worker, prompt)));
                }
            }
            KeyCode::Left
            | KeyCode::Right
            | KeyCode::Home
            | KeyCode::End
            | KeyCode::Backspace
            | KeyCode::Delete
            | KeyCode::Char(_) => {
                if let Some(editor) = self.control.input.as_mut() {
                    editor.edit(code);
                }
            }
            _ => {}
        }
    }

    fn handle_filter_input(&mut self, code: KeyCode) {
        match code {
            KeyCode::Enter => {
                self.main.filter_session = None;
            }
            KeyCode::Esc => {
                if let Some(session) = self.main.filter_session.take() {
                    self.main.filter.text = session.previous_text;
                    self.main.selection = session.previous_selection;
                    self.main.header = session.previous_header;
                    self.main.focus = session.previous_focus;
                    self.resolve_selection();
                    if !self.findings_focusable() {
                        self.main.focus = Focus::Workers;
                    }
                    self.sync_inspector_scroll();
                }
            }
            KeyCode::Left | KeyCode::Right | KeyCode::Home | KeyCode::End => {
                if let Some(session) = self.main.filter_session.as_mut() {
                    session.editor.edit(code);
                }
            }
            KeyCode::Backspace | KeyCode::Delete | KeyCode::Char(_) => {
                if let Some(session) = self.main.filter_session.as_mut() {
                    session.editor.edit(code);
                    self.main.filter.text = session.editor.text().to_owned();
                    self.resolve_selection();
                    self.sync_inspector_scroll();
                }
            }
            _ => {}
        }
    }

    fn handle_main(&mut self, code: KeyCode) {
        match code {
            KeyCode::Up => self.move_cursor(-1),
            KeyCode::Down => self.move_cursor(1),
            KeyCode::Home => self.jump_edge(false),
            KeyCode::End => self.jump_edge(true),
            KeyCode::Char('n') => self.jump_next_waiting(),
            KeyCode::Char('g')
                if self.main.focus == Focus::Findings && self.findings_focusable() =>
            {
                self.goto_finding_worker();
            }
            KeyCode::Char('/') => {
                self.main.filter_session = Some(TextFilterSession {
                    editor: TextEditor::single_line(&self.main.filter.text),
                    previous_text: self.main.filter.text.clone(),
                    previous_selection: self.main.selection.clone(),
                    previous_header: self.main.header.clone(),
                    previous_focus: self.main.focus,
                });
                self.main.focus = Focus::Workers;
            }
            KeyCode::Char('c') => {
                self.main.filter.text.clear();
                self.main.filter.workspace = WorkspaceFilter::All;
                self.main.filter.source = SourceFilter::All;
                self.main.filter.state = StateFilter::All;
                self.resolve_selection();
                self.sync_inspector_scroll();
            }
            KeyCode::Tab | KeyCode::BackTab => {
                self.main.focus = match self.main.focus {
                    Focus::Workers if self.findings_focusable() => Focus::Findings,
                    _ => Focus::Workers,
                };
                self.sync_inspector_scroll();
            }
            KeyCode::PageDown => {
                self.main.inspector.scroll = self.main.inspector.scroll.saturating_add(8);
                self.sync_inspector_scroll();
            }
            KeyCode::PageUp => {
                self.main.inspector.scroll = self.main.inspector.scroll.saturating_sub(8)
            }
            KeyCode::Esc => {
                self.main.inspector.overlay = false;
                self.sync_inspector_scroll();
            }
            KeyCode::Enter => match self.main.focus {
                Focus::Workers => match self.visible_lines().get(self.main.worker_cursor) {
                    Some(MainLine::Header(_)) => self.toggle_current_fold(),
                    Some(MainLine::Worker(_)) => self.open_inspector(),
                    None => {}
                },
                Focus::Findings if self.findings_focusable() => self.open_inspector(),
                Focus::Findings => {}
            },
            KeyCode::Char('z') if self.main.focus == Focus::Workers => self.toggle_current_fold(),
            KeyCode::Char('Z') if self.main.focus == Focus::Workers => self.fold_all_toggle(),
            KeyCode::Char('k') => {
                if let Some(binding) = self.control_gate() {
                    self.control.confirm_kill = Some(binding);
                }
            }
            KeyCode::Char('i') => {
                if let Some(binding) = self.control_gate() {
                    let worker = binding.worker;
                    self.control.due = Some((binding, Demand::Interrupt(worker)));
                }
            }
            KeyCode::Char('m') => {
                if let Some(binding) = self.control_gate() {
                    self.control.input = Some(TextEditor::multiline());
                    self.control.input_binding = Some(binding);
                }
            }
            KeyCode::Char('h') => self.open_history(),
            KeyCode::Char('a') if self.peers.available => self.open_peers(),
            KeyCode::Char('f') => {
                let index = StateFilter::CYCLE
                    .iter()
                    .position(|state| *state == self.main.filter.state);
                self.main.filter.state = match index {
                    Some(index) => StateFilter::CYCLE[(index + 1) % StateFilter::CYCLE.len()],
                    None => StateFilter::All,
                };
                self.resolve_selection();
                self.sync_inspector_scroll();
            }
            KeyCode::Char('s') => self.cycle_main_source(),
            KeyCode::Char('w') if self.all => self.cycle_main_workspace(),
            KeyCode::Char('o') => {
                self.main.sort = match self.main.sort {
                    MainSort::IdAsc => MainSort::Priority,
                    MainSort::Priority => MainSort::IdAsc,
                };
                self.resolve_selection();
                self.sync_inspector_scroll();
            }
            KeyCode::Char('p') => {
                let visible = !self.main.inspector.visible;
                self.main.inspector.visible = visible;
                if !visible {
                    self.main.inspector.overlay = false;
                }
                if self.main_layout().is_some() && !self.findings_focusable() {
                    self.main.focus = Focus::Workers;
                }
                self.sync_inspector_scroll();
            }
            KeyCode::Char('v') => {
                let effective = self.main_layout().and_then(|layout| layout.effective_split);
                self.main.inspector.layout = match self.main.inspector.layout {
                    InspectorLayout::Auto => match effective {
                        Some(InspectorSplit::Right) => InspectorLayout::Bottom,
                        Some(InspectorSplit::Bottom) => InspectorLayout::Right,
                        None => InspectorLayout::Right,
                    },
                    InspectorLayout::Right => InspectorLayout::Bottom,
                    InspectorLayout::Bottom => InspectorLayout::Right,
                };
                if self.main_layout().is_some() && !self.findings_focusable() {
                    self.main.focus = Focus::Workers;
                }
                self.sync_inspector_scroll();
            }
            _ => {}
        }
    }

    /// A control op reached the link: its worker owns the notes now, so
    /// the previous operation's notes retire with the dispatch.
    pub(super) fn control_dispatched(&mut self, worker: u64) {
        self.control.target = Some(worker);
        self.control.activity = None;
        self.control.note = None;
        self.control.permission_note = None;
    }

    /// A second control while one is in flight: the attempt is dropped
    /// and the in-flight operation's notes stay visible.
    pub(super) fn control_refused_busy(&mut self, worker: u64) {
        if self.control.note.is_none() {
            self.control.note = Some((worker, "control busy".to_owned()));
        }
    }

    /// Enter on a worker or finding: restores the preferred split when
    /// the current terminal geometry fits it, otherwise opens the
    /// temporary full-content overlay without changing saved visibility.
    fn open_inspector(&mut self) {
        if let Some(layout) = self.main_layout() {
            if self
                .preferred_split(layout.fits_right, layout.fits_bottom)
                .is_some()
            {
                self.main.inspector.visible = true;
                self.main.inspector.overlay = false;
            } else {
                self.main.inspector.overlay = true;
            }
        }
        self.sync_inspector_scroll();
        self.sync_peer_detail_scroll();
    }

    /// Folds or unfolds the controller of the current line; a no-op while
    /// the table is flat.
    fn toggle_current_fold(&mut self) {
        if self.filtered_groups().len() <= 1 {
            return;
        }
        let name = match self.visible_lines().get(self.main.worker_cursor) {
            Some(MainLine::Header(name)) => Some(name.clone()),
            Some(MainLine::Worker(index)) => self.live.rows.get(*index).map(Self::bucket_of),
            None => None,
        };
        if let Some(name) = name {
            if self.main.folded.contains(&name) {
                self.main.folded.remove(&name);
            } else {
                self.main.folded.insert(name);
            }
            self.resolve_selection();
        }
        self.sync_inspector_scroll();
    }

    /// Folds every controller while any is unfolded, else unfolds all; a
    /// no-op while the table is flat.
    fn fold_all_toggle(&mut self) {
        let names: BTreeSet<String> = self.filtered_groups().into_keys().collect();
        if names.len() <= 1 {
            return;
        }
        if names.iter().any(|name| !self.main.folded.contains(name)) {
            self.main.folded = names;
        } else {
            self.main.folded.clear();
        }
        self.resolve_selection();
        self.sync_inspector_scroll();
    }

    /// Cycles the Main source selector without any new request.
    fn cycle_main_source(&mut self) {
        let next = match &self.main.filter.source {
            SourceFilter::All => self.live.sources.first().cloned(),
            SourceFilter::Name(current) => {
                let index = self.live.sources.iter().position(|name| name == current);
                match index {
                    Some(index) if index + 1 < self.live.sources.len() => {
                        self.live.sources.get(index + 1).cloned()
                    }
                    _ => None,
                }
            }
        };
        self.main.filter.source = match next {
            Some(name) => SourceFilter::Name(name),
            None => SourceFilter::All,
        };
        self.resolve_selection();
        self.sync_inspector_scroll();
    }

    /// Cycles the Main workspace selector over the known workspace keys
    /// without any new request.
    fn cycle_main_workspace(&mut self) {
        let keys = self.workspace_keys();
        let next = match &self.main.filter.workspace {
            WorkspaceFilter::All => keys.first().cloned(),
            WorkspaceFilter::Key(current) => {
                let index = keys.iter().position(|key| key == current);
                match index {
                    Some(index) if index + 1 < keys.len() => keys.get(index + 1).cloned(),
                    _ => None,
                }
            }
        };
        self.main.filter.workspace = match next {
            Some(key) => WorkspaceFilter::Key(key),
            None => WorkspaceFilter::All,
        };
        self.resolve_selection();
        self.sync_inspector_scroll();
    }

    /// Resets the inspector scroll on a target change and clamps it to
    /// the content length on a refresh of the same target.
    fn sync_inspector_scroll(&mut self) {
        let key = self.inspector_key();
        if self.main.inspector.target != key {
            self.main.inspector.target = key;
            self.main.inspector.scroll = 0;
            return;
        }
        if self.main.inspector.target.is_none() {
            return;
        }
        let labels = self.workspace_labels();
        let (_, lines) = super::view::inspector::inspector_content(self, &labels);
        let layout = self.main_layout();
        let Some(area) = layout.as_ref().and_then(|layout| layout.inspector) else {
            return;
        };
        let overlay = layout.as_ref().is_some_and(|layout| layout.overlay);
        let max = super::view::inspector::inspector_max_scroll(self, area, &lines, overlay);
        self.main.inspector.scroll = self.main.inspector.scroll.min(max);
    }

    fn handle_history(&mut self, code: KeyCode) {
        match code {
            KeyCode::Esc => self.view = View::Main,
            KeyCode::Char('h') => self.open_history(),
            KeyCode::PageDown | KeyCode::Right => self.request_newest(),
            KeyCode::PageUp | KeyCode::Left => {
                if self.connection.pending_page || self.history.want_page.is_some() {
                    return;
                }
                if let Some(token) = self
                    .history
                    .page
                    .as_ref()
                    .and_then(|page| page.cursor.clone())
                {
                    self.connection.generation += 1;
                    self.history.page_note = None;
                    self.history.want_page = Some(PageDemand::Cursor(token));
                }
            }
            KeyCode::Char('w') if self.all => self.cycle_workspace(),
            KeyCode::Char('s') => self.cycle_source(),
            _ => {}
        }
    }

    pub(super) fn open_peers(&mut self) {
        self.view = View::Peers;
        self.peers.view_generation += 1;
        self.peers.fresh = false;
        self.peers.stale = !self.peers.rows.is_empty();
        self.peers.error = None;
        self.peers.load_state = PeersLoadState::Loading;
        self.peers.pending_list = false;
        self.peers.want_list = true;
        self.peers.next_refresh = None;
        self.peers.detail_overlay = false;
        self.peers.feedback = None;
        self.sync_peer_detail_scroll();
    }

    pub(super) fn close_peers(&mut self) {
        self.view = View::Main;
        self.peers.view_generation += 1;
        self.peers.fresh = false;
        self.peers.want_list = false;
        self.peers.pending_list = false;
        self.peers.next_refresh = None;
        self.peers.detail_overlay = false;
        self.discard_unsent_peer_message();
    }

    pub(super) fn apply_peers(
        &mut self,
        view_gen: u64,
        conn_gen: u64,
        value: &serde_json::Value,
        now_unix_ms: u64,
    ) -> bool {
        if view_gen != self.peers.view_generation
            || conn_gen != self.connection.control_generation
            || self.view != View::Peers
        {
            return false;
        }
        let Some(parsed) = parse_peers(value) else {
            self.peers_fault("malformed", "peer list reply is malformed");
            return false;
        };
        self.peers.rows = parsed;
        self.peers.now_unix_ms = now_unix_ms;
        self.peers.fresh = true;
        self.peers.stale = false;
        self.peers.error = None;
        self.peers.load_state = PeersLoadState::Ready;
        self.resolve_peer_selection();
        self.revalidate_unsent_peer_binding();
        self.sync_peer_detail_scroll();
        true
    }

    pub(super) fn peers_fault(&mut self, code: &str, message: &str) {
        self.peers.fresh = false;
        self.peers.load_state = PeersLoadState::Failed;
        self.peers.stale = !self.peers.rows.is_empty();
        self.peers.error = Some(format!(
            "{}: {}",
            clean_bounded(code, PEER_ERROR_MAX_CHARS),
            clean_bounded(message, PEER_ERROR_MAX_CHARS)
        ));
        self.discard_unsent_peer_message();
    }

    pub(super) fn peer_send_dispatched(&mut self, binding: PeerBinding) {
        self.peers.pending_send = Some(binding);
        self.peers.last_result = None;
        self.peers.disconnect_warning = None;
        self.peers.feedback = None;
    }

    pub(super) fn peer_send_refused_busy(&mut self) {
        self.peers.feedback = Some("peer message already pending".to_owned());
    }

    pub(super) fn apply_peer_send_result(
        &mut self,
        binding: &PeerBinding,
        result: PeerMessageResult,
    ) -> bool {
        if binding.generation != self.connection.control_generation
            || binding.instance != self.live.instance
        {
            return false;
        }
        self.peers.pending_send = None;
        self.peers.disconnect_warning = None;
        let reset_scroll = self.selected_peer().and_then(|row| row.peer_ref.as_deref())
            == Some(binding.peer_ref.as_str());
        self.peers.last_result = Some(PeerResultRecord {
            binding: binding.clone(),
            result,
        });
        if reset_scroll {
            self.peers.detail_scroll = 0;
        }
        self.sync_peer_detail_scroll();
        true
    }

    fn resolve_peer_selection(&mut self) {
        if self.peers.rows.is_empty() {
            self.peers.cursor = 0;
            self.peers.selected_ref = None;
            return;
        }
        if let Some(selected_ref) = &self.peers.selected_ref
            && let Some(pos) = self
                .peers
                .rows
                .iter()
                .position(|row| row.peer_ref.as_deref() == Some(selected_ref.as_str()))
        {
            self.peers.cursor = pos;
            return;
        }
        self.peers.cursor = self.peers.cursor.min(self.peers.rows.len() - 1);
        self.peers.selected_ref = self.peers.rows[self.peers.cursor].peer_ref.clone();
    }

    fn revalidate_unsent_peer_binding(&mut self) {
        if let Some(binding) = self.peers.input_binding.clone() {
            if !self.peer_binding_valid(&binding) {
                self.peers.input = None;
                self.peers.input_binding = None;
            } else if let Some(idx) = self
                .peers
                .rows
                .iter()
                .position(|row| row.peer_ref.as_deref() == Some(binding.peer_ref.as_str()))
            {
                let label = self.peer_display_label(idx);
                if let Some(active) = self.peers.input_binding.as_mut() {
                    active.label = label;
                }
            }
        }
        if self
            .peers
            .due_send
            .as_ref()
            .is_some_and(|(binding, _)| !self.peer_binding_valid(binding))
        {
            self.peers.due_send = None;
        }
    }

    fn sync_peer_detail_scroll(&mut self) {
        let key = self.peer_detail_key();
        if self.peers.detail_target != key {
            self.peers.detail_target = key;
            self.peers.detail_scroll = 0;
            return;
        }
        if self.peers.detail_target.is_none() {
            return;
        }
        let Some(layout) = self.peers_layout() else {
            return;
        };
        let Some(area) = layout.detail else {
            return;
        };
        let (_, lines) = super::view::peers::peer_detail_content(self);
        let max = super::view::peers::peer_detail_max_scroll(self, area, &lines, layout.overlay);
        self.peers.detail_scroll = self.peers.detail_scroll.min(max);
    }

    fn handle_peers(&mut self, code: KeyCode) {
        match code {
            KeyCode::Esc => {
                if self.peers.detail_overlay {
                    self.peers.detail_overlay = false;
                    self.sync_peer_detail_scroll();
                } else {
                    self.close_peers();
                }
            }
            KeyCode::Up if !self.peers.detail_overlay => self.move_peer_cursor(-1),
            KeyCode::Down if !self.peers.detail_overlay => self.move_peer_cursor(1),
            KeyCode::Home if !self.peers.detail_overlay && !self.peers.rows.is_empty() => {
                self.peers.cursor = 0;
                self.peers.selected_ref = self.peers.rows[0].peer_ref.clone();
                self.sync_peer_detail_scroll();
            }
            KeyCode::End if !self.peers.detail_overlay && !self.peers.rows.is_empty() => {
                let last = self.peers.rows.len() - 1;
                self.peers.cursor = last;
                self.peers.selected_ref = self.peers.rows[last].peer_ref.clone();
                self.sync_peer_detail_scroll();
            }
            KeyCode::PageDown => {
                self.peers.detail_scroll = self.peers.detail_scroll.saturating_add(8);
                self.sync_peer_detail_scroll();
            }
            KeyCode::PageUp => {
                self.peers.detail_scroll = self.peers.detail_scroll.saturating_sub(8);
            }
            KeyCode::Enter
                if !self.peers.detail_overlay
                    && !self.peers.rows.is_empty()
                    && self
                        .peers_layout()
                        .is_some_and(|layout| layout.effective_split.is_none()) =>
            {
                self.peers.detail_overlay = true;
                self.sync_peer_detail_scroll();
            }
            KeyCode::Char('m') => {
                if self.peers.pending_send.is_some() || self.peers.due_send.is_some() {
                    self.peers.feedback = Some("peer message already pending".to_owned());
                } else if let Some(binding) = self.peer_message_gate() {
                    self.peers.input = Some(TextEditor::multiline());
                    self.peers.input_binding = Some(binding);
                } else if self.peers.fresh
                    && self.connection.connected
                    && self.selected_peer().is_some()
                {
                    self.peers.feedback = Some("peer has no reference".to_owned());
                }
            }
            _ => {}
        }
    }

    fn move_peer_cursor(&mut self, delta: isize) {
        if self.peers.rows.is_empty() {
            return;
        }
        let next = self.peers.cursor as isize + delta;
        if next >= 0 {
            let next = next as usize;
            if next < self.peers.rows.len() {
                self.peers.cursor = next;
                self.peers.selected_ref = self.peers.rows[next].peer_ref.clone();
                self.sync_peer_detail_scroll();
            }
        }
    }

    fn handle_peer_input(&mut self, code: KeyCode) {
        if self.peers.input.is_none() {
            return;
        }
        match code {
            KeyCode::Esc => {
                self.peers.input = None;
                self.peers.input_binding = None;
            }
            KeyCode::Left => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.move_left();
                }
            }
            KeyCode::Right => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.move_right();
                }
            }
            KeyCode::Home => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.move_home();
                }
            }
            KeyCode::End => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.move_end();
                }
            }
            KeyCode::Backspace => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.backspace();
                }
            }
            KeyCode::Delete => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.delete();
                }
            }
            KeyCode::Enter => {
                let prompt = self
                    .peers
                    .input
                    .take()
                    .map(TextEditor::into_text)
                    .unwrap_or_default();
                let binding = self.peers.input_binding.take();
                if !prompt.is_empty()
                    && let Some(binding) = binding
                    && self.peer_binding_valid(&binding)
                    && self.peers.pending_send.is_none()
                    && self.peers.due_send.is_none()
                {
                    self.peers.due_send = Some((binding, prompt));
                }
            }
            KeyCode::Char(c) => {
                if let Some(editor) = self.peers.input.as_mut() {
                    editor.insert_char(c);
                }
            }
            _ => {}
        }
    }

    fn open_history(&mut self) {
        self.view = View::History;
        self.history.want_page = Some(PageDemand::Newest);
    }

    fn request_newest(&mut self) {
        self.connection.generation += 1;
        self.history.page_note = None;
        self.history.want_page = Some(PageDemand::Newest);
    }

    fn cycle_workspace(&mut self) {
        let keys = self.workspace_keys();
        let next = match &self.history.filter.workspace {
            WorkspaceFilter::All => keys.first().cloned(),
            WorkspaceFilter::Key(current) => {
                let index = keys.iter().position(|key| key == current);
                match index {
                    Some(index) if index + 1 < keys.len() => keys.get(index + 1).cloned(),
                    _ => None,
                }
            }
        };
        self.history.filter.workspace = match next {
            Some(key) => WorkspaceFilter::Key(key),
            None => WorkspaceFilter::All,
        };
        self.request_newest();
    }

    fn cycle_source(&mut self) {
        let next = match &self.history.filter.source {
            SourceFilter::All => self.live.sources.first().cloned(),
            SourceFilter::Name(current) => {
                let index = self.live.sources.iter().position(|name| name == current);
                match index {
                    Some(index) if index + 1 < self.live.sources.len() => {
                        self.live.sources.get(index + 1).cloned()
                    }
                    _ => None,
                }
            }
        };
        self.history.filter.source = match next {
            Some(name) => SourceFilter::Name(name),
            None => SourceFilter::All,
        };
        self.request_newest();
    }

    fn select_worker_line(&mut self, cursor: usize, lines: &[MainLine]) {
        self.main.worker_cursor = cursor;
        match lines.get(cursor) {
            Some(MainLine::Worker(index)) => {
                self.main.header = None;
                if let Some(row) = self.live.rows.get(*index) {
                    self.main.selection = Some((self.live.instance.clone(), row.id));
                }
            }
            Some(MainLine::Header(name)) => {
                self.main.header = Some(HeaderSelection {
                    name: name.clone(),
                    parked: false,
                });
            }
            None => {}
        }
    }

    fn jump_edge(&mut self, end: bool) {
        match self.main.focus {
            Focus::Workers => {
                let lines = self.visible_lines();
                if lines.is_empty() {
                    return;
                }
                let target = if end { lines.len() - 1 } else { 0 };
                self.select_worker_line(target, &lines);
            }
            Focus::Findings => {
                if !self.findings_focusable() || self.live.main_findings.is_empty() {
                    return;
                }
                self.main.finding_cursor = if end {
                    self.live.main_findings.len() - 1
                } else {
                    0
                };
            }
        }
        self.sync_inspector_scroll();
        self.sync_peer_detail_scroll();
    }

    fn jump_next_waiting(&mut self) {
        let lines = self.visible_lines();
        if lines.is_empty() {
            self.main.feedback = Some("no visible worker waits".to_owned());
            return;
        }
        let start = if self.main.focus == Focus::Workers {
            (self.main.worker_cursor + 1) % lines.len()
        } else {
            self.main.worker_cursor.min(lines.len() - 1)
        };
        for offset in 0..lines.len() {
            let pos = (start + offset) % lines.len();
            if let MainLine::Worker(index) = lines[pos]
                && self.live.rows[index].wait_ms.is_some()
            {
                self.main.focus = Focus::Workers;
                self.select_worker_line(pos, &lines);
                self.sync_inspector_scroll();
                return;
            }
        }
        self.main.feedback = Some("no visible worker waits".to_owned());
    }

    fn goto_finding_worker(&mut self) {
        let Some(finding) = self.live.main_findings.get(self.main.finding_cursor) else {
            return;
        };
        let Some((instance, id)) = finding.worker_ref.as_ref() else {
            self.main.feedback = Some("finding has no worker reference".to_owned());
            return;
        };
        let id = *id;
        if instance != &self.live.instance {
            self.main.feedback = Some(format!("worker {id} is from another daemon instance"));
            return;
        }
        let Some(row_index) = self.live.rows.iter().position(|row| row.id == id) else {
            self.main.feedback = Some(format!("worker {id} is no longer live"));
            return;
        };
        let lines = self.visible_lines();
        if let Some(pos) = lines
            .iter()
            .position(|line| matches!(line, MainLine::Worker(index) if *index == row_index))
        {
            self.main.focus = Focus::Workers;
            self.select_worker_line(pos, &lines);
            self.sync_inspector_scroll();
            return;
        }
        let labels = self.workspace_labels();
        let multi = self.controller_names().len() > 1;
        let row = &self.live.rows[row_index];
        if !self.main.filter.matches(row, &labels, multi) {
            self.main.feedback = Some(format!("worker {id} is hidden by filters"));
        } else {
            self.main.feedback = Some(format!(
                "worker {id} is hidden in folded group {}",
                Self::bucket_of(row)
            ));
        }
    }

    fn move_cursor(&mut self, delta: isize) {
        match self.main.focus {
            Focus::Workers => {
                let lines = self.visible_lines();
                let next = self.main.worker_cursor as isize + delta;
                if next >= 0 {
                    let next = next as usize;
                    if next < lines.len() {
                        self.select_worker_line(next, &lines);
                    }
                }
            }
            Focus::Findings => {
                if !self.findings_focusable() {
                    return;
                }
                let next = self.main.finding_cursor as isize + delta;
                if next >= 0 {
                    let next = next as usize;
                    if next < self.live.main_findings.len() {
                        self.main.finding_cursor = next;
                    }
                }
            }
        }
        self.sync_inspector_scroll();
        self.sync_peer_detail_scroll();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{
        model::ControlBinding,
        tests::{
            binding, ctrl, f8, grouped, grouped_model, key, line_names, model_with_f8, page_value,
            visible_ids, worker,
        },
    };
    use serde_json::{Value, json};

    #[test]
    fn an_instance_change_drops_the_stale_control_note_activity_and_arming() {
        let (mut model, now) = model_with_f8();
        model.control.note = Some((7, "closed".to_owned()));
        model.control.activity = Some("Thought: stale".to_owned());
        model.control.due = Some((binding(&model, 7), Demand::Message(7, "stale".to_owned())));
        model.control.confirm_kill = Some(binding(&model, 7));
        model.control.target = Some(7);
        let mut next = f8();
        next["instance"] = json!("b2");
        assert!(model.apply_snapshot(&next, now));
        assert_eq!(model.control.note, None);
        assert_eq!(model.control.activity, None);
        assert_eq!(model.control.due, None);
        assert_eq!(model.control.confirm_kill, None);
        assert_eq!(model.control.target, None);
        let mut same = f8();
        same["instance"] = json!("b2");
        assert!(!model.apply_snapshot(&same, now));
        assert_eq!(model.live.instance, "b2");
    }

    #[test]
    fn turns_per_minute_counts_the_trailing_sixty_seconds() {
        let mut model = Model::new(false);
        let t = Instant::now();
        let mut older = f8();
        older["turns"]["completed"] = json!(10);
        model.apply_snapshot(&older, t - Duration::from_secs(90));
        let mut middle = f8();
        middle["turns"]["completed"] = json!(12);
        model.apply_snapshot(&middle, t - Duration::from_secs(45));
        let mut latest = f8();
        latest["turns"]["completed"] = json!(17);
        model.apply_snapshot(&latest, t);
        assert_eq!(model.turns_per_minute(t), Some(7));
        let mut sparse = Model::new(false);
        sparse.connected(t);
        let mut first = f8();
        first["turns"]["completed"] = json!(4);
        sparse.apply_snapshot(&first, t - Duration::from_secs(30));
        let mut second = f8();
        second["turns"]["completed"] = json!(9);
        sparse.apply_snapshot(&second, t);
        assert_eq!(sparse.turns_per_minute(t), None);
        let mut renamed = f8();
        renamed["instance"] = json!("b2");
        model.apply_snapshot(&renamed, t);
        assert_eq!(model.turns_per_minute(t), None);
    }

    #[test]
    fn late_pages_of_an_old_generation_are_discarded() {
        let mut model = Model::new(false);
        model.connection.generation = 2;
        model.history.page_note = Some("kept".to_owned());
        let page = page_value(600, 660, Some("tok"), "marker");
        assert!(!model.apply_page(1, &page));
        assert!(model.history.page.is_none());
        assert_eq!(model.history.page_note.as_deref(), Some("kept"));
        assert!(model.live.main_findings.is_empty());
    }

    #[test]
    fn expired_cursor_reloads_the_newest_page_and_marks_the_interval() {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.history.page = Some(Page {
            from: 600,
            to: 660,
            cursor: Some("tok1".to_owned()),
            rows: Vec::new(),
        });
        model.page_fault("expired_cursor", "retention removed the page");
        assert_eq!(
            model.history.page_note.as_deref(),
            Some(
                "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page"
            )
        );
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Page(PageDemand::Newest)), "{due:?}");
    }

    #[test]
    fn dynamic_error_fields_are_sanitized_and_bounded() {
        let mut model = Model::new(false);
        let now = Instant::now();
        let hostile = "bad\x1b[31mred\x1b]0;title\x07 \u{202e}evil\u{200f} \u{2066}bidi\u{2069} ";
        let long = hostile.repeat(40);

        model.connect_failed(long.clone(), now);
        let error = model
            .connection
            .connect_error
            .as_deref()
            .expect("connect error");
        assert!(
            error.starts_with("daemon: ") && error.ends_with('…'),
            "{error:?}"
        );
        assert!(!error.chars().any(crate::board::data::hostile), "{error:?}");
        assert!(error.contains('\u{FFFD}'), "{error:?}");
        assert!(
            error.chars().count() <= "daemon: ".chars().count() + PEER_ERROR_MAX_CHARS,
            "{error:?}"
        );

        model.feed_fault(&long);
        let error = model
            .live
            .main_findings_error
            .as_deref()
            .expect("feed error");
        assert!(
            error.starts_with("findings feed: ") && error.ends_with('…'),
            "{error:?}"
        );
        assert!(!error.chars().any(crate::board::data::hostile), "{error:?}");
        assert!(error.contains('\u{FFFD}'), "{error:?}");
        assert!(
            error.chars().count() <= "findings feed: ".chars().count() + PEER_ERROR_MAX_CHARS,
            "{error:?}"
        );

        model.snapshot_refused(&long);
        let error = model
            .connection
            .snapshot_error
            .as_deref()
            .expect("snapshot error");
        assert!(
            error.starts_with("snapshot refused: ") && error.ends_with('…'),
            "{error:?}"
        );
        assert!(!error.chars().any(crate::board::data::hostile), "{error:?}");
        assert!(error.contains('\u{FFFD}'), "{error:?}");
        assert!(
            error.chars().count() <= "snapshot refused: ".chars().count() + PEER_ERROR_MAX_CHARS,
            "{error:?}"
        );

        model.peers_fault(&long, &long);
        let error = model.peers.error.as_deref().expect("peers error");
        let (code, message) = error.split_once(": ").expect("code and message");
        assert!(code.ends_with('…'), "{code:?}");
        assert!(message.ends_with('…'), "{message:?}");
        assert!(code.contains('\u{FFFD}'), "{code:?}");
        assert!(message.contains('\u{FFFD}'), "{message:?}");
        assert!(!error.chars().any(crate::board::data::hostile), "{error:?}");
        assert!(code.chars().count() <= PEER_ERROR_MAX_CHARS, "{code:?}");
        assert!(
            message.chars().count() <= PEER_ERROR_MAX_CHARS,
            "{message:?}"
        );

        model.page_fault("history_bad", &long);
        let error = model.history.page_error.as_deref().expect("page error");
        assert!(error.starts_with("history bad: "), "{error:?}");
        assert!(error.ends_with('…'), "{error:?}");
        assert!(!error.chars().any(crate::board::data::hostile), "{error:?}");
        assert!(error.contains('\u{FFFD}'), "{error:?}");
        assert!(
            error.chars().count() <= "history bad: ".chars().count() + PEER_ERROR_MAX_CHARS,
            "{error:?}"
        );

        let mut raw = Model::new(false);
        raw.page_fault("expired_cursor\x1b[31m", "retention removed the page");
        assert!(raw.history.page_note.is_none(), "raw code does not match");
        assert!(raw.history.want_page.is_none(), "no newest-page reload");
        let error = raw
            .history
            .page_error
            .as_deref()
            .expect("sanitized page error");
        assert!(
            error.starts_with("history expired_cursor\u{FFFD}[31m: "),
            "{error:?}"
        );

        raw.page_fault("foreign_cursor", "retention removed the page");
        assert_eq!(
            raw.history.page_note.as_deref(),
            Some(
                "History page 00:00..00:00 UTC unavailable (foreign_cursor); showing the newest page"
            )
        );
        assert_eq!(raw.history.want_page, Some(PageDemand::Newest));
    }

    #[test]
    fn fold_all_and_enter_on_a_header_toggle_folds() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('Z')));
        assert_eq!(
            line_names(&model),
            ["header:agy", "header:codex", "header:unknown"]
        );
        model.handle(key(KeyCode::Char('Z')));
        assert_eq!(
            line_names(&model),
            [
                "header:agy",
                "worker:3",
                "header:codex",
                "worker:7",
                "header:unknown",
                "worker:9"
            ]
        );
        // resolve_selection parks the cursor on the waiting worker 7; one
        // Up reaches the codex header.
        model.handle(key(KeyCode::Up));
        assert!(matches!(
            model.visible_lines().get(model.main.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            line_names(&model),
            [
                "header:agy",
                "worker:3",
                "header:codex",
                "header:unknown",
                "worker:9"
            ]
        );
        model.handle(key(KeyCode::Enter));
        assert!(model.main.folded.is_empty());
    }

    #[test]
    fn a_selection_survives_a_refresh_while_its_controller_is_folded() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('z')));
        let now = Instant::now();
        model.apply_snapshot(&grouped(), now);
        let instance = model.live.instance.clone();
        assert_eq!(model.main.selection, Some((instance, 7)));
        assert!(matches!(
            model.visible_lines().get(model.main.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
    }

    #[test]
    fn pending_controls_die_with_the_connection_and_wait_for_a_fresh_snapshot() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 9)));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.connection_lost(now);
        assert_eq!(
            model.control.confirm_kill, None,
            "a disconnect drops the armed confirmation"
        );
        assert_eq!(
            model.control.input, None,
            "a disconnect drops the editor buffer"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.control.due, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.control.due, None, "the stale i queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.control.due, None, "a table Enter queues nothing");
        assert_eq!(
            model.main.inspector.target.as_deref(),
            Some("w:a1:9"),
            "the Enter selects the cached live row"
        );
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill, None,
            "arming waits for the snapshot"
        );
        model.connected(now);
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.control.due, None, "the hello restores no control");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill, None,
            "arming waits for the snapshot"
        );
        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill,
            Some(binding(&model, 9)),
            "a fresh snapshot re-arms the surviving selection"
        );
        model.handle(key(KeyCode::Char('n')));
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(
            model.handle(key(KeyCode::Char('q'))),
            Action::None,
            "q types into the editor"
        );
        assert_eq!(
            model.control.input.as_ref().map(|editor| editor.text()),
            Some("q")
        );
        assert_eq!(model.handle(ctrl(KeyCode::Char('c'))), Action::Quit);
        model.handle(key(KeyCode::Esc));
        assert_eq!(
            model.handle(key(KeyCode::Char('q'))),
            Action::Quit,
            "q quits once the editor is closed"
        );
    }

    #[test]
    fn an_instance_change_on_the_same_link_discards_pending_controls() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 9)));
        let stale = binding(&model, 9);
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        let mut moved = f8();
        moved["instance"] = json!("moved");
        model.apply_snapshot(&moved, now);
        assert_eq!(
            model.control.confirm_kill, None,
            "the instance change drops the armed confirmation"
        );
        assert_eq!(
            model.control.input, None,
            "the instance change drops the editor buffer"
        );
        assert!(
            !model.binding_valid(&stale),
            "the armed binding still names the dropped instance"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.control.due, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.main.inspector.target.as_deref(),
            Some("w:moved:7"),
            "the Enter selects the fallback row of the new instance"
        );
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 7), Demand::Interrupt(7))),
            "controls re-arm against the new instance only"
        );
    }

    #[test]
    fn a_refused_or_malformed_snapshot_revokes_freshness_and_unsent_controls() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('i')));
        assert!(model.control.due.is_some(), "the interrupt queues");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 9)));
        model.control.target = Some(7);
        model.control.permission_note = Some((7, "permission declined".to_owned()));
        model.control.note = Some((7, "permission declined".to_owned()));

        model.snapshot_refused("daemon busy");
        assert!(
            !model.connection.snapshot_fresh,
            "a refusal revokes freshness"
        );
        assert_eq!(
            model.control.confirm_kill, None,
            "a refusal drops the armed kill"
        );
        assert_eq!(model.control.due, None, "a refusal drops the queued demand");
        assert_eq!(
            model.connection.snapshot_error.as_deref(),
            Some("snapshot refused: daemon busy")
        );
        assert_eq!(model.control.target, Some(7), "the in-flight op survives");
        assert_eq!(
            model.control.permission_note,
            Some((7, "permission declined".to_owned())),
            "the in-flight op keeps its note"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.control.due, None, "the stale y queues nothing");

        model.apply_snapshot(&f8(), now);
        assert!(model.connection.snapshot_fresh);
        assert_eq!(
            model.connection.snapshot_error, None,
            "a valid sample clears the fault"
        );
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        assert_eq!(
            model.control.input_binding,
            Some(binding(&model, 9)),
            "the editor re-arms on the valid sample"
        );
        model.snapshot_refused("daemon busy");
        assert!(!model.connection.snapshot_fresh);
        assert_eq!(model.control.input, None, "a refusal drops the editor");
        assert_eq!(model.control.input_binding, None);

        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        let mut malformed = f8();
        malformed
            .as_object_mut()
            .expect("the fixture is an object")
            .remove("workers");
        assert!(!model.apply_snapshot(&malformed, now));
        assert!(
            !model.connection.snapshot_fresh,
            "malformed data revokes freshness"
        );
        assert_eq!(
            model.control.confirm_kill, None,
            "malformed data drops the armed kill"
        );
        assert_eq!(
            model.connection.snapshot_error.as_deref(),
            Some("snapshot malformed: required fields are missing")
        );
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill, None,
            "arming waits for a valid sample"
        );

        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill,
            Some(binding(&model, 9)),
            "a valid sample re-arms the surviving selection"
        );
    }

    #[test]
    fn empty_snapshot_instance_is_rejected_without_clearing_cached_state() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('i')));
        model.handle(key(KeyCode::Char('k')));
        assert!(model.control.due.is_some(), "the interrupt queues");
        assert!(model.control.confirm_kill.is_some(), "the kill arms");
        let instance = model.live.instance.clone();
        let rows = model.live.rows.len();
        let mut empty = f8();
        empty["instance"] = json!("");
        assert!(!model.apply_snapshot(&empty, now));
        assert_eq!(model.live.instance, instance, "cached instance stays");
        assert_eq!(model.live.rows.len(), rows, "cached rows stay");
        assert!(!model.connection.snapshot_fresh, "freshness revokes");
        assert!(model.control.due.is_none(), "the unsent control dies");
        assert!(model.control.confirm_kill.is_none());
    }

    #[test]
    fn a_same_instance_snapshot_drops_unsent_controls_of_lost_workers() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        assert_eq!(
            model.control.input_binding,
            Some(binding(&model, 9)),
            "the editor binds worker 9"
        );

        let mut lost = f8();
        let workers = lost["workers"]
            .as_array()
            .expect("the fixture rows")
            .clone();
        lost["workers"] = Value::Array(workers[..2].to_vec());
        assert!(
            !model.apply_snapshot(&lost, now),
            "the same instance replaces the rows only"
        );
        assert_eq!(
            model.control.input, None,
            "the lost target closes the editor"
        );
        assert_eq!(model.control.input_binding, None);

        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill,
            Some(binding(&model, 7)),
            "the kill re-arms on the surviving waiting row"
        );
        model.apply_snapshot(&lost, now);
        assert_eq!(
            model.control.confirm_kill,
            Some(binding(&model, 7)),
            "a fresh snapshot listing the worker keeps its armed control"
        );
        let mut moved = lost;
        moved["workers"] = Value::Array(vec![workers[1].clone(), workers[0].clone()]);
        model.apply_snapshot(&moved, now);
        assert_eq!(
            model.control.confirm_kill,
            Some(binding(&model, 7)),
            "a worker that merely moves keeps its armed control"
        );
        let mut gone = moved;
        gone["workers"] = Value::Array(vec![workers[0].clone()]);
        model.apply_snapshot(&gone, now);
        assert_eq!(
            model.control.confirm_kill, None,
            "the lost target dismisses the armed prompt"
        );
    }

    #[test]
    fn a_kill_confirmation_confirms_a_plain_y_and_cancels_otherwise() {
        let (mut model, _) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.handle(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL)),
            Action::None,
        );
        assert_eq!(
            model.control.confirm_kill, None,
            "a modified key cancels instead of staying armed"
        );
        assert_eq!(model.control.due, None, "the cancelled kill queues nothing");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.handle(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::SHIFT)),
            Action::None,
        );
        assert_eq!(model.control.confirm_kill, None, "only a plain y confirms");
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 7), Demand::Kill(7))),
            "a plain y queues the kill"
        );
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.handle(key(KeyCode::Char('q'))),
            Action::Quit,
            "q quits inside the confirmation"
        );
    }

    #[test]
    fn a_busy_attempt_keeps_the_in_flight_permission_note() {
        let (mut model, _) = model_with_f8();
        model.control.available = true;
        model.control.target = Some(7);
        model.control.permission_note =
            Some((7, "permission declined (approve via CLI)".to_owned()));
        model.control.note = Some((7, "permission declined (approve via CLI)".to_owned()));
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.control.due.as_ref().map(|(_, demand)| demand),
            Some(&Demand::Interrupt(7)),
            "the busy attempt queues once"
        );
        model.control_refused_busy(3);
        assert_eq!(
            model
                .control
                .permission_note
                .as_ref()
                .map(|(_, text)| text.as_str()),
            Some("permission declined (approve via CLI)"),
            "the busy refusal keeps the decline note"
        );
        assert_eq!(
            model.control.note.as_ref().map(|(_, text)| text.as_str()),
            Some("permission declined (approve via CLI)"),
            "the busy refusal keeps the footer note"
        );
        model.control.note = None;
        model.control_refused_busy(3);
        assert_eq!(
            model
                .control
                .note
                .as_ref()
                .map(|(worker, text)| (*worker, text.as_str())),
            Some((3, "control busy")),
            "a quiet attempt notes itself for its own worker"
        );
        model.control_dispatched(3);
        assert_eq!(model.control.target, Some(3));
        assert_eq!(model.control.note, None, "a dispatch retires the old notes");
        assert_eq!(model.control.permission_note, None);
    }

    #[test]
    fn a_reconnect_without_the_capability_drops_armed_controls() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 7)));
        model.control.available = false;
        model.connected(now);
        assert_eq!(
            model.control.confirm_kill, None,
            "a hello without the capability drops the armed kill"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.control.due, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill, None,
            "arming waits for the capability and a fresh sample"
        );
    }

    #[test]
    fn the_feed_follows_bounded_continuations_of_the_frozen_window() {
        let (mut model, now) = model_with_f8();
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Feed), "{due:?}");
        model.connection.pending_feed = false;
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, Some("tok-1"), "permission_deadline"),
        );
        assert_eq!(model.live.feed_cursor.as_deref(), Some("tok-1"));
        assert_eq!(
            model.live.main_findings_state,
            FindingsState::Loading,
            "a partial window is not complete"
        );
        assert!(
            model.live.main_findings.is_empty(),
            "a partial window does not publish staged rows"
        );
        assert_eq!(model.live.feed_staged.len(), 1);
        let due = model.due_requests(now);
        assert_eq!(
            due,
            vec![Demand::Feed],
            "the continuation goes out at once: {due:?}"
        );
        model.connection.pending_feed = false;
        model.apply_feed(
            model.connection.control_generation,
            &page_value(540, 600, None, "possible_loop_execute"),
        );
        assert_eq!(
            model.live.main_findings_state,
            FindingsState::Ready,
            "the final page completes the window"
        );
        assert_eq!(
            model.live.main_findings.len(),
            2,
            "the continuation keeps both pages"
        );
        assert!(model.live.feed_staged.is_empty());
        assert_eq!(model.live.feed_cursor, None);
        assert!(
            model.due_requests(now).is_empty(),
            "a complete window waits for the next tick"
        );
    }

    #[test]
    fn a_window_that_outlasts_the_page_bound_stops_and_marks_the_gap() {
        let (mut model, _) = model_with_f8();
        model.live.feed_pages = FEED_MAX_PAGES - 1;
        model.live.feed_cursor = Some("tok-mid".to_owned());
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, Some("tok-last"), "permission_deadline"),
        );
        assert_eq!(model.live.main_findings_state, FindingsState::Ready);
        assert_eq!(model.live.feed_cursor, None, "the bound drops the cursor");
        assert!(
            model.live.main_findings_stale,
            "the truncated window shows a gap"
        );
        assert_eq!(
            model.live.main_findings_error.as_deref(),
            Some("findings feed truncated after 16 pages")
        );
    }

    #[test]
    fn staged_feed_rows_are_discarded_on_failure_disconnect_and_new_chain() {
        let (mut model, now) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "old_complete"),
        );
        assert_eq!(model.live.main_findings.len(), 1);
        model.apply_feed(
            model.connection.control_generation,
            &page_value(660, 720, Some("tok-1"), "staged_one"),
        );
        assert_eq!(model.live.main_findings.len(), 1);
        assert_eq!(
            model.live.main_findings[0].rule, "old_complete",
            "staged rows stay hidden until completion"
        );
        assert_eq!(model.live.feed_staged.len(), 1);

        model.apply_feed(model.connection.control_generation, &json!({"bogus": true}));
        assert_eq!(model.live.main_findings.len(), 1);
        assert_eq!(model.live.main_findings[0].rule, "old_complete");
        assert!(model.live.feed_staged.is_empty());
        assert_eq!(model.live.main_findings_state, FindingsState::Failed);
        assert!(model.live.main_findings_stale);
        assert!(
            model
                .live
                .main_findings_error
                .as_deref()
                .is_some_and(|error| error.contains("malformed reply"))
        );

        model.apply_feed(
            model.connection.control_generation,
            &page_value(660, 720, Some("tok-2"), "staged_two"),
        );
        assert_eq!(model.live.feed_staged.len(), 1);
        assert_eq!(model.live.main_findings[0].rule, "old_complete");
        model.live.feed_cursor = None;
        model.apply_feed(
            model.connection.control_generation,
            &page_value(540, 600, None, "newer_complete"),
        );
        assert_eq!(model.live.feed_staged.len(), 0);
        assert_eq!(model.live.main_findings.len(), 1);
        assert_eq!(
            model.live.main_findings[0].rule, "newer_complete",
            "a new chain replaces the staging buffer instead of extending it"
        );

        model.apply_feed(
            model.connection.control_generation,
            &page_value(660, 720, Some("tok-3"), "disconnect_stage"),
        );
        assert_eq!(model.live.feed_staged.len(), 1);
        model.connection_lost(now + Duration::from_secs(1));
        assert!(model.live.feed_staged.is_empty());
        assert_eq!(model.live.main_findings.len(), 1);
        assert_eq!(model.live.main_findings[0].rule, "newer_complete");
        assert!(model.live.main_findings_stale);
    }

    #[test]
    fn active_feed_cursor_takes_priority_over_a_due_fresh_refresh() {
        let (mut model, now) = model_with_f8();
        model.connection.next_snapshot = Some(now + SNAPSHOT_EVERY);
        model.connection.next_feed = Some(now);
        model.connection.next_page = Some(now + PAGE_EVERY);
        model.connection.pending_snapshot = false;
        model.connection.pending_feed = false;
        model.connection.pending_page = false;
        model.history.want_page = None;
        model.live.feed_cursor = Some("tok-active".to_owned());
        model.live.feed_pages = 1;
        model.live.feed_staged.clear();
        assert_eq!(model.next_due(now), Some(now));
        let due = model.due_requests(now);
        assert_eq!(
            due.iter().filter(|demand| **demand == Demand::Feed).count(),
            1,
            "{due:?}"
        );
        assert_eq!(model.live.feed_cursor.as_deref(), Some("tok-active"));
        assert_eq!(model.live.feed_pages, 1);
        assert_eq!(model.connection.next_feed, Some(now));
    }

    #[test]
    fn malformed_page_reply_keeps_cache_and_sets_error() {
        let mut model = Model::new(false);
        model.connection.generation = 3;
        model.history.page = Some(Page {
            from: 600,
            to: 660,
            cursor: Some("tok".to_owned()),
            rows: Vec::new(),
        });
        assert!(model.apply_page(3, &json!({"not": "a page"})));
        assert!(model.history.page.is_some());
        assert_eq!(
            model.history.page_error.as_deref(),
            Some("history: malformed page reply")
        );
    }

    #[test]
    fn duplicate_older_history_navigation_is_ignored_while_pending() {
        let (mut model, _) = model_with_f8();
        model.view = View::History;
        model.history.page = Some(Page {
            from: 600,
            to: 660,
            cursor: Some("tok".to_owned()),
            rows: Vec::new(),
        });
        model.history.want_page = None;
        model.connection.pending_page = true;
        let generation = model.connection.generation;
        model.handle(key(KeyCode::PageUp));
        assert_eq!(model.connection.generation, generation);
        assert_eq!(model.history.want_page, None);
        model.connection.pending_page = false;
        model.handle(key(KeyCode::Left));
        assert_eq!(model.connection.generation, generation + 1);
        assert_eq!(
            model.history.want_page,
            Some(PageDemand::Cursor("tok".to_owned()))
        );
        model.handle(key(KeyCode::PageUp));
        assert_eq!(model.connection.generation, generation + 1);
    }

    #[test]
    fn control_bindings_dispatch_only_while_still_valid() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 9), Demand::Interrupt(9)))
        );
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Interrupt(9)), "{due:?}");
        assert_eq!(model.control.due, None, "dispatch is single-flight");
        assert!(
            !model.binding_valid(&ControlBinding {
                generation: model.connection.control_generation - 1,
                instance: model.live.instance.clone(),
                worker: 9,
            }),
            "a stale generation never dispatches"
        );

        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 9), Demand::Kill(9)))
        );
        let mut shrunk = f8();
        shrunk["workers"] = json!([shrunk["workers"][0], shrunk["workers"][1]]);
        model.apply_snapshot(&shrunk, now);
        let due = model.due_requests(now);
        assert!(!due.contains(&Demand::Kill(9)), "{due:?}");
        assert_eq!(
            model.control.due, None,
            "the dead binding is dropped, not retried"
        );

        model.handle(key(KeyCode::Char('m')));
        for c in "note".chars() {
            model.handle(key(KeyCode::Char(c)));
        }
        let mut lone = f8();
        lone["workers"] = json!([lone["workers"][0]]);
        model.apply_snapshot(&lone, now);
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.control.due, None,
            "a submit to a vanished worker queues nothing"
        );
        assert_eq!(model.control.input, None);
    }

    #[test]
    fn priority_ties_break_toward_the_lower_display_id() {
        let mut value = f8();
        value["workers"] = json!([
            worker(21, Some("pi"), "busy"),
            worker(13, Some("pi"), "busy"),
            worker(31, Some("codex"), "idle"),
            worker(27, Some("codex"), "idle"),
        ]);
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        assert_eq!(
            visible_ids(&model),
            [13, 21, 27, 31],
            "IdAsc renders the display ids in order"
        );
        model.handle(key(KeyCode::Char('o')));
        assert_eq!(
            visible_ids(&model),
            [13, 21, 27, 31],
            "equal rank and activity tie on the display id"
        );
    }

    #[test]
    fn paste_safety_respects_input_layer_order() {
        let (mut model, _) = model_with_f8();
        model.control.available = true;

        // Paste outside an editor starts no action.
        model.handle_paste("qkimh/?c");
        assert_eq!(model.control.due, None);
        assert_eq!(model.control.confirm_kill, None);
        assert!(model.control.input.is_none());
        assert!(!model.help.open);
        assert_eq!(model.view, View::Main);

        // Paste containing 'y' during kill confirmation sends no kill.
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 7)));
        model.handle_paste("y\r");
        assert_eq!(model.control.due, None);
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 7)));
        model.handle(key(KeyCode::Char('?')));
        assert_eq!(model.control.confirm_kill, None);
        assert!(
            !model.help.open,
            "? cancels kill confirm without opening help"
        );

        // Multiline paste in message editor strips hostile chars, retains \n/\t,
        // and submits only on explicit Enter.
        model.handle(key(KeyCode::Char('m')));
        model.handle_paste("line1\x00\x07\x1b\u{202e}\r\nline2\tend");
        assert_eq!(model.control.due, None, "paste alone never submits");
        assert_eq!(
            model.control.input.as_ref().map(TextEditor::text),
            Some("line1\nline2\tend")
        );
        model.handle(key(KeyCode::Char('?')));
        assert_eq!(
            model.control.input.as_ref().map(TextEditor::text),
            Some("line1\nline2\tend?")
        );
        assert!(!model.help.open);
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.control.due,
            Some((
                binding(&model, 7),
                Demand::Message(7, "line1\nline2\tend?".to_owned())
            ))
        );

        // Single-line text filter converts pasted newlines/tabs to spaces.
        model.handle(key(KeyCode::Char('/')));
        model.handle_paste("co\r\ndex\t");
        assert_eq!(model.main.filter.text, "co dex ");
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.main.filter.text, "");
    }

    #[test]
    fn filter_noop_edits_reset_scrolled_finding_but_cursor_moves_preserve_it() {
        let scrolled = || {
            let (mut model, _) = model_with_f8();
            model.apply_feed(
                model.connection.control_generation,
                &page_value(600, 660, None, "rule_a"),
            );
            model.resize(120, 40);
            model.handle(key(KeyCode::Char('p')));
            assert!(!model.main.inspector.visible);
            model.handle(key(KeyCode::Enter));
            assert!(model.main.inspector.visible);
            model.handle(key(KeyCode::Char('v')));
            assert_eq!(model.main.inspector.layout, InspectorLayout::Bottom);
            model.resize(46, 10);
            model.handle(key(KeyCode::Tab));
            assert_eq!(model.main.focus, Focus::Findings);
            model.handle(key(KeyCode::Enter));
            assert!(model.main.inspector.overlay);
            model.handle(key(KeyCode::PageDown));
            assert_eq!(model.main.inspector.scroll, 3);
            model.handle(key(KeyCode::Esc));
            assert!(!model.main.inspector.overlay);
            model.resize(120, 40);
            assert_eq!(model.main.inspector.scroll, 2);
            model
        };

        for code in [KeyCode::Backspace, KeyCode::Delete, KeyCode::Char('\n')] {
            let mut model = scrolled();
            model.handle(key(KeyCode::Char('/')));
            model.handle(key(code));
            model.handle(key(KeyCode::Esc));
            assert_eq!(model.main.focus, Focus::Findings);
            assert_eq!(model.main.filter.text, "");
            assert_eq!(model.main.inspector.scroll, 0);
        }

        let mut model = scrolled();
        model.handle(key(KeyCode::Char('/')));
        for code in [KeyCode::Left, KeyCode::Right, KeyCode::Home, KeyCode::End] {
            model.handle(key(code));
        }
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.main.focus, Focus::Findings);
        assert_eq!(model.main.filter.text, "");
        assert_eq!(model.main.inspector.scroll, 2);
    }

    #[test]
    fn multiline_message_editor_obeys_all_pending_control_safety_rules() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        let open_edited = |model: &mut Model| {
            model.handle(key(KeyCode::Char('m')));
            model.handle_paste("first\nsecond");
            model.handle(key(KeyCode::Left));
            model.handle(key(KeyCode::Left));
            model.handle(key(KeyCode::Char('X')));
            assert_eq!(
                model.control.input.as_ref().map(TextEditor::text),
                Some("first\nsecoXnd")
            );
        };

        // Reorder preserves bound target and full edited multiline buffer.
        open_edited(&mut model);
        let mut reorder = f8();
        reorder["workers"][0]["permissionWaitMs"] = json!(1000);
        model.apply_snapshot(&reorder, now);
        assert_eq!(model.control.input_binding, Some(binding(&model, 7)));
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.control.due,
            Some((
                binding(&model, 7),
                Demand::Message(7, "first\nsecoXnd".into())
            ))
        );
        model.control.due = None;

        // Lost target dismisses editor without sending to another worker.
        open_edited(&mut model);
        let mut lost = f8();
        lost["workers"] = json!([lost["workers"][0]]);
        model.apply_snapshot(&lost, now);
        assert!(model.control.input.is_none());
        assert_eq!(model.control.input_binding, None);
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.control.due, None);

        // Malformed and refused snapshots revoke freshness and drop buffer.
        model.apply_snapshot(&f8(), now);
        open_edited(&mut model);
        model.snapshot_refused("busy");
        assert!(model.control.input.is_none());
        model.apply_snapshot(&f8(), now);
        open_edited(&mut model);
        let mut malformed = f8();
        malformed.as_object_mut().unwrap().remove("workers");
        model.apply_snapshot(&malformed, now);
        assert!(model.control.input.is_none());

        // Disconnect drops buffer; reconnect + fresh snapshot never sends stale text.
        model.apply_snapshot(&f8(), now);
        open_edited(&mut model);
        model.connection_lost(now);
        assert!(model.control.input.is_none());
        model.connected(now);
        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.control.due, None);

        // Instance change drops buffer and refuses stale binding.
        open_edited(&mut model);
        let mut replaced = f8();
        replaced["instance"] = json!("b2");
        model.apply_snapshot(&replaced, now);
        assert!(model.control.input.is_none());
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.control.due, None);
    }

    #[test]
    fn tick_and_next_due_avoid_idle_redraws_and_busy_loops() {
        let mut model = Model::new(false);
        let t0 = Instant::now();
        model.connected(t0);
        model.connection.pending_snapshot = true;
        model.connection.next_snapshot = Some(t0);
        model.connection.pending_feed = true;
        model.connection.next_feed = Some(t0);
        model.connection.pending_page = true;
        // Expired timers while requests are already in-flight must not return Some(now).
        assert_eq!(model.next_due(t0 + Duration::from_secs(5)), None);
        assert!(!model.tick(t0 + Duration::from_millis(250)));

        model.connection.pending_snapshot = false;
        assert_eq!(model.next_due(t0 + Duration::from_secs(5)), Some(t0));

        // Disconnected stale_for reports dirty only on whole-second changes.
        model.connection.last_live = Some(t0);
        model.connection.connected = false;
        model.connection.stale_for = Some(Duration::from_secs(1));
        assert!(!model.tick(t0 + Duration::from_millis(1200)));
        assert!(model.tick(t0 + Duration::from_millis(2100)));
    }

    #[test]
    fn resize_before_redraw_drives_inspector_focus_scroll_and_requests() {
        let (mut model, now) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );

        model.resize(120, 40);
        model.handle(key(KeyCode::Char('p')));
        assert!(!model.main.inspector.visible);
        model.handle(key(KeyCode::Enter));
        assert!(model.main.inspector.visible);
        assert!(!model.main.inspector.overlay);
        assert_eq!(model.main.inspector.target.as_deref(), Some("w:a1:7"));

        model.handle(key(KeyCode::Char('v')));
        assert_eq!(model.main.inspector.layout, InspectorLayout::Bottom);

        model.resize(46, 10);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.main.focus, Focus::Findings);
        model.handle(key(KeyCode::Enter));
        assert!(model.main.inspector.overlay);
        assert_eq!(model.main.focus, Focus::Findings);
        assert!(
            model
                .main
                .inspector
                .target
                .as_deref()
                .is_some_and(|key| key.starts_with("f:")),
            "finding overlay keeps its target key at 46x10"
        );
        model.handle(key(KeyCode::PageDown));
        assert_eq!(model.main.inspector.scroll, 3);
        model.handle(key(KeyCode::Esc));
        assert!(!model.main.inspector.overlay);

        model.resize(120, 40);
        assert_eq!(model.main.inspector.scroll, 2);
        model.handle(key(KeyCode::Char('v')));
        assert_eq!(model.main.inspector.layout, InspectorLayout::Right);
        assert_eq!(model.main.inspector.scroll, 0);
        model.connection_lost(now);
        assert!(model.due_requests(now).is_empty());
        model.connected(now + Duration::from_secs(1));
        model.resize(52, 10);
        let due = model.due_requests(now + Duration::from_secs(1));
        assert!(due.contains(&Demand::Snapshot));
        assert!(due.contains(&Demand::Feed));
        assert!(due.contains(&Demand::Page(PageDemand::Newest)));
    }

    #[test]
    fn peer_view_gate_refresh_stale_rows_and_esc_restoration() {
        let (mut model, now) = model_with_f8();
        model.resize(120, 40);
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        model.main.filter.source = SourceFilter::Name("codex".to_owned());
        model.main.focus = Focus::Findings;
        let saved_selection = model.main.selection.clone();

        // Older daemon without peerMessaging ignores 'a'.
        model.handle(key(KeyCode::Char('a')));
        assert_eq!(model.view, View::Main);
        assert!(!model.due_requests(now).contains(&Demand::Peers));

        // Advertised capability opens Attached peers and requests immediately.
        model.peers.available = true;
        model.handle(key(KeyCode::Char('a')));
        assert_eq!(model.view, View::Peers);
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Peers), "{due:?}");
        assert!(
            !model
                .due_requests(now + Duration::from_secs(4))
                .contains(&Demand::Peers)
        );
        model.peers.pending_list = false;
        assert!(
            model
                .due_requests(now + PEERS_EVERY)
                .contains(&Demand::Peers)
        );
        model.peers.pending_list = false;

        // Reorder preserves selected peer reference.
        let g = model.peers.view_generation;
        let cg = model.connection.control_generation;
        model.apply_peers(
            g,
            cg,
            &json!({
                "peers": [
                    {"peer": "p-aaa", "status": "idle", "title": "dup"},
                    {"peer": "p-bbb", "status": "working", "title": "dup"},
                    {"status": "idle", "title": "noref"}
                ]
            }),
            1_000_000,
        );
        assert!(model.peers.fresh);
        model.handle(key(KeyCode::Down));
        assert_eq!(model.peers.selected_ref.as_deref(), Some("p-bbb"));
        model.apply_peers(
            g,
            cg,
            &json!({
                "peers": [
                    {"peer": "p-bbb", "status": "working", "title": "dup"},
                    {"peer": "p-aaa", "status": "idle", "title": "dup"},
                    {"status": "idle", "title": "noref"}
                ]
            }),
            1_005_000,
        );
        assert_eq!(model.peers.cursor, 0);
        assert_eq!(model.peers.selected_ref.as_deref(), Some("p-bbb"));
        assert_ne!(model.peer_display_label(0), model.peer_display_label(1));

        // Unaddressable peer cannot open message editor.
        model.handle(key(KeyCode::End));
        model.handle(key(KeyCode::Char('m')));
        assert!(model.peers.input.is_none());
        assert!(
            model
                .peers
                .feedback
                .as_deref()
                .is_some_and(|s| s.contains("peer has no reference"))
        );

        // Mesh fault keeps cached rows stale while Main snapshot/control stay fresh.
        model.control.available = true;
        model.peers_fault("mesh_unavailable", "omp offline");
        assert!(model.peers.stale);
        assert!(!model.peers.fresh);
        assert_eq!(model.peers.rows.len(), 3);
        assert!(model.connection.snapshot_fresh);

        // Esc stops polling and restores Main selection, filters, and focus.
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.view, View::Main);
        assert_eq!(model.main.selection, saved_selection);
        assert_eq!(
            model.main.filter.source,
            SourceFilter::Name("codex".to_owned())
        );
        assert_eq!(model.main.focus, Focus::Findings);
        assert!(
            !model
                .due_requests(now + Duration::from_secs(30))
                .contains(&Demand::Peers)
        );

        // Late response after close+reopen is ignored and keeps messaging disabled.
        let old_gen = model.peers.view_generation;
        model.handle(key(KeyCode::Char('a')));
        assert!(!model.apply_peers(
            old_gen,
            cg,
            &json!({"peers": [{"peer": "p-old", "status": "idle"}]}),
            1_010_000
        ));
        assert!(!model.peers.fresh);
        assert!(model.peer_message_gate().is_none());
    }

    #[test]
    fn peer_message_binding_independent_slot_and_disconnect_rules() {
        let (mut model, now) = model_with_f8();
        model.control.available = true;
        model.peers.available = true;
        model.open_peers();
        let g = model.peers.view_generation;
        let cg = model.connection.control_generation;
        let list = json!({
            "peers": [
                {"peer": "p-one", "status": "idle", "title": "alpha"},
                {"peer": "p-two", "status": "working", "title": "beta"}
            ]
        });
        model.apply_peers(g, cg, &list, 1_000_000);

        // Reorder preserves open editor target.
        model.handle(key(KeyCode::Char('m')));
        model.handle_paste("line1\nline2");
        let reordered = json!({
            "peers": [
                {"peer": "p-two", "status": "working", "title": "beta"},
                {"peer": "p-one", "status": "idle", "title": "alpha"}
            ]
        });
        model.apply_peers(g, cg, &reordered, 1_001_000);
        assert_eq!(
            model
                .peers
                .input_binding
                .as_ref()
                .map(|b| b.peer_ref.as_str()),
            Some("p-one")
        );
        model.handle(key(KeyCode::Enter));
        let due = model.due_requests(now);
        let send = due
            .iter()
            .find_map(|d| match d {
                Demand::PeerSend(b, p) => Some((b.clone(), p.clone())),
                _ => None,
            })
            .expect("peer send queued once");
        assert_eq!(send.0.peer_ref, "p-one");
        assert_eq!(send.1, "line1\nline2");
        assert!(
            model
                .due_requests(now)
                .iter()
                .all(|d| !matches!(d, Demand::PeerSend(..)))
        );

        // While peer message waits: second m refused locally, worker kill still works.
        model.peer_send_dispatched(send.0.clone());
        model.handle(key(KeyCode::Char('m')));
        assert!(model.peers.input.is_none());
        assert_eq!(
            model.peers.feedback.as_deref(),
            Some("peer message already pending")
        );
        model.handle(key(KeyCode::Esc));
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert!(model.due_requests(now).contains(&Demand::Kill(7)));

        // Result arrives while on Main; reopening shows result for original target with no resend.
        model.apply_peer_send_result(
            &send.0,
            PeerMessageResult::Outcome(crate::board::data::PeerOutcome::Replied {
                reply: "ok reply".to_owned(),
                truncated: false,
            }),
        );
        model.handle(key(KeyCode::Char('a')));
        assert_eq!(
            model
                .peers
                .last_result
                .as_ref()
                .map(|r| r.binding.peer_ref.as_str()),
            Some("p-one")
        );
        assert!(
            model
                .due_requests(now)
                .iter()
                .all(|d| !matches!(d, Demand::PeerSend(..)))
        );

        // Lost peer, failed refresh, disconnect, and instance replacement discard editor drafts.
        model.apply_peers(model.peers.view_generation, cg, &list, 1_002_000);
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.apply_peers(
            model.peers.view_generation,
            cg,
            &json!({"peers": [{"peer": "p-two", "status": "working", "title": "beta"}]}),
            1_003_000,
        );
        assert!(model.peers.input.is_none());
        model.handle(key(KeyCode::Enter));
        assert!(model.peers.due_send.is_none());

        model.apply_peers(model.peers.view_generation, cg, &list, 1_004_000);
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('y')));
        model.peers_fault("mesh_unavailable", "down");
        assert!(model.peers.input.is_none());
        model.apply_peers(model.peers.view_generation, cg, &list, 1_005_000);
        model.handle(key(KeyCode::Enter));
        assert!(model.peers.due_send.is_none());

        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('z')));
        model.connection_lost(now);
        assert!(model.peers.input.is_none());
        assert!(
            model.peers.last_result.is_none(),
            "cached reply cleared on disconnect"
        );
        model.connected(now + Duration::from_secs(1));
        model.apply_peers(
            model.peers.view_generation,
            model.connection.control_generation,
            &list,
            1_006_000,
        );
        model.handle(key(KeyCode::Enter));
        assert!(model.peers.due_send.is_none());

        // Disconnect while pending records uncertain delivery warning.
        let pending = model.peer_message_gate().expect("fresh peer");
        model.peer_send_dispatched(pending);
        model.connection_lost(now + Duration::from_secs(2));
        assert!(model.peers.pending_send.is_none());
        assert!(model.peers.disconnect_warning.is_some());

        // Pre-snapshot peer send adopts first real instance, then real replacement drops it.
        let mut early = Model::new(false);
        let t = Instant::now();
        early.peers.available = true;
        early.connected(t);
        early.open_peers();
        early.apply_peers(
            early.peers.view_generation,
            early.connection.control_generation,
            &list,
            1_000_000,
        );
        let early_binding = early.peer_message_gate().unwrap();
        assert_eq!(early_binding.instance, "");
        early.peer_send_dispatched(early_binding);
        early.apply_snapshot(&f8(), t);
        assert_eq!(
            early
                .peers
                .pending_send
                .as_ref()
                .map(|b| b.instance.as_str()),
            Some("a1")
        );
        let mut next = f8();
        next["instance"] = json!("b2");
        early.apply_snapshot(&next, t);
        assert!(early.peers.pending_send.is_none());
        assert!(early.peers.disconnect_warning.is_some());
    }

    #[test]
    fn reconnect_first_snapshot_adopts_matching_peer_bindings_and_drops_stale_generations() {
        let mut model = Model::new(false);
        let t = Instant::now();
        model.peers.available = true;
        model.connected(t);
        model.live.instance = "a1".to_owned();
        model.connection.instance_confirmed = true;
        model.connection_lost(t);
        model.connected(t + Duration::from_secs(1));
        assert!(!model.connection.instance_confirmed);
        model.open_peers();
        let list = json!({
            "peers": [{"peer": "p-live", "status": "working", "title": "live"}]
        });
        model.apply_peers(
            model.peers.view_generation,
            model.connection.control_generation,
            &list,
            1_000_000,
        );
        let current = model.peer_message_gate().expect("fresh peer");
        assert_eq!(
            current.instance, "a1",
            "the binding starts with the cached instance"
        );
        model.peer_send_dispatched(current.clone());
        let mut stale = current;
        stale.generation = stale.generation.wrapping_sub(1);
        stale.instance = "old".to_owned();
        model.peers.input = Some(TextEditor::multiline());
        model.peers.input_binding = Some(stale.clone());
        model.peers.due_send = Some((stale.clone(), "stale".to_owned()));
        model.peers.last_result = Some(PeerResultRecord {
            binding: stale,
            result: PeerMessageResult::Error {
                code: "old".to_owned(),
                message: "old".to_owned(),
            },
        });
        let mut snap = f8();
        snap["instance"] = json!("b2");
        model.apply_snapshot(&snap, t + Duration::from_secs(1));
        assert!(model.connection.instance_confirmed);
        assert!(model.peers.input.is_none(), "stale editor is dropped");
        assert!(model.peers.input_binding.is_none());
        assert!(model.peers.due_send.is_none(), "stale due send is dropped");
        assert!(model.peers.last_result.is_none());
        assert_eq!(
            model
                .peers
                .pending_send
                .as_ref()
                .map(|binding| (binding.generation, binding.instance.as_str())),
            Some((model.connection.control_generation, "b2"))
        );
        assert!(model.peers.disconnect_warning.is_none());

        let mut next = f8();
        next["instance"] = json!("c3");
        model.apply_snapshot(&next, t + Duration::from_secs(2));
        assert!(model.peers.pending_send.is_none());
        assert!(model.peers.disconnect_warning.is_some());
    }

    #[test]
    fn first_snapshot_revalidates_unsent_peer_bindings_against_the_fresh_list() {
        let list = json!({
            "peers": [{"peer": "p-live", "status": "working", "title": "live"}]
        });
        let t = Instant::now();

        // A pre-Snapshot editor from a fresh current-generation list keeps
        // its target when the first Snapshot adopts the instance.
        let mut fresh = Model::new(false);
        fresh.peers.available = true;
        fresh.connected(t);
        fresh.open_peers();
        fresh.apply_peers(
            fresh.peers.view_generation,
            fresh.connection.control_generation,
            &list,
            1_000_000,
        );
        fresh.handle(key(KeyCode::Char('m')));
        fresh.handle_paste("hello");
        fresh.apply_snapshot(&f8(), t);
        assert_eq!(
            fresh
                .peers
                .input_binding
                .as_ref()
                .map(|binding| binding.instance.as_str()),
            Some("a1"),
            "the fresh list admits the adopted binding"
        );
        assert!(fresh.peers.input.is_some());

        // A pre-Snapshot submission from that fresh list stays a live send.
        let mut live = Model::new(false);
        live.peers.available = true;
        live.connected(t);
        live.open_peers();
        live.apply_peers(
            live.peers.view_generation,
            live.connection.control_generation,
            &list,
            1_000_000,
        );
        let early = live.peer_message_gate().expect("fresh pre-snapshot peer");
        assert_eq!(early.instance, "");
        live.peer_send_dispatched(early);
        live.apply_snapshot(&f8(), t);
        assert_eq!(
            live.peers
                .pending_send
                .as_ref()
                .map(|binding| binding.instance.as_str()),
            Some("a1"),
            "the live send adopts the first instance"
        );

        // Once the fresh-list check no longer holds, adoption drops the
        // unsent editor and queued send.
        let mut stale = Model::new(false);
        stale.peers.available = true;
        stale.connected(t);
        stale.open_peers();
        stale.apply_peers(
            stale.peers.view_generation,
            stale.connection.control_generation,
            &list,
            1_000_000,
        );
        let binding = stale.peer_message_gate().expect("fresh pre-snapshot peer");
        stale.peers.input = Some(TextEditor::multiline());
        stale.peers.input_binding = Some(binding.clone());
        stale.peers.due_send = Some((binding.clone(), "queued".to_owned()));
        stale.peer_send_dispatched(binding);
        stale.peers.fresh = false;
        stale.apply_snapshot(&f8(), t);
        assert!(stale.peers.input.is_none(), "unfresh editor is dropped");
        assert!(stale.peers.input_binding.is_none());
        assert!(
            stale.peers.due_send.is_none(),
            "unfresh queued send is dropped"
        );
        assert_eq!(
            stale
                .peers
                .pending_send
                .as_ref()
                .map(|binding| binding.instance.as_str()),
            Some("a1"),
            "the live send on this connection is not dropped"
        );
    }
}
