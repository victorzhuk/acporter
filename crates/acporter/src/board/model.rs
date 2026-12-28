use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ratatui::layout::Rect;

use super::{
    data::{Engine, Exporter, Finding, Page, PeerMessageResult, PeerRow, WorkerRow},
    editor::TextEditor,
    theme::Theme,
    view::layout::{MainLayout, PeersLayout, main_layout, peers_layout},
};

pub(super) const SNAPSHOT_EVERY: Duration = Duration::from_secs(1);
pub(super) const PAGE_EVERY: Duration = Duration::from_secs(10);
pub(super) const PEERS_EVERY: Duration = Duration::from_secs(5);
/// Pages one feed window may span before the chain stops: a bound, not a
/// target, for unusually dense launch scopes.
pub(super) const FEED_MAX_PAGES: u32 = 16;
pub(super) const TREND_SECONDS: u64 = 60;
pub(super) const BACKOFF: [Duration; 5] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(5),
];
/// The bucket name workers without controller attribution group under.
pub(super) const UNKNOWN_CONTROLLER: &str = "unknown";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action {
    None,
    Quit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum View {
    Main,
    Peers,
    History,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Focus {
    Workers,
    Findings,
}

/// Where the inspector prefers to live when the space allows a split.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InspectorLayout {
    Auto,
    Right,
    Bottom,
}

/// The effective inspector placement of one frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InspectorSplit {
    Right,
    Bottom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StateFilter {
    All,
    Active,
    Waiting,
    Busy,
    Idle,
}

impl StateFilter {
    pub(super) const CYCLE: [StateFilter; 5] = [
        StateFilter::All,
        StateFilter::Active,
        StateFilter::Waiting,
        StateFilter::Busy,
        StateFilter::Idle,
    ];

    pub(super) fn label(self) -> &'static str {
        match self {
            StateFilter::All => "all",
            StateFilter::Active => "active",
            StateFilter::Waiting => "waiting",
            StateFilter::Busy => "busy",
            StateFilter::Idle => "idle",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MainSort {
    IdAsc,
    Priority,
}

/// The unsent control target: a queued, armed, edited or in-flight control
/// belongs to one connection generation, daemon instance and worker id, and
/// a refresh never retargets it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ControlBinding {
    pub(super) generation: u64,
    pub(super) instance: String,
    pub(super) worker: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum WorkspaceFilter {
    All,
    Key(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SourceFilter {
    All,
    Name(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Filter {
    pub(super) workspace: WorkspaceFilter,
    pub(super) source: SourceFilter,
}

/// The Workers-table selectors of the Main view: conjunctive, applied
/// before controller grouping, and independent of the History page
/// selectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MainFilter {
    pub(super) workspace: WorkspaceFilter,
    pub(super) source: SourceFilter,
    pub(super) state: StateFilter,
    pub(super) text: String,
}

impl MainFilter {
    pub(super) fn has_active(&self) -> bool {
        self.workspace != WorkspaceFilter::All
            || self.source != SourceFilter::All
            || self.state != StateFilter::All
            || !self.text.is_empty()
    }

    /// Whether one worker row passes every Main selector.
    pub(super) fn matches(
        &self,
        row: &WorkerRow,
        labels: &BTreeMap<String, String>,
        multi_controller: bool,
    ) -> bool {
        let workspace = match &self.workspace {
            WorkspaceFilter::All => true,
            WorkspaceFilter::Key(key) => row.workspace.as_deref() == Some(key.as_str()),
        };
        let source = match &self.source {
            SourceFilter::All => true,
            SourceFilter::Name(name) => row.source.as_deref() == Some(name.as_str()),
        };
        let state = match self.state {
            StateFilter::All => true,
            StateFilter::Active => {
                row.wait_ms.is_some() || row.state == "busy" || row.state == "starting"
            }
            StateFilter::Waiting => row.wait_ms.is_some(),
            StateFilter::Busy => row.wait_ms.is_none() && row.state == "busy",
            StateFilter::Idle => row.wait_ms.is_none() && row.state == "idle",
        };
        if !(workspace && source && state) {
            return false;
        }
        if self.text.is_empty() {
            return true;
        }
        let needle = self.text.to_lowercase();
        let display_state = if row.wait_ms.is_some() {
            "waiting"
        } else {
            row.state.as_str()
        };
        let controller = row
            .controller
            .as_deref()
            .or_else(|| multi_controller.then_some(UNKNOWN_CONTROLLER));
        let ws_display = row
            .workspace
            .as_ref()
            .and_then(|key| labels.get(key))
            .map(String::as_str);
        row.id.to_string().contains(&needle)
            || contains_ci(row.source.as_deref(), &needle)
            || contains_ci(Some(display_state), &needle)
            || contains_ci(row.role.as_deref(), &needle)
            || contains_ci(row.agent.as_deref(), &needle)
            || contains_ci(row.model.as_deref(), &needle)
            || contains_ci(controller, &needle)
            || contains_ci(row.label.as_deref(), &needle)
            || contains_ci(ws_display, &needle)
    }
}

fn contains_ci(value: Option<&str>, needle_lower: &str) -> bool {
    value.is_some_and(|text| text.to_lowercase().contains(needle_lower))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PageDemand {
    Newest,
    Cursor(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PageKind {
    Newest,
    Older,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Demand {
    Connect,
    Snapshot,
    Feed,
    Page(PageDemand),
    Interrupt(u64),
    Kill(u64),
    Message(u64, String),
    Peers,
    PeerSend(PeerBinding, String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PeersLoadState {
    Idle,
    Loading,
    Ready,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PeerBinding {
    pub(super) generation: u64,
    pub(super) instance: String,
    pub(super) peer_ref: String,
    pub(super) label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PeerResultRecord {
    pub(super) binding: PeerBinding,
    pub(super) result: PeerMessageResult,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PeerDisconnectWarning {
    pub(super) peer_ref: String,
    pub(super) label: String,
    pub(super) warning: String,
}

pub(super) struct PeerState {
    pub(super) available: bool,
    pub(super) view_generation: u64,
    pub(super) load_state: PeersLoadState,
    pub(super) fresh: bool,
    pub(super) stale: bool,
    pub(super) want_list: bool,
    pub(super) pending_list: bool,
    pub(super) next_refresh: Option<Instant>,
    pub(super) error: Option<String>,
    pub(super) rows: Vec<PeerRow>,
    pub(super) cursor: usize,
    pub(super) selected_ref: Option<String>,
    pub(super) now_unix_ms: u64,
    pub(super) detail_overlay: bool,
    pub(super) detail_scroll: u16,
    pub(super) detail_target: Option<String>,
    pub(super) input: Option<TextEditor>,
    pub(super) input_binding: Option<PeerBinding>,
    pub(super) due_send: Option<(PeerBinding, String)>,
    pub(super) pending_send: Option<PeerBinding>,
    pub(super) last_result: Option<PeerResultRecord>,
    pub(super) disconnect_warning: Option<PeerDisconnectWarning>,
    pub(super) feedback: Option<String>,
}

pub(super) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn short_peer_suffix(peer_ref: &str, len: usize) -> String {
    let body = peer_ref.strip_prefix("p-").unwrap_or(peer_ref);
    body.chars().take(len).collect()
}

/// One visible line of the Main workers table: a controller header or one
/// worker row, addressed by its index into `LiveData::rows`.
pub(super) enum MainLine {
    Header(String),
    Worker(usize),
}

/// The controller header the cursor rests on: a parked header guards a
/// folded, still-matching worker and restores it when the group unfolds,
/// while a chosen header keeps the cursor across refreshes until the
/// controller disappears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct HeaderSelection {
    pub(super) name: String,
    pub(super) parked: bool,
}

/// The Main findings feed state: an explicit read status instead of
/// guessing from an empty list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FindingsState {
    Loading,
    Ready,
    Failed,
}

pub(super) struct ConnectionState {
    pub(super) connected: bool,
    pub(super) generation: u64,
    /// The connection generation that armed controls bind to; page
    /// navigation does not touch it.
    pub(super) control_generation: u64,
    /// Whether the current connection has applied a snapshot: control keys
    /// wait for it, and a disconnect or instance change revokes pending ones.
    pub(super) snapshot_fresh: bool,
    /// Whether the current connection has adopted its daemon instance from an
    /// accepted snapshot.
    pub(super) instance_confirmed: bool,
    pub(super) pending_connect: bool,
    pub(super) pending_snapshot: bool,
    pub(super) pending_page: bool,
    pub(super) pending_feed: bool,
    pub(super) last_live: Option<Instant>,
    pub(super) connect_error: Option<String>,
    pub(super) snapshot_error: Option<String>,
    pub(super) next_snapshot: Option<Instant>,
    pub(super) next_page: Option<Instant>,
    pub(super) next_feed: Option<Instant>,
    pub(super) next_connect: Option<Instant>,
    pub(super) backoff: usize,
    pub(super) stale_for: Option<Duration>,
}

pub(super) struct LiveData {
    pub(super) instance: String,
    pub(super) scope_label: Option<String>,
    pub(super) sample_age_ms: Option<u64>,
    pub(super) slots: (Option<u64>, Option<u64>),
    pub(super) rows: Vec<WorkerRow>,
    pub(super) turns_completed: Option<u64>,
    pub(super) traffic: [u64; 8],
    pub(super) history_state: Option<String>,
    pub(super) history_error: Option<String>,
    pub(super) exporter: Option<Exporter>,
    pub(super) engines: Vec<Engine>,
    pub(super) known_workspaces: Vec<(String, Option<String>)>,
    pub(super) sources: Vec<String>,
    pub(super) series: VecDeque<(Instant, u64)>,
    pub(super) rate: Option<u64>,
    /// The Main findings feed: the newest 60-minute launch scope,
    /// independent of the History selectors and pagination, continued on
    /// its own cursor until the final page or the page bound.
    pub(super) main_findings: Vec<Finding>,
    /// The continuation cursor of the feed window: `Some` while more
    /// pages of the frozen range remain.
    pub(super) feed_cursor: Option<String>,
    /// The pages already applied to the current feed window.
    pub(super) feed_pages: u32,
    /// Findings staged for the in-progress feed window; committed only on
    /// completion or at the page cap.
    pub(super) feed_staged: Vec<Finding>,
    pub(super) main_findings_state: FindingsState,
    pub(super) main_findings_error: Option<String>,
    /// Cached feed lines shown after the feed went stale or failed.
    pub(super) main_findings_stale: bool,
}

/// The inspector pane: visibility preference, orientation preference,
/// the temporary full-content overlay, its scroll offset, and the target
/// key the scroll follows.
pub(super) struct InspectorState {
    pub(super) visible: bool,
    pub(super) layout: InspectorLayout,
    pub(super) overlay: bool,
    pub(super) scroll: u16,
    pub(super) target: Option<String>,
}

pub(super) struct TextFilterSession {
    pub(super) editor: TextEditor,
    pub(super) previous_text: String,
    pub(super) previous_selection: Option<(String, u64)>,
    pub(super) previous_header: Option<HeaderSelection>,
    pub(super) previous_focus: Focus,
}

pub(super) struct HelpState {
    pub(super) open: bool,
    pub(super) scroll: u16,
}

pub(super) struct MainState {
    pub(super) focus: Focus,
    pub(super) selection: Option<(String, u64)>,
    pub(super) worker_cursor: usize,
    pub(super) header: Option<HeaderSelection>,
    pub(super) finding_cursor: usize,
    /// Controllers whose member rows are folded away.
    pub(super) folded: BTreeSet<String>,
    /// The Main Workers-table selectors and sort order.
    pub(super) filter: MainFilter,
    pub(super) filter_session: Option<TextFilterSession>,
    pub(super) feedback: Option<String>,
    pub(super) sort: MainSort,
    pub(super) inspector: InspectorState,
}

pub(super) struct HistoryState {
    pub(super) page: Option<Page>,
    pub(super) page_kind: PageKind,
    /// The History page selectors, cycled inside the History view.
    pub(super) filter: Filter,
    pub(super) want_page: Option<PageDemand>,
    pub(super) page_note: Option<String>,
    pub(super) page_error: Option<String>,
}

pub(super) struct ControlState {
    /// Worker-addressed control is available: the daemon advertised it.
    pub(super) available: bool,
    /// A control action a key press produced, sent on the next pass after
    /// the binding revalidates.
    pub(super) due: Option<(ControlBinding, Demand)>,
    /// The kill confirmation a `k` armed, bound to its target.
    pub(super) confirm_kill: Option<ControlBinding>,
    /// The message editor state while it is open.
    pub(super) input: Option<TextEditor>,
    /// The worker the open editor addresses.
    pub(super) input_binding: Option<ControlBinding>,
    /// The outcome or fault note of a control op, bound to its worker.
    pub(super) note: Option<(u64, String)>,
    pub(super) activity: Option<String>,
    /// The worker the in-flight control operation addresses.
    pub(super) target: Option<u64>,
    /// The permission refusal note of the in-flight message turn, kept
    /// visible next to the final turn outcome and bound to its worker.
    pub(super) permission_note: Option<(u64, String)>,
}

pub(super) struct Model {
    pub(super) all: bool,
    pub(super) view: View,
    pub(super) theme: Theme,
    pub(super) help: HelpState,
    pub(super) size: Option<(u16, u16)>,
    pub(super) connection: ConnectionState,
    pub(super) live: LiveData,
    pub(super) main: MainState,
    pub(super) history: HistoryState,
    pub(super) control: ControlState,
    pub(super) peers: PeerState,
}

impl Model {
    pub(super) fn new(all: bool) -> Self {
        Self {
            all,
            view: View::Main,
            theme: Theme::with_color(true),
            help: HelpState {
                open: false,
                scroll: 0,
            },
            size: None,
            connection: ConnectionState {
                connected: false,
                generation: 0,
                control_generation: 0,
                snapshot_fresh: false,
                instance_confirmed: false,
                pending_connect: false,
                pending_snapshot: false,
                pending_page: false,
                pending_feed: false,
                last_live: None,
                connect_error: None,
                snapshot_error: None,
                next_snapshot: None,
                next_page: None,
                next_feed: None,
                next_connect: Some(Instant::now()),
                backoff: 0,
                stale_for: None,
            },
            live: LiveData {
                instance: String::new(),
                scope_label: None,
                sample_age_ms: None,
                slots: (None, None),
                rows: Vec::new(),
                turns_completed: None,
                traffic: [0; 8],
                history_state: None,
                history_error: None,
                exporter: None,
                engines: Vec::new(),
                known_workspaces: Vec::new(),
                sources: Vec::new(),
                series: VecDeque::new(),
                rate: None,
                main_findings: Vec::new(),
                feed_cursor: None,
                feed_pages: 0,
                feed_staged: Vec::new(),
                main_findings_state: FindingsState::Loading,
                main_findings_error: None,
                main_findings_stale: false,
            },
            main: MainState {
                focus: Focus::Workers,
                selection: None,
                worker_cursor: 0,
                header: None,
                finding_cursor: 0,
                folded: BTreeSet::new(),
                filter: MainFilter {
                    workspace: WorkspaceFilter::All,
                    source: SourceFilter::All,
                    state: StateFilter::All,
                    text: String::new(),
                },
                filter_session: None,
                feedback: None,
                sort: MainSort::IdAsc,
                inspector: InspectorState {
                    visible: true,
                    layout: InspectorLayout::Auto,
                    overlay: false,
                    scroll: 0,
                    target: None,
                },
            },
            history: HistoryState {
                page: None,
                page_kind: PageKind::Newest,
                filter: Filter {
                    workspace: WorkspaceFilter::All,
                    source: SourceFilter::All,
                },
                want_page: None,
                page_note: None,
                page_error: None,
            },
            control: ControlState {
                available: false,
                due: None,
                confirm_kill: None,
                input: None,
                input_binding: None,
                note: None,
                activity: None,
                target: None,
                permission_note: None,
            },
            peers: PeerState {
                available: false,
                view_generation: 0,
                load_state: PeersLoadState::Idle,
                fresh: false,
                stale: false,
                want_list: false,
                pending_list: false,
                next_refresh: None,
                error: None,
                rows: Vec::new(),
                cursor: 0,
                selected_ref: None,
                now_unix_ms: 0,
                detail_overlay: false,
                detail_scroll: 0,
                detail_target: None,
                input: None,
                input_binding: None,
                due_send: None,
                pending_send: None,
                last_result: None,
                disconnect_warning: None,
                feedback: None,
            },
        }
    }

    /// The binding of the currently selected live worker row, when the
    /// cursor sits on one.
    pub(super) fn selected_binding(&self) -> Option<ControlBinding> {
        self.selected_row().map(|row| ControlBinding {
            generation: self.connection.control_generation,
            instance: self.live.instance.clone(),
            worker: row.id,
        })
    }

    pub(super) fn selected_row(&self) -> Option<&WorkerRow> {
        let lines = self.visible_lines();
        match lines.get(self.main.worker_cursor) {
            Some(MainLine::Worker(index)) => self.live.rows.get(*index),
            _ => None,
        }
    }

    /// Whether an armed control binding still names a live worker of the
    /// current snapshot: dispatch rechecks it, and a worker loss discards
    /// the control.
    pub(super) fn binding_valid(&self, binding: &ControlBinding) -> bool {
        self.control.available
            && self.connection.snapshot_fresh
            && binding.generation == self.connection.control_generation
            && binding.instance == self.live.instance
            && self.live.rows.iter().any(|row| row.id == binding.worker)
    }

    pub(super) fn turns_per_minute(&self, now: Instant) -> Option<u64> {
        let deadline = now.checked_sub(Duration::from_secs(TREND_SECONDS))?;
        let anchor = self
            .live
            .series
            .iter()
            .rev()
            .find(|(at, _)| *at <= deadline)
            .map(|(_, completed)| *completed)?;
        let latest = self.live.series.back().map(|(_, completed)| *completed)?;
        Some(latest.saturating_sub(anchor))
    }

    /// The controller bucket name of one row; unattributed workers share
    /// the `unknown` bucket.
    pub(super) fn bucket_of(row: &WorkerRow) -> String {
        row.controller
            .clone()
            .unwrap_or_else(|| UNKNOWN_CONTROLLER.to_owned())
    }

    /// The controller names currently present, sorted, `unknown` included
    /// when unattributed workers exist.
    pub(super) fn controller_names(&self) -> BTreeSet<String> {
        self.live.rows.iter().map(Self::bucket_of).collect()
    }

    /// The visible lines of the workers table: the Main filters apply
    /// first (conjunctively, before grouping), controller headers sort
    /// with `unknown` last, and member rows follow the Main sort order.
    /// One distinct controller renders flat, with no header at all.
    pub(super) fn visible_lines(&self) -> Vec<MainLine> {
        let groups = self.filtered_groups();
        Self::lines_from_groups(&groups, &self.main.folded)
    }

    pub(super) fn lines_from_groups(
        groups: &BTreeMap<String, Vec<usize>>,
        folded: &BTreeSet<String>,
    ) -> Vec<MainLine> {
        let flat = groups.len() <= 1;
        let mut lines = Vec::new();
        for (name, members) in groups
            .iter()
            .filter(|(name, _)| name.as_str() != UNKNOWN_CONTROLLER)
        {
            Self::push_group(&mut lines, name, members, flat, folded);
        }
        if let Some(members) = groups.get(UNKNOWN_CONTROLLER) {
            Self::push_group(&mut lines, UNKNOWN_CONTROLLER, members, flat, folded);
        }
        lines
    }

    /// The filtered worker indexes grouped by controller: the Main
    /// selectors apply conjunctively before grouping, and `Priority`
    /// orders members waiting < busy < starting < idle < unknown, ties by
    /// most recent activity first, then by id.
    pub(super) fn filtered_groups(&self) -> BTreeMap<String, Vec<usize>> {
        let labels = self.workspace_labels();
        let multi = self.controller_names().len() > 1;
        self.filtered_groups_with(&labels, multi)
    }

    pub(super) fn filtered_groups_with(
        &self,
        labels: &BTreeMap<String, String>,
        multi_controller: bool,
    ) -> BTreeMap<String, Vec<usize>> {
        let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (index, row) in self.live.rows.iter().enumerate() {
            if self.main.filter.matches(row, labels, multi_controller) {
                groups.entry(Self::bucket_of(row)).or_default().push(index);
            }
        }
        if self.main.sort == MainSort::Priority {
            for members in groups.values_mut() {
                members.sort_by_key(|index| Self::priority_key(&self.live.rows[*index]));
            }
        }
        groups
    }

    fn priority_key(row: &WorkerRow) -> (u8, (bool, u64), u64) {
        let rank = if row.wait_ms.is_some() {
            0
        } else if row.state == "busy" {
            1
        } else if row.state == "starting" {
            2
        } else if row.state == "idle" {
            3
        } else {
            4
        };
        let activity = (row.activity_ms.is_none(), row.activity_ms.unwrap_or(0));
        (rank, activity, row.id)
    }

    fn push_group(
        lines: &mut Vec<MainLine>,
        name: &str,
        members: &[usize],
        flat: bool,
        folded: &BTreeSet<String>,
    ) {
        if flat {
            lines.extend(members.iter().map(|index| MainLine::Worker(*index)));
            return;
        }
        lines.push(MainLine::Header(name.to_owned()));
        if !folded.contains(name) {
            lines.extend(members.iter().map(|index| MainLine::Worker(*index)));
        }
    }

    /// The binding a fresh Main control may address: the daemon must
    /// advertise control, the snapshot must be current, Workers must hold
    /// focus, and the cursor must sit on a visible live worker row.
    pub(super) fn control_gate(&self) -> Option<ControlBinding> {
        if !self.control.available
            || !self.connection.snapshot_fresh
            || self.main.focus != Focus::Workers
        {
            return None;
        }
        self.selected_binding()
    }

    /// The Main layout computed for the last known terminal size.
    pub(super) fn main_layout(&self) -> Option<MainLayout> {
        let (width, height) = self.size?;
        main_layout(self, Rect::new(0, 0, width, height))
    }

    /// The findings pane is focusable only while the feed holds rows and
    /// the layout includes it.
    pub(super) fn findings_focusable(&self) -> bool {
        self.main_layout()
            .is_some_and(|layout| layout.findings_visible)
            && self.live.main_findings_state == FindingsState::Ready
            && !self.live.main_findings.is_empty()
    }

    /// The split the layout preference resolves to under geometry that
    /// admits it.
    pub(super) fn preferred_split(
        &self,
        fits_right: bool,
        fits_bottom: bool,
    ) -> Option<InspectorSplit> {
        match self.main.inspector.layout {
            InspectorLayout::Auto => fits_right
                .then_some(InspectorSplit::Right)
                .or_else(|| fits_bottom.then_some(InspectorSplit::Bottom)),
            InspectorLayout::Right => fits_right.then_some(InspectorSplit::Right),
            InspectorLayout::Bottom => fits_bottom.then_some(InspectorSplit::Bottom),
        }
    }

    /// The identity of the inspector target: a different key resets the
    /// scroll, the same key keeps it across refreshes.
    pub(super) fn inspector_key(&self) -> Option<String> {
        match self.main.focus {
            Focus::Workers => self
                .selected_row()
                .map(|row| format!("w:{}:{}", self.live.instance, row.id)),
            Focus::Findings if self.findings_focusable() => self
                .live
                .main_findings
                .get(self.main.finding_cursor)
                .map(|finding| {
                    format!(
                        "f:{}:{}:{}:{}",
                        finding.at,
                        finding.detector,
                        finding.rule,
                        finding.source.as_deref().unwrap_or("-"),
                    )
                }),
            _ => None,
        }
    }

    pub(super) fn selected_peer(&self) -> Option<&PeerRow> {
        self.peers.rows.get(self.peers.cursor)
    }

    pub(super) fn peer_display_parts(&self) -> Vec<(String, Option<String>)> {
        let base_names: Vec<String> = self
            .peers
            .rows
            .iter()
            .map(|row| {
                if let Some(title) = &row.title {
                    title.clone()
                } else if let Some(peer_ref) = &row.peer_ref {
                    format!("peer#{}", short_peer_suffix(peer_ref, 8))
                } else {
                    "(untitled)".to_owned()
                }
            })
            .collect();
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for name in &base_names {
            *counts.entry(name.clone()).or_default() += 1;
        }
        let mut dup_refs: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (idx, row) in self.peers.rows.iter().enumerate() {
            if counts.get(&base_names[idx]).copied().unwrap_or(0) > 1 && row.peer_ref.is_some() {
                dup_refs
                    .entry(base_names[idx].clone())
                    .or_default()
                    .push(idx);
            }
        }
        let mut suffix_len: BTreeMap<usize, usize> = BTreeMap::new();
        for indices in dup_refs.values() {
            let max_len = indices
                .iter()
                .filter_map(|&idx| self.peers.rows[idx].peer_ref.as_deref())
                .map(|r| r.strip_prefix("p-").unwrap_or(r).chars().count())
                .max()
                .unwrap_or(8);
            let mut len = 8usize;
            while len < max_len {
                let mut seen: BTreeSet<String> = BTreeSet::new();
                let mut unique = true;
                for &idx in indices {
                    if let Some(r) = self.peers.rows[idx].peer_ref.as_deref()
                        && !seen.insert(short_peer_suffix(r, len))
                    {
                        unique = false;
                        break;
                    }
                }
                if unique {
                    break;
                }
                len += 4;
            }
            for &idx in indices {
                suffix_len.insert(idx, len);
            }
        }
        base_names
            .into_iter()
            .enumerate()
            .map(|(idx, base)| {
                let row = &self.peers.rows[idx];
                let suffix = match row.peer_ref.as_deref() {
                    None => Some(" [no ref]".to_owned()),
                    Some(peer_ref) if counts.get(&base).copied().unwrap_or(0) > 1 => {
                        let len = suffix_len.get(&idx).copied().unwrap_or(8);
                        Some(format!("#{}", short_peer_suffix(peer_ref, len)))
                    }
                    Some(_) => None,
                };
                (base, suffix)
            })
            .collect()
    }

    pub(super) fn peer_display_label(&self, index: usize) -> String {
        self.peer_display_parts()
            .into_iter()
            .nth(index)
            .map(|(base, suffix)| match suffix {
                Some(suffix) => format!("{base}{suffix}"),
                None => base,
            })
            .unwrap_or_default()
    }

    pub(super) fn peer_workspace_labels(&self) -> BTreeMap<String, String> {
        let mut by_key: BTreeMap<String, Option<String>> = BTreeMap::new();
        for row in &self.peers.rows {
            if let Some(key) = &row.workspace_key {
                by_key
                    .entry(key.clone())
                    .or_insert_with(|| row.workspace_label.clone());
            }
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for label in by_key.values().flatten() {
            *uses.entry(label.clone()).or_default() += 1;
        }
        by_key
            .into_iter()
            .map(|(key, label)| {
                let base = label.unwrap_or_else(|| super::view::format::short_key(&key));
                let display = if uses.get(&base).copied().unwrap_or(0) > 1 {
                    format!("{base}#{}", super::view::format::short_key(&key))
                } else {
                    base
                };
                (key, display)
            })
            .collect()
    }

    pub(super) fn selected_peer_binding(&self) -> Option<PeerBinding> {
        let row = self.selected_peer()?;
        let peer_ref = row.peer_ref.clone()?;
        let label = self.peer_display_label(self.peers.cursor);
        Some(PeerBinding {
            generation: self.connection.control_generation,
            instance: self.live.instance.clone(),
            peer_ref,
            label,
        })
    }

    pub(super) fn peer_binding_valid(&self, binding: &PeerBinding) -> bool {
        self.peers.available
            && self.connection.connected
            && self.peers.fresh
            && binding.generation == self.connection.control_generation
            && binding.instance == self.live.instance
            && self
                .peers
                .rows
                .iter()
                .any(|row| row.peer_ref.as_deref() == Some(binding.peer_ref.as_str()))
    }

    pub(super) fn peer_message_gate(&self) -> Option<PeerBinding> {
        if !self.peers.available
            || !self.connection.connected
            || !self.peers.fresh
            || self.peers.pending_send.is_some()
            || self.peers.due_send.is_some()
        {
            return None;
        }
        self.selected_peer_binding()
    }

    pub(super) fn peers_layout(&self) -> Option<PeersLayout> {
        let (width, height) = self.size?;
        peers_layout(self, Rect::new(0, 0, width, height))
    }

    pub(super) fn peer_detail_key(&self) -> Option<String> {
        self.selected_peer().map(|row| match &row.peer_ref {
            Some(peer_ref) => format!("p:{peer_ref}"),
            None => format!("i:{}", self.peers.cursor),
        })
    }

    pub(super) fn workspace_keys(&self) -> Vec<String> {
        let mut keys: BTreeSet<String> = self
            .live
            .known_workspaces
            .iter()
            .map(|(key, _)| key.clone())
            .collect();
        for row in &self.live.rows {
            if let Some(key) = &row.workspace {
                keys.insert(key.clone());
            }
        }
        keys.into_iter().collect()
    }

    pub(super) fn workspace_labels(&self) -> BTreeMap<String, String> {
        let mut by_key: BTreeMap<String, Option<String>> = BTreeMap::new();
        for (key, label) in &self.live.known_workspaces {
            by_key.entry(key.clone()).or_insert(label.clone());
        }
        for row in &self.live.rows {
            if let Some(key) = &row.workspace {
                by_key.entry(key.clone()).or_insert(row.label.clone());
            }
        }
        for finding in &self.live.main_findings {
            if let Some(key) = &finding.workspace {
                by_key.entry(key.clone()).or_insert(finding.label.clone());
            }
        }
        let mut uses: BTreeMap<String, usize> = BTreeMap::new();
        for label in by_key.values().flatten() {
            *uses.entry(label.clone()).or_default() += 1;
        }
        by_key
            .into_iter()
            .map(|(key, label)| {
                let base = label.unwrap_or_else(|| super::view::format::short_key(&key));
                let display = if uses.get(&base).copied().unwrap_or(0) > 1 {
                    format!("{base}#{}", super::view::format::short_key(&key))
                } else {
                    base
                };
                (key, display)
            })
            .collect()
    }
}
