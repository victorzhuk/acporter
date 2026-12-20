//! The live operator board: a keyboard-only operator view over the snapshot
//! and history replies of the daemon, with worker control operations
//! addressed by display id when the daemon advertises them.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    env, io,
    io::IsTerminal,
    path::PathBuf,
    time::{Duration, Instant},
};

use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    crossterm::{
        cursor::Show,
        event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
        execute,
        terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
    },
    layout::{Alignment, Constraint, Layout, Rect},
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Cell, List, ListState, Paragraph, Row, Table, TableState, Wrap},
};

use crate::{
    client::{Client, Failure, Frame as Reply, Op},
    endpoint, help,
    ipc::Request,
    telemetry::rfc3339,
};

const WAKE: Duration = Duration::from_millis(250);
const SNAPSHOT_EVERY: Duration = Duration::from_secs(1);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(2);
const PAGE_EVERY: Duration = Duration::from_secs(10);
/// Pages one feed window may span before the chain stops: a bound, not a
/// target, for unusually dense launch scopes.
const FEED_MAX_PAGES: u32 = 16;
const CONNECT: Duration = Duration::from_secs(2);
const TREND_SECONDS: u64 = 60;
const MIN_WIDTH: u16 = 46;
const MIN_WIDTH_ALL: u16 = 52;
const MIN_HEIGHT: u16 = 10;
const TREND_LABEL_WIDTH: usize = 8;
const BACKOFF: [Duration; 5] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(5),
];
const BLOCKS: [char; 9] = [' ', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const FOOTER_MAIN: &str =
    "up/down move  Tab switch  Enter open/fold  z fold  Z fold all  h history  q quit";
/// The bucket name workers without controller attribution group under.
const UNKNOWN_CONTROLLER: &str = "unknown";

pub fn run(args: &[&str]) -> Result<(), (i32, String)> {
    let all = match args {
        [] => false,
        ["--all"] => true,
        _ => return Err((2, help::usage_error("board"))),
    };
    if !io::stdout().is_terminal() {
        return Err((1, "the board needs a terminal".to_owned()));
    }
    let cwd = env::current_dir()
        .map_err(|error| (1, format!("cannot read the working directory: {error}")))?;
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let mut screen =
        Screen::enter().map_err(|error| (1, format!("cannot use the terminal: {error}")))?;
    let workspace = cwd.to_string_lossy().into_owned();
    let scope = (!all).then_some(workspace);
    drive(&mut screen, scope, socket, all)
}

/// Owns the alternate screen and raw mode for the whole board session.
struct Screen {
    terminal: Option<Terminal<CrosstermBackend<io::Stdout>>>,
}

impl Screen {
    fn enter() -> io::Result<Self> {
        let mut stdout = io::stdout();
        enable_raw_mode()?;
        execute!(stdout, EnterAlternateScreen)?;
        let mut terminal = Terminal::new(CrosstermBackend::new(stdout))?;
        terminal.clear()?;
        Ok(Self {
            terminal: Some(terminal),
        })
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        drop(self.terminal.take());
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    None,
    Quit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Main,
    History,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Focus {
    Workers,
    Findings,
}

/// Where the inspector prefers to live when the space allows a split.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InspectorLayout {
    Auto,
    Right,
    Bottom,
}

/// The effective inspector placement of one frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InspectorSplit {
    Right,
    Bottom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateFilter {
    All,
    Active,
    Waiting,
    Busy,
    Idle,
}

impl StateFilter {
    const CYCLE: [StateFilter; 5] = [
        StateFilter::All,
        StateFilter::Active,
        StateFilter::Waiting,
        StateFilter::Busy,
        StateFilter::Idle,
    ];

    fn label(self) -> &'static str {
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
enum MainSort {
    IdAsc,
    Priority,
}

/// The unsent control target: a queued, armed, edited or in-flight control
/// belongs to one connection generation, daemon instance and worker id, and
/// a refresh never retargets it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ControlBinding {
    generation: u64,
    instance: String,
    worker: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkspaceFilter {
    All,
    Key(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SourceFilter {
    All,
    Name(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Filter {
    workspace: WorkspaceFilter,
    source: SourceFilter,
}

/// The Workers-table selectors of the Main view: conjunctive, applied
/// before controller grouping, and independent of the History page
/// selectors.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MainFilter {
    workspace: WorkspaceFilter,
    source: SourceFilter,
    state: StateFilter,
}

impl MainFilter {
    /// Whether one worker row passes every Main selector.
    fn matches(&self, row: &WorkerRow) -> bool {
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
        workspace && source && state
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PageDemand {
    Newest,
    Cursor(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PageKind {
    Newest,
    Older,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Demand {
    Connect,
    Snapshot,
    Feed,
    Page(PageDemand),
    Interrupt(u64),
    Kill(u64),
    Message(u64, String),
}

/// One visible line of the Main workers table: a controller header or one
/// worker row, addressed by its index into `Model::rows`.
enum MainLine {
    Header(String),
    Worker(usize),
}

/// The controller header the cursor rests on: a parked header guards a
/// folded, still-matching worker and restores it when the group unfolds,
/// while a chosen header keeps the cursor across refreshes until the
/// controller disappears.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HeaderSelection {
    name: String,
    parked: bool,
}

struct WorkerRow {
    id: u64,
    source: Option<String>,
    workspace: Option<String>,
    label: Option<String>,
    controller: Option<String>,
    state: String,
    wait_ms: Option<u64>,
    turn_ms: Option<u64>,
    activity_ms: Option<u64>,
    outcome: Option<String>,
    memory: Option<u64>,
    cpu_util: Option<f64>,
    cpu_time: Option<u64>,
    resource_age: Option<u64>,
    resource_state: Option<String>,
    agent: Option<String>,
    model: Option<String>,
    role: Option<String>,
    provider: Option<String>,
    effort: Option<String>,
    mode: Option<String>,
    read_only: Option<bool>,
    uptime_ms: Option<u64>,
    turns: Option<u64>,
    /// Outer `None`: the daemon omits the field (legacy). `Some(None)`:
    /// no completed turn yet. `Some(Some(ms))`: the last measured turn.
    last_turn_ms: Option<Option<u64>>,
    tools: Option<BTreeMap<String, u64>>,
    /// `[acp in bytes, acp in frames, acp out bytes, acp out frames]`.
    acp_traffic: Option<[u64; 4]>,
}

#[derive(Clone, Debug)]
struct Finding {
    at: u64,
    detector: String,
    rule: String,
    severity: String,
    source: Option<String>,
    /// Catalog agent and controller of the cited observation, when the
    /// daemon supplies them.
    agent: Option<String>,
    controller: Option<String>,
    workspace: Option<String>,
    label: Option<String>,
    evidence: BTreeMap<String, String>,
    /// The trusted attribution of a worker-scoped finding: the daemon
    /// instance and the worker display id it names.
    worker_ref: Option<(String, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrendState {
    Data,
    Zero,
    Gap,
}

struct TrendRow {
    state: TrendState,
    turns: u64,
    bytes: [u64; 4],
}

type TrendSeries = [(&'static str, fn(&TrendRow) -> u64); 5];

struct Page {
    from: u64,
    to: u64,
    cursor: Option<String>,
    rows: Vec<TrendRow>,
}

#[derive(Debug)]
struct Exporter {
    mode: String,
    failed: u64,
    rejected: u64,
    partial: u64,
    last_error: Option<String>,
}

#[derive(Debug)]
struct Engine {
    name: String,
    state: String,
    restarts: u64,
    rejected: u64,
    throttled: u64,
}

/// The parsed snapshot, kept between the reply and the render.
struct Snapshot {
    instance: String,
    scope_label: Option<String>,
    sample_age_ms: Option<u64>,
    slots: (Option<u64>, Option<u64>),
    rows: Vec<WorkerRow>,
    turns_completed: Option<u64>,
    traffic: [u64; 8],
    history_state: Option<String>,
    history_error: Option<String>,
    exporter: Option<Exporter>,
    engines: Vec<Engine>,
    workspaces: Vec<(String, Option<String>)>,
    sources: Vec<String>,
}

struct Model {
    all: bool,
    view: View,
    focus: Focus,
    instance: String,
    scope_label: Option<String>,
    sample_age_ms: Option<u64>,
    slots: (Option<u64>, Option<u64>),
    rows: Vec<WorkerRow>,
    turns_completed: Option<u64>,
    traffic: [u64; 8],
    history_state: Option<String>,
    history_error: Option<String>,
    exporter: Option<Exporter>,
    engines: Vec<Engine>,
    known_workspaces: Vec<(String, Option<String>)>,
    sources: Vec<String>,
    selection: Option<(String, u64)>,
    worker_cursor: usize,
    header: Option<HeaderSelection>,
    /// The Main findings feed: the newest 60-minute launch scope,
    /// independent of the History selectors and pagination, continued on
    /// its own cursor until the final page or the page bound.
    main_findings: Vec<Finding>,
    /// The continuation cursor of the feed window: `Some` while more
    /// pages of the frozen range remain.
    feed_cursor: Option<String>,
    /// The pages already applied to the current feed window.
    feed_pages: u32,
    main_findings_state: FindingsState,
    main_findings_error: Option<String>,
    /// Cached feed lines shown after the feed went stale or failed.
    main_findings_stale: bool,
    finding_cursor: usize,
    /// Worker-addressed control is available: the daemon advertised it.
    control_available: bool,
    /// A control action a key press produced, sent on the next pass after
    /// the binding revalidates.
    due_control: Option<(ControlBinding, Demand)>,
    /// The kill confirmation a `k` armed, bound to its target.
    confirm_kill: Option<ControlBinding>,
    /// The message editor text while it is open.
    input: Option<String>,
    /// The worker the open editor addresses.
    input_binding: Option<ControlBinding>,
    /// The outcome or fault note of a control op, bound to its worker.
    control_note: Option<(u64, String)>,
    activity: Option<String>,
    /// The worker the in-flight control operation addresses.
    control_target: Option<u64>,
    /// The permission refusal note of the in-flight message turn, kept
    /// visible next to the final turn outcome and bound to its worker.
    permission_note: Option<(u64, String)>,
    /// Controllers whose member rows are folded away.
    folded: BTreeSet<String>,
    page: Option<Page>,
    page_kind: PageKind,
    /// The History page selectors, cycled inside the History view.
    filter: Filter,
    /// The Main Workers-table selectors and sort order.
    main_filter: MainFilter,
    sort: MainSort,
    generation: u64,
    pending_snapshot: bool,
    pending_page: bool,
    /// Whether the current connection has applied a snapshot: control keys
    /// wait for it, and a disconnect or instance change revokes pending ones.
    snapshot_fresh: bool,
    want_page: Option<PageDemand>,
    page_note: Option<String>,
    page_error: Option<String>,
    pending_feed: bool,
    next_feed: Option<Instant>,
    /// The connection generation that armed controls bind to; page
    /// navigation does not touch it.
    control_generation: u64,
    /// The last rendered geometry, read back by key handlers that run
    /// without a frame: the effective split.
    last_split: std::cell::Cell<Option<InspectorSplit>>,
    /// Whether the last frame rendered the findings pane at all: Tab may
    /// only reach a pane the layout actually drew.
    findings_visible: std::cell::Cell<bool>,
    /// The inspector pane: visibility preference, orientation preference,
    /// the temporary full-content overlay, the pending Enter request, its
    /// scroll offset, and the target key the scroll follows. The flags
    /// live in cells so a frame resolves a pending Enter against the
    /// geometry it draws with, never against a previous frame's fits.
    inspector_visible: std::cell::Cell<bool>,
    inspector_layout: InspectorLayout,
    inspector_overlay: std::cell::Cell<bool>,
    inspector_request: std::cell::Cell<bool>,
    inspector_scroll: u16,
    inspector_target: Option<String>,
    /// The last rendered inner height of the inspector pane, which bounds
    /// the scroll.
    inspector_view: std::cell::Cell<u16>,
    series: VecDeque<(Instant, u64)>,
    connected: bool,
    last_live: Option<Instant>,
    connect_error: Option<String>,
    snapshot_error: Option<String>,
    next_snapshot: Option<Instant>,
    next_page: Option<Instant>,
    next_connect: Option<Instant>,
    backoff: usize,
    stale_for: Option<Duration>,
    rate: Option<u64>,
}

/// The Main findings feed state: an explicit read status instead of
/// guessing from an empty list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FindingsState {
    Loading,
    Ready,
    Failed,
}

impl Model {
    fn new(all: bool) -> Self {
        Self {
            all,
            view: View::Main,
            focus: Focus::Workers,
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
            selection: None,
            worker_cursor: 0,
            header: None,
            main_findings: Vec::new(),
            feed_cursor: None,
            feed_pages: 0,
            main_findings_state: FindingsState::Loading,
            main_findings_error: None,
            main_findings_stale: false,
            finding_cursor: 0,
            control_available: false,
            due_control: None,
            confirm_kill: None,
            input: None,
            input_binding: None,
            control_note: None,
            activity: None,
            control_target: None,
            permission_note: None,
            folded: BTreeSet::new(),
            page: None,
            page_kind: PageKind::Newest,
            filter: Filter {
                workspace: WorkspaceFilter::All,
                source: SourceFilter::All,
            },
            main_filter: MainFilter {
                workspace: WorkspaceFilter::All,
                source: SourceFilter::All,
                state: StateFilter::All,
            },
            sort: MainSort::IdAsc,
            generation: 0,
            pending_snapshot: false,
            pending_page: false,
            snapshot_fresh: false,
            want_page: None,
            page_note: None,
            page_error: None,
            pending_feed: false,
            next_feed: None,
            control_generation: 0,
            last_split: std::cell::Cell::new(None),
            findings_visible: std::cell::Cell::new(false),
            inspector_visible: std::cell::Cell::new(true),
            inspector_layout: InspectorLayout::Auto,
            inspector_overlay: std::cell::Cell::new(false),
            inspector_request: std::cell::Cell::new(false),
            inspector_scroll: 0,
            inspector_target: None,
            inspector_view: std::cell::Cell::new(0),
            series: VecDeque::new(),
            connected: false,
            last_live: None,
            connect_error: None,
            snapshot_error: None,
            next_snapshot: None,
            next_page: None,
            next_connect: Some(Instant::now()),
            backoff: 0,
            stale_for: None,
            rate: None,
        }
    }

    fn connected(&mut self, now: Instant) {
        self.connected = true;
        self.generation += 1;
        self.control_generation += 1;
        self.snapshot_fresh = false;
        self.discard_controls();
        self.pending_snapshot = false;
        self.pending_page = false;
        self.pending_feed = false;
        self.feed_cursor = None;
        self.feed_pages = 0;
        self.want_page = Some(PageDemand::Newest);
        self.connect_error = None;
        self.snapshot_error = None;
        self.next_snapshot = Some(now);
        self.next_feed = Some(now);
        self.next_page = Some(now);
        self.next_connect = None;
        self.backoff = 0;
        self.stale_for = None;
    }

    fn connect_failed(&mut self, message: String, now: Instant) {
        self.connected = false;
        self.connect_error = Some(format!("daemon: {message}"));
        self.schedule_reconnect(now);
    }

    fn connection_lost(&mut self, now: Instant) {
        self.connected = false;
        self.snapshot_fresh = false;
        self.discard_controls();
        self.connect_error = None;
        self.snapshot_error = None;
        self.pending_feed = false;
        if !self.main_findings.is_empty() {
            self.main_findings_stale = true;
        }
        self.schedule_reconnect(now);
    }

    fn schedule_reconnect(&mut self, now: Instant) {
        self.pending_snapshot = false;
        self.pending_page = false;
        self.pending_feed = false;
        let delay = BACKOFF[self.backoff];
        self.backoff = (self.backoff + 1).min(BACKOFF.len() - 1);
        self.next_connect = Some(now + delay);
        self.stale_for = self
            .last_live
            .map(|at| now.checked_duration_since(at).unwrap_or_default());
    }

    /// Drops every pending control: each one belongs to the connection it
    /// was armed on, and a recurring worker number never revives it.
    fn discard_controls(&mut self) {
        self.discard_unsent_controls();
        self.control_target = None;
        self.activity = None;
        self.permission_note = None;
        self.control_note = None;
    }

    /// Drops the controls that have not reached the link yet: the armed
    /// kill, the message editor, and the queued demand.
    fn discard_unsent_controls(&mut self) {
        self.due_control = None;
        self.confirm_kill = None;
        self.input = None;
        self.input_binding = None;
    }

    /// With an invalid or missing snapshot reply, the cached rows stay for
    /// display, but freshness is revoked and the unsent controls die,
    /// because they may no longer address a live worker. An operation
    /// already in flight keeps its notes and its target.
    fn snapshot_invalid(&mut self) {
        self.snapshot_fresh = false;
        self.discard_unsent_controls();
    }

    /// The binding of the currently selected live worker row, when the
    /// cursor sits on one.
    fn selected_binding(&self) -> Option<ControlBinding> {
        self.selected_row().map(|row| ControlBinding {
            generation: self.control_generation,
            instance: self.instance.clone(),
            worker: row.id,
        })
    }

    fn selected_row(&self) -> Option<&WorkerRow> {
        let lines = self.visible_lines();
        match lines.get(self.worker_cursor) {
            Some(MainLine::Worker(index)) => self.rows.get(*index),
            _ => None,
        }
    }

    /// Whether an armed control binding still names a live worker of the
    /// current snapshot: dispatch rechecks it, and a worker loss discards
    /// the control.
    fn binding_valid(&self, binding: &ControlBinding) -> bool {
        self.control_available
            && self.snapshot_fresh
            && binding.generation == self.control_generation
            && binding.instance == self.instance
            && self.rows.iter().any(|row| row.id == binding.worker)
    }

    fn next_due(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut consider = |at: Option<Instant>| {
            if let Some(at) = at {
                earliest = Some(earliest.map_or(at, |best| best.min(at)));
            }
        };
        if !self.connected {
            consider(self.next_connect);
            return earliest;
        }
        if !self.pending_snapshot {
            consider(self.next_snapshot);
        }
        if self.due_control.is_some() {
            return Some(now);
        }
        if !self.pending_feed {
            if self.feed_cursor.is_some() && self.feed_pages < FEED_MAX_PAGES {
                return Some(now);
            }
            consider(self.next_feed);
        }
        if !self.pending_page {
            if self.want_page.is_some() {
                return Some(now);
            }
            if self.view == View::History && self.page_kind == PageKind::Newest {
                consider(self.next_page);
            }
        }
        earliest
    }

    fn tick(&mut self, now: Instant) -> bool {
        let prev_stale = self.stale_for.map(|d| d.as_secs());
        self.stale_for = if self.connected {
            None
        } else {
            self.last_live
                .map(|at| now.checked_duration_since(at).unwrap_or_default())
        };
        let next_stale = self.stale_for.map(|d| d.as_secs());
        let prev_rate = self.rate;
        self.rate = self.turns_per_minute(now);
        prev_stale != next_stale || prev_rate != self.rate
    }

    /// Applies one accepted snapshot and reports whether it replaced the
    /// previous daemon instance, so the caller retires that instance's
    /// in-flight control op before any of its frames render.
    fn apply_snapshot(&mut self, value: &serde_json::Value, now: Instant) -> bool {
        let Some(parsed) = parse_snapshot(value) else {
            self.snapshot_error =
                Some("snapshot malformed: required fields are missing".to_owned());
            self.snapshot_invalid();
            return false;
        };
        let replaced = parsed.instance != self.instance;
        if replaced {
            self.series.clear();
            self.selection = None;
            self.header = None;
            self.control_note = None;
            self.activity = None;
            self.discard_controls();
        } else if parsed.turns_completed < self.turns_completed {
            self.series.clear();
        }
        self.instance = parsed.instance;
        self.scope_label = parsed.scope_label;
        self.sample_age_ms = parsed.sample_age_ms;
        self.slots = parsed.slots;
        self.rows = parsed.rows;
        self.turns_completed = parsed.turns_completed;
        self.traffic = parsed.traffic;
        self.history_state = parsed.history_state;
        self.history_error = parsed.history_error;
        self.exporter = parsed.exporter;
        self.engines = parsed.engines;
        self.known_workspaces = parsed.workspaces;
        self.sources = parsed.sources;
        self.snapshot_error = None;
        self.last_live = Some(now);
        if let Some(completed) = parsed.turns_completed {
            self.series.push_back((now, completed));
        }
        self.trim_series(now);
        self.snapshot_fresh = true;
        if !replaced {
            self.revalidate_unsent_bindings();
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
            .confirm_kill
            .as_ref()
            .is_some_and(|binding| !self.binding_valid(binding))
        {
            self.confirm_kill = None;
        }
        if self
            .input_binding
            .as_ref()
            .is_some_and(|binding| !self.binding_valid(binding))
        {
            self.input = None;
            self.input_binding = None;
        }
        if self
            .due_control
            .as_ref()
            .is_some_and(|(binding, _)| !self.binding_valid(binding))
        {
            self.due_control = None;
        }
    }

    fn trim_series(&mut self, now: Instant) {
        let Some(deadline) = now.checked_sub(Duration::from_secs(TREND_SECONDS)) else {
            return;
        };
        let mut keep = 0;
        for (index, (at, _)) in self.series.iter().enumerate() {
            if *at <= deadline {
                keep = index + 1;
            } else {
                break;
            }
        }
        for _ in 0..keep.saturating_sub(1) {
            self.series.pop_front();
        }
    }

    fn turns_per_minute(&self, now: Instant) -> Option<u64> {
        let deadline = now.checked_sub(Duration::from_secs(TREND_SECONDS))?;
        let anchor = self
            .series
            .iter()
            .rev()
            .find(|(at, _)| *at <= deadline)
            .map(|(_, completed)| *completed)?;
        let latest = self.series.back().map(|(_, completed)| *completed)?;
        Some(latest.saturating_sub(anchor))
    }

    /// The controller bucket name of one row; unattributed workers share
    /// the `unknown` bucket.
    fn bucket_of(row: &WorkerRow) -> String {
        row.controller
            .clone()
            .unwrap_or_else(|| UNKNOWN_CONTROLLER.to_owned())
    }

    /// The controller names currently present, sorted, `unknown` included
    /// when unattributed workers exist.
    fn controller_names(&self) -> BTreeSet<String> {
        self.rows.iter().map(Self::bucket_of).collect()
    }

    /// The visible lines of the workers table: the Main filters apply
    /// first (conjunctively, before grouping), controller headers sort
    /// with `unknown` last, and member rows follow the Main sort order.
    /// One distinct controller renders flat, with no header at all.
    fn visible_lines(&self) -> Vec<MainLine> {
        let groups = self.filtered_groups();
        let flat = groups.len() <= 1;
        let mut lines = Vec::new();
        for (name, members) in groups
            .iter()
            .filter(|(name, _)| name.as_str() != UNKNOWN_CONTROLLER)
        {
            Self::push_group(&mut lines, name, members, flat, &self.folded);
        }
        if let Some(members) = groups.get(UNKNOWN_CONTROLLER) {
            Self::push_group(&mut lines, UNKNOWN_CONTROLLER, members, flat, &self.folded);
        }
        lines
    }

    /// The filtered worker indexes grouped by controller: the Main
    /// selectors apply conjunctively before grouping, and `Priority`
    /// orders members waiting < busy < starting < idle < unknown, ties by
    /// most recent activity first, then by id.
    fn filtered_groups(&self) -> BTreeMap<String, Vec<usize>> {
        let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (index, row) in self.rows.iter().enumerate() {
            if self.main_filter.matches(row) {
                groups.entry(Self::bucket_of(row)).or_default().push(index);
            }
        }
        if self.sort == MainSort::Priority {
            for members in groups.values_mut() {
                members.sort_by_key(|index| Self::priority_key(&self.rows[*index]));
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

    /// Keeps the cursor stable across refreshes, filters and folds: an
    /// operator-chosen controller header keeps its line; otherwise the
    /// selected worker keeps the cursor while it stays visible, parks on
    /// its controller header only while a still-matching worker's group
    /// is folded, and otherwise falls back to the first visible waiting
    /// row, then the first visible row; an empty table clears the
    /// selection.
    fn resolve_selection(&mut self) {
        let present = self.controller_names();
        self.folded.retain(|name| present.contains(name));
        let lines = self.visible_lines();
        let kept = self
            .selection
            .as_ref()
            .filter(|(instance, _)| instance == &self.instance)
            .and_then(|(_, id)| self.rows.iter().position(|row| row.id == *id));
        if let Some(chosen) = self.header.take() {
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
                self.header = Some(chosen);
                self.worker_cursor = cursor;
                return;
            }
        }
        if let Some(row_index) = kept {
            if let Some(cursor) = lines
                .iter()
                .position(|line| matches!(line, MainLine::Worker(index) if *index == row_index))
            {
                self.header = None;
                self.worker_cursor = cursor;
                return;
            }
            let row = &self.rows[row_index];
            let controller = self.main_filter.matches(row).then(|| Self::bucket_of(row));
            if let Some(controller) = controller
                && let Some(cursor) = lines
                    .iter()
                    .position(|line| matches!(line, MainLine::Header(name) if *name == controller))
            {
                self.header = Some(HeaderSelection {
                    name: controller,
                    parked: true,
                });
                self.worker_cursor = cursor;
                return;
            }
        }
        let picked = lines
            .iter()
            .position(|line| {
                matches!(line, MainLine::Worker(index) if self.rows[*index].wait_ms.is_some())
            })
            .or_else(|| lines.iter().position(|line| matches!(line, MainLine::Worker(_))));
        match picked {
            Some(cursor) => {
                self.header = None;
                if let Some(MainLine::Worker(index)) = lines.get(cursor) {
                    self.selection = Some((self.instance.clone(), self.rows[*index].id));
                }
                self.worker_cursor = cursor;
            }
            None => {
                self.selection = None;
                self.header = None;
                self.worker_cursor = 0;
            }
        }
    }

    /// Applies a History page reply; a reply of a superseded generation
    /// is dropped. The Main findings feed never touches this state.
    fn apply_page(&mut self, generation: u64, value: &serde_json::Value) -> bool {
        if generation != self.generation {
            return false;
        }
        let Some(parsed) = parse_page(value) else {
            return true;
        };
        self.page = Some(Page {
            from: parsed.from,
            to: parsed.to,
            cursor: parsed.cursor,
            rows: parsed.rows,
        });
        self.page_error = None;
        true
    }

    /// Applies a Main findings feed reply: the newest 60-minute launch
    /// scope, independent of the History selectors. A window that outgrows
    /// one page continues on its own cursor until the final page or the
    /// page bound, and a malformed reply fails like any other feed fault.
    fn apply_feed(&mut self, generation: u64, value: &serde_json::Value) {
        if generation != self.control_generation {
            return;
        }
        let continuation = self.feed_cursor.take();
        let envelope = value
            .get("findings")
            .is_some_and(serde_json::Value::is_array);
        let Some(parsed) = envelope.then_some(value).and_then(parse_page) else {
            self.feed_fault("malformed reply");
            return;
        };
        match continuation {
            Some(_) => self.main_findings.extend(parsed.findings),
            None => {
                self.main_findings = parsed.findings;
                self.feed_pages = 0;
            }
        }
        self.feed_pages += 1;
        self.main_findings_error = None;
        self.main_findings_stale = false;
        let had_cursor = parsed.cursor.is_some();
        let more = parsed.cursor.filter(|_| self.feed_pages < FEED_MAX_PAGES);
        if had_cursor && more.is_none() {
            self.main_findings_stale = true;
            self.main_findings_error = Some(format!(
                "findings feed truncated after {} pages",
                self.feed_pages
            ));
        }
        self.feed_cursor = more;
        if self.feed_cursor.is_some() {
            if self.main_findings_state != FindingsState::Ready {
                self.main_findings_state = FindingsState::Loading;
            }
        } else {
            self.main_findings_state = FindingsState::Ready;
        }
        self.finding_cursor = self
            .finding_cursor
            .min(self.main_findings.len().saturating_sub(1));
        if !self.findings_focusable() {
            self.focus = Focus::Workers;
        }
        self.sync_inspector_scroll();
    }

    fn feed_fault(&mut self, message: &str) {
        self.main_findings_state = FindingsState::Failed;
        self.main_findings_error = Some(format!("findings feed: {message}"));
        self.feed_cursor = None;
        self.feed_pages = 0;
        if !self.findings_focusable() {
            self.focus = Focus::Workers;
        }
        if !self.main_findings.is_empty() {
            self.main_findings_stale = true;
        }
    }

    fn page_fault(&mut self, code: &str, message: &str) {
        if code == "expired_cursor" || code == "foreign_cursor" {
            let (from, to) = self
                .page
                .as_ref()
                .map(|page| (page.from, page.to))
                .unwrap_or((0, 0));
            let span = to.saturating_sub(from);
            let before = from.saturating_sub(span);
            self.page_note = Some(format!(
                "History page {}..{} UTC unavailable ({code}); showing the newest page",
                hhmm(before),
                hhmm(from),
            ));
            self.want_page = Some(PageDemand::Newest);
        } else {
            let name = code.strip_prefix("history_").unwrap_or(code);
            self.page_error = Some(format!("history {name}: {message}"));
        }
    }

    fn snapshot_refused(&mut self, message: &str) {
        self.snapshot_error = Some(format!("snapshot refused: {message}"));
        self.snapshot_invalid();
    }

    fn due_requests(&mut self, now: Instant) -> Vec<Demand> {
        let mut due = Vec::new();
        if !self.connected {
            if self.next_connect.is_some_and(|at| now >= at) {
                self.next_connect = None;
                due.push(Demand::Connect);
            }
            return due;
        }
        if !self.pending_snapshot && self.next_snapshot.is_some_and(|at| now >= at) {
            self.next_snapshot = Some(now + SNAPSHOT_EVERY);
            self.pending_snapshot = true;
            due.push(Demand::Snapshot);
        }
        if let Some((binding, demand)) = self.due_control.take()
            && self.binding_valid(&binding)
        {
            due.push(demand);
        }
        if !self.pending_feed && self.next_feed.is_some_and(|at| now >= at) {
            self.next_feed = Some(now + PAGE_EVERY);
            self.pending_feed = true;
            self.feed_cursor = None;
            self.feed_pages = 0;
            due.push(Demand::Feed);
        }
        if !self.pending_feed
            && self.feed_cursor.is_some()
            && self.feed_pages < FEED_MAX_PAGES
        {
            self.pending_feed = true;
            due.push(Demand::Feed);
        }
        if !self.pending_page
            && self.want_page.is_none()
            && self.view == View::History
            && self.page_kind == PageKind::Newest
            && self.next_page.is_some_and(|at| now >= at)
        {
            self.want_page = Some(PageDemand::Newest);
        }
        if !self.pending_page
            && let Some(demand) = self.want_page.take()
        {
            self.page_kind = match demand {
                PageDemand::Newest => PageKind::Newest,
                PageDemand::Cursor(_) => PageKind::Older,
            };
            if demand == PageDemand::Newest {
                self.next_page = Some(now + PAGE_EVERY);
            }
            self.pending_page = true;
            due.push(Demand::Page(demand));
        }
        due
    }

    fn handle(&mut self, key: KeyEvent) -> Action {
        if key.kind != KeyEventKind::Press {
            return Action::None;
        }
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Action::Quit;
        }
        let code = key.code;
        // The kill confirmation handles every key before the shortcut
        // filter: only a plain y confirms, any modified key cancels
        // instead of leaving the kill armed, and the quit keys stay quit.
        if self.confirm_kill.is_some() {
            let plain = key.modifiers.is_empty();
            return match code {
                KeyCode::Char('y') if plain => {
                    let binding = self.confirm_kill.take().expect("the confirmation is armed");
                    let worker = binding.worker;
                    self.due_control = Some((binding, Demand::Kill(worker)));
                    Action::None
                }
                KeyCode::Char('q') if plain => Action::Quit,
                _ => {
                    self.confirm_kill = None;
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
        // The editor swallows every key before the Main shortcuts see it.
        if self.input.is_some() {
            self.handle_input(code);
            return Action::None;
        }
        if code == KeyCode::Esc {
            self.page_note = None;
        }
        if code == KeyCode::Char('q') {
            return Action::Quit;
        }
        match self.view {
            View::Main => self.handle_main(code),
            View::History => self.handle_history(code),
        }
        Action::None
    }

    /// The message editor: every key is text until `Esc` cancels or
    /// `Enter` submits, and submitting revalidates the binding before the
    /// demand queues.
    fn handle_input(&mut self, code: KeyCode) {
        if self.input.is_none() {
            return;
        }
        match code {
            KeyCode::Esc => {
                self.input = None;
                self.input_binding = None;
            }
            KeyCode::Backspace => {
                if let Some(text) = self.input.as_mut() {
                    text.pop();
                }
            }
            KeyCode::Enter => {
                let prompt = self.input.take().unwrap_or_default();
                let binding = self.input_binding.take();
                if !prompt.is_empty()
                    && let Some(binding) = binding
                    && self.binding_valid(&binding)
                {
                    let worker = binding.worker;
                    self.due_control = Some((binding, Demand::Message(worker, prompt)));
                }
            }
            KeyCode::Char(c) => {
                if let Some(text) = self.input.as_mut() {
                    text.push(c);
                }
            }
            _ => {}
        }
    }

    fn handle_main(&mut self, code: KeyCode) {
        match code {
            KeyCode::Up => self.move_cursor(-1),
            KeyCode::Down => self.move_cursor(1),
            KeyCode::Tab | KeyCode::BackTab => {
                self.focus = match self.focus {
                    Focus::Workers if self.findings_focusable() => Focus::Findings,
                    _ => Focus::Workers,
                };
                self.sync_inspector_scroll();
            }
            KeyCode::PageDown => {
                self.inspector_scroll = self.inspector_scroll.saturating_add(8);
                self.sync_inspector_scroll();
            }
            KeyCode::PageUp => self.inspector_scroll = self.inspector_scroll.saturating_sub(8),
            KeyCode::Esc => self.inspector_overlay.set(false),
            KeyCode::Enter => match self.focus {
                Focus::Workers => match self.visible_lines().get(self.worker_cursor) {
                    Some(MainLine::Header(_)) => self.toggle_current_fold(),
                    Some(MainLine::Worker(_)) => self.open_inspector(),
                    None => {}
                },
                Focus::Findings if self.findings_focusable() => self.open_inspector(),
                Focus::Findings => {}
            },
            KeyCode::Char('z') if self.focus == Focus::Workers => self.toggle_current_fold(),
            KeyCode::Char('Z') if self.focus == Focus::Workers => self.fold_all_toggle(),
            KeyCode::Char('k') => {
                if let Some(binding) = self.control_gate() {
                    self.confirm_kill = Some(binding);
                }
            }
            KeyCode::Char('i') => {
                if let Some(binding) = self.control_gate() {
                    let worker = binding.worker;
                    self.due_control = Some((binding, Demand::Interrupt(worker)));
                }
            }
            KeyCode::Char('m') => {
                if let Some(binding) = self.control_gate() {
                    self.input = Some(String::new());
                    self.input_binding = Some(binding);
                }
            }
            KeyCode::Char('h') => self.open_history(),
            KeyCode::Char('f') => {
                let index = StateFilter::CYCLE
                    .iter()
                    .position(|state| *state == self.main_filter.state);
                self.main_filter.state = match index {
                    Some(index) => StateFilter::CYCLE[(index + 1) % StateFilter::CYCLE.len()],
                    None => StateFilter::All,
                };
                self.resolve_selection();
            }
            KeyCode::Char('s') => self.cycle_main_source(),
            KeyCode::Char('w') if self.all => self.cycle_main_workspace(),
            KeyCode::Char('o') => {
                self.sort = match self.sort {
                    MainSort::IdAsc => MainSort::Priority,
                    MainSort::Priority => MainSort::IdAsc,
                };
                self.resolve_selection();
            }
            KeyCode::Char('p') => {
                let visible = !self.inspector_visible.get();
                self.inspector_visible.set(visible);
                if !visible {
                    self.inspector_overlay.set(false);
                }
            }
            KeyCode::Char('v') => {
                self.inspector_layout = match self.inspector_layout {
                    InspectorLayout::Auto => match self.last_split.get() {
                        Some(InspectorSplit::Right) => InspectorLayout::Bottom,
                        Some(InspectorSplit::Bottom) => InspectorLayout::Right,
                        None => InspectorLayout::Right,
                    },
                    InspectorLayout::Right => InspectorLayout::Bottom,
                    InspectorLayout::Bottom => InspectorLayout::Right,
                };
            }
            _ => {}
        }
    }

    /// A control op reached the link: its worker owns the notes now, so
    /// the previous operation's notes retire with the dispatch.
    fn control_dispatched(&mut self, worker: u64) {
        self.control_target = Some(worker);
        self.activity = None;
        self.control_note = None;
        self.permission_note = None;
    }

    /// A second control while one is in flight: the attempt is dropped
    /// and the in-flight operation's notes stay visible.
    fn control_refused_busy(&mut self, worker: u64) {
        if self.control_note.is_none() {
            self.control_note = Some((worker, "control busy".to_owned()));
        }
    }

    /// The binding a fresh Main control may address: the daemon must
    /// advertise control, the snapshot must be current, Workers must hold
    /// focus, and the cursor must sit on a visible live worker row.
    fn control_gate(&self) -> Option<ControlBinding> {
        if !self.control_available || !self.snapshot_fresh || self.focus != Focus::Workers {
            return None;
        }
        self.selected_binding()
    }

    /// The findings pane is focusable only while the feed holds rows and
    /// the layout actually rendered it.
    fn findings_focusable(&self) -> bool {
        self.findings_visible.get()
            && self.main_findings_state == FindingsState::Ready
            && !self.main_findings.is_empty()
    }

    /// Enter on a worker or finding: the next frame restores the
    /// preferred split when the geometry it draws with fits it, otherwise
    /// opens the temporary full-content overlay. The overlay never
    /// changes the saved visibility preference.
    fn open_inspector(&mut self) {
        self.inspector_request.set(true);
        self.sync_inspector_scroll();
    }

    /// The split the layout preference resolves to under geometry that
    /// admits it.
    fn preferred_split(&self, fits_right: bool, fits_bottom: bool) -> Option<InspectorSplit> {
        match self.inspector_layout {
            InspectorLayout::Auto => fits_right
                .then_some(InspectorSplit::Right)
                .or_else(|| fits_bottom.then_some(InspectorSplit::Bottom)),
            InspectorLayout::Right => fits_right.then_some(InspectorSplit::Right),
            InspectorLayout::Bottom => fits_bottom.then_some(InspectorSplit::Bottom),
        }
    }

    /// Folds or unfolds the controller of the current line; a no-op while
    /// the table is flat.
    fn toggle_current_fold(&mut self) {
        if self.filtered_groups().len() <= 1 {
            return;
        }
        let name = match self.visible_lines().get(self.worker_cursor) {
            Some(MainLine::Header(name)) => Some(name.clone()),
            Some(MainLine::Worker(index)) => self.rows.get(*index).map(Self::bucket_of),
            None => None,
        };
        if let Some(name) = name {
            if self.folded.contains(&name) {
                self.folded.remove(&name);
            } else {
                self.folded.insert(name);
            }
            self.resolve_selection();
        }
    }

    /// Folds every controller while any is unfolded, else unfolds all; a
    /// no-op while the table is flat.
    fn fold_all_toggle(&mut self) {
        let names: BTreeSet<String> = self.filtered_groups().into_keys().collect();
        if names.len() <= 1 {
            return;
        }
        if names.iter().any(|name| !self.folded.contains(name)) {
            self.folded = names;
        } else {
            self.folded.clear();
        }
        self.resolve_selection();
    }

    /// Cycles the Main source selector without any new request.
    fn cycle_main_source(&mut self) {
        let next = match &self.main_filter.source {
            SourceFilter::All => self.sources.first().cloned(),
            SourceFilter::Name(current) => {
                let index = self.sources.iter().position(|name| name == current);
                match index {
                    Some(index) if index + 1 < self.sources.len() => {
                        self.sources.get(index + 1).cloned()
                    }
                    _ => None,
                }
            }
        };
        self.main_filter.source = match next {
            Some(name) => SourceFilter::Name(name),
            None => SourceFilter::All,
        };
        self.resolve_selection();
    }

    /// Cycles the Main workspace selector over the known workspace keys
    /// without any new request.
    fn cycle_main_workspace(&mut self) {
        let keys = self.workspace_keys();
        let next = match &self.main_filter.workspace {
            WorkspaceFilter::All => keys.first().cloned(),
            WorkspaceFilter::Key(current) => {
                let index = keys.iter().position(|key| key == current);
                match index {
                    Some(index) if index + 1 < keys.len() => keys.get(index + 1).cloned(),
                    _ => None,
                }
            }
        };
        self.main_filter.workspace = match next {
            Some(key) => WorkspaceFilter::Key(key),
            None => WorkspaceFilter::All,
        };
        self.resolve_selection();
    }

    /// The identity of the inspector target: a different key resets the
    /// scroll, the same key keeps it across refreshes.
    fn inspector_key(&self) -> Option<String> {
        match self.focus {
            Focus::Workers => self
                .selected_row()
                .map(|row| format!("w:{}:{}", self.instance, row.id)),
            Focus::Findings if self.findings_focusable() => self
                .main_findings
                .get(self.finding_cursor)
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

    /// Resets the inspector scroll on a target change and clamps it to
    /// the content length on a refresh of the same target.
    fn sync_inspector_scroll(&mut self) {
        let key = self.inspector_key();
        if self.inspector_target != key {
            self.inspector_target = key;
            self.inspector_scroll = 0;
            return;
        }
        if self.inspector_target.is_none() {
            return;
        }
        let labels = self.workspace_labels();
        let (_, lines) = self.inspector_content(&labels);
        let view = usize::from(self.inspector_view.get()).max(1);
        let max = u16::try_from(lines.len().saturating_sub(view)).unwrap_or(u16::MAX);
        self.inspector_scroll = self.inspector_scroll.min(max);
    }

    fn handle_history(&mut self, code: KeyCode) {
        match code {
            KeyCode::Esc => self.view = View::Main,
            KeyCode::Char('h') => self.open_history(),
            KeyCode::PageDown | KeyCode::Right => self.request_newest(),
            KeyCode::PageUp | KeyCode::Left => {
                if let Some(token) = self.page.as_ref().and_then(|page| page.cursor.clone()) {
                    self.generation += 1;
                    self.page_note = None;
                    self.want_page = Some(PageDemand::Cursor(token));
                }
            }
            KeyCode::Char('w') if self.all => self.cycle_workspace(),
            KeyCode::Char('s') => self.cycle_source(),
            _ => {}
        }
    }

    fn open_history(&mut self) {
        self.view = View::History;
        self.want_page = Some(PageDemand::Newest);
    }

    fn request_newest(&mut self) {
        self.generation += 1;
        self.page_note = None;
        self.want_page = Some(PageDemand::Newest);
    }

    fn cycle_workspace(&mut self) {
        let keys = self.workspace_keys();
        let next = match &self.filter.workspace {
            WorkspaceFilter::All => keys.first().cloned(),
            WorkspaceFilter::Key(current) => {
                let index = keys.iter().position(|key| key == current);
                match index {
                    Some(index) if index + 1 < keys.len() => keys.get(index + 1).cloned(),
                    _ => None,
                }
            }
        };
        self.filter.workspace = match next {
            Some(key) => WorkspaceFilter::Key(key),
            None => WorkspaceFilter::All,
        };
        self.request_newest();
    }

    fn cycle_source(&mut self) {
        let next = match &self.filter.source {
            SourceFilter::All => self.sources.first().cloned(),
            SourceFilter::Name(current) => {
                let index = self.sources.iter().position(|name| name == current);
                match index {
                    Some(index) if index + 1 < self.sources.len() => {
                        self.sources.get(index + 1).cloned()
                    }
                    _ => None,
                }
            }
        };
        self.filter.source = match next {
            Some(name) => SourceFilter::Name(name),
            None => SourceFilter::All,
        };
        self.request_newest();
    }

    fn workspace_keys(&self) -> Vec<String> {
        let mut keys: BTreeSet<String> = self
            .known_workspaces
            .iter()
            .map(|(key, _)| key.clone())
            .collect();
        for row in &self.rows {
            if let Some(key) = &row.workspace {
                keys.insert(key.clone());
            }
        }
        keys.into_iter().collect()
    }

    fn move_cursor(&mut self, delta: isize) {
        match self.focus {
            Focus::Workers => {
                let lines = self.visible_lines();
                let next = self.worker_cursor as isize + delta;
                if next >= 0 {
                    let next = next as usize;
                    if next < lines.len() {
                        self.worker_cursor = next;
                        match lines.get(next) {
                            Some(MainLine::Worker(index)) => {
                                self.header = None;
                                if let Some(row) = self.rows.get(*index) {
                                    self.selection = Some((self.instance.clone(), row.id));
                                }
                            }
                            Some(MainLine::Header(name)) => {
                                self.header = Some(HeaderSelection {
                                    name: name.clone(),
                                    parked: false,
                                });
                            }
                            None => {}
                        }
                    }
                }
            }
            Focus::Findings => {
                if !self.findings_focusable() {
                    return;
                }
                let next = self.finding_cursor as isize + delta;
                if next >= 0 {
                    let next = next as usize;
                    if next < self.main_findings.len() {
                        self.finding_cursor = next;
                    }
                }
            }
        }
        self.sync_inspector_scroll();
    }

    fn render(&self, frame: &mut Frame) {
        let area = frame.area();
        let minimum = if self.all { MIN_WIDTH_ALL } else { MIN_WIDTH };
        if area.width < minimum || area.height < MIN_HEIGHT {
            let text = format!(
                "acporter board needs at least {minimum}x{MIN_HEIGHT}; this terminal is {}x{}",
                area.width, area.height,
            );
            frame.render_widget(Paragraph::new(text).alignment(Alignment::Center), area);
            return;
        }
        match self.view {
            View::Main => self.render_main(frame, area),
            View::History => self.render_history(frame, area),
        }
    }

    fn render_main(&self, frame: &mut Frame, area: Rect) {
        let labels = self.workspace_labels();
        let mut header: Vec<Line> = vec![
            self.header_line(),
            Line::from(self.counts_line()),
            Line::from(self.traffic_line(area.width)),
        ];
        header.extend(self.status_lines().into_iter().map(Line::from));
        let header_rows = u16::try_from(header.len()).unwrap_or(u16::MAX);
        let body = Rect {
            x: area.x,
            y: area.y + header_rows,
            width: area.width,
            height: area.height.saturating_sub(header_rows + 1),
        };
        for (index, line) in header.into_iter().enumerate() {
            frame.render_widget(
                Paragraph::new(line),
                Rect::new(area.x, area.y + index as u16, area.width, 1),
            );
        }
        let min_right = if self.all { 114 } else { 100 };
        let fits_right = body.width >= min_right;
        let fits_bottom = body.height >= 11;
        // A pending Enter resolves against the geometry this frame draws
        // with, never against a previous frame's remembered fits.
        if self.inspector_request.replace(false) {
            if self.preferred_split(fits_right, fits_bottom).is_some() {
                self.inspector_visible.set(true);
                self.inspector_overlay.set(false);
            } else {
                self.inspector_overlay.set(true);
            }
        }
        if self.inspector_overlay.get() {
            self.last_split.set(None);
            self.render_inspector(frame, body, &labels);
        } else {
            let effective = if self.inspector_visible.get() {
                self.preferred_split(fits_right, fits_bottom)
            } else {
                None
            };
            self.last_split.set(effective);
            let (workers, inspector) = match effective {
                Some(InspectorSplit::Right) => {
                    let width = inspector_width(body.width, self.all);
                    (
                        Rect {
                            width: body.width - width,
                            ..body
                        },
                        Some(Rect {
                            x: body.x + body.width - width,
                            width,
                            ..body
                        }),
                    )
                }
                Some(InspectorSplit::Bottom) => (
                    Rect {
                        height: body.height - 7,
                        ..body
                    },
                    Some(Rect {
                        y: body.y + body.height - 7,
                        height: 7,
                        ..body
                    }),
                ),
                None => (body, None),
            };
            self.render_body(frame, workers, &labels);
            if let Some(area) = inspector {
                self.render_inspector(frame, area, &labels);
            }
        }
        frame.render_widget(
            Paragraph::new(self.main_footer()),
            Rect::new(area.x, area.y + area.height - 1, area.width, 1),
        );
    }

    /// The Workers table with the findings pane stacked below it: the
    /// full five-row pane when it fits, a one-line compact pane on short
    /// terminals, and the plain status line while the feed holds no rows.
    fn render_body(&self, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
        let rows = if self.main_findings.is_empty() {
            1
        } else if area.height >= 9 {
            5
        } else if area.height >= 5 {
            1
        } else {
            0
        };
        let compact = rows == 1 && !self.main_findings.is_empty();
        self.findings_visible
            .set(rows > 0 && !self.main_findings.is_empty());
        if rows == 0 {
            self.render_workers(frame, area, labels);
            return;
        }
        let chunks = Layout::vertical([Constraint::Min(4), Constraint::Length(rows)]).split(area);
        self.render_workers(frame, chunks[0], labels);
        self.render_findings(frame, chunks[1], labels, compact);
    }

    fn header_line(&self) -> Line<'static> {
        let scope = if self.all {
            format!("all workspaces ({})", self.known_workspaces.len())
        } else {
            self.scope_label.clone().unwrap_or_else(|| "-".to_owned())
        };
        let state_span = if self.connected {
            Span::from("  connected")
        } else if self.next_connect.is_some() {
            Span::styled("  disconnected", Style::default().fg(Color::Red))
        } else {
            Span::styled("  connecting", Style::default().fg(Color::Red))
        };
        let mut spans = vec![
            Span::from("acporter board"),
            Span::from(format!("  {scope}")),
            state_span,
            Span::from(format!(
                "  sample {}",
                self.sample_age_ms
                    .map(age_ms)
                    .unwrap_or_else(|| "none".into())
            )),
        ];
        if let Some(stale) = self.stale_for {
            spans.push(Span::from(format!("  stale {}", age_dur(stale))));
        }
        Line::from(spans)
    }

    fn counts_line(&self) -> String {
        let waiting = self.rows.iter().filter(|row| row.wait_ms.is_some()).count();
        let busy = self
            .rows
            .iter()
            .filter(|row| row.wait_ms.is_none() && row.state == "busy")
            .count();
        let idle = self.rows.iter().filter(|row| row.state == "idle").count();
        let starting = self
            .rows
            .iter()
            .filter(|row| row.state == "starting")
            .count();
        let mut parts = vec![format!("workers {}", self.rows.len())];
        for (name, count) in [
            ("waiting", waiting),
            ("busy", busy),
            ("idle", idle),
            ("starting", starting),
        ] {
            if count > 0 {
                parts.push(format!("{name} {count}"));
            }
        }
        parts.push(format!(
            "turns {}",
            self.turns_completed
                .map(|turns| turns.to_string())
                .unwrap_or_else(|| "-".into())
        ));
        parts.push(format!(
            "turns/min {}",
            self.rate
                .map(|rate| rate.to_string())
                .unwrap_or_else(|| "--".into())
        ));
        parts.push(format!(
            "slots {}/{}",
            self.slots.0.unwrap_or(0),
            self.slots.1.unwrap_or(0)
        ));
        parts.join("  ")
    }

    fn traffic_line(&self, width: u16) -> String {
        if width > 80 {
            format!(
                "IPC in {}/{}f  out {}/{}f    ACP in {}/{}f  out {}/{}f",
                bytes(self.traffic[0]),
                self.traffic[1],
                bytes(self.traffic[2]),
                self.traffic[3],
                bytes(self.traffic[4]),
                self.traffic[5],
                bytes(self.traffic[6]),
                self.traffic[7],
            )
        } else {
            format!(
                "IPC in {}  out {}    ACP in {}  out {}",
                bytes(self.traffic[0]),
                bytes(self.traffic[2]),
                bytes(self.traffic[4]),
                bytes(self.traffic[6]),
            )
        }
    }

    fn status_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(error) = &self.connect_error {
            lines.push(error.clone());
        }
        if let Some(error) = &self.snapshot_error {
            lines.push(error.clone());
        }
        if let Some(state) = &self.history_state
            && state != "ok"
        {
            lines.push(format!(
                "history {state}: {}",
                self.history_error.as_deref().unwrap_or("-")
            ));
        }
        if let Some(exporter) = &self.exporter
            && (exporter.failed > 0
                || exporter.rejected > 0
                || exporter.partial > 0
                || exporter.last_error.is_some())
        {
            lines.push(format!(
                "export {}: failed {} rejected {} partial {}: {}",
                exporter.mode,
                exporter.failed,
                exporter.rejected,
                exporter.partial,
                exporter.last_error.as_deref().unwrap_or("-"),
            ));
        }
        if let Some(line) = self.engines_line() {
            lines.push(line);
        }
        lines.truncate(2);
        lines
    }

    fn engines_line(&self) -> Option<String> {
        let shown: Vec<&Engine> = self
            .engines
            .iter()
            .filter(|engine| {
                engine.state != "ready"
                    || engine.restarts > 0
                    || engine.rejected > 0
                    || engine.throttled > 0
            })
            .collect();
        if shown.is_empty() {
            return None;
        }
        let mut parts: Vec<String> = shown
            .iter()
            .take(4)
            .map(|engine| {
                let mut part = format!("{}={}", engine.name, engine.state);
                if engine.restarts > 0 {
                    part.push_str(&format!(" restarts {}", engine.restarts));
                }
                if engine.rejected > 0 {
                    part.push_str(&format!(" rejected {}", engine.rejected));
                }
                if engine.throttled > 0 {
                    part.push_str(&format!(" throttled {}", engine.throttled));
                }
                part
            })
            .collect();
        if shown.len() > 4 {
            parts.push(format!("(+{} more)", shown.len() - 4));
        }
        Some(format!("engines: {}", parts.join("; ")))
    }

    /// The column set of the Workers table, sized against the actual
    /// pane inner width: ID/[WORKSPACE]/SOURCE/STATE/WAIT always, ROLE
    /// and MODEL from an inner width of 56 (70 with `--all`), TURN, LAST
    /// and OUTCOME from 86 (100), CPU and MEM from 105 (119).
    fn worker_columns(&self, pane_width: u16) -> (Vec<&'static str>, Vec<Constraint>) {
        let inner = pane_width.saturating_sub(2);
        let wide = if self.all { 119 } else { 105 };
        let mid = if self.all { 100 } else { 86 };
        let ident = if self.all { 70 } else { 56 };
        let mut titles = vec!["ID"];
        let mut widths = vec![Constraint::Min(5)];
        if self.all {
            titles.push("WORKSPACE");
            widths.push(Constraint::Min(12));
        }
        titles.extend(["SOURCE", "STATE", "WAIT"]);
        widths.extend([Constraint::Min(8), Constraint::Min(9), Constraint::Min(7)]);
        if inner >= ident {
            titles.extend(["ROLE", "MODEL"]);
            widths.extend([Constraint::Min(10), Constraint::Min(12)]);
        }
        if inner >= mid {
            titles.extend(["TURN", "LAST", "OUTCOME"]);
            widths.extend([Constraint::Min(7), Constraint::Min(7), Constraint::Min(12)]);
        }
        if inner >= wide {
            titles.extend(["CPU", "MEM"]);
            widths.extend([Constraint::Min(6), Constraint::Min(9)]);
        }
        (titles, widths)
    }

    fn render_workers(&self, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
        let (titles, widths) = self.worker_columns(area.width);
        let groups = self.filtered_groups();
        let mut rows = Vec::new();
        let mut headers: Vec<(usize, String)> = Vec::new();
        let mut cursor_on_worker = false;
        let mut any_worker = false;
        for (position, line) in self.visible_lines().iter().enumerate() {
            match line {
                MainLine::Header(name) => {
                    let count = groups.get(name).map_or(0, Vec::len);
                    let marker = if self.folded.contains(name) {
                        '\u{25B8}'
                    } else {
                        '\u{25BE}'
                    };
                    let cursor = if position == self.worker_cursor { "> " } else { "" };
                    headers.push((position, format!("{cursor}{marker} {name} ({count})")));
                    rows.push(Row::new(Vec::<Cell>::new()));
                }
                MainLine::Worker(index) => {
                    let row = &self.rows[*index];
                    let selected = position == self.worker_cursor;
                    if selected {
                        cursor_on_worker = true;
                    }
                    any_worker = true;
                    rows.push(self.worker_row(row, selected, area.width, labels));
                }
            }
        }
        let mut title = "Workers".to_owned();
        if let Some(stale) = self.stale_for {
            title = format!("Workers (stale {})", age_dur(stale));
        }
        let selected = cursor_on_worker.then_some(self.worker_cursor);
        let highlight = if self.focus == Focus::Workers {
            Style::default().reversed()
        } else {
            Style::default()
        };
        let table = Table::new(rows, widths)
            .header(Row::new(titles.iter().map(|title| Cell::from(*title))))
            .column_spacing(2)
            .row_highlight_style(highlight)
            .block(Block::bordered().title(title));
        let mut state = TableState::default().with_selected(selected);
        frame.render_stateful_widget(table, area, &mut state);
        // Controller headers are not table cells because their text must
        // span the full width; the blank rows reserve the vertical space
        // and the text is drawn over them after the table renders.
        let offset = state.offset();
        let left = area.x + 1;
        let width = area.width.saturating_sub(2);
        let last_row = area.bottom().saturating_sub(2);
        let filtered_empty = !any_worker && headers.is_empty() && !self.rows.is_empty();
        for (position, text) in headers {
            if position < offset || width == 0 {
                continue;
            }
            let y = area.y + 2 + (position - offset) as u16;
            if y <= last_row {
                frame.render_widget(
                    Paragraph::new(text).style(Style::default().bold()),
                    Rect::new(left, y, width, 1),
                );
            }
        }
        if filtered_empty && width > 0 && offset == 0 && area.y + 2 <= last_row {
            frame.render_widget(
                Paragraph::new("no workers match the filters"),
                Rect::new(left, area.y + 2, width, 1),
            );
        }
    }

    fn worker_row(
        &self,
        row: &WorkerRow,
        selected: bool,
        width: u16,
        labels: &BTreeMap<String, String>,
    ) -> Row<'static> {
        let inner = width.saturating_sub(2);
        let wide = if self.all { 119 } else { 105 };
        let mid = if self.all { 100 } else { 86 };
        let ident = if self.all { 70 } else { 56 };
        let mut cells = Vec::new();
        cells.push(Cell::from(format!(
            "{}{}",
            if selected { ">" } else { "" },
            row.id
        )));
        if self.all {
            let label = row
                .workspace
                .as_ref()
                .and_then(|key| labels.get(key))
                .cloned()
                .unwrap_or_else(|| "-".into());
            cells.push(Cell::from(label));
        }
        cells.push(Cell::from(row.source.clone().unwrap_or_else(|| "-".into())));
        let waiting = row.wait_ms.is_some();
        let state = if waiting {
            "waiting"
        } else {
            row.state.as_str()
        };
        let state_style = if waiting {
            Style::default().fg(Color::Yellow)
        } else {
            match row.state.as_str() {
                "busy" => Style::default().fg(Color::Green),
                "starting" => Style::default().fg(Color::Cyan),
                "idle" => Style::default().fg(Color::DarkGray),
                _ => Style::default(),
            }
        };
        cells.push(Cell::from(state.to_owned()).style(state_style));
        cells.push(Cell::from(
            row.wait_ms.map(age_ms).unwrap_or_else(|| "-".into()),
        ));
        if inner >= ident {
            let role = row
                .agent
                .clone()
                .or_else(|| row.role.clone())
                .unwrap_or_else(|| "-".into());
            cells.push(Cell::from(role));
            cells.push(Cell::from(row.model.clone().unwrap_or_else(|| "-".into())));
        }
        if inner >= mid {
            cells.push(Cell::from(
                row.turn_ms.map(age_ms).unwrap_or_else(|| "-".into()),
            ));
            cells.push(Cell::from(
                row.activity_ms.map(age_ms).unwrap_or_else(|| "-".into()),
            ));
            let outcome = Cell::from(row.outcome.clone().unwrap_or_else(|| "-".into()));
            let style = match row.outcome.as_deref() {
                Some("cancelled") => Style::default().fg(Color::Yellow),
                Some(text)
                    if text.contains("error")
                        || text.contains("failed")
                        || text == "timeout"
                        || text == "protocol" =>
                {
                    Style::default().fg(Color::Red)
                }
                _ => Style::default(),
            };
            cells.push(outcome.style(style));
        }
        if inner >= wide {
            cells.push(Cell::from(
                row.cpu_util.map(cpu_util).unwrap_or_else(|| "n/a".into()),
            ));
            cells.push(Cell::from(
                row.memory.map(bytes).unwrap_or_else(|| "n/a".into()),
            ));
        }
        Row::new(cells)
    }

    fn render_findings(
        &self,
        frame: &mut Frame,
        area: Rect,
        labels: &BTreeMap<String, String>,
        compact: bool,
    ) {
        if self.main_findings.is_empty() {
            let line = match self.main_findings_state {
                FindingsState::Loading => "findings loading".to_owned(),
                FindingsState::Ready => "no findings in the last 60 min".to_owned(),
                FindingsState::Failed => match &self.main_findings_error {
                    Some(error) => format!("findings unavailable: {error}"),
                    None => "findings unavailable".to_owned(),
                },
            };
            frame.render_widget(Paragraph::new(line), area);
            return;
        }
        if compact {
            let index = self.finding_cursor.min(self.main_findings.len() - 1);
            let mut line = self.finding_line(&self.main_findings[index], index, labels);
            if self.main_findings_stale {
                line.spans.insert(0, Span::from("[stale] "));
            }
            frame.render_widget(Paragraph::new(line), area);
            return;
        }
        let mut lines: Vec<Line> = Vec::new();
        if let Some(error) = &self.main_findings_error {
            lines.push(Line::from(error.clone()));
        }
        for (index, finding) in self.main_findings.iter().enumerate() {
            lines.push(self.finding_line(finding, index, labels));
        }
        let mut title = "Findings  last 60 min".to_owned();
        if self.main_findings_stale {
            title.push_str("  stale");
        }
        let list = List::new(lines).block(Block::bordered().title(title));
        let mut state = ListState::default().with_selected(Some(self.finding_cursor));
        frame.render_stateful_widget(list, area, &mut state);
    }

    fn finding_line(
        &self,
        finding: &Finding,
        index: usize,
        labels: &BTreeMap<String, String>,
    ) -> Line<'static> {
        let selected = index == self.finding_cursor;
        let mut text = format!(
            "{}{}  {}  {}  {}  {}",
            if selected { ">" } else { "" },
            hhmmss(finding.at),
            finding.severity,
            finding.detector,
            finding.rule,
            finding.source.clone().unwrap_or_else(|| "-".into()),
        );
        if self.all
            && let Some(label) = finding.workspace.as_ref().and_then(|key| labels.get(key))
        {
            text.push_str(&format!("  {label}"));
        }
        let mut style = match finding.severity.as_str() {
            "warning" => Style::default().fg(Color::Yellow),
            "critical" => Style::default().fg(Color::Red),
            _ => Style::default(),
        };
        if selected && self.focus == Focus::Findings {
            style = style.reversed();
        }
        Line::styled(text, style)
    }

    fn render_inspector(&self, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
        self.inspector_view.set(area.height.saturating_sub(2));
        let (title, lines) = self.inspector_content(labels);
        let paragraph = Paragraph::new(lines)
            .block(Block::bordered().title(title))
            .wrap(Wrap { trim: false })
            .scroll((self.inspector_scroll, 0));
        frame.render_widget(paragraph, area);
    }

    /// The inspector body: the focused worker or finding, or a neutral
    /// hint when the cursor sits on a controller header or nothing.
    fn inspector_content(
        &self,
        labels: &BTreeMap<String, String>,
    ) -> (String, Vec<Line<'static>>) {
        match self.focus {
            Focus::Workers => match self.selected_row() {
                Some(row) => (format!("Worker {}", row.id), self.worker_inspector(row, labels)),
                None => (
                    "Inspector".to_owned(),
                    vec![
                        Line::from("no worker selected"),
                        Line::from("Enter folds a controller header"),
                    ],
                ),
            },
            Focus::Findings => match self.main_findings.get(self.finding_cursor) {
                Some(finding) => ("Finding".to_owned(), self.finding_inspector(finding, labels)),
                None => (
                    "Inspector".to_owned(),
                    vec![Line::from("no finding selected")],
                ),
            },
        }
    }

    /// One worker's full live detail: identity, timing, resources,
    /// per-worker ACP traffic, tool counts, matching findings by
    /// `(instance, id)`, and control activity. Legacy daemons render
    /// unavailable measurements as `n/a`.
    fn worker_inspector(
        &self,
        row: &WorkerRow,
        labels: &BTreeMap<String, String>,
    ) -> Vec<Line<'static>> {
        let mut lines = vec![
            field("agent", row.agent.clone()),
            field("role", row.role.clone()),
            field("model", row.model.clone()),
            field("provider", row.provider.clone()),
            field("effort", row.effort.clone()),
            field("mode", row.mode.clone()),
            resource_field("read only", Some(read_only_text(row.read_only))),
        ];
        if self.all {
            let label = row
                .workspace
                .as_ref()
                .and_then(|key| labels.get(key))
                .cloned();
            lines.push(field("workspace", label));
        }
        lines.push(field("source", row.source.clone()));
        lines.push(field("controller", row.controller.clone()));
        lines.push(field("state", Some(worker_state(row))));
        lines.push(resource_field("uptime", row.uptime_ms.map(age_ms)));
        lines.push(field("turn age", row.turn_ms.map(age_ms)));
        lines.push(field("permission wait", row.wait_ms.map(age_ms)));
        lines.push(field("last activity", row.activity_ms.map(age_ms)));
        lines.push(resource_field("turns", row.turns.map(|turns| turns.to_string())));
        lines.push(resource_field("last turn", Some(last_turn_text(row.last_turn_ms))));
        lines.push(field("last outcome", row.outcome.clone()));
        lines.push(resource_field("memory", row.memory.map(bytes)));
        lines.push(resource_field("cpu time", row.cpu_time.map(|usec| age_ms(usec / 1000))));
        lines.push(resource_field("cpu util", row.cpu_util.map(cpu_util)));
        lines.push(resource_field("resource sample age", row.resource_age.map(age_ms)));
        lines.push(field("resource state", row.resource_state.clone()));
        match row.acp_traffic {
            Some([in_bytes, in_frames, out_bytes, out_frames]) => {
                lines.push(Line::from(format!(
                    "acp in {}/{}f  out {}/{}f",
                    bytes(in_bytes),
                    in_frames,
                    bytes(out_bytes),
                    out_frames,
                )));
            }
            None => lines.push(resource_field("acp traffic", None)),
        }
        match &row.tools {
            Some(tools) if tools.is_empty() => lines.push(Line::from("tools none")),
            Some(tools) => {
                for (key, count) in tools {
                    lines.push(Line::from(format!("tools {key} {count}")));
                }
            }
            None => lines.push(resource_field("tools", None)),
        }
        let matching: Vec<&Finding> = self
            .main_findings
            .iter()
            .filter(|finding| {
                finding
                    .worker_ref
                    .as_ref()
                    .is_some_and(|(instance, id)| instance == &self.instance && *id == row.id)
            })
            .collect();
        if !matching.is_empty() {
            lines.push(Line::from(format!("findings {}", matching.len())));
            for finding in matching {
                lines.push(Line::from(format!(
                    "finding {} {} {}",
                    hhmmss(finding.at),
                    finding.severity,
                    finding.rule,
                )));
            }
        }
        if self.control_target == Some(row.id)
            && let Some(activity) = &self.activity
        {
            lines.push(field("activity", Some(activity.clone())));
        }
        if let Some((worker, note)) = &self.permission_note
            && *worker == row.id
        {
            lines.push(Line::from(note.clone()));
        }
        if let Some((worker, note)) = &self.control_note
            && *worker == row.id
        {
            lines.push(Line::from(note.clone()));
        }
        lines
    }

    /// One finding's detail: detector, rule, severity, time, attribution,
    /// and the numeric evidence sorted by key.
    fn finding_inspector(
        &self,
        finding: &Finding,
        labels: &BTreeMap<String, String>,
    ) -> Vec<Line<'static>> {
        let mut lines = vec![
            field("time", Some(rfc3339(u128::from(finding.at) * 1000))),
            field("detector", Some(finding.detector.clone())),
            field("rule", Some(finding.rule.clone())),
            field("severity", Some(finding.severity.clone())),
            field("source", finding.source.clone()),
        ];
        if let Some(agent) = &finding.agent {
            lines.push(field("agent", Some(agent.clone())));
        }
        if let Some(controller) = &finding.controller {
            lines.push(field("controller", Some(controller.clone())));
        }
        let workspace = finding.workspace.as_ref().map(|key| {
            labels
                .get(key)
                .cloned()
                .unwrap_or_else(|| key.clone())
        });
        lines.push(field("workspace", workspace));
        if let Some((instance, id)) = &finding.worker_ref {
            lines.push(field("workerRef", Some(format!("{id} on {instance}"))));
        }
        for (key, value) in &finding.evidence {
            lines.push(Line::from(format!("evidence {key}={value}")));
        }
        lines
    }

    /// The Main footer: the editor, the kill confirmation, then notes,
    /// active filters, sort mode, and the key hint.
    fn main_footer(&self) -> String {
        if let (Some(text), Some(binding)) = (&self.input, &self.input_binding) {
            return format!(
                "message: {text}_  worker {}  Enter sends  Esc cancels",
                binding.worker
            );
        }
        if let Some(binding) = &self.confirm_kill {
            return format!(
                "Kill worker {}? y/N  y confirm  other cancels",
                binding.worker
            );
        }
        let mut parts: Vec<String> = Vec::new();
        if let Some(note) = &self.control_note {
            parts.push(note_text(note));
        }
        let mut filters = Vec::new();
        if let WorkspaceFilter::Key(key) = &self.main_filter.workspace {
            filters.push(format!("ws {key}"));
        }
        if let SourceFilter::Name(name) = &self.main_filter.source {
            filters.push(format!("src {name}"));
        }
        if self.main_filter.state != StateFilter::All {
            filters.push(format!("state {}", self.main_filter.state.label()));
        }
        if !filters.is_empty() {
            parts.push(format!("filters: {}", filters.join(" ")));
        }
        parts.push(format!(
            "sort {}",
            match self.sort {
                MainSort::IdAsc => "id",
                MainSort::Priority => "priority",
            }
        ));
        if !self.control_available {
            parts.push("control unavailable: upgrade the daemon".to_owned());
        }
        parts.push(FOOTER_MAIN.to_owned());
        parts.join("  ")
    }

    fn render_history(&self, frame: &mut Frame, area: Rect) {
        let labels = self.workspace_labels();
        let workspace = if self.all {
            match &self.filter.workspace {
                WorkspaceFilter::All => "all workspaces".to_owned(),
                WorkspaceFilter::Key(key) => {
                    labels.get(key).cloned().unwrap_or_else(|| key.clone())
                }
            }
        } else {
            self.scope_label.clone().unwrap_or_else(|| "-".into())
        };
        let source = match &self.filter.source {
            SourceFilter::All => "all sources".to_owned(),
            SourceFilter::Name(name) => name.clone(),
        };
        let mut lines: Vec<Line> = Vec::new();
        if let Some(note) = &self.page_note {
            lines.push(Line::from(note.clone()));
        }
        if let Some(page) = self.page.as_ref() {
            let inner = usize::from(area.width.saturating_sub(2)).saturating_sub(TREND_LABEL_WIDTH);
            let cells = inner.min(page.rows.len());
            let rows: Vec<&TrendRow> = page.rows.iter().take(cells).rev().collect();
            let gaps = rows
                .iter()
                .filter(|row| row.state == TrendState::Gap)
                .count();
            let max_bytes = rows
                .iter()
                .flat_map(|row| row.bytes.iter())
                .max()
                .copied()
                .unwrap_or(0)
                .max(1);
            let series: TrendSeries = [
                ("turns", |row| row.turns),
                ("ipc in", |row| row.bytes[0]),
                ("ipc out", |row| row.bytes[1]),
                ("acp in", |row| row.bytes[2]),
                ("acp out", |row| row.bytes[3]),
            ];
            for (name, get) in series {
                let max = rows.iter().map(|row| get(row)).max().unwrap_or(0).max(1);
                let mut line = format!("{name:<8}");
                for row in &rows {
                    line.push(match row.state {
                        TrendState::Gap => '░',
                        TrendState::Zero => '·',
                        TrendState::Data => BLOCKS[block_index(get(row), max)],
                    });
                }
                lines.push(Line::from(line));
            }
            lines.push(Line::from(format!(
                "zero ·   unavailable ░ ({gaps} min)   max turns {}   max bytes {}",
                rows.iter().map(|row| row.turns).max().unwrap_or(0),
                bytes(max_bytes),
            )));
        }
        let kind = if self.page_kind == PageKind::Newest {
            "newest"
        } else {
            "older"
        };
        let title = match self.page.as_ref() {
            Some(page) => format!(
                "History  {workspace}  {source}  {}..{} UTC  {kind}",
                hhmm(page.from),
                hhmm(page.to),
            ),
            None => format!("History  {workspace}  {source}"),
        };
        let footer = history_footer(self.all);
        let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
        let paragraph = Paragraph::new(lines).block(Block::bordered().title(title));
        frame.render_widget(paragraph, chunks[0]);
        frame.render_widget(Paragraph::new(footer), chunks[1]);
    }

    fn workspace_labels(&self) -> BTreeMap<String, String> {
        let mut by_key: BTreeMap<String, Option<String>> = BTreeMap::new();
        for (key, label) in &self.known_workspaces {
            by_key.entry(key.clone()).or_insert(label.clone());
        }
        for row in &self.rows {
            if let Some(key) = &row.workspace {
                by_key.entry(key.clone()).or_insert(row.label.clone());
            }
        }
        for finding in &self.main_findings {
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
                let base = label.unwrap_or_else(|| short_key(&key));
                let display = if uses.get(&base).copied().unwrap_or(0) > 1 {
                    format!("{base}#{}", short_key(&key))
                } else {
                    base
                };
                (key, display)
            })
            .collect()
    }
}

fn feed_request(cwd: Option<String>, cursor: Option<String>) -> Request {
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

/// One pass of the board loop: drain the replies, connect and send the due
/// requests, draw when dirty, and poll dynamically until the next eligible
/// timer or input.
fn drive(
    screen: &mut Screen,
    cwd: Option<String>,
    socket: PathBuf,
    all: bool,
) -> Result<(), (i32, String)> {
    let terminal = screen
        .terminal
        .as_mut()
        .expect("the terminal lives for the whole session");
    let mut link = Link::new(socket);
    let mut model = Model::new(all);
    let mut dirty = true;
    loop {
        let now = Instant::now();
        // The replies are drained before any queued request is written, so
        // an observable disconnect or instance change revokes the queued
        // control instead of writing it to a dead or replaced backend.
        if link.drain(&mut model, now) {
            dirty = true;
        }
        for demand in model.due_requests(now) {
            match demand {
                Demand::Connect => link.connect(&mut model, now),
                demand => link.send(&mut model, demand, cwd.clone(), Instant::now()),
            }
            dirty = true;
        }
        if model.tick(Instant::now()) {
            dirty = true;
        }
        if dirty {
            terminal
                .draw(|frame| model.render(frame))
                .map_err(terminal_error)?;
            dirty = false;
        }
        let now = Instant::now();
        let cap = if link.has_in_flight() {
            WAKE
        } else {
            Duration::from_secs(1)
        };
        let wait = model
            .next_due(now)
            .map_or(cap, |due| cap.min(due.saturating_duration_since(now)));
        let mut pending = match event::poll(wait) {
            Ok(ready) => ready,
            Err(error) => return Err(terminal_error(error)),
        };
        while pending {
            let quit = match event::read() {
                Ok(Event::Key(key)) if key.kind == KeyEventKind::Press => {
                    dirty = true;
                    model.handle(key) == Action::Quit
                }
                Ok(Event::Resize(_, _)) => {
                    dirty = true;
                    false
                }
                Ok(_) => false,
                Err(error) => return Err(terminal_error(error)),
            };
            if quit {
                return Ok(());
            }
            pending = match event::poll(Duration::ZERO) {
                Ok(ready) => ready,
                Err(error) => return Err(terminal_error(error)),
            };
        }
    }
}

fn terminal_error(error: io::Error) -> (i32, String) {
    (1, format!("cannot use the terminal: {error}"))
}

/// The selectors of one history request: a workspace-scoped board names its
/// directory, `--all` names the chosen workspace key or nothing at all.
fn history_selector(model: &Model, cwd: Option<&str>) -> (Option<String>, Option<String>) {
    match cwd {
        Some(path) => (Some(path.to_owned()), None),
        None => match &model.filter.workspace {
            WorkspaceFilter::All => (None, None),
            WorkspaceFilter::Key(key) => (None, Some(key.clone())),
        },
    }
}

/// The connection to the daemon with its in-flight operations: one
/// snapshot, one history page, and at most one worker control operation.
struct Link {
    client: Option<Client>,
    socket: PathBuf,
    snapshot: Option<(Op, Instant)>,
    feed: Option<Op>,
    feed_generation: u64,
    page: Option<Op>,
    page_generation: u64,
    control: Option<(ControlBinding, ControlKind, Op)>,
}

/// The worker control operation a `Link::control` slot carries.
enum ControlKind {
    Interrupt,
    Kill,
    Message,
}

impl Link {
    fn new(socket: PathBuf) -> Self {
        Self {
            client: None,
            socket,
            snapshot: None,
            feed: None,
            feed_generation: 0,
            page: None,
            page_generation: 0,
            control: None,
        }
    }

    fn has_in_flight(&self) -> bool {
        self.snapshot.is_some()
            || self.feed.is_some()
            || self.page.is_some()
            || self.control.is_some()
    }

    fn connect(&mut self, model: &mut Model, now: Instant) {
        match Client::connect(&self.socket, CONNECT) {
            Ok(client) => {
                model.control_available = client.worker_control();
                self.client = Some(client);
                self.snapshot = None;
                self.page = None;
                model.connected(now);
            }
            Err(error) => model.connect_failed(error.to_string(), now),
        }
    }

    fn send(&mut self, model: &mut Model, demand: Demand, cwd: Option<String>, now: Instant) {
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
                        generation: model.control_generation,
                        instance: model.instance.clone(),
                        worker,
                    };
                    self.control = Some((binding, kind, op));
                    model.control_dispatched(worker);
                    if interrupt {
                        model.control_note = Some((worker, "interrupt sent".to_owned()));
                    }
                }
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
            return;
        }
        if let Demand::Feed = demand {
            // The Main findings feed always reads the launch scope: the
            // workspace board names its directory, `--all` reads all.
            let request = feed_request(cwd, model.feed_cursor.clone());
            match client.request(request) {
                Ok(op) => {
                    self.feed_generation = model.control_generation;
                    self.feed = Some(op);
                }
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
            return;
        }
        let source = match &model.filter.source {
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
                    self.page_generation = model.generation;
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
    fn drain(&mut self, model: &mut Model, now: Instant) -> bool {
        let mut changed = false;
        if let Some((op, deadline)) = self.snapshot.take() {
            if now >= deadline {
                model.pending_snapshot = false;
                model.snapshot_error = Some("snapshot timed out".to_owned());
                model.snapshot_invalid();
                changed = true;
            } else {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Ok(value))) => {
                        model.pending_snapshot = false;
                        if model.apply_snapshot(&value, now) {
                            self.control = None;
                        }
                        changed = true;
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.pending_snapshot = false;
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
            .is_some_and(|_| self.feed_generation != model.control_generation)
        {
            self.feed = None;
            model.pending_feed = false;
            changed = true;
        }
        if self.feed.is_some() {
            let op = self.feed.take().expect("the feed op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.pending_feed = false;
                    model.apply_feed(self.feed_generation, &value);
                    changed = true;
                }
                Ok(Some(Reply::Error { message, .. })) => {
                    model.pending_feed = false;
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
            if binding.generation == model.control_generation
                && binding.instance == model.instance
            {
                match op.next(Duration::ZERO) {
                    Ok(Some(Reply::Update(value))) => {
                        model.activity = Some(activity_text(&value));
                        self.control = Some((binding, kind, op));
                        changed = true;
                    }
                    Ok(Some(Reply::Permission {
                        action, request, ..
                    })) => {
                        let declined = op.decide(&action, &request.decline()).is_ok();
                        if declined {
                            let note = "permission declined (approve via CLI)".to_owned();
                            model.permission_note = Some((binding.worker, note.clone()));
                            model.control_note = Some((binding.worker, note));
                            changed = true;
                        }
                        self.control = Some((binding, kind, op));
                    }
                    Ok(Some(Reply::Ok(value))) => {
                        model.control_target = None;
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
                                    compose_note(&mut model.permission_note, outcome);
                                model.control_note = Some((binding.worker, note));
                            }
                            ControlKind::Kill => {
                                let note = compose_note(
                                    &mut model.permission_note,
                                    "closed".to_owned(),
                                );
                                model.control_note = Some((binding.worker, note));
                            }
                            ControlKind::Interrupt => {
                                let note = compose_note(
                                    &mut model.permission_note,
                                    "interrupted".to_owned(),
                                );
                                model.control_note = Some((binding.worker, note));
                            }
                        }
                    }
                    Ok(Some(Reply::Error { message, .. })) => {
                        model.control_target = None;
                        changed = true;
                        let note = compose_note(
                            &mut model.permission_note,
                            format!("control failed: {}", clean(&message)),
                        );
                        model.control_note = Some((binding.worker, note));
                    }
                    Ok(Some(_)) | Ok(None) => self.control = Some((binding, kind, op)),
                    Err(Failure::Closed | Failure::Io(_)) => {
                        model.control_target = None;
                        self.failed(model);
                        changed = true;
                    }
                }
            }
        }
        if self
            .page
            .as_ref()
            .is_some_and(|_| self.page_generation != model.generation)
        {
            self.page = None;
            model.pending_page = false;
            changed = true;
        }
        if self.page.is_some() {
            let op = self.page.take().expect("the op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.pending_page = false;
                    model.apply_page(self.page_generation, &value);
                    changed = true;
                }
                Ok(Some(Reply::Error { code, message })) => {
                    model.pending_page = false;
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
        self.page = None;
        self.control = None;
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

pub(crate) fn clean(text: &str) -> String {
    text.chars()
        .map(|c| if hostile(c) { '\u{FFFD}' } else { c })
        .collect()
}

/// Control characters and bidi directional marks: a terminal renders
/// neither safely inside provider-controlled labels.
pub(crate) fn hostile(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{61C}' | '\u{200E}' | '\u{200F}')
        || ('\u{202A}'..='\u{202E}').contains(&c)
        || ('\u{2066}'..='\u{2069}').contains(&c)
}

fn field_str(value: &serde_json::Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(clean)
}

fn field_u64(value: &serde_json::Value, key: &str) -> Option<u64> {
    value.get(key).and_then(serde_json::Value::as_u64)
}

fn parse_snapshot(value: &serde_json::Value) -> Option<Snapshot> {
    let instance = field_str(value, "instance")?;
    let mut rows: Vec<WorkerRow> = value
        .get("workers")?
        .as_array()?
        .iter()
        .filter_map(parse_worker)
        .collect();
    rows.sort_by_key(|row| row.id);
    let scope = value.get("scope");
    let slots = (
        value
            .get("slots")
            .and_then(|slots| slots.get("used"))
            .and_then(serde_json::Value::as_u64),
        value
            .get("limits")
            .and_then(|limits| limits.get("maxSessions"))
            .and_then(serde_json::Value::as_u64),
    );
    let history = value.get("history");
    Some(Snapshot {
        instance,
        scope_label: scope
            .and_then(|scope| scope.get("label"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        sample_age_ms: field_u64(value, "sampleAgeMs"),
        slots,
        rows,
        turns_completed: value
            .get("turns")
            .and_then(|turns| turns.get("completed"))
            .and_then(serde_json::Value::as_u64),
        traffic: parse_traffic(value.get("traffic")),
        history_state: history
            .and_then(|history| history.get("state"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        history_error: history
            .and_then(|history| history.get("lastError"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        exporter: value.get("exporter").map(parse_exporter),
        engines: value
            .get("engines")
            .and_then(serde_json::Value::as_array)
            .map(|engines| engines.iter().filter_map(parse_engine).collect())
            .unwrap_or_default(),
        workspaces: value
            .get("workspaces")
            .and_then(serde_json::Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|entry| {
                        let key = field_str(entry, "key")?;
                        let label = field_str(entry, "label");
                        Some((key, label))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        sources: value
            .get("sources")
            .and_then(serde_json::Value::as_array)
            .map(|sources| {
                sources
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(clean)
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn parse_worker(value: &serde_json::Value) -> Option<WorkerRow> {
    let id = value.get("id").and_then(serde_json::Value::as_u64)?;
    let resources = value.get("resources");
    let resource_u64 = |key: &str| {
        resources
            .and_then(|resources| resources.get(key))
            .and_then(serde_json::Value::as_u64)
    };
    Some(WorkerRow {
        id,
        source: field_str(value, "source"),
        workspace: field_str(value, "workspace"),
        label: field_str(value, "label"),
        controller: field_str(value, "controller"),
        state: value
            .get("state")
            .and_then(serde_json::Value::as_str)
            .map(clean)
            .unwrap_or_default(),
        wait_ms: field_u64(value, "permissionWaitMs"),
        turn_ms: field_u64(value, "turnAgeMs"),
        activity_ms: field_u64(value, "lastActivityMs"),
        outcome: field_str(value, "lastOutcome"),
        memory: resource_u64("memoryBytes"),
        cpu_util: resources
            .and_then(|resources| resources.get("cpuUtil"))
            .and_then(serde_json::Value::as_f64),
        cpu_time: resource_u64("cpuUsec"),
        resource_age: resource_u64("ageMs"),
        resource_state: resources
            .and_then(|resources| resources.get("state"))
            .and_then(serde_json::Value::as_str)
            .map(clean),
        agent: field_str(value, "agent"),
        model: field_str(value, "model"),
        role: field_str(value, "role"),
        provider: field_str(value, "provider"),
        effort: field_str(value, "effort"),
        mode: field_str(value, "mode"),
        read_only: value.get("readOnly").and_then(serde_json::Value::as_bool),
        uptime_ms: field_u64(value, "uptimeMs"),
        turns: field_u64(value, "turns"),
        last_turn_ms: match value.get("lastTurnMs") {
            Some(serde_json::Value::Null) => Some(None),
            Some(value) => value.as_u64().map(Some),
            None => None,
        },
        tools: value.get("tools").and_then(|tools| {
            tools.as_object().map(|map| {
                map.iter()
                    .filter_map(|(key, count)| count.as_u64().map(|count| (clean(key), count)))
                    .collect()
            })
        }),
        acp_traffic: value
            .get("traffic")
            .and_then(|traffic| traffic.get("acp"))
            .map(|acp| {
                [
                    leg_u64(acp, "in", "bytes"),
                    leg_u64(acp, "in", "frames"),
                    leg_u64(acp, "out", "bytes"),
                    leg_u64(acp, "out", "frames"),
                ]
            }),
    })
}

fn leg_u64(value: &serde_json::Value, way: &str, key: &str) -> u64 {
    value
        .get(way)
        .and_then(|way| way.get(key))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

/// `[ipc in bytes, ipc in frames, ipc out bytes, ipc out frames, acp ...]`.
fn parse_traffic(value: Option<&serde_json::Value>) -> [u64; 8] {
    let legs = [("ipc", "in"), ("ipc", "out"), ("acp", "in"), ("acp", "out")];
    let mut traffic = [0; 8];
    for (index, (link, way)) in legs.iter().enumerate() {
        let leg = value
            .and_then(|value| value.get(*link))
            .and_then(|link| link.get(*way));
        traffic[index * 2] = leg
            .and_then(|leg| leg.get("bytes"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        traffic[index * 2 + 1] = leg
            .and_then(|leg| leg.get("frames"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
    }
    traffic
}

fn parse_exporter(value: &serde_json::Value) -> Exporter {
    Exporter {
        mode: value
            .get("mode")
            .and_then(serde_json::Value::as_str)
            .map(clean)
            .unwrap_or_default(),
        failed: field_u64(value, "failed").unwrap_or(0),
        rejected: field_u64(value, "rejected").unwrap_or(0),
        partial: field_u64(value, "partial").unwrap_or(0),
        last_error: field_str(value, "lastError"),
    }
}

fn parse_engine(value: &serde_json::Value) -> Option<Engine> {
    Some(Engine {
        name: field_str(value, "name")?,
        state: field_str(value, "state").unwrap_or_default(),
        restarts: field_u64(value, "restarts").unwrap_or(0),
        rejected: field_u64(value, "rejected").unwrap_or(0),
        throttled: field_u64(value, "throttled").unwrap_or(0),
    })
}

struct PageParsed {
    from: u64,
    to: u64,
    cursor: Option<String>,
    rows: Vec<TrendRow>,
    findings: Vec<Finding>,
}

fn parse_page(value: &serde_json::Value) -> Option<PageParsed> {
    Some(PageParsed {
        from: value.get("from").and_then(serde_json::Value::as_u64)?,
        to: value.get("to").and_then(serde_json::Value::as_u64)?,
        cursor: field_str(value, "cursor"),
        rows: value
            .get("rows")
            .and_then(serde_json::Value::as_array)
            .map(|rows| rows.iter().filter_map(parse_trend_row).collect())
            .unwrap_or_default(),
        findings: value
            .get("findings")
            .and_then(serde_json::Value::as_array)
            .map(|findings| findings.iter().filter_map(parse_finding).collect())
            .unwrap_or_default(),
    })
}

fn parse_trend_row(value: &serde_json::Value) -> Option<TrendRow> {
    value.get("at").and_then(serde_json::Value::as_u64)?;
    let traffic = parse_traffic(value.get("traffic"));
    Some(TrendRow {
        state: match value.get("state").and_then(serde_json::Value::as_str) {
            Some("gap") => TrendState::Gap,
            Some("zero") => TrendState::Zero,
            _ => TrendState::Data,
        },
        turns: field_u64(value, "turns").unwrap_or(0),
        bytes: [traffic[0], traffic[2], traffic[4], traffic[6]],
    })
}

fn parse_finding(value: &serde_json::Value) -> Option<Finding> {
    let evidence = value
        .get("evidence")
        .and_then(serde_json::Value::as_object)
        .map(|map| {
            map.iter()
                .map(|(key, value)| (clean(key), clean(&value.to_string())))
                .collect()
        })
        .unwrap_or_default();
    Some(Finding {
        at: value.get("at").and_then(serde_json::Value::as_u64)?,
        detector: field_str(value, "detector").unwrap_or_default(),
        rule: field_str(value, "rule").unwrap_or_default(),
        severity: field_str(value, "severity").unwrap_or_default(),
        source: field_str(value, "source"),
        agent: field_str(value, "agent"),
        controller: field_str(value, "controller"),
        workspace: field_str(value, "workspace"),
        label: field_str(value, "label"),
        evidence,
        worker_ref: value.get("workerRef").and_then(|reference| {
            let instance = field_str(reference, "instance").filter(|text| !text.is_empty())?;
            let id = field_u64(reference, "id").filter(|id| *id > 0)?;
            Some((instance, id))
        }),
    })
}

fn worker_state(row: &WorkerRow) -> String {
    if row.wait_ms.is_some() {
        "waiting".to_owned()
    } else {
        row.state.clone()
    }
}

fn age_ms(millis: u64) -> String {
    age(millis)
}

fn age_dur(value: Duration) -> String {
    age(u64::try_from(value.as_millis()).unwrap_or(u64::MAX))
}

fn age(millis: u64) -> String {
    if millis < 1000 {
        format!("{millis}ms")
    } else if millis < 60_000 {
        format!("{}s", millis / 1000)
    } else if millis < 3_600_000 {
        format!("{}m{}s", millis / 60_000, millis / 1000 % 60)
    } else {
        format!("{}h{}m", millis / 3_600_000, millis / 60_000 % 60)
    }
}

fn bytes(value: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    if value < KIB {
        format!("{value}B")
    } else if value < MIB {
        format!("{:.1}KiB", value as f64 / KIB as f64)
    } else if value < GIB {
        format!("{:.1}MiB", value as f64 / MIB as f64)
    } else {
        format!("{:.1}GiB", value as f64 / GIB as f64)
    }
}

fn cpu_util(value: f64) -> String {
    format!("{:.1}%", value * 100.0)
}

fn hhmm(minute: u64) -> String {
    format!("{:02}:{:02}", minute / 60 % 24, minute % 60)
}

fn hhmmss(at: u64) -> String {
    let stamp = rfc3339(u128::from(at) * 1000);
    stamp[11..19].to_owned()
}

fn short_key(key: &str) -> String {
    key.chars().take(8).collect()
}

fn block_index(value: u64, max: u64) -> usize {
    let scaled = (u128::from(value) * 8).div_ceil(u128::from(max));
    usize::try_from(scaled.clamp(1, 8)).unwrap_or(8)
}

fn field(name: &str, value: Option<String>) -> Line<'static> {
    Line::from(format!("{name} {}", value.unwrap_or_else(|| "-".into())))
}

fn resource_field(name: &str, value: Option<String>) -> Line<'static> {
    Line::from(format!("{name} {}", value.unwrap_or_else(|| "n/a".into())))
}

fn read_only_text(value: Option<bool>) -> String {
    match value {
        Some(true) => "yes".to_owned(),
        Some(false) => "no".to_owned(),
        None => "n/a".to_owned(),
    }
}

fn last_turn_text(value: Option<Option<u64>>) -> String {
    match value {
        Some(Some(ms)) => age_ms(ms),
        Some(None) => "no turn yet".to_owned(),
        None => "n/a".to_owned(),
    }
}

/// The inspector pane width of a Right split: about two fifths of the
/// content, at least 34 columns, never squeezing the workers table below
/// its floor.
fn inspector_width(content_width: u16, all: bool) -> u16 {
    let floor = if all { 80 } else { 66 };
    let share = content_width * 2 / 5;
    share.clamp(34, content_width.saturating_sub(floor).max(34))
}

/// Keeps a permission refusal note visible next to the final outcome of
/// the same control operation.
fn compose_note(permission: &mut Option<(u64, String)>, outcome: String) -> String {
    match permission.take() {
        Some((_, note)) => format!("{note}; {outcome}"),
        None => outcome,
    }
}

/// The footer form of a control note: the bound worker leads, so the
/// target of a busy note, a decline, or an outcome stays visible in the
/// one-line footer with or without the inspector pane.
fn note_text(note: &(u64, String)) -> String {
    format!("w{} {}", note.0, note.1)
}

fn history_footer(all: bool) -> String {
    let workspace = if all { "w workspace  " } else { "" };
    format!("PgUp older  PgDown newest  {workspace}s source  Esc back  q quit")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use serde_json::{Value, json};

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn ctrl(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::CONTROL)
    }

    /// Renders the model into its screen text, trailing blanks trimmed.
    fn screen(model: &Model, width: u16, height: u16) -> String {
        let mut terminal =
            Terminal::new(TestBackend::new(width, height)).expect("the terminal opens");
        terminal
            .draw(|frame| model.render(frame))
            .expect("the frame draws");
        let view = terminal.backend().to_string();
        let mut lines: Vec<String> = view
            .lines()
            .map(|line| line.trim_matches('"').trim_end().to_owned())
            .collect();
        while lines.last().is_some_and(String::is_empty) {
            lines.pop();
        }
        lines.join("\n")
    }

    /// The table cells of one screen line, padding collapsed: cells render
    /// left-aligned with two-space spacing, so runs of two spaces or more
    /// separate them.
    fn cells_of(line: &str) -> Vec<String> {
        line.split("  ")
            .map(|cell| cell.trim().trim_start_matches(['│', '>']).trim().to_owned())
            .filter(|cell| !cell.is_empty())
            .collect()
    }

    fn header_cells(model: &Model, width: u16, height: u16) -> Vec<String> {
        let text = screen(model, width, height);
        text.lines()
            .find(|line| {
                let cells = cells_of(line);
                cells.first().is_some_and(|cell| cell == "ID")
                    && cells.iter().any(|cell| cell == "SOURCE")
            })
            .map(cells_of)
            .unwrap_or_default()
    }

    fn row_cells(model: &Model, id: u64) -> Option<Vec<String>> {
        let text = screen(model, 120, 40);
        text.lines()
            .find(|line| {
                let (table, _) = line.split_once("││").unwrap_or((line, ""));
                let cells = cells_of(table);
                cells.first().is_some_and(|cell| *cell == id.to_string())
            })
            .map(|line| {
                let (table, _) = line.split_once("││").unwrap_or((line, ""));
                cells_of(table)
            })
    }

    fn selected_row_id(model: &Model) -> Option<u64> {
        let text = screen(model, 120, 40);
        text.lines().find_map(|line| {
            if !line.contains('>') {
                return None;
            }
            let cells = cells_of(line);
            let id = cells.first()?;
            id.parse::<u64>().ok()
        })
    }

    fn worker(id: u64, source: Option<&str>, state: &str) -> Value {
        let mut worker = json!({
            "id": id,
            "source": source,
            "workspace": null,
            "label": null,
            "state": state,
            "turnAgeMs": null,
            "permissionWaitMs": null,
            "lastActivityMs": null,
            "lastOutcome": null,
            "resources": {
                "memoryBytes": null,
                "cpuUsec": null,
                "cpuUtil": null,
                "ageMs": null,
                "state": "unavailable",
            },
        });
        if let Some(source) = source {
            worker["source"] = json!(source);
        }
        worker
    }

    fn f8() -> Value {
        let mut pi = worker(3, Some("pi"), "busy");
        pi["turnAgeMs"] = json!(80000);
        pi["lastActivityMs"] = json!(5000);
        pi["lastOutcome"] = json!("end_turn");
        pi["resources"] = json!({
            "memoryBytes": 1048576,
            "cpuUsec": 1200000,
            "cpuUtil": 0.12,
            "ageMs": 1000,
            "state": "ok",
        });
        let mut codex = worker(7, Some("codex"), "busy");
        codex["turnAgeMs"] = json!(95000);
        codex["permissionWaitMs"] = json!(80000);
        codex["lastActivityMs"] = json!(90000);
        let starting = worker(9, None, "starting");
        json!({
            "v": 1,
            "instance": "a1",
            "sampleAgeMs": 1000,
            "scope": { "workspace": "key", "label": "own/proj" },
            "limits": { "maxSessions": 16 },
            "slots": { "used": 3, "pendingStarts": 1 },
            "workers": [pi, codex, starting],
            "traffic": {
                "ipc": {
                    "in": { "bytes": 507, "frames": 4 },
                    "out": { "bytes": 538, "frames": 8 },
                },
                "acp": {
                    "in": { "bytes": 1542, "frames": 11 },
                    "out": { "bytes": 611, "frames": 5 },
                },
            },
            "turns": { "completed": 12, "outcomes": {} },
            "history": { "state": "ok", "retainedBytes": 0, "lastError": null },
            "exporter": {
                "mode": "noop",
                "failed": 0,
                "rejected": 0,
                "partial": 0,
                "lastError": null,
            },
            "engines": [],
            "sources": ["codex", "pi"],
        })
    }

    fn page_value(from: u64, to: u64, cursor: Option<&str>, rule: &str) -> Value {
        let mut rows = Vec::new();
        for minute in (from..to).rev() {
            rows.push(json!({
                "at": minute * 60,
                "state": "data",
                "turns": 3,
            }));
        }
        rows.push(json!({ "at": from * 60, "state": "gap", "reason": "storage" }));
        json!({
            "v": 1,
            "workspace": null,
            "from": from,
            "to": to,
            "rows": rows,
            "findings": [{
                "at": from * 60,
                "detector": "runtime",
                "rule": rule,
                "severity": "warning",
                "source": "codex",
                "workspace": null,
                "label": null,
                "evidence": { "worker": 7 },
            }],
            "cursor": cursor,
        })
    }

    fn model_with_f8() -> (Model, Instant) {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&f8(), now);
        (model, now)
    }

    #[test]
    fn labels_lose_control_characters() {
        let text = "a\u{0}b\u{7}c\u{7f}d\u{85}e\u{1b}f";
        let cleaned = clean(text);
        assert_eq!(cleaned, "a\u{fffd}b\u{fffd}c\u{fffd}d\u{fffd}e\u{fffd}f");
        assert!(!cleaned.chars().any(char::is_control));
        let text = "a\u{202e}b\u{200f}c\u{2066}d\u{61c}e";
        let cleaned = clean(text);
        assert_eq!(cleaned, "a\u{fffd}b\u{fffd}c\u{fffd}d\u{fffd}e");
        assert!(!cleaned.chars().any(char::is_control));
    }

    fn binding(model: &Model, worker: u64) -> ControlBinding {
        ControlBinding {
            generation: model.control_generation,
            instance: model.instance.clone(),
            worker,
        }
    }

    fn visible_ids(model: &Model) -> Vec<u64> {
        model
            .visible_lines()
            .iter()
            .filter_map(|line| match line {
                MainLine::Worker(index) => Some(model.rows[*index].id),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn an_instance_change_drops_the_stale_control_note_activity_and_arming() {
        let (mut model, now) = model_with_f8();
        model.control_note = Some((7, "closed".to_owned()));
        model.activity = Some("Thought: stale".to_owned());
        model.due_control = Some((binding(&model, 7), Demand::Message(7, "stale".to_owned())));
        model.confirm_kill = Some(binding(&model, 7));
        model.control_target = Some(7);
        let mut next = f8();
        next["instance"] = json!("b2");
        assert!(model.apply_snapshot(&next, now));
        assert_eq!(model.control_note, None);
        assert_eq!(model.activity, None);
        assert_eq!(model.due_control, None);
        assert_eq!(model.confirm_kill, None);
        assert_eq!(model.control_target, None);
        let mut same = f8();
        same["instance"] = json!("b2");
        assert!(!model.apply_snapshot(&same, now));
        assert_eq!(model.instance, "b2");
    }

    #[test]
    fn header_shows_connection_counts_and_directional_traffic() {
        let (model, _) = model_with_f8();
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("acporter board  own/proj  connected  sample 1s"),
            "{text}"
        );
        assert!(
            text.contains(
                "workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16"
            ),
            "{text}"
        );
        assert!(
            text.contains("IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f"),
            "{text}"
        );
    }

    #[test]
    fn rows_show_wait_age_state_outcome_and_missing_samples() {
        let (model, _) = model_with_f8();
        assert_eq!(
            row_cells(&model, 7).expect("row 7"),
            ["7", "codex", "waiting", "1m20s", "-", "-"]
        );
        assert_eq!(
            row_cells(&model, 3).expect("row 3"),
            ["3", "pi", "busy", "-", "-", "-"]
        );
        assert_eq!(
            row_cells(&model, 9).expect("row 9"),
            ["9", "-", "starting", "-", "-", "-"]
        );
        let mut bare = Model::new(false);
        bare.inspector_visible.set(false);
        let now = Instant::now();
        bare.connected(now);
        bare.apply_snapshot(&f8(), now);
        assert_eq!(
            row_cells(&bare, 3).expect("the full legacy row"),
            [
                "3", "pi", "busy", "-", "-", "-", "1m20s", "5s", "end_turn", "12.0%", "1.0MiB"
            ]
        );
        assert_eq!(
            row_cells(&bare, 7).expect("the full legacy row"),
            [
                "7", "codex", "waiting", "1m20s", "-", "-", "1m35s", "1m30s", "-", "n/a", "n/a"
            ]
        );
    }

    #[test]
    fn narrow_widths_drop_columns_before_state_and_wait_age() {
        let (model, _) = model_with_f8();
        model.inspector_visible.set(false);
        let header = header_cells(&model, 106, 40);
        assert!(
            !header.contains(&"MEM".to_owned()) && !header.contains(&"CPU".to_owned()),
            "{header:?}"
        );
        assert!(header.contains(&"OUTCOME".to_owned()), "{header:?}");
        let header = header_cells(&model, 107, 40);
        assert!(
            header.contains(&"CPU".to_owned()) && header.contains(&"MEM".to_owned()),
            "{header:?}"
        );
        let header = header_cells(&model, 60, 40);
        assert!(
            header.contains(&"ROLE".to_owned()) && header.contains(&"MODEL".to_owned()),
            "{header:?}"
        );
        assert!(
            !header.contains(&"OUTCOME".to_owned()) && !header.contains(&"TURN".to_owned()),
            "{header:?}"
        );
        let header = header_cells(&model, 55, 40);
        assert_eq!(header, ["ID", "SOURCE", "STATE", "WAIT"]);
        let header = header_cells(&model, 46, 40);
        assert_eq!(header, ["ID", "SOURCE", "STATE", "WAIT"]);
        let text = screen(&model, 45, 40);
        assert!(
            text.contains("acporter board needs at least 46x10; this"),
            "{text}"
        );
        let text = screen(&model, 120, 9);
        assert!(
            text.contains("acporter board needs at least 46x10; this terminal is 120x9"),
            "{text}"
        );
        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        let text = screen(&all, 51, 40);
        assert!(
            text.contains("acporter board needs at least 52x10"),
            "{text}"
        );
    }

    #[test]
    fn selection_follows_the_display_id_and_prefers_waiting_workers() {
        let (mut model, now) = model_with_f8();
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Down));
        assert_eq!(selected_row_id(&model), Some(9));
        let mut added = f8();
        let extra = worker(1, Some("pi"), "busy");
        added["workers"] = json!([
            extra,
            added["workers"][0],
            added["workers"][1],
            added["workers"][2]
        ]);
        model.apply_snapshot(&added, now);
        assert_eq!(selected_row_id(&model), Some(9));
        let mut renamed = added;
        renamed["instance"] = json!("b2");
        model.apply_snapshot(&renamed, now);
        assert_eq!(selected_row_id(&model), Some(7));
        let mut calm = f8();
        calm["workers"][1]["permissionWaitMs"] = Value::Null;
        calm["instance"] = json!("c3");
        model.apply_snapshot(&calm, now);
        assert_eq!(selected_row_id(&model), Some(3));
    }

    #[test]
    fn degradation_reaches_the_screen_as_text() {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&f8(), now);
        let mut degraded = f8();
        degraded["history"] = json!({
            "state": "degraded",
            "retainedBytes": 0,
            "lastError": "No space left on device",
        });
        model.apply_snapshot(&degraded, now);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("history degraded: No space left on device"),
            "{text}"
        );
        let mut failing = f8();
        failing["exporter"] = json!({
            "mode": "otlp",
            "failed": 2,
            "rejected": 0,
            "partial": 1,
            "lastError": "Service Unavailable",
        });
        model.apply_snapshot(&failing, now);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("export otlp: failed 2 rejected 0 partial 1: Service Unavailable"),
            "{text}"
        );
        let mut stalled = f8();
        stalled["engines"] = json!([{
            "name": "watch",
            "state": "backoff",
            "restarts": 3,
            "rejected": 0,
            "throttled": 0,
        }]);
        model.apply_snapshot(&stalled, now);
        let text = screen(&model, 120, 40);
        assert!(text.contains("engines: watch=backoff restarts 3"), "{text}");
        model.apply_snapshot(&f8(), now);
        let text = screen(&model, 120, 40);
        assert!(!text.contains("history degraded"), "{text}");
        assert!(!text.contains("export otlp:"), "{text}");
        assert!(!text.contains("engines:"), "{text}");
    }

    #[test]
    fn disconnect_marks_cached_values_stale() {
        let (mut model, now) = model_with_f8();
        model.connection_lost(now + Duration::from_secs(5));
        let text = screen(&model, 120, 40);
        assert!(text.contains("disconnected"), "{text}");
        assert!(text.contains("stale 5s"), "{text}");
        assert!(text.contains("Workers (stale 5s)"), "{text}");
        assert_eq!(
            row_cells(&model, 3).expect("the cached row"),
            ["3", "pi", "busy", "-", "-", "-"]
        );
        assert!(
            text.contains("Worker 7"),
            "the inspector keeps rendering the cached detail: {text}"
        );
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
        model.generation = 2;
        model.page_note = Some("kept".to_owned());
        let page = page_value(600, 660, Some("tok"), "marker");
        assert!(!model.apply_page(1, &page));
        assert!(model.page.is_none());
        assert_eq!(model.page_note.as_deref(), Some("kept"));
        assert!(model.main_findings.is_empty());
    }

    #[test]
    fn history_selector_names_the_chosen_workspace_in_all_mode() {
        let mut model = Model::new(true);
        assert_eq!(
            history_selector(&model, Some("/ws")),
            (Some("/ws".to_owned()), None)
        );
        assert_eq!(history_selector(&model, None), (None, None));
        model.filter.workspace = WorkspaceFilter::Key("key".to_owned());
        assert_eq!(
            history_selector(&model, None),
            (None, Some("key".to_owned()))
        );
    }

    #[test]
    fn expired_cursor_reloads_the_newest_page_and_marks_the_interval() {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.page = Some(Page {
            from: 600,
            to: 660,
            cursor: Some("tok1".to_owned()),
            rows: Vec::new(),
        });
        model.page_fault("expired_cursor", "retention removed the page");
        assert_eq!(
            model.page_note.as_deref(),
            Some(
                "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page"
            )
        );
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Page(PageDemand::Newest)), "{due:?}");
    }

    #[test]
    fn trend_separates_zero_gap_and_data() {
        let mut model = Model::new(false);
        model.view = View::History;
        model.page = Some(Page {
            from: 600,
            to: 606,
            cursor: None,
            rows: vec![
                TrendRow {
                    state: TrendState::Data,
                    turns: 5,
                    bytes: [8; 4],
                },
                TrendRow {
                    state: TrendState::Zero,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 1,
                    bytes: [4; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 2,
                    bytes: [2; 4],
                },
            ],
        });
        let text = screen(&model, 120, 40);
        assert!(text.contains('█'), "{text}");
        assert!(text.contains('·'), "{text}");
        assert!(text.contains('░'), "{text}");
        assert!(text.contains("unavailable ░ (2 min)"), "{text}");
    }

    #[test]
    fn finding_inspector_shows_detector_rule_time_and_evidence() {
        let mut model = Model::new(false);
        let finding = parse_finding(&json!({
            "at": 1_795_773_600u64,
            "detector": "runtime",
            "rule": "permission_deadline",
            "severity": "warning",
            "source": "codex",
            "agent": "omp",
            "controller": "agy",
            "workspace": null,
            "label": null,
            "evidence": { "worker": 7, "elapsedMs": 80000, "limitMs": 300000 },
        }))
        .expect("the finding parses");
        model.main_findings = vec![finding];
        model.main_findings_state = FindingsState::Ready;
        model.focus = Focus::Findings;
        model.finding_cursor = 0;
        let text = screen(&model, 120, 40);
        assert!(text.contains("Finding"), "{text}");
        assert!(text.contains("time 2026-11-27T10:00:00.000Z"), "{text}");
        assert!(text.contains("detector runtime"), "{text}");
        assert!(text.contains("rule permission_deadline"), "{text}");
        assert!(text.contains("agent omp"), "{text}");
        assert!(text.contains("controller agy"), "{text}");
        let elapsed = text
            .find("evidence elapsedMs=80000")
            .expect("elapsed evidence");
        let worker = text.find("evidence worker=7").expect("worker evidence");
        assert!(elapsed < worker);
        let plain = parse_finding(&json!({
            "at": 1_795_773_600u64,
            "detector": "runtime",
            "rule": "permission_deadline",
            "severity": "warning",
            "source": "codex",
            "workspace": null,
            "label": null,
            "evidence": {},
        }))
        .expect("the plain finding parses");
        let mut absent = Model::new(false);
        absent.main_findings = vec![plain];
        absent.main_findings_state = FindingsState::Ready;
        absent.focus = Focus::Findings;
        let text = screen(&absent, 120, 40);
        assert!(
            !text.contains("agent ") && !text.contains("controller "),
            "absent attribution renders no line: {text}"
        );
    }

    #[test]
    fn equal_workspace_labels_gain_a_key_suffix() {
        let now = Instant::now();
        let mut shared = Model::new(true);
        shared.inspector_visible.set(false);
        shared.connected(now);
        shared.apply_snapshot(
            &json!({
                "v": 1,
                "instance": "a2",
                "sampleAgeMs": 0,
                "scope": { "workspace": null, "label": "*" },
                "limits": { "maxSessions": 16 },
                "slots": { "used": 2, "pendingStarts": 0 },
                "workers": [
                    { "id": 1, "source": "pi", "workspace": "aaaa1111bbbb", "label": "own/proj",
                      "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                      "lastActivityMs": null, "lastOutcome": null,
                      "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } },
                    { "id": 2, "source": "pi", "workspace": "cccc2222dddd", "label": "own/proj",
                      "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                      "lastActivityMs": null, "lastOutcome": null,
                      "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } }
                ],
                "traffic": { "ipc": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } },
                             "acp": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } } },
                "turns": { "completed": 0 },
                "history": { "state": "ok" },
                "exporter": { "mode": "noop" },
                "engines": [],
                "workspaces": [
                    { "key": "aaaa1111bbbb", "label": "own/proj" },
                    { "key": "cccc2222dddd", "label": "own/proj" }
                ],
                "sources": ["pi"],
            }),
            now,
        );
        let text = screen(&shared, 300, 40);
        assert!(text.contains("own/proj#aaaa1111"), "{text}");
        assert!(text.contains("own/proj#cccc2222"), "{text}");
        let mut single = json!({
            "v": 1,
            "instance": "a2",
            "sampleAgeMs": 0,
            "scope": { "workspace": null, "label": "*" },
            "limits": { "maxSessions": 16 },
            "slots": { "used": 1, "pendingStarts": 0 },
            "workers": [
                { "id": 1, "source": "pi", "workspace": "aaaa1111bbbb", "label": "own/proj",
                  "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                  "lastActivityMs": null, "lastOutcome": null,
                  "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } }
            ],
            "traffic": { "ipc": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } },
                         "acp": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } } },
            "turns": { "completed": 0 },
            "history": { "state": "ok" },
            "exporter": { "mode": "noop" },
            "engines": [],
            "workspaces": [{ "key": "aaaa1111bbbb", "label": "own/proj" }],
            "sources": ["pi"],
        });
        let mut single_model = Model::new(true);
        single_model.inspector_visible.set(false);
        single_model.connected(now);
        single_model.apply_snapshot(&single, now);
        let text = screen(&single_model, 300, 40);
        assert!(text.contains("own/proj"), "{text}");
        assert!(!text.contains("own/proj#"), "{text}");
        single["workers"][0]["label"] = Value::Null;
        single["workspaces"] = json!([{ "key": "aaaa1111bbbb", "label": null }]);
        let mut bare_model = Model::new(true);
        bare_model.inspector_visible.set(false);
        bare_model.connected(now);
        bare_model.apply_snapshot(&single, now);
        let text = screen(&bare_model, 300, 40);
        assert!(text.contains("aaaa1111"), "{text}");
    }

    #[test]
    fn keys_switch_focus_inspector_and_quit() {
        let (mut model, now) = model_with_f8();
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(
            model.focus, Focus::Workers,
            "a loading feed is not focusable"
        );
        model.apply_feed(
            model.generation,
            &page_value(600, 660, None, "marker"),
        );
        screen(&model, 120, 40);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.focus, Focus::Findings);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.focus, Focus::Workers);
        // Enter opens the inspector; the view stays Main. The next frame
        // resolves the request, and the split fits at this width.
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Enter));
        screen(&model, 120, 40);
        assert!(model.inspector_visible.get());
        assert!(!model.inspector_overlay.get());
        assert_eq!(model.inspector_target.as_deref(), Some("w:a1:7"));
        model.handle(key(KeyCode::Esc));
        assert!(!model.inspector_overlay.get());
        model.handle(key(KeyCode::Char('h')));
        assert_eq!(model.view, View::History);
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.view, View::Main);
        model.handle(ctrl(KeyCode::Char('h')));
        assert_eq!(model.view, View::Main);
        model.view = View::History;
        model.page = Some(Page {
            from: 600,
            to: 660,
            cursor: Some("tok".to_owned()),
            rows: Vec::new(),
        });
        model.handle(key(KeyCode::PageUp));
        let due = model.due_requests(now);
        assert!(
            due.contains(&Demand::Page(PageDemand::Cursor("tok".to_owned()))),
            "{due:?}"
        );
        assert_eq!(model.handle(key(KeyCode::Char('q'))), Action::Quit);
        assert_eq!(model.handle(ctrl(KeyCode::Char('c'))), Action::Quit);
    }

    fn worker_of_controller(
        id: u64,
        source: Option<&str>,
        state: &str,
        controller: Option<&str>,
    ) -> Value {
        let mut worker = worker(id, source, state);
        worker["controller"] = match controller {
            Some(name) => json!(name),
            None => Value::Null,
        };
        worker
    }

    fn grouped() -> Value {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(3, Some("pi"), "busy", Some("agy")),
            worker_of_controller(7, Some("codex"), "busy", Some("codex")),
            worker_of_controller(9, None, "starting", None),
        ]);
        // resolve_selection prefers the waiting worker 7.
        value["workers"][1]["permissionWaitMs"] = json!(80000);
        value
    }

    fn grouped_model() -> Model {
        let mut model = Model::new(false);
        model.connected(Instant::now());
        model.apply_snapshot(&grouped(), Instant::now());
        model
    }

    fn line_names(model: &Model) -> Vec<String> {
        model
            .visible_lines()
            .iter()
            .map(|line| match line {
                MainLine::Header(name) => format!("header:{name}"),
                MainLine::Worker(index) => format!("worker:{}", model.rows[*index].id),
            })
            .collect()
    }

    #[test]
    fn two_controllers_group_under_headers_with_unknown_last() {
        let model = grouped_model();
        assert_eq!(
            line_names(&model),
            [
                "header:agy",
                "worker:3",
                "header:codex",
                "worker:7",
                "header:unknown",
                "worker:9",
            ]
        );
        let text = screen(&model, 120, 40);
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
        assert!(text.contains("\u{25BE} codex (1)"), "{text}");
        // The ID column clips the longest header at this width.
        assert!(text.contains("\u{25BE} unknown ("), "{text}");
    }

    #[test]
    fn a_single_controller_renders_flat_and_fold_keys_do_nothing() {
        let (mut model, _) = model_with_f8();
        assert!(
            model
                .visible_lines()
                .iter()
                .all(|line| matches!(line, MainLine::Worker(_)))
        );
        model.handle(key(KeyCode::Char('z')));
        model.handle(key(KeyCode::Char('Z')));
        assert!(model.folded.is_empty());
        let text = screen(&model, 120, 40);
        assert!(!text.contains("unknown ("), "{text}");
    }

    #[test]
    fn folding_hides_member_rows_and_keeps_the_header_count() {
        let mut model = grouped_model();
        // resolve_selection parks the cursor on the waiting worker 7.
        model.handle(key(KeyCode::Char('z')));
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
        let instance = model.instance.clone();
        assert_eq!(model.selection, Some((instance, 7)));
        assert!(matches!(
            model.visible_lines().get(model.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
        let text = screen(&model, 120, 40);
        assert!(text.contains("\u{25B8} codex (1)"), "{text}");
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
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
            model.visible_lines().get(model.worker_cursor),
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
        assert!(model.folded.is_empty());
    }

    #[test]
    fn a_selection_survives_a_refresh_while_its_controller_is_folded() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('z')));
        let now = Instant::now();
        model.apply_snapshot(&grouped(), now);
        let instance = model.instance.clone();
        assert_eq!(model.selection, Some((instance, 7)));
        assert!(matches!(
            model.visible_lines().get(model.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
    }

    #[test]
    fn detail_keys_drive_control_only_when_advertised() {
        let (mut model, _now) = model_with_f8();
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, None, "no control without the flag");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, None);
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(model.input, None);
        let text = screen(&model, 160, 40);
        assert!(
            text.contains("control unavailable: upgrade the daemon"),
            "{text}"
        );

        model.control_available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(binding(&model, 7)));
        model.handle(key(KeyCode::Char('n')));
        assert_eq!(
            model.confirm_kill, None,
            "a declined confirmation sends nothing"
        );
        assert_eq!(model.due_control, None);
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.due_control,
            Some((binding(&model, 7), Demand::Kill(7)))
        );
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.due_control,
            Some((binding(&model, 7), Demand::Interrupt(7)))
        );
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(model.input, Some(String::new()));
        for c in "notify".chars() {
            model.handle(key(KeyCode::Char(c)));
        }
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.input, None);
        assert_eq!(
            model.due_control,
            Some((binding(&model, 7), Demand::Message(7, "notify".into())))
        );
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.input, None, "an empty editor cancels");
        assert_eq!(
            model.due_control.as_ref().map(|(_, demand)| demand),
            Some(&Demand::Message(7, "notify".into())),
            "cancel leaves the earlier demand"
        );
        assert_eq!(model.handle(key(KeyCode::Char('q'))), Action::Quit);
    }

    #[test]
    fn pending_controls_die_with_the_connection_and_wait_for_a_fresh_snapshot() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(binding(&model, 9)));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.connection_lost(now);
        assert_eq!(
            model.confirm_kill, None,
            "a disconnect drops the armed confirmation"
        );
        assert_eq!(model.input, None, "a disconnect drops the editor buffer");
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, None, "the stale i queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.due_control, None, "a table Enter queues nothing");
        assert_eq!(
            model.inspector_target.as_deref(),
            Some("w:a1:9"),
            "the Enter selects the cached live row"
        );
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, None, "arming waits for the snapshot");
        model.connected(now);
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the hello restores no control");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, None, "arming waits for the snapshot");
        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.confirm_kill,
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
        assert_eq!(model.input, Some("q".to_owned()));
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
        model.control_available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(binding(&model, 9)));
        let stale = binding(&model, 9);
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        let mut moved = f8();
        moved["instance"] = json!("moved");
        model.apply_snapshot(&moved, now);
        assert_eq!(
            model.confirm_kill, None,
            "the instance change drops the armed confirmation"
        );
        assert_eq!(
            model.input, None,
            "the instance change drops the editor buffer"
        );
        assert!(
            !model.binding_valid(&stale),
            "the armed binding still names the dropped instance"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.inspector_target.as_deref(),
            Some("w:moved:7"),
            "the Enter selects the fallback row of the new instance"
        );
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.due_control,
            Some((binding(&model, 7), Demand::Interrupt(7))),
            "controls re-arm against the new instance only"
        );
    }

    #[test]
    fn a_refused_or_malformed_snapshot_revokes_freshness_and_unsent_controls() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('i')));
        assert!(model.due_control.is_some(), "the interrupt queues");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(binding(&model, 9)));
        model.control_target = Some(7);
        model.permission_note = Some((7, "permission declined".to_owned()));
        model.control_note = Some((7, "permission declined".to_owned()));

        model.snapshot_refused("daemon busy");
        assert!(!model.snapshot_fresh, "a refusal revokes freshness");
        assert_eq!(model.confirm_kill, None, "a refusal drops the armed kill");
        assert_eq!(model.due_control, None, "a refusal drops the queued demand");
        assert_eq!(
            model.snapshot_error.as_deref(),
            Some("snapshot refused: daemon busy")
        );
        assert_eq!(model.control_target, Some(7), "the in-flight op survives");
        assert_eq!(
            model.permission_note,
            Some((7, "permission declined".to_owned())),
            "the in-flight op keeps its note"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");

        model.apply_snapshot(&f8(), now);
        assert!(model.snapshot_fresh);
        assert_eq!(model.snapshot_error, None, "a valid sample clears the fault");
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        assert_eq!(
            model.input_binding,
            Some(binding(&model, 9)),
            "the editor re-arms on the valid sample"
        );
        model.snapshot_refused("daemon busy");
        assert!(!model.snapshot_fresh);
        assert_eq!(model.input, None, "a refusal drops the editor");
        assert_eq!(model.input_binding, None);

        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        let mut malformed = f8();
        malformed
            .as_object_mut()
            .expect("the fixture is an object")
            .remove("workers");
        assert!(!model.apply_snapshot(&malformed, now));
        assert!(!model.snapshot_fresh, "malformed data revokes freshness");
        assert_eq!(model.confirm_kill, None, "malformed data drops the armed kill");
        assert_eq!(
            model.snapshot_error.as_deref(),
            Some("snapshot malformed: required fields are missing")
        );
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, None, "arming waits for a valid sample");

        model.apply_snapshot(&f8(), now);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.confirm_kill,
            Some(binding(&model, 9)),
            "a valid sample re-arms the surviving selection"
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
        let (stream, mut reader) = peer.join().unwrap();
        let mut request_id = |op: &str| {
            let frame = reader.read_frame().unwrap().unwrap();
            let value: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(value["op"], op);
            value["id"].as_u64().unwrap()
        };
        let accept_snapshot = |link: &mut Link, model: &mut Model, now| {
            let deadline = Instant::now() + CONNECT;
            while model.pending_snapshot && Instant::now() < deadline {
                link.drain(model, now);
                thread::sleep(Duration::from_millis(5));
            }
            assert!(model.snapshot_fresh, "a valid snapshot restores controls");
            assert!(!model.pending_snapshot, "the fresh request completed");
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
        assert_eq!(model.confirm_kill, Some(binding(&model, 9)));

        let next = now + SNAPSHOT_EVERY;
        assert!(model.due_requests(next).contains(&Demand::Snapshot));
        link.send(&mut model, Demand::Snapshot, None, next);
        let expired = request_id("snapshot");

        let after = next + SNAPSHOT_TIMEOUT;
        link.drain(&mut model, after);
        assert!(!model.snapshot_fresh, "a stalled reply revokes freshness");
        assert_eq!(model.confirm_kill, None, "the armed kill expires");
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
        assert_eq!(model.confirm_kill, Some(binding(&model, 9)));
    }

    #[test]
    fn a_same_instance_snapshot_drops_unsent_controls_of_lost_workers() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        assert_eq!(
            model.input_binding,
            Some(binding(&model, 9)),
            "the editor binds worker 9"
        );

        let mut lost = f8();
        let workers = lost["workers"].as_array().expect("the fixture rows").clone();
        lost["workers"] = Value::Array(workers[..2].to_vec());
        assert!(
            !model.apply_snapshot(&lost, now),
            "the same instance replaces the rows only"
        );
        assert_eq!(model.input, None, "the lost target closes the editor");
        assert_eq!(model.input_binding, None);

        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.confirm_kill,
            Some(binding(&model, 7)),
            "the kill re-arms on the surviving waiting row"
        );
        model.apply_snapshot(&lost, now);
        assert_eq!(
            model.confirm_kill,
            Some(binding(&model, 7)),
            "a fresh snapshot listing the worker keeps its armed control"
        );
        let mut moved = lost;
        moved["workers"] = Value::Array(vec![workers[1].clone(), workers[0].clone()]);
        model.apply_snapshot(&moved, now);
        assert_eq!(
            model.confirm_kill,
            Some(binding(&model, 7)),
            "a worker that merely moves keeps its armed control"
        );
        let mut gone = moved;
        gone["workers"] = Value::Array(vec![workers[0].clone()]);
        model.apply_snapshot(&gone, now);
        assert_eq!(
            model.confirm_kill, None,
            "the lost target dismisses the armed prompt"
        );
    }

    #[test]
    fn a_kill_confirmation_confirms_a_plain_y_and_cancels_otherwise() {
        let (mut model, _) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.handle(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL)),
            Action::None,
        );
        assert_eq!(
            model.confirm_kill, None,
            "a modified key cancels instead of staying armed"
        );
        assert_eq!(model.due_control, None, "the cancelled kill queues nothing");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.handle(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::SHIFT)),
            Action::None,
        );
        assert_eq!(model.confirm_kill, None, "only a plain y confirms");
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.due_control,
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
        model.control_available = true;
        model.control_target = Some(7);
        model.permission_note = Some((7, "permission declined (approve via CLI)".to_owned()));
        model.control_note = Some((7, "permission declined (approve via CLI)".to_owned()));
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model
                .due_control
                .as_ref()
                .map(|(_, demand)| demand),
            Some(&Demand::Interrupt(7)),
            "the busy attempt queues once"
        );
        model.control_refused_busy(3);
        assert_eq!(
            model.permission_note.as_ref().map(|(_, text)| text.as_str()),
            Some("permission declined (approve via CLI)"),
            "the busy refusal keeps the decline note"
        );
        assert_eq!(
            model.control_note.as_ref().map(|(_, text)| text.as_str()),
            Some("permission declined (approve via CLI)"),
            "the busy refusal keeps the footer note"
        );
        model.control_note = None;
        model.control_refused_busy(3);
        assert_eq!(
            model
                .control_note
                .as_ref()
                .map(|(worker, text)| (*worker, text.as_str())),
            Some((3, "control busy")),
            "a quiet attempt notes itself for its own worker"
        );
        model.control_dispatched(3);
        assert_eq!(model.control_target, Some(3));
        assert_eq!(model.control_note, None, "a dispatch retires the old notes");
        assert_eq!(model.permission_note, None);
    }

    #[test]
    fn control_notes_render_for_their_own_worker_and_name_it_in_the_footer() {
        let (mut model, _) = model_with_f8();
        model.control_available = true;
        model.control_note = Some((7, "permission declined (approve via CLI)".to_owned()));
        model.permission_note = Some((7, "permission declined (approve via CLI)".to_owned()));
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Char('m')));
        let text = screen(&model, 46, 10);
        assert!(
            text.contains("message: _  worker 7"),
            "the compact editor names its bound worker: {text}"
        );
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.input, None);
        let text = screen(&model, 120, 40);
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("permission declined"))
                .count(),
            3,
            "worker 7's inspector shows both notes and the footer one: {text}"
        );
        model.handle(key(KeyCode::Up));
        assert_eq!(selected_row_id(&model), Some(3));
        let text = screen(&model, 120, 40);
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("permission declined"))
                .count(),
            1,
            "another worker's inspector hides the note: {text}"
        );
        assert!(
            text.lines()
                .last()
                .is_some_and(|line| line.contains("w7 permission declined (approve via CLI)")),
            "the footer keeps the note visible with its worker: {text}"
        );
    }

    #[test]
    fn a_reconnect_without_the_capability_drops_armed_controls() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(binding(&model, 7)));
        model.control_available = false;
        model.connected(now);
        assert_eq!(
            model.confirm_kill,
            None,
            "a hello without the capability drops the armed kill"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.confirm_kill, None,
            "arming waits for the capability and a fresh sample"
        );
    }

    #[test]
    fn findings_feed_states_load_ready_fail_and_mark_stale() {
        let (mut model, now) = model_with_f8();
        assert_eq!(model.main_findings_state, FindingsState::Loading);
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Feed), "{due:?}");
        model.apply_feed(
            model.control_generation + 1,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(
            model.main_findings_state, FindingsState::Loading,
            "a reply of a superseded generation is dropped"
        );
        assert_eq!(model.focus, Focus::Workers, "a loading feed is not focusable");
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(model.main_findings_state, FindingsState::Ready);
        assert_eq!(model.focus, Focus::Workers, "the feed never steals the focus");
        let text = screen(&model, 120, 40);
        assert!(text.contains("Findings  last 60 min"), "{text}");
        assert!(text.contains("permission_deadline"), "{text}");
        assert!(
            !text.contains("findings 1"),
            "evidence worker alone is not attribution: {text}"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.focus, Focus::Findings);
        model.handle(key(KeyCode::Tab));
        model.feed_fault("daemon busy");
        assert_eq!(model.main_findings_state, FindingsState::Failed);
        assert!(
            model.main_findings_stale,
            "kept rows render as stale after a fault"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.focus, Focus::Workers, "a failed feed is not focusable");
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("findings feed: daemon busy"),
            "the kept rows list the fault: {text}"
        );
        assert!(text.contains("Findings  last 60 min  stale"), "{text}");
        let mut empty = page_value(600, 660, None, "permission_deadline");
        empty["findings"] = json!([]);
        model.apply_feed(model.control_generation, &empty);
        assert_eq!(model.main_findings_state, FindingsState::Ready);
        assert!(!model.main_findings_stale);
        let text = screen(&model, 120, 40);
        assert!(text.contains("no findings in the last 60 min"), "{text}");
        model.feed_fault("daemon busy");
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("findings unavailable: findings feed: daemon busy"),
            "an empty failed feed explains itself: {text}"
        );
    }

    #[test]
    fn a_malformed_cached_refresh_fails_and_marks_the_cache_stale() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(model.main_findings_state, FindingsState::Ready);
        screen(&model, 120, 40);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.focus, Focus::Findings);
        let mut broken = page_value(600, 660, None, "permission_deadline");
        broken["findings"] = json!("none");
        model.apply_feed(model.control_generation, &broken);
        assert_eq!(model.main_findings_state, FindingsState::Failed);
        assert!(
            model.main_findings_stale,
            "the kept rows render as stale after a malformed reply"
        );
        assert_eq!(model.feed_cursor, None, "the malformed reply ends the chain");
        assert_eq!(model.focus, Focus::Workers, "a failed feed drops the focus");
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings feed: malformed reply"), "{text}");
        assert!(text.contains("Findings  last 60 min  stale"), "{text}");
        assert!(
            text.contains("permission_deadline"),
            "the cached rows stay visible: {text}"
        );
        model.apply_feed(model.control_generation, &json!({ "v": 1, "findings": [] }));
        assert_eq!(
            model.main_findings_state, FindingsState::Failed,
            "a reply without bounds fails the same way"
        );
    }

    #[test]
    fn the_compact_pane_marks_cached_findings_stale_at_the_minimum_size() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        model.feed_fault("daemon busy");
        assert!(
            model.main_findings_stale,
            "the kept rows render as stale after a fault"
        );
        let text = screen(&model, MIN_WIDTH, MIN_HEIGHT);
        assert!(
            !text.contains("Findings  last 60 min"),
            "the exact minimum size keeps the compact pane: {text}"
        );
        let line = text
            .lines()
            .find(|line| line.contains("[stale]"))
            .expect("the compact pane marks the cached feed stale");
        assert!(
            line.starts_with("[stale] "),
            "the stale marker precedes the clipped finding text: {line}"
        );
    }

    #[test]
    fn the_feed_follows_bounded_continuations_of_the_frozen_window() {
        let (mut model, now) = model_with_f8();
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Feed), "{due:?}");
        model.pending_feed = false;
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, Some("tok-1"), "permission_deadline"),
        );
        assert_eq!(model.feed_cursor.as_deref(), Some("tok-1"));
        assert_eq!(
            model.main_findings_state, FindingsState::Loading,
            "a partial window is not complete"
        );
        assert_eq!(model.main_findings.len(), 1);
        let due = model.due_requests(now);
        assert_eq!(
            due,
            vec![Demand::Feed],
            "the continuation goes out at once: {due:?}"
        );
        model.pending_feed = false;
        model.apply_feed(
            model.control_generation,
            &page_value(540, 600, None, "possible_loop_execute"),
        );
        assert_eq!(
            model.main_findings_state, FindingsState::Ready,
            "the final page completes the window"
        );
        assert_eq!(
            model.main_findings.len(), 2,
            "the continuation keeps both pages"
        );
        assert_eq!(model.feed_cursor, None);
        assert!(
            model.due_requests(now).is_empty(),
            "a complete window waits for the next tick"
        );
    }

    #[test]
    fn a_window_that_outlasts_the_page_bound_stops_and_marks_the_gap() {
        let (mut model, _) = model_with_f8();
        model.feed_pages = FEED_MAX_PAGES - 1;
        model.feed_cursor = Some("tok-mid".to_owned());
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, Some("tok-last"), "permission_deadline"),
        );
        assert_eq!(model.main_findings_state, FindingsState::Ready);
        assert_eq!(model.feed_cursor, None, "the bound drops the cursor");
        assert!(model.main_findings_stale, "the truncated window shows a gap");
        assert_eq!(
            model.main_findings_error.as_deref(),
            Some("findings feed truncated after 16 pages")
        );
    }

    #[test]
    fn a_finding_scroll_resets_only_when_the_identity_changes() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        screen(&model, 120, 12);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        model.handle(key(KeyCode::PageDown));
        assert!(model.inspector_scroll > 0, "the finding detail scrolls");
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        assert!(
            model.inspector_scroll > 0,
            "the same identity keeps its scroll across the refresh"
        );
        let mut replaced = page_value(600, 660, None, "rule_b");
        replaced["findings"][0]["at"] = json!(600 * 60 + 1);
        model.apply_feed(model.control_generation, &replaced);
        assert_eq!(
            model.inspector_scroll, 0,
            "a new identity resets the scroll"
        );
        model.handle(key(KeyCode::PageDown));
        assert!(model.inspector_scroll > 0);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.focus, Focus::Workers);
        assert_eq!(
            model.inspector_scroll, 0,
            "a focus change resets the scroll"
        );
        model.handle(key(KeyCode::Tab));
        assert_eq!(
            model.inspector_scroll, 0,
            "the findings pane reopens at the top"
        );
    }

    #[test]
    fn tab_reaches_findings_only_when_the_pane_is_visible() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        model.handle(key(KeyCode::Tab));
        assert_eq!(
            model.focus, Focus::Workers,
            "no frame has shown the findings pane yet"
        );
        let text = screen(&model, 46, 10);
        assert!(
            text.contains("rule_a"),
            "the compact pane shows the selection at 46x10: {text}"
        );
        assert!(
            !text.contains("Findings  last 60 min"),
            "the compact pane has no room for the bordered block: {text}"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(
            model.focus, Focus::Findings,
            "the compact pane is focusable"
        );
    }

    #[test]
    fn a_temporary_overlay_keeps_the_saved_visibility_preference() {
        let (mut model, _) = model_with_f8();
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Char('p')));
        assert!(!model.inspector_visible.get());
        screen(&model, 46, 10);
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.inspector_overlay.get() && !model.inspector_visible.get(),
            "the 46x10 overlay leaves the hidden preference alone"
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains("Worker 7"), "the overlay renders: {text}");
        model.handle(key(KeyCode::Esc));
        assert!(!model.inspector_overlay.get());
        assert!(!model.inspector_visible.get());
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "closing the overlay restores the hidden layout: {text}"
        );
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Enter));
        screen(&model, 120, 40);
        assert!(
            !model.inspector_overlay.get() && model.inspector_visible.get(),
            "Enter restores a split that fits"
        );
    }

    #[test]
    fn main_filters_narrow_conjunctively_and_retarget_the_cursor() {
        let mut model = grouped_model();
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Active);
        assert_eq!(visible_ids(&model), [3, 7, 9], "every fixture worker is active");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Waiting);
        assert_eq!(visible_ids(&model), [7]);
        assert_eq!(selected_row_id(&model), Some(7));
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("filters: state waiting"), "{footer}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Busy);
        assert_eq!(
            visible_ids(&model),
            [3],
            "the waiting worker fails the busy filter"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(3),
            "a flat table retargets the hidden selection"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Idle);
        assert!(visible_ids(&model).is_empty());
        assert_eq!(model.selection, None, "an empty table clears the selection");
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("no worker selected"), "{footer}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::All);
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the waiting-first fallback re-arms the cursor"
        );
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(
            model.main_filter.source,
            SourceFilter::Name("codex".to_owned())
        );
        assert_eq!(visible_ids(&model), [7]);
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(model.main_filter.source, SourceFilter::Name("pi".to_owned()));
        assert_eq!(visible_ids(&model), [3]);
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(model.main_filter.source, SourceFilter::All);
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(
            model.main_filter.workspace, WorkspaceFilter::All,
            "w is an --all key and a no-op here"
        );
    }

    #[test]
    fn main_sort_toggles_between_id_and_priority_and_keeps_the_cursor() {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(7, Some("codex"), "busy", Some("agy")),
            worker_of_controller(11, Some("codex"), "busy", Some("agy")),
            worker_of_controller(13, Some("codex"), "starting", Some("agy")),
            worker_of_controller(15, Some("codex"), "idle", Some("agy")),
        ]);
        value["workers"][0]["permissionWaitMs"] = json!(80000);
        value["workers"][1]["permissionWaitMs"] = json!(1000);
        value["workers"][1]["lastActivityMs"] = json!(5000);
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        assert_eq!(
            visible_ids(&model),
            [7, 11, 13, 15],
            "IdAsc is the default sort"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the waiting-first fallback picks worker 7"
        );
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("sort id"), "{footer}");
        model.handle(key(KeyCode::Char('o')));
        assert_eq!(
            visible_ids(&model),
            [11, 7, 13, 15],
            "priority: recent waiting, stale waiting, starting, idle"
        );
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("sort priority"), "{footer}");
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Waiting);
        assert_eq!(
            visible_ids(&model),
            [11, 7],
            "the state filter narrows the priority order"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the surviving selection keeps the cursor"
        );
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::All);
        assert_eq!(visible_ids(&model), [11, 7, 13, 15]);
        model.handle(key(KeyCode::Up));
        assert_eq!(
            selected_row_id(&model),
            Some(13),
            "the cursor moves within the priority order"
        );
        model.apply_snapshot(&value, now);
        assert_eq!(
            selected_row_id(&model),
            Some(13),
            "the selection survives a refresh under priority sort"
        );
    }

    #[test]
    fn inspector_preferences_persist_and_enter_falls_back_to_an_overlay() {
        let (mut model, _now) = model_with_f8();
        let text = screen(&model, 120, 40);
        assert!(text.contains("Worker 7"), "{text}");
        model.handle(key(KeyCode::Char('p')));
        assert!(!model.inspector_visible.get(), "p hides the inspector");
        assert!(!model.inspector_overlay.get());
        let text = screen(&model, 120, 40);
        assert!(!text.contains("Worker 7"), "{text}");
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "the hidden preference survives the resize: {text}"
        );
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.inspector_overlay.get() && !model.inspector_visible.get(),
            "the 46x10 overlay opens without touching the preference"
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains("Worker 7"), "the overlay fills the body: {text}");
        model.handle(key(KeyCode::Esc));
        assert!(!model.inspector_overlay.get());
        assert!(
            !model.inspector_visible.get(),
            "the hidden preference survives the overlay"
        );
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "closing the overlay restores the hidden layout: {text}"
        );
        model.handle(key(KeyCode::Char('v')));
        assert_eq!(model.inspector_layout, InspectorLayout::Right);
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.inspector_overlay.get() && !model.inspector_visible.get(),
            "Right needs 100 body columns; the 46x10 body has 46"
        );
        model.handle(key(KeyCode::Esc));
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Enter));
        screen(&model, 120, 40);
        assert!(
            !model.inspector_overlay.get(),
            "the preferred split returns when the space allows it"
        );
        assert!(
            model.inspector_visible.get(),
            "Enter restores a split that fits"
        );
    }

    #[test]
    fn inspector_scroll_follows_the_target_and_clamps_on_refresh() {
        let (mut model, now) = model_with_f8();
        screen(&model, 120, 40);
        model.handle(key(KeyCode::PageDown));
        assert_eq!(
            model.inspector_scroll, 0,
            "a detail that fits cannot scroll past its pane"
        );
        screen(&model, 120, 12);
        model.handle(key(KeyCode::PageDown));
        assert_eq!(model.inspector_scroll, 8, "a deep detail scrolls");
        model.handle(key(KeyCode::Down));
        assert_eq!(model.inspector_scroll, 0, "a new target resets the scroll");
        model.handle(key(KeyCode::PageDown));
        model.inspector_scroll += 500;
        model.apply_snapshot(&f8(), now);
        let labels = model.workspace_labels();
        let (_, lines) = model.inspector_content(&labels);
        let view = usize::from(model.inspector_view.get()).max(1);
        let max = u16::try_from(lines.len().saturating_sub(view)).unwrap_or(u16::MAX);
        assert_eq!(
            model.inspector_scroll, max,
            "a refresh clamps the scroll to the content minus the pane"
        );
    }

    #[test]
    fn worker_inspector_distinguishes_legacy_absence_from_measured_values() {
        let (model, _) = model_with_f8();
        let text = screen(&model, 120, 40);
        for missing in [
            "agent -",
            "role -",
            "model -",
            "provider -",
            "effort -",
            "mode -",
            "read only n/a",
            "uptime n/a",
            "turns n/a",
            "last turn n/a",
            "acp traffic n/a",
            "tools n/a",
        ] {
            assert!(text.contains(missing), "{missing} missing from:\n{text}");
        }

        let mut live = f8();
        let mut measured = worker(7, Some("codex"), "busy");
        measured["permissionWaitMs"] = json!(80000);
        measured["role"] = json!("coder");
        measured["model"] = json!("glm");
        measured["provider"] = json!("zai");
        measured["effort"] = json!("high");
        measured["mode"] = json!("code");
        measured["readOnly"] = json!(false);
        measured["uptimeMs"] = json!(0);
        measured["turns"] = json!(0);
        measured["lastTurnMs"] = Value::Null;
        measured["tools"] = json!({ "bash": 2 });
        measured["traffic"] = json!({
            "acp": {
                "in": { "bytes": 0, "frames": 0 },
                "out": { "bytes": 2048, "frames": 3 },
            }
        });
        live["workers"][1] = measured;
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&live, now);
        let text = screen(&model, 120, 40);
        for shown in [
            "role coder",
            "model glm",
            "provider zai",
            "effort high",
            "mode code",
            "read only no",
            "uptime 0ms",
            "turns 0",
            "last turn no turn yet",
            "acp in 0B/0f  out 2.0KiB/3f",
            "tools bash 2",
        ] {
            assert!(text.contains(shown), "{shown} missing from:\n{text}");
        }

        let mut half = f8();
        let mut partial = worker(9, None, "starting");
        partial["lastTurnMs"] = json!(95000);
        partial["tools"] = json!({});
        half["workers"][2] = partial;
        let mut model = Model::new(false);
        model.connected(now);
        model.apply_snapshot(&half, now);
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(text.contains("last turn 1m35s"), "{text}");
        assert!(text.contains("tools none"), "{text}");
        assert!(text.contains("uptime n/a"), "{text}");
        assert!(text.contains("read only n/a"), "{text}");
    }

    #[test]
    fn worker_refs_scope_findings_to_the_named_worker() {
        let finding_with = |reference: &Value| {
            parse_finding(&json!({
                "at": 36000u64,
                "detector": "runtime",
                "rule": "tool_loop",
                "severity": "warning",
                "source": "codex",
                "workspace": null,
                "label": null,
                "evidence": {},
                "workerRef": reference,
            }))
        };
        assert_eq!(
            finding_with(&json!({ "instance": "a1", "id": 7 }))
                .expect("parses")
                .worker_ref,
            Some(("a1".to_owned(), 7))
        );
        for malformed in [
            json!({ "instance": "", "id": 7 }),
            json!({ "instance": "a1", "id": 0 }),
            json!({ "instance": 7, "id": 7 }),
            Value::Null,
        ] {
            assert_eq!(
                finding_with(&malformed).expect("parses").worker_ref,
                None,
                "malformed {malformed} parses as unattributed"
            );
        }
        assert_eq!(
            parse_finding(&json!({
                "at": 1u64, "detector": "runtime", "rule": "r",
                "severity": "warning", "source": null, "workspace": null, "label": null,
            }))
            .expect("parses")
            .worker_ref,
            None,
            "an absent workerRef is unattributed"
        );

        let (mut model, _now) = model_with_f8();
        let scoped = |rule: &str, instance: &str, id: u64| {
            parse_finding(&json!({
                "at": 36000u64, "detector": "runtime", "rule": rule,
                "severity": "warning", "source": "codex", "workspace": null, "label": null,
                "evidence": { "worker": 7 },
                "workerRef": { "instance": instance, "id": id },
            }))
            .expect("the finding parses")
        };
        model.main_findings = vec![
            scoped("tool_loop", "a1", 7),
            scoped("foreign_instance", "b2", 7),
            scoped("deadline", "a1", 9),
        ];
        model.main_findings_state = FindingsState::Ready;
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings 1"), "{text}");
        assert!(
            text.contains(" warning tool_loop"),
            "the worker inspector names its scoped finding: {text}"
        );
        assert!(
            !text.contains("findings 2"),
            "only the scoped finding matches worker 7: {text}"
        );
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings 1"), "{text}");
        assert!(text.contains(" warning deadline"), "{text}");
        assert!(
            !text.contains(" warning tool_loop"),
            "worker 9 does not inherit worker 7's finding: {text}"
        );
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.focus, Focus::Findings);
        model.handle(key(KeyCode::Enter));
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("workerRef 7 on a1"),
            "the finding inspector shows the trusted attribution: {text}"
        );
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("workerRef 7 on b2"),
            "a foreign instance stays attributed: {text}"
        );
        assert!(!text.contains("workerRef 7 on a1"), "{text}");
    }

    #[test]
    fn control_bindings_dispatch_only_while_still_valid() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.due_control,
            Some((binding(&model, 9), Demand::Interrupt(9)))
        );
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Interrupt(9)), "{due:?}");
        assert_eq!(model.due_control, None, "dispatch is single-flight");
        assert!(
            !model.binding_valid(&ControlBinding {
                generation: model.control_generation - 1,
                instance: model.instance.clone(),
                worker: 9,
            }),
            "a stale generation never dispatches"
        );

        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.due_control,
            Some((binding(&model, 9), Demand::Kill(9)))
        );
        let mut shrunk = f8();
        shrunk["workers"] = json!([shrunk["workers"][0], shrunk["workers"][1]]);
        model.apply_snapshot(&shrunk, now);
        let due = model.due_requests(now);
        assert!(!due.contains(&Demand::Kill(9)), "{due:?}");
        assert_eq!(
            model.due_control, None,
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
            model.due_control, None,
            "a submit to a vanished worker queues nothing"
        );
        assert_eq!(model.input, None);
    }

    /// The style of the first cell of `needle` on the first line that
    /// holds `anchor`, plus that line's text: the cell style carries the
    /// patched foreground and the reversed selection modifier.
    fn cell_style(model: &Model, anchor: &str, needle: &str) -> (String, Style) {
        let width = 120usize;
        let height = 40usize;
        let mut terminal =
            Terminal::new(TestBackend::new(width as u16, height as u16)).expect("the terminal opens");
        terminal
            .draw(|frame| model.render(frame))
            .expect("the frame draws");
        let buffer = terminal.backend().buffer();
        for y in 0..height {
            let start = y * width;
            let line: String = buffer.content[start..start + width]
                .iter()
                .map(|cell| cell.symbol())
                .collect();
            if !line.contains(anchor) {
                continue;
            }
            let column = line
                .find(needle)
                .unwrap_or_else(|| panic!("{needle} is missing from the {anchor} line"));
            let style = buffer.content[start + column].style();
            return (line.trim_end().to_owned(), style);
        }
        panic!("no line contains {anchor}");
    }

    #[test]
    fn a_chosen_header_keeps_the_cursor_and_parking_restores_the_worker() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('z')));
        assert_eq!(
            model.header,
            Some(HeaderSelection {
                name: "codex".to_owned(),
                parked: true,
            }),
            "the folded group parks the worker's header"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("> \u{25B8} codex (1)"),
            "the parked header renders the cursor marker: {text}"
        );
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.header, None, "unfolding restores the parked worker");
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Up));
        assert_eq!(
            model.header,
            Some(HeaderSelection {
                name: "codex".to_owned(),
                parked: false,
            }),
            "moving onto a header chooses it"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("> \u{25BE} codex (1)"),
            "the chosen unfolded header renders the cursor marker: {text}"
        );
        model.apply_snapshot(&grouped(), Instant::now());
        assert!(
            matches!(
                model.visible_lines().get(model.worker_cursor),
                Some(MainLine::Header(name)) if name == "codex"
            ),
            "the chosen header keeps the cursor across a refresh"
        );
        assert_eq!(
            model.selection,
            Some((model.instance.clone(), 7)),
            "the worker stays remembered behind the chosen header"
        );
    }

    #[test]
    fn a_filtered_worker_falls_back_instead_of_parking_on_its_header() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Active);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Waiting);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Busy);
        assert_eq!(model.header, None, "a filtered-out worker never parks");
        assert_eq!(
            selected_row_id(&model),
            Some(3),
            "the fallback takes the first visible row"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Idle);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("no workers match the filters"),
            "a filtered empty table names the cause: {text}"
        );
        assert!(
            !text.contains('\u{25B8}') && !text.contains('\u{25BE}'),
            "an empty filtered table renders no headers: {text}"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::All);
        assert_eq!(selected_row_id(&model), Some(7), "worker 7 re-selects");
    }

    #[test]
    fn filtered_folds_keep_headers_with_filtered_counts_and_drop_empty_groups() {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(3, Some("pi"), "busy", Some("agy")),
            worker_of_controller(5, Some("pi"), "idle", Some("agy")),
            worker_of_controller(7, Some("codex"), "busy", Some("codex")),
            worker_of_controller(11, Some("codex"), "busy", Some("codex")),
            worker_of_controller(13, Some("omp"), "busy", Some("peer")),
            worker_of_controller(17, Some("omp"), "idle", Some("peer")),
        ]);
        value["workers"][0]["permissionWaitMs"] = json!(80000);
        value["workers"][2]["permissionWaitMs"] = json!(80000);
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        // The waiting-first selection sits on worker 3; two Downs choose
        // the codex header and z folds its group.
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Down));
        assert!(matches!(
            model.visible_lines().get(model.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
        model.handle(key(KeyCode::Char('z')));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Waiting);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("\u{25B8} codex (1)"),
            "the folded header counts its filtered rows: {text}"
        );
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
        assert!(
            !text.contains("peer"),
            "a controller without filtered members renders nothing: {text}"
        );
        assert!(
            matches!(
                model.visible_lines().get(model.worker_cursor),
                Some(MainLine::Header(name)) if name == "codex"
            ),
            "the chosen header survives the filter"
        );
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::Idle);
        let text = screen(&model, 120, 40);
        assert!(
            !text.contains("\u{25B8} codex") && !text.contains("\u{25BE} codex"),
            "a controller with no filtered members loses its header: {text}"
        );
        assert!(text.contains("\u{25BE} peer (1)"), "{text}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main_filter.state, StateFilter::All);
        assert_eq!(
            model.selection.as_ref().map(|(_, id)| *id),
            Some(5),
            "the surviving selection keeps the cursor"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("\u{25B8} codex (2)"),
            "the codex fold survives the filter round trip: {text}"
        );
    }

    #[test]
    fn the_main_workspace_filter_selects_by_key_when_labels_repeat() {
        let mut value = f8();
        value["scope"] = json!({ "workspace": null, "label": "*" });
        value["workers"] = json!([
            { "id": 1, "source": "pi", "workspace": "key-a", "label": "own/proj",
              "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
              "lastActivityMs": null, "lastOutcome": null,
              "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null,
                             "ageMs": null, "state": "unavailable" } },
            { "id": 2, "source": "pi", "workspace": "key-b", "label": "own/proj",
              "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
              "lastActivityMs": null, "lastOutcome": null,
              "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null,
                             "ageMs": null, "state": "unavailable" } }
        ]);
        value["workspaces"] = json!([
            { "key": "key-a", "label": "own/proj" },
            { "key": "key-b", "label": "own/proj" }
        ]);
        let mut model = Model::new(true);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        assert_eq!(visible_ids(&model), [1, 2]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(
            model.main_filter.workspace,
            WorkspaceFilter::Key("key-a".to_owned())
        );
        assert_eq!(
            visible_ids(&model),
            [1],
            "the identical label filters by key"
        );
        assert!(
            screen(&model, 200, 40).contains("ws key-a"),
            "the footer names the chosen key"
        );
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(visible_ids(&model), [2]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(model.main_filter.workspace, WorkspaceFilter::All);
        assert_eq!(visible_ids(&model), [1, 2]);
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
    fn selection_styles_show_focus_and_keep_column_colors() {
        let (mut model, _) = model_with_f8();
        model.handle(key(KeyCode::Up));
        assert_eq!(selected_row_id(&model), Some(3));
        let (_, busy) = cell_style(&model, ">3", "busy");
        assert_eq!(busy.fg, Some(Color::Green), "the state keeps its color");
        assert!(
            busy.add_modifier.contains(ratatui::style::Modifier::REVERSED),
            "the focused table reverses the selected row"
        );
        let (_, source) = cell_style(&model, ">3", "pi");
        assert_eq!(source.fg, Some(Color::Reset));
        assert!(source.add_modifier.contains(ratatui::style::Modifier::REVERSED));

        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.focus, Focus::Findings);
        let (_, busy) = cell_style(&model, ">3", "busy");
        assert_eq!(busy.fg, Some(Color::Green));
        assert!(
            !busy.add_modifier.contains(ratatui::style::Modifier::REVERSED),
            "the unfocused table drops the reversal; the > marker stays"
        );
        let (_, finding) = cell_style(&model, "warning  runtime  rule_a", "rule_a");
        assert!(
            finding.add_modifier.contains(ratatui::style::Modifier::REVERSED),
            "the focused findings pane reverses its selection"
        );
    }

    #[test]
    fn outcome_words_take_their_semantic_colors() {
        for (outcome, expected) in [
            ("cancelled", Some(Color::Yellow)),
            ("timeout", Some(Color::Red)),
            ("protocol", Some(Color::Red)),
            ("worker_error", Some(Color::Red)),
            ("failed", Some(Color::Red)),
            ("end_turn", Some(Color::Reset)),
        ] {
            let mut value = f8();
            value["workers"][1]["lastOutcome"] = json!(outcome);
            let mut model = Model::new(false);
            model.inspector_visible.set(false);
            let now = Instant::now();
            model.connected(now);
            model.apply_snapshot(&value, now);
            assert_eq!(selected_row_id(&model), Some(7));
            let (line, style) = cell_style(&model, ">7", outcome);
            assert_eq!(style.fg, expected, "{outcome} on {line}");
        }
    }

    #[test]
    fn the_exact_minimum_screens_render_the_whole_frame() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains(">7"), "{text}");
        assert!(text.contains("rule_a"), "{text}");
        assert!(!text.contains("needs at least"), "{text}");

        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        all.apply_feed(all.control_generation, &page_value(600, 660, None, "rule_a"));
        let text = screen(&all, 52, 10);
        assert!(text.contains("WORKSPACE"), "{text}");
        assert!(text.contains(">7"), "{text}");
        assert!(!text.contains("needs at least"), "{text}");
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
    fn tick_and_next_due_avoid_idle_redraws_and_busy_loops() {
        let mut model = Model::new(false);
        let t0 = Instant::now();
        model.connected(t0);
        model.pending_snapshot = true;
        model.next_snapshot = Some(t0);
        model.pending_feed = true;
        model.next_feed = Some(t0);
        model.pending_page = true;
        // Expired timers while requests are already in-flight must not return Some(now).
        assert_eq!(model.next_due(t0 + Duration::from_secs(5)), None);
        assert!(!model.tick(t0 + Duration::from_millis(250)));

        model.pending_snapshot = false;
        assert_eq!(model.next_due(t0 + Duration::from_secs(5)), Some(t0));

        // Disconnected stale_for reports dirty only on whole-second changes.
        model.last_live = Some(t0);
        model.connected = false;
        model.stale_for = Some(Duration::from_secs(1));
        assert!(!model.tick(t0 + Duration::from_millis(1200)));
        assert!(model.tick(t0 + Duration::from_millis(2100)));
    }
}
