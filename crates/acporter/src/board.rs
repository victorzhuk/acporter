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
    widgets::{Block, Cell, List, Paragraph, Row, Table, TableState},
};

use crate::{
    client::{Client, Failure, Frame as Reply, Op},
    endpoint, help,
    ipc::Request,
    telemetry::rfc3339,
};

const WAKE: Duration = Duration::from_millis(250);
const SNAPSHOT_EVERY: Duration = Duration::from_secs(1);
const PAGE_EVERY: Duration = Duration::from_secs(10);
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
const FOOTER_DETAIL: &str = "Esc back  q quit";
const FOOTER_DETAIL_CONTROL: &str = "k kill  i interrupt  m message  Esc back  q quit";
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
    Worker(u64),
    Finding(usize),
    History,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Focus {
    Workers,
    Findings,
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
}

#[derive(Clone, Debug)]
struct Finding {
    at: u64,
    detector: String,
    rule: String,
    severity: String,
    source: Option<String>,
    workspace: Option<String>,
    label: Option<String>,
    evidence: BTreeMap<String, String>,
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
    findings: Vec<Finding>,
    finding_cursor: usize,
    /// Worker-addressed control is available: the daemon advertised it.
    control_available: bool,
    /// A control action a key press produced, sent on the next pass.
    due_control: Option<Demand>,
    /// The worker a kill confirmation waits on.
    confirm_kill: Option<u64>,
    /// The message editor text while it is open.
    input: Option<String>,
    control_note: Option<String>,
    activity: Option<String>,
    /// The worker the in-flight control operation addresses.
    control_target: Option<u64>,
    /// Controllers whose member rows are folded away.
    folded: BTreeSet<String>,
    page: Option<Page>,
    page_kind: PageKind,
    filter: Filter,
    generation: u64,
    pending_snapshot: bool,
    pending_page: bool,
    /// Whether the current connection has applied a snapshot: control keys
    /// wait for it, and a disconnect or instance change revokes pending ones.
    snapshot_fresh: bool,
    want_page: Option<PageDemand>,
    page_note: Option<String>,
    page_error: Option<String>,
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
            findings: Vec::new(),
            finding_cursor: 0,
            control_available: false,
            due_control: None,
            confirm_kill: None,
            input: None,
            control_note: None,
            activity: None,
            control_target: None,
            folded: BTreeSet::new(),
            page: None,
            page_kind: PageKind::Newest,
            filter: Filter {
                workspace: WorkspaceFilter::All,
                source: SourceFilter::All,
            },
            generation: 0,
            pending_snapshot: false,
            pending_page: false,
            snapshot_fresh: false,
            want_page: None,
            page_note: None,
            page_error: None,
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
        self.snapshot_fresh = false;
        self.discard_controls();
        self.pending_snapshot = false;
        self.pending_page = false;
        self.want_page = Some(PageDemand::Newest);
        self.connect_error = None;
        self.snapshot_error = None;
        self.next_snapshot = Some(now);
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
        self.close_stale_detail();
        self.connect_error = None;
        self.snapshot_error = None;
        self.schedule_reconnect(now);
    }

    fn schedule_reconnect(&mut self, now: Instant) {
        self.pending_snapshot = false;
        self.pending_page = false;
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
        self.due_control = None;
        self.confirm_kill = None;
        self.input = None;
        self.control_target = None;
    }

    /// A worker detail binds to one instance's rows: a disconnect or an
    /// instance change voids its id, so the view returns to the table and
    /// waits for an explicit fresh selection.
    fn close_stale_detail(&mut self) {
        if matches!(self.view, View::Worker(_)) {
            self.view = View::Main;
        }
    }

    fn tick(&mut self, now: Instant) {
        self.stale_for = if self.connected {
            None
        } else {
            self.last_live
                .map(|at| now.checked_duration_since(at).unwrap_or_default())
        };
        self.rate = self.turns_per_minute(now);
    }

    /// Applies one accepted snapshot and reports whether it replaced the
    /// previous daemon instance, so the caller retires that instance's
    /// in-flight control op before any of its frames render.
    fn apply_snapshot(&mut self, value: &serde_json::Value, now: Instant) -> bool {
        let Some(parsed) = parse_snapshot(value) else {
            return false;
        };
        let replaced = parsed.instance != self.instance;
        if replaced {
            self.series.clear();
            self.selection = None;
            self.control_note = None;
            self.activity = None;
            self.discard_controls();
            self.close_stale_detail();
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
        self.resolve_selection();
        replaced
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

    /// The visible lines of the workers table: controller headers first
    /// (sorted, `unknown` last; folded controllers emit only the header),
    /// member rows in snapshot order. One distinct controller renders flat,
    /// with no header at all.
    fn visible_lines(&self) -> Vec<MainLine> {
        let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (index, row) in self.rows.iter().enumerate() {
            groups.entry(Self::bucket_of(row)).or_default().push(index);
        }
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

    fn resolve_selection(&mut self) {
        let present = self.controller_names();
        self.folded.retain(|name| present.contains(name));
        let lines = self.visible_lines();
        let kept = self
            .selection
            .as_ref()
            .filter(|(instance, _)| instance == &self.instance)
            .and_then(|(_, id)| self.rows.iter().position(|row| row.id == *id));
        let cursor = match kept {
            Some(row_index) => lines
                .iter()
                .position(|line| matches!(line, MainLine::Worker(index) if *index == row_index))
                .or_else(|| {
                    let controller = Self::bucket_of(&self.rows[row_index]);
                    lines.iter().position(
                        |line| matches!(line, MainLine::Header(name) if *name == controller),
                    )
                })
                .unwrap_or(0),
            None => {
                let picked = self
                    .rows
                    .iter()
                    .position(|row| row.wait_ms.is_some())
                    .unwrap_or(0);
                self.selection = self
                    .rows
                    .get(picked)
                    .map(|row| (self.instance.clone(), row.id));
                lines
                    .iter()
                    .position(|line| matches!(line, MainLine::Worker(index) if *index == picked))
                    .unwrap_or(0)
            }
        };
        self.worker_cursor = cursor;
    }

    fn apply_page(&mut self, generation: u64, value: &serde_json::Value) -> bool {
        if generation != self.generation {
            return false;
        }
        let Some(parsed) = parse_page(value) else {
            return true;
        };
        let newest = self.page_kind == PageKind::Newest;
        self.page = Some(Page {
            from: parsed.from,
            to: parsed.to,
            cursor: parsed.cursor,
            rows: parsed.rows,
        });
        self.page_error = None;
        if newest {
            self.findings = parsed.findings;
            self.finding_cursor = self
                .finding_cursor
                .min(self.findings.len().saturating_sub(1));
        }
        true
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
        if let Some(demand) = self.due_control.take() {
            if self.snapshot_fresh {
                due.push(demand);
            }
        }
        if !self.pending_page
            && self.want_page.is_none()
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
        if matches!(key.code, KeyCode::Char(_))
            && !key.modifiers.is_empty()
            && key.modifiers != KeyModifiers::SHIFT
        {
            return Action::None;
        }
        if key.code == KeyCode::Esc {
            self.page_note = None;
        }
        if key.code == KeyCode::Char('q') && self.input.is_none() {
            return Action::Quit;
        }
        match self.view {
            View::Main => self.handle_main(key.code),
            View::Worker(id) => self.handle_worker(id, key.code),
            View::Finding(_) => match key.code {
                KeyCode::Esc => self.view = View::Main,
                KeyCode::Char('h') => self.open_history(),
                _ => {}
            },
            View::History => self.handle_history(key.code),
        }
        Action::None
    }

    /// Detail-view keys. A pending kill confirmation or message input
    /// swallows every key but its own answer; `q` quits outside the editor
    /// and types into it, and arming waits for a fresh snapshot.
    fn handle_worker(&mut self, id: u64, code: KeyCode) {
        if self.confirm_kill.is_some() {
            if code == KeyCode::Char('y') {
                self.confirm_kill = None;
                self.control_note = None;
                self.due_control = Some(Demand::Kill(id));
            } else {
                self.confirm_kill = None;
            }
            return;
        }
        if let Some(text) = self.input.as_mut() {
            match code {
                KeyCode::Esc => self.input = None,
                KeyCode::Backspace => {
                    text.pop();
                }
                KeyCode::Enter => {
                    let prompt = text.clone();
                    self.input = None;
                    if !prompt.is_empty() {
                        self.control_note = None;
                        self.due_control = Some(Demand::Message(id, prompt));
                    }
                }
                KeyCode::Char(c) => text.push(c),
                _ => {}
            }
            return;
        }
        match code {
            KeyCode::Esc => self.view = View::Main,
            KeyCode::Char('h') => self.open_history(),
            KeyCode::Char('k') if self.control_available && self.snapshot_fresh => {
                self.confirm_kill = Some(id)
            }
            KeyCode::Char('i') if self.control_available && self.snapshot_fresh => {
                self.control_note = None;
                self.due_control = Some(Demand::Interrupt(id));
            }
            KeyCode::Char('m') if self.control_available && self.snapshot_fresh => {
                self.control_note = None;
                self.input = Some(String::new());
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
                    Focus::Workers => Focus::Findings,
                    Focus::Findings => Focus::Workers,
                };
            }
            KeyCode::Enter => match self.focus {
                Focus::Workers => match self.visible_lines().get(self.worker_cursor) {
                    Some(MainLine::Header(_)) => self.toggle_current_fold(),
                    Some(MainLine::Worker(index)) => {
                        if let Some(row) = self.rows.get(*index) {
                            self.view = View::Worker(row.id);
                        }
                    }
                    None => {}
                },
                Focus::Findings => {
                    if self.finding_cursor < self.findings.len() {
                        self.view = View::Finding(self.finding_cursor);
                    }
                }
            },
            KeyCode::Char('z') if self.focus == Focus::Workers => self.toggle_current_fold(),
            KeyCode::Char('Z') if self.focus == Focus::Workers => self.fold_all_toggle(),
            KeyCode::Char('h') => self.open_history(),
            _ => {}
        }
    }

    /// Folds or unfolds the controller of the current line; a no-op while
    /// the table is flat.
    fn toggle_current_fold(&mut self) {
        if self.controller_names().len() <= 1 {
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
        let names = self.controller_names();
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
                        if let Some(MainLine::Worker(index)) = lines.get(next)
                            && let Some(row) = self.rows.get(*index)
                        {
                            self.selection = Some((self.instance.clone(), row.id));
                        }
                    }
                }
            }
            Focus::Findings => {
                let next = self.finding_cursor as isize + delta;
                if next >= 0 {
                    let next = next as usize;
                    if next < self.findings.len() {
                        self.finding_cursor = next;
                    }
                }
            }
        }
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
            View::Worker(id) => self.render_worker(frame, area, id),
            View::Finding(index) => self.render_finding(frame, area, index),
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
        let show_findings = area.height >= 14;
        let mut constraints = vec![Constraint::Length(1); header.len()];
        constraints.push(Constraint::Min(4));
        if show_findings {
            constraints.push(Constraint::Length(5));
        }
        constraints.push(Constraint::Length(1));
        let header_rows = header.len();
        let chunks = Layout::vertical(constraints).split(area);
        for (index, line) in header.into_iter().enumerate() {
            frame.render_widget(Paragraph::new(line), chunks[index]);
        }
        self.render_workers(frame, chunks[header_rows], &labels);
        if show_findings {
            self.render_findings(frame, chunks[header_rows + 1], &labels);
        }
        let footer = chunks.len() - 1;
        frame.render_widget(Paragraph::new(FOOTER_MAIN), chunks[footer]);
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
                "IPC in {}B/{}f  out {}B/{}f    ACP in {}B/{}f  out {}B/{}f",
                self.traffic[0],
                self.traffic[1],
                self.traffic[2],
                self.traffic[3],
                self.traffic[4],
                self.traffic[5],
                self.traffic[6],
                self.traffic[7],
            )
        } else {
            format!(
                "IPC in {}B  out {}B    ACP in {}B  out {}B",
                self.traffic[0], self.traffic[2], self.traffic[4], self.traffic[6],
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

    fn worker_columns(&self, width: u16) -> (Vec<&'static str>, Vec<Constraint>) {
        let wide = if self.all { 126 } else { 110 };
        let mid = if self.all { 82 } else { 66 };
        let mut titles = vec!["ID"];
        let mut widths = vec![Constraint::Min(5)];
        if self.all {
            titles.push("WORKSPACE");
            widths.push(Constraint::Min(12));
        }
        titles.extend(["SOURCE", "STATE", "WAIT"]);
        widths.extend([Constraint::Min(8), Constraint::Min(9), Constraint::Min(7)]);
        if width >= mid {
            titles.extend(["TURN", "LAST", "OUTCOME"]);
            widths.extend([Constraint::Min(7), Constraint::Min(7), Constraint::Min(12)]);
        }
        if width >= wide {
            titles.extend(["CPU", "MEM"]);
            widths.extend([Constraint::Min(6), Constraint::Min(9)]);
        }
        (titles, widths)
    }

    fn render_workers(&self, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
        let (titles, widths) = self.worker_columns(area.width);
        let mut rows = Vec::new();
        let mut headers: Vec<(usize, String)> = Vec::new();
        let mut cursor_on_worker = false;
        for (position, line) in self.visible_lines().iter().enumerate() {
            match line {
                MainLine::Header(name) => {
                    let count = self
                        .rows
                        .iter()
                        .filter(|row| Self::bucket_of(row) == *name)
                        .count();
                    let marker = if self.folded.contains(name) {
                        '\u{25B8}'
                    } else {
                        '\u{25BE}'
                    };
                    headers.push((position, format!("{marker} {name} ({count})")));
                    rows.push(Row::new(Vec::<Cell>::new()));
                }
                MainLine::Worker(index) => {
                    let row = &self.rows[*index];
                    let selected = self.focus == Focus::Workers && position == self.worker_cursor;
                    if selected {
                        cursor_on_worker = true;
                    }
                    rows.push(self.worker_row(row, selected, area.width, labels));
                }
            }
        }
        let mut title = "Workers".to_owned();
        if let Some(stale) = self.stale_for {
            title = format!("Workers (stale {})", age_dur(stale));
        }
        let selected = cursor_on_worker.then_some(self.worker_cursor);
        let table = Table::new(rows, widths)
            .header(Row::new(titles.iter().map(|title| Cell::from(*title))))
            .column_spacing(2)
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
    }

    fn worker_row(
        &self,
        row: &WorkerRow,
        selected: bool,
        width: u16,
        labels: &BTreeMap<String, String>,
    ) -> Row<'static> {
        let wide = if self.all { 126 } else { 110 };
        let mid = if self.all { 82 } else { 66 };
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
        let mut state_cell = Cell::from(state.to_owned());
        if waiting {
            state_cell = state_cell.style(Style::default().fg(Color::Yellow));
        }
        cells.push(state_cell);
        cells.push(Cell::from(
            row.wait_ms.map(age_ms).unwrap_or_else(|| "-".into()),
        ));
        if width >= mid {
            cells.push(Cell::from(
                row.turn_ms.map(age_ms).unwrap_or_else(|| "-".into()),
            ));
            cells.push(Cell::from(
                row.activity_ms.map(age_ms).unwrap_or_else(|| "-".into()),
            ));
            cells.push(Cell::from(
                row.outcome.clone().unwrap_or_else(|| "-".into()),
            ));
        }
        if width >= wide {
            cells.push(Cell::from(
                row.cpu_util.map(cpu_util).unwrap_or_else(|| "n/a".into()),
            ));
            cells.push(Cell::from(
                row.memory.map(bytes).unwrap_or_else(|| "n/a".into()),
            ));
        }
        if selected {
            for cell in &mut cells {
                *cell = cell.clone().style(Style::default().reversed());
            }
        }
        Row::new(cells)
    }

    fn render_findings(&self, frame: &mut Frame, area: Rect, labels: &BTreeMap<String, String>) {
        let mut lines: Vec<Line> = Vec::new();
        if let Some(error) = &self.page_error {
            lines.push(Line::from(error.clone()));
        }
        if self.findings.is_empty() {
            lines.push(Line::from("no findings in the last 60 min"));
        } else {
            for (index, finding) in self.findings.iter().enumerate() {
                lines.push(self.finding_line(finding, index, labels));
            }
        }
        let list = List::new(lines).block(Block::bordered().title("Findings  last 60 min"));
        frame.render_widget(list, area);
    }

    fn finding_line(
        &self,
        finding: &Finding,
        index: usize,
        labels: &BTreeMap<String, String>,
    ) -> Line<'static> {
        let selected = self.focus == Focus::Findings && index == self.finding_cursor;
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
        if selected {
            style = style.reversed();
        }
        Line::styled(text, style)
    }

    fn render_worker(&self, frame: &mut Frame, area: Rect, id: u64) {
        let labels = self.workspace_labels();
        let mut lines: Vec<Line> = match self.rows.iter().find(|row| row.id == id) {
            Some(row) => {
                let mut lines = vec![
                    field("source", row.source.clone()),
                    field("controller", row.controller.clone()),
                    field("state", Some(worker_state(row))),
                    field("turn age", row.turn_ms.map(age_ms)),
                    field("permission wait", row.wait_ms.map(age_ms)),
                    field("last activity", row.activity_ms.map(age_ms)),
                    field("last outcome", row.outcome.clone()),
                    resource_field("memory", row.memory.map(bytes)),
                    resource_field("cpu time", row.cpu_time.map(|usec| age_ms(usec / 1000))),
                    resource_field("cpu util", row.cpu_util.map(cpu_util)),
                    resource_field("resource sample age", row.resource_age.map(age_ms)),
                    field("resource state", row.resource_state.clone()),
                ];
                if self.all {
                    let label = row
                        .workspace
                        .as_ref()
                        .and_then(|key| labels.get(key))
                        .cloned()
                        .unwrap_or_else(|| "-".into());
                    lines.insert(1, field("workspace", Some(label)));
                }
                lines
            }
            None => vec![Line::from(format!("Worker {id} is no longer live."))],
        };
        lines.push(Line::from(format!(
            "IPC in {}B/{}f  out {}B/{}f",
            self.traffic[0], self.traffic[1], self.traffic[2], self.traffic[3],
        )));
        lines.push(Line::from(format!(
            "ACP in {}B/{}f  out {}B/{}f",
            self.traffic[4], self.traffic[5], self.traffic[6], self.traffic[7],
        )));
        if self.control_target == Some(id)
            && let Some(activity) = &self.activity
        {
            lines.push(field("activity", Some(activity.clone())));
        }
        if let Some(note) = &self.control_note {
            lines.push(Line::from(note.clone()));
        }
        let footer = if self.confirm_kill.is_some() {
            format!("Kill worker {id}? y/N")
        } else if let Some(text) = &self.input {
            format!("message: {text}_")
        } else if self.control_available {
            FOOTER_DETAIL_CONTROL.to_owned()
        } else {
            format!("{FOOTER_DETAIL}  control unavailable: upgrade the daemon")
        };
        let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
        let paragraph =
            Paragraph::new(lines).block(Block::bordered().title(format!("Worker {id}")));
        frame.render_widget(paragraph, chunks[0]);
        frame.render_widget(Paragraph::new(footer), chunks[1]);
    }

    fn render_finding(&self, frame: &mut Frame, area: Rect, index: usize) {
        let labels = self.workspace_labels();
        let mut lines: Vec<Line> = Vec::new();
        if let Some(finding) = self.findings.get(index) {
            let label = finding
                .workspace
                .as_ref()
                .and_then(|key| labels.get(key))
                .cloned();
            lines.push(field("time", Some(rfc3339(u128::from(finding.at) * 1000))));
            lines.push(field("detector", Some(finding.detector.clone())));
            lines.push(field("rule", Some(finding.rule.clone())));
            lines.push(field("severity", Some(finding.severity.clone())));
            lines.push(field("source", finding.source.clone()));
            lines.push(field("workspace", label));
            for (key, value) in &finding.evidence {
                lines.push(Line::from(format!("evidence {key}={value}")));
            }
        }
        let chunks = Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).split(area);
        let paragraph = Paragraph::new(lines).block(Block::bordered().title("Finding"));
        frame.render_widget(paragraph, chunks[0]);
        frame.render_widget(Paragraph::new(FOOTER_DETAIL), chunks[1]);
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
        for finding in &self.findings {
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

/// One pass of the board loop: drain the replies, connect and send the due
/// requests, poll one slice and draw.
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
    loop {
        let now = Instant::now();
        // The replies are drained before any queued request is written, so
        // an observable disconnect or instance change revokes the queued
        // control instead of writing it to a dead or replaced backend.
        link.drain(&mut model, now);
        for demand in model.due_requests(now) {
            match demand {
                Demand::Connect => link.connect(&mut model, now),
                demand => link.send(&mut model, demand, cwd.clone()),
            }
        }
        let quit = match event::poll(WAKE) {
            Ok(true) => match event::read() {
                Ok(Event::Key(key)) if key.kind == KeyEventKind::Press => {
                    model.handle(key) == Action::Quit
                }
                Ok(_) => false,
                Err(error) => return Err(terminal_error(error)),
            },
            Ok(false) => false,
            Err(error) => return Err(terminal_error(error)),
        };
        if quit {
            return Ok(());
        }
        model.tick(now);
        terminal
            .draw(|frame| model.render(frame))
            .map_err(terminal_error)?;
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
    snapshot: Option<Op>,
    page: Option<Op>,
    page_generation: u64,
    control: Option<(ControlKind, Op)>,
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
            page: None,
            page_generation: 0,
            control: None,
        }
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

    fn send(&mut self, model: &mut Model, demand: Demand, cwd: Option<String>) {
        let Some(client) = self.client.as_ref() else {
            return;
        };
        let kind = match &demand {
            Demand::Interrupt(_) => Some(ControlKind::Interrupt),
            Demand::Kill(_) => Some(ControlKind::Kill),
            Demand::Message(..) => Some(ControlKind::Message),
            _ => None,
        };
        if let Some(kind) = kind {
            if self.control.is_some() {
                model.control_note = Some("control busy".to_owned());
                return;
            }
            let request = match &demand {
                Demand::Interrupt(worker) => Request::Interrupt {
                    cwd: cwd.clone(),
                    worker: *worker,
                },
                Demand::Kill(worker) => Request::Kill {
                    cwd: cwd.clone(),
                    worker: *worker,
                },
                Demand::Message(worker, prompt) => Request::Message {
                    cwd: cwd.clone(),
                    worker: *worker,
                    prompt: prompt.clone(),
                },
                _ => return,
            };
            match client.request(request) {
                Ok(op) => {
                    let interrupt = matches!(kind, ControlKind::Interrupt);
                    self.control = Some((kind, op));
                    if let Demand::Interrupt(worker) | Demand::Kill(worker) = &demand {
                        model.control_target = Some(*worker);
                    } else if let Demand::Message(worker, _) = &demand {
                        model.control_target = Some(*worker);
                    }
                    model.activity = None;
                    if interrupt {
                        model.control_note = Some("interrupt sent".to_owned());
                    }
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
            Demand::Connect | Demand::Interrupt(_) | Demand::Kill(_) | Demand::Message(..) => {
                return;
            }
        };
        let sent = client.request(request);
        match sent {
            Ok(op) => match &demand {
                Demand::Snapshot => self.snapshot = Some(op),
                Demand::Page(_) => {
                    self.page_generation = model.generation;
                    self.page = Some(op);
                }
                Demand::Connect => {}
                Demand::Interrupt(_) | Demand::Kill(_) | Demand::Message(..) => {}
            },
            Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
        }
    }

    /// Polls every in-flight op once. The snapshot drains first: an
    /// accepted snapshot that replaces the daemon instance retires the
    /// old instance's control op before any of its frames render or
    /// block a fresh one.
    fn drain(&mut self, model: &mut Model, now: Instant) {
        if self.snapshot.is_some() {
            let op = self.snapshot.take().expect("the op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.pending_snapshot = false;
                    if model.apply_snapshot(&value, now) {
                        self.control = None;
                    }
                }
                Ok(Some(Reply::Error { message, .. })) => {
                    model.pending_snapshot = false;
                    model.snapshot_refused(&message);
                }
                Ok(Some(_)) | Ok(None) => self.snapshot = Some(op),
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
        }
        if self.control.is_some() {
            let (kind, op) = self.control.take().expect("the control op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Update(value))) => {
                    model.activity = Some(activity_text(&value));
                    self.control = Some((kind, op));
                }
                Ok(Some(Reply::Permission {
                    action, request, ..
                })) => {
                    let declined = op.decide(&action, &request.decline()).is_ok();
                    if declined {
                        model.control_note =
                            Some("permission declined (approve via CLI)".to_owned());
                    }
                    self.control = Some((kind, op));
                }
                Ok(Some(Reply::Ok(value))) => {
                    model.control_target = None;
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
                            model.control_note = Some(format!("turn: {stop} — {answer}"));
                        }
                        ControlKind::Kill => model.control_note = Some("closed".to_owned()),
                        ControlKind::Interrupt => {
                            model.control_note = Some("interrupted".to_owned())
                        }
                    }
                }
                Ok(Some(Reply::Error { message, .. })) => {
                    model.control_target = None;
                    model.control_note = Some(format!("control failed: {}", clean(&message)));
                }
                Ok(Some(_)) | Ok(None) => self.control = Some((kind, op)),
                Err(Failure::Closed | Failure::Io(_)) => {
                    model.control_target = None;
                    self.failed(model);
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
        }
        if self.page.is_some() {
            let op = self.page.take().expect("the op is pending");
            match op.next(Duration::ZERO) {
                Ok(Some(Reply::Ok(value))) => {
                    model.pending_page = false;
                    model.apply_page(self.page_generation, &value);
                }
                Ok(Some(Reply::Error { code, message })) => {
                    model.pending_page = false;
                    model.page_fault(&code, &message);
                }
                Ok(Some(_)) | Ok(None) => self.page = Some(op),
                Err(Failure::Closed | Failure::Io(_)) => self.failed(model),
            }
        }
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
    })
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
        workspace: field_str(value, "workspace"),
        label: field_str(value, "label"),
        evidence,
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
                let cells = cells_of(line);
                cells.first().is_some_and(|cell| *cell == id.to_string())
            })
            .map(cells_of)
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

    #[test]
    fn an_instance_change_drops_the_stale_control_note_activity_and_arming() {
        let (mut model, now) = model_with_f8();
        model.control_note = Some("closed".to_owned());
        model.activity = Some("Thought: stale".to_owned());
        model.due_control = Some(Demand::Message(7, "stale".to_owned()));
        model.confirm_kill = Some(7);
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
            text.contains("IPC in 507B/4f  out 538B/8f    ACP in 1542B/11f  out 611B/5f"),
            "{text}"
        );
    }

    #[test]
    fn rows_show_wait_age_state_outcome_and_missing_samples() {
        let (model, _) = model_with_f8();
        assert_eq!(
            row_cells(&model, 7).expect("row 7"),
            [
                "7", "codex", "waiting", "1m20s", "1m35s", "1m30s", "-", "n/a", "n/a"
            ]
        );
        assert_eq!(
            row_cells(&model, 3).expect("row 3"),
            [
                "3", "pi", "busy", "-", "1m20s", "5s", "end_turn", "12.0%", "1.0MiB"
            ]
        );
        assert_eq!(
            row_cells(&model, 9).expect("row 9"),
            ["9", "-", "starting", "-", "-", "-", "-", "n/a", "n/a"]
        );
    }

    #[test]
    fn narrow_widths_drop_columns_before_state_and_wait_age() {
        let (model, _) = model_with_f8();
        let header = header_cells(&model, 109, 40);
        assert!(!header.contains(&"MEM".to_owned()), "{header:?}");
        assert!(!header.contains(&"CPU".to_owned()), "{header:?}");
        let header = header_cells(&model, 65, 40);
        assert!(!header.contains(&"OUTCOME".to_owned()), "{header:?}");
        assert!(!header.contains(&"LAST".to_owned()), "{header:?}");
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
            [
                "3", "pi", "busy", "-", "1m20s", "5s", "end_turn", "12.0%", "1.0MiB"
            ]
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
        assert!(model.findings.is_empty());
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
    fn finding_detail_shows_detector_rule_time_and_evidence() {
        let mut model = Model::new(false);
        let finding = parse_finding(&json!({
            "at": 1_795_773_600u64,
            "detector": "runtime",
            "rule": "permission_deadline",
            "severity": "warning",
            "source": "codex",
            "workspace": null,
            "label": null,
            "evidence": { "worker": 7, "elapsedMs": 80000, "limitMs": 300000 },
        }))
        .expect("the finding parses");
        model.findings = vec![finding];
        model.view = View::Finding(0);
        let text = screen(&model, 120, 40);
        assert!(text.contains("Finding"), "{text}");
        assert!(text.contains("time 2026-11-27T10:00:00.000Z"), "{text}");
        assert!(text.contains("detector runtime"), "{text}");
        assert!(text.contains("rule permission_deadline"), "{text}");
        let elapsed = text
            .find("evidence elapsedMs=80000")
            .expect("elapsed evidence");
        let worker = text.find("evidence worker=7").expect("worker evidence");
        assert!(elapsed < worker);
    }

    #[test]
    fn equal_workspace_labels_gain_a_key_suffix() {
        let now = Instant::now();
        let mut shared = Model::new(true);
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
        let text = screen(&shared, 200, 40);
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
        single_model.connected(now);
        single_model.apply_snapshot(&single, now);
        let text = screen(&single_model, 200, 40);
        assert!(text.contains("own/proj"), "{text}");
        assert!(!text.contains("own/proj#"), "{text}");
        single["workers"][0]["label"] = Value::Null;
        single["workspaces"] = json!([{ "key": "aaaa1111bbbb", "label": null }]);
        let mut bare_model = Model::new(true);
        bare_model.connected(now);
        bare_model.apply_snapshot(&single, now);
        let text = screen(&bare_model, 200, 40);
        assert!(text.contains("aaaa1111"), "{text}");
    }

    #[test]
    fn keys_switch_views_focus_and_quit() {
        let (mut model, now) = model_with_f8();
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.focus, Focus::Findings);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.focus, Focus::Workers);
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.view, View::Worker(7));
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.view, View::Main);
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
        let (mut model, _) = model_with_f8();
        model.view = View::Worker(7);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, None, "no control without the flag");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, None);
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(model.input, None);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("control unavailable: upgrade the daemon"),
            "{text}"
        );

        model.control_available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(7));
        model.handle(key(KeyCode::Char('n')));
        assert_eq!(
            model.confirm_kill, None,
            "a declined confirmation sends nothing"
        );
        assert_eq!(model.due_control, None);
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, Some(Demand::Kill(7)));
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, Some(Demand::Interrupt(7)));
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(model.input, Some(String::new()));
        for c in "notify".chars() {
            model.handle(key(KeyCode::Char(c)));
        }
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.input, None);
        assert_eq!(model.due_control, Some(Demand::Message(7, "notify".into())));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.input, None, "an empty editor cancels");
        assert_eq!(
            model.due_control,
            Some(Demand::Message(7, "notify".into())),
            "cancel leaves the earlier demand"
        );
        assert_eq!(model.handle(key(KeyCode::Char('q'))), Action::Quit);
    }

    #[test]
    fn pending_controls_die_with_the_connection_and_wait_for_a_fresh_snapshot() {
        let (mut model, now) = model_with_f8();
        model.control_available = true;
        model.view = View::Worker(9);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(9));
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.connection_lost(now);
        assert_eq!(
            model.confirm_kill, None,
            "a disconnect drops the armed confirmation"
        );
        assert_eq!(model.input, None, "a disconnect drops the editor buffer");
        assert_eq!(
            model.view,
            View::Main,
            "the stale detail closes with the connection"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, None, "the stale i queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.due_control, None, "a table Enter queues nothing");
        assert!(
            matches!(model.view, View::Worker(7)),
            "the Enter is a fresh selection of the live row"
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
            Some(7),
            "a fresh snapshot re-arms controls"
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
        model.view = View::Worker(9);
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.confirm_kill, Some(9));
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
        assert_eq!(
            model.view,
            View::Main,
            "the stale detail closes on the instance change"
        );
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(model.due_control, None, "the stale y queues nothing");
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.due_control, None, "the stale i queues nothing");
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.due_control, None, "a table Enter queues nothing");
        assert!(
            matches!(model.view, View::Worker(7)),
            "the Enter is a fresh selection of the live row"
        );
    }
}
