//! Workspace-bound sessions over supervised workers.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use crate::acp::{
    AcpError, ActiveOption, Agent, Decision, Permission, SessionStarted, StartupIdentity, TurnSink,
    TurnUsage, Update, set_nonblocking,
};
use crate::body;
use crate::launch::{self, LaunchError};
use crate::manager::{
    Manager, ManagerError, RECLAIM_LIMIT, UNIT_PREFIX, UNIT_SUFFIX, UnitEvent, UnitInfo, UnitPlan,
    read_limit_value, unit_exit, unit_outcome,
};
use crate::observe::{
    self, DeadlinePhase, Direction, Exit, Fact, Observer, Outcome, PermissionOutcome, ToolKind,
    ToolStatus, WorkerId, WorkerIdentity,
};
use crate::random_hex;
use crate::registry::{
    DuplicateReviewPolicy, FallbackTrigger, Fleet, Pick, Registry, RegistryBudgets, RegistryError,
    RegistryLimits, Selection,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    pub memory_max: u64,
    pub memory_swap_max: u64,
    pub tasks_max: u64,
    pub max_sessions: usize,
    pub max_per_workspace: Option<usize>,
    /// Maximum UTF-8 bytes allowed for a user prompt. Values configured in
    /// `registry.toml` above `ipc::MAX_FRAME` (`1 MiB`) remain capped on the
    /// wire at `MAX_FRAME` before reaching the supervisor.
    pub max_prompt_bytes: Option<usize>,
    pub max_pending_starts: usize,
    pub max_connections: usize,
    pub session_idle_ttl: Duration,
    pub review_session_idle_ttl: Duration,
    pub review_max_rounds: usize,
    pub review_window: Duration,
    pub duplicate_open_review: DuplicateReviewPolicy,
    pub connection_idle_ttl: Duration,
    pub start_timeout: Duration,
    pub turn_timeout: Duration,
    /// How long a permission request may wait inside a turn for a decision.
    pub permission_timeout: Duration,
    pub close_grace: Duration,
    pub stop_timeout: Duration,
}

fn review_max_rounds_env() -> Option<usize> {
    std::env::var("ACPORTER_REVIEW_MAX_ROUNDS")
        .ok()?
        .parse()
        .ok()
}

fn review_window_secs_env() -> Option<u64> {
    std::env::var("ACPORTER_REVIEW_WINDOW_SECS")
        .ok()?
        .parse()
        .ok()
        .filter(|&value| value > 0)
}

impl Default for Limits {
    fn default() -> Self {
        let review_max_rounds = review_max_rounds_env().unwrap_or(3);
        let review_window_secs = review_window_secs_env().unwrap_or(2 * 60 * 60);
        Self {
            memory_max: 2 * 1024 * 1024 * 1024,
            memory_swap_max: 0,
            tasks_max: 512,
            max_sessions: 16,
            max_per_workspace: None,
            max_prompt_bytes: None,
            max_pending_starts: 4,
            max_connections: 64,
            session_idle_ttl: Duration::from_secs(15 * 60),
            review_session_idle_ttl: Duration::from_secs(30 * 60),
            review_max_rounds,
            review_window: Duration::from_secs(review_window_secs),
            duplicate_open_review: DuplicateReviewPolicy::Reject,
            connection_idle_ttl: Duration::from_secs(5 * 60),
            start_timeout: Duration::from_secs(60),
            turn_timeout: Duration::from_secs(30 * 60),
            permission_timeout: Duration::from_secs(300),
            close_grace: Duration::from_secs(2),
            stop_timeout: Duration::from_secs(2),
        }
    }
}

impl Limits {
    /// Overlays TOML `[limits]` and `[budgets]` onto `self`; explicit
    /// `ACPORTER_REVIEW_*` environment overrides stay higher precedence.
    pub fn apply_registry(&mut self, limits: &RegistryLimits, budgets: &RegistryBudgets) {
        if let Some(v) = limits.max_sessions {
            self.max_sessions = v;
        }
        if let Some(v) = limits.max_per_workspace {
            self.max_per_workspace = Some(v);
        }
        if let Some(v) = limits.max_prompt_bytes {
            self.max_prompt_bytes = Some(v);
        }
        if let Some(v) = limits.idle_ttl_secs {
            self.session_idle_ttl = Duration::from_secs(v);
        }
        if let Some(v) = limits.review_idle_ttl_secs {
            self.review_session_idle_ttl = Duration::from_secs(v);
        }
        if let Some(v) = limits.turn_timeout_secs {
            self.turn_timeout = Duration::from_secs(v);
        }
        if let Some(v) = limits.start_timeout_secs {
            self.start_timeout = Duration::from_secs(v);
        }
        if let Some(v) = review_max_rounds_env().or(budgets.review_max_rounds) {
            self.review_max_rounds = v;
        }
        if let Some(v) = review_window_secs_env().or(budgets.review_window_secs) {
            self.review_window = Duration::from_secs(v);
        }
        if let Some(v) = budgets.duplicate_open_review {
            self.duplicate_open_review = v;
        }
    }
}

pub type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// Resolves one inherited environment name for a source launch.
pub type Inherited = Arc<dyn Fn(&str) -> Option<OsString> + Send + Sync>;

pub struct Config {
    pub registry: Registry,
    pub limits: Limits,
    pub state_root: PathBuf,
    pub search_path: OsString,
    pub inherited: Inherited,
    pub log: Log,
    pub observer: Arc<dyn Observer>,
}

// Telemetry carries the acp usage value, which promises `PartialEq` only,
// so the row and turn types do not claim `Eq`.
#[derive(Debug, Clone, PartialEq)]
pub struct Status {
    pub source: String,
    pub state: &'static str,
    pub model: Option<String>,
    pub agent: Option<String>,
    pub memory_bytes: Option<u64>,
    pub cpu_usec: Option<u64>,
    pub telemetry: Option<TurnTelemetry>,
}

/// Where one turn's usage numbers came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageSource {
    /// A valid usage update reached the active session during the prompt.
    AcpContext,
    /// No valid usage update reached the active session during the prompt.
    None,
}

/// The measurements of one completed turn; `spawn_ms` is set only on the
/// turn that started the worker.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnTelemetry {
    pub spawn_ms: Option<u64>,
    pub first_update_ms: Option<u64>,
    pub turn_ms: u64,
    pub cpu_usec: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub usage_source: UsageSource,
    pub usage: Option<TurnUsage>,
}

/// The answer budget every turn enforces before its answer reaches a caller.
pub const MAX_ANSWER: usize = 128 * 1024;

const TOOL_CAP: usize = 256;

/// Whether `text` is a structurally safe identity label: non-empty,
/// bounded at 128 characters, without leading or trailing whitespace,
/// free of control, bidi, and non-space whitespace characters, not a
/// session handle, and not path-like.
pub fn valid_identity_label(text: &str) -> bool {
    if text.is_empty()
        || text.chars().count() > 128
        || text.starts_with(char::is_whitespace)
        || text.ends_with(char::is_whitespace)
    {
        return false;
    }
    let bytes = text.as_bytes();
    if bytes.len() == 64
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return false;
    }
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    if text.starts_with(['.', '~']) || text.contains(['/', '\\']) || text.contains("..") {
        return false;
    }
    !text.chars().any(|character| {
        character.is_control()
            || matches!(
                character,
                '\u{061C}'
                    | '\u{200E}'
                    | '\u{200F}'
                    | '\u{202A}'..='\u{202E}'
                    | '\u{2066}'..='\u{2069}'
            )
            || (character.is_whitespace() && character != ' ')
    })
}

/// The one historical allowlisted model label; catalogs prove every
/// other label through their own bindings.
pub const LEGACY_APPROVED_MODEL: &str = "Gemini 3.8 Flash";

/// Which startup slot an approved label may fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentitySlot {
    Model,
    Role,
    Provider,
    Effort,
    Mode,
}

impl IdentitySlot {
    /// The control ids the slot may be advertised under.
    fn control_ids(self) -> &'static [&'static str] {
        match self {
            Self::Model => &["model"],
            Self::Role => &["role"],
            Self::Provider => &["provider"],
            Self::Effort => &["effort", "reasoning_effort", "thought_level"],
            Self::Mode => &["mode"],
        }
    }
}

/// The local publication approval: the catalog bindings this daemon
/// resolved itself. A label publishes only when the local registry
/// proved it or the legacy allowance covers it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdentityApproval {
    picks: BTreeSet<(String, String, Pick)>,
}

impl IdentityApproval {
    /// Indexes every catalog binding selection whose pick text is a
    /// structurally valid identity label.
    pub fn from_registry(registry: &Registry) -> Self {
        let mut picks = BTreeSet::new();
        for agent in registry.agents().filter(|agent| !agent.disabled) {
            for binding in &agent.binds {
                for selection in &binding.set {
                    let text = match &selection.pick {
                        Pick::Name(text) | Pick::Value(text) => text,
                    };
                    if valid_identity_label(text) {
                        picks.insert((
                            binding.source.clone(),
                            selection.id.clone(),
                            selection.pick.clone(),
                        ));
                    }
                }
            }
        }
        Self { picks }
    }

    /// The approved label of one active option: an approved display name
    /// wins over an approved value, and the legacy confirmed model keeps
    /// its historical allowance.
    pub fn approve_option(&self, source: &str, option: &ActiveOption) -> Option<String> {
        if let Some(name) = option.name.as_deref()
            && valid_identity_label(name)
            && ((option.control_id == "model" && name == LEGACY_APPROVED_MODEL)
                || self.picks.contains(&(
                    source.to_owned(),
                    option.control_id.clone(),
                    Pick::Name(name.to_owned()),
                )))
        {
            return Some(name.to_owned());
        }
        if valid_identity_label(&option.value)
            && self.picks.contains(&(
                source.to_owned(),
                option.control_id.clone(),
                Pick::Value(option.value.clone()),
            ))
        {
            return Some(option.value.clone());
        }
        None
    }

    /// Approves one startup identity. A catalog agent never publishes a
    /// role: its binding pinned every selection up front.
    pub fn approve_startup(
        &self,
        source: &str,
        startup: &StartupIdentity,
        is_catalog_agent: bool,
    ) -> WorkerIdentity {
        let approve = |option: Option<&ActiveOption>| {
            option.and_then(|option| self.approve_option(source, option))
        };
        WorkerIdentity {
            model: approve(startup.model.as_ref()),
            role: (!is_catalog_agent)
                .then(|| approve(startup.role.as_ref()))
                .flatten(),
            provider: approve(startup.provider.as_ref()),
            effort: approve(startup.effort.as_ref()),
            mode: approve(startup.mode.as_ref()),
        }
    }

    /// Whether `label` may fill `slot` for `source`; the collector
    /// rechecks every published identity with this.
    pub fn allows_label(&self, source: &str, slot: IdentitySlot, label: &str) -> bool {
        if !valid_identity_label(label) {
            return false;
        }
        if slot == IdentitySlot::Model && label == LEGACY_APPROVED_MODEL {
            return true;
        }
        slot.control_ids().iter().any(|control_id| {
            self.picks.contains(&(
                source.to_owned(),
                (*control_id).to_owned(),
                Pick::Name(label.to_owned()),
            )) || self.picks.contains(&(
                source.to_owned(),
                (*control_id).to_owned(),
                Pick::Value(label.to_owned()),
            ))
        })
    }
}

/// Which registration a spawn addresses: a raw source profile, or a named
/// catalog agent with an optional binding pin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Spawn {
    Source {
        source: String,
        role: Option<String>,
        fleet: Option<String>,
    },
    Agent {
        name: String,
        source: Option<String>,
        fleet: Option<String>,
    },
}

impl Spawn {
    /// The raw source of a `Source` spawn, or the binding pin of an `Agent`
    /// spawn.
    pub fn source(&self) -> Option<&str> {
        match self {
            Spawn::Source { source, .. } => Some(source),
            Spawn::Agent { source, .. } => source.as_deref(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Turn {
    pub handle: Option<String>,
    pub stop_reason: String,
    pub answer: String,
    pub telemetry: Option<TurnTelemetry>,
}

/// The cancellation token of one operation. The session binds a turn to its
/// token at admission, under the same phase lock that turns the session
/// busy: a marked token is refused instead of admitted, and a cancel acts
/// only on the turn that carries the same token, so a queued cancel never
/// reaches another operation's turn and a late cancel never lands on the
/// next one.
pub struct TurnToken {
    cancelled: AtomicBool,
}

impl Default for TurnToken {
    fn default() -> Self {
        Self::new()
    }
}

impl TurnToken {
    pub fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
        }
    }

    /// Marks this operation cancelled. Its admission is refused, and a turn
    /// that already admitted it is asked to end through `Supervisor::cancel`.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// One binding whose body could not be read; one clause of the
/// `AgentBodySkipped` fault.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodySkip {
    pub index: usize,
    pub source: String,
    pub reason: body::Reason,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Fault {
    #[error("the workspace must be an existing directory named by an absolute path")]
    InvalidWorkspace,
    #[error(transparent)]
    Launch(#[from] LaunchError),
    #[error("the session limit is reached")]
    Capacity,
    #[error("the prompt exceeds the configured limit of {limit} bytes")]
    PromptTooLarge { limit: usize },
    #[error("the session is running a turn")]
    Busy,
    #[error("no session matches this handle in the workspace")]
    UnknownHandle,
    #[error("no worker matches this id in the workspace")]
    UnknownWorker,
    #[error("no enabled agent matches this name")]
    UnknownAgent,
    #[error("the agent has no runnable binding")]
    AgentUnavailable,
    #[error("the agent has no runnable binding: {clauses}", clauses = skip_clauses(.0))]
    AgentBodySkipped(Vec<BodySkip>),
    #[error(
        "the agent has no runnable binding: {agent}: binding {index} ({binding_source}): capability `{capability}` is missing",
        binding_source = source_label(.r#source),
    )]
    AgentNoCapability {
        agent: String,
        index: usize,
        // Raw identifier: a plain `source` field is thiserror's implicit
        // error source, which a String field cannot be.
        r#source: String,
        capability: &'static str,
    },
    #[error("no configured fleet matches this name")]
    UnknownFleet,
    #[error("the requested agent or source is outside the selected fleet")]
    NotInFleet,
    #[error("the user manager cannot enforce the session limit: {prerequisite}")]
    Isolation { prerequisite: String },
    #[error("the worker failed before it was ready: {reason}")]
    StartFailed { reason: String },
    #[error("the worker ended: {reason}")]
    WorkerFailed { reason: String },
    #[error("the worker rejected the request: {code} {message}")]
    WorkerRpc { code: i64, message: String },
    #[error("the worker sent an invalid response: {reason}")]
    Protocol { reason: &'static str },
    #[error("the deadline passed")]
    Timeout,
    #[error("the session closed during the turn")]
    Cancelled,
    #[error("the answer exceeds the output budget")]
    OutputLimit,
    #[error("{reason}")]
    BudgetExceeded { reason: String },
    #[error(transparent)]
    Manager(#[from] ManagerError),
}

impl Fault {
    /// `invalid_workspace`, `launch_failed`, `unknown_source`, `unknown_agent`, `agent_unavailable`,
    /// `unknown_fleet`, `not_in_fleet`, `capacity`, `prompt_too_large`, `busy`, `unknown_handle`,
    /// `unknown_worker`, `isolation_unavailable`, `start_failed`, `worker_failed`, `worker_error`,
    /// `worker_protocol`, `timeout`, `cancelled`, `output_limit`, `budget_exceeded`,
    /// `manager_unavailable`.
    pub fn code(&self) -> &'static str {
        match self {
            Fault::InvalidWorkspace => "invalid_workspace",
            Fault::Launch(LaunchError::Registry(RegistryError::UnknownSource(_))) => {
                "unknown_source"
            }
            Fault::Launch(_) => "launch_failed",
            Fault::Capacity => "capacity",
            Fault::PromptTooLarge { .. } => "prompt_too_large",
            Fault::Busy => "busy",
            Fault::UnknownHandle => "unknown_handle",
            Fault::UnknownWorker => "unknown_worker",
            Fault::UnknownAgent => "unknown_agent",
            Fault::AgentUnavailable
            | Fault::AgentBodySkipped(_)
            | Fault::AgentNoCapability { .. } => "agent_unavailable",
            Fault::UnknownFleet => "unknown_fleet",
            Fault::NotInFleet => "not_in_fleet",
            Fault::Isolation { .. } => "isolation_unavailable",
            Fault::StartFailed { .. } => "start_failed",
            Fault::WorkerFailed { .. } => "worker_failed",
            Fault::WorkerRpc { .. } => "worker_error",
            Fault::Protocol { .. } => "worker_protocol",
            Fault::Timeout => "timeout",
            Fault::Cancelled => "cancelled",
            Fault::OutputLimit => "output_limit",
            Fault::BudgetExceeded { .. } => "budget_exceeded",
            Fault::Manager(_) => "manager_unavailable",
        }
    }
}

enum Phase {
    Starting,
    Idle { since: Instant },
    Busy,
    Closing,
    RetryClose { expected: bool },
}

/// A failed turn whose fault is known, or one where the worker ended without
/// a response and the cleanup owner supplies the terminal detail.
enum TurnError {
    Fault(Fault),
    Ended,
}

/// The terminal outcome of one completed turn.
struct TurnDone {
    stop_reason: String,
    answer: String,
    telemetry: Option<TurnTelemetry>,
}

struct Session {
    handle: String,
    unit: String,
    source: String,
    workspace: PathBuf,
    state_dir: PathBuf,
    cgroup: OnceLock<PathBuf>,
    model: OnceLock<String>,
    agent: Option<String>,
    read_only: bool,
    idle_ttl: Option<Duration>,
    max_rounds: Option<usize>,
    window: Option<Duration>,
    controller: Option<String>,
    worker: WorkerId,
    phase: Mutex<Phase>,
    /// A concurrent close waits for the launcher to hand over the manager child.
    launching: Mutex<()>,
    control: Mutex<Option<Arc<Control>>>,
    /// The token whose turn is current. Written only under the phase lock
    /// at admission, so a cancel binds to exactly one turn.
    admitted: Mutex<Option<Arc<TurnToken>>>,
}

impl Session {
    fn claim_close(&self, allow_retry: bool) -> Result<Option<Arc<Control>>, Fault> {
        let mut phase = lock(&self.phase);
        if matches!(*phase, Phase::Closing)
            || (!allow_retry && matches!(*phase, Phase::RetryClose { .. }))
        {
            return Err(Fault::UnknownHandle);
        }
        Ok(self.begin_close(&mut phase))
    }

    fn begin_close(&self, phase: &mut Phase) -> Option<Arc<Control>> {
        *phase = Phase::Closing;
        let control = lock(&self.control).take();
        if let Some(control) = &control {
            control.closing.store(true, Ordering::Release);
        }
        control
    }

    fn is_starting(&self) -> bool {
        matches!(&*lock(&self.phase), Phase::Starting)
    }
}

/// The resolved spawn: the binding that runs, its confirmed bundle, and the
/// isolation the worker needs.
struct Plan {
    source: String,
    role: Option<String>,
    bundle: Vec<Selection>,
    agent: Option<String>,
    read_only: bool,
    /// The binding's literal environment; `None` for a raw source.
    env: Option<BTreeMap<String, String>>,
    /// Path to the binding body; read lazily when the candidate runs.
    body_path: Option<String>,
    /// The 1-based index of the resolved binding; `None` for a raw source.
    index: Option<usize>,
    fallback_on: Vec<FallbackTrigger>,
    idle_ttl: Option<Duration>,
    max_rounds: Option<usize>,
    window: Option<Duration>,
}

/// One tracked tool call of the current turn; `kind` is the first kind the
/// call reported.
#[derive(Debug, Clone, Copy)]
struct Tool {
    key: u32,
    kind: Option<ToolKind>,
    last_status: Option<ToolStatus>,
}

/// The outcome and exit record of one authoritative stop.
struct UnitExit {
    outcome: String,
    exit: Exit,
}

impl UnitExit {
    fn of(info: &UnitInfo) -> Self {
        Self {
            outcome: unit_outcome(info),
            exit: unit_exit(info),
        }
    }
}

struct Control {
    agent: Agent,
    acp_session: Mutex<Option<String>>,
    waiter: Mutex<Option<Child>>,
    closing: AtomicBool,
    /// Set when a turn cancel is accepted, before its notification is
    /// written, so mid-turn refusals and outcomes see the cancel at once.
    cancel_requested: AtomicBool,
    overflow: AtomicBool,
    worker: WorkerId,
    /// Whether the worker runs the read-only mount. Its permission requests are refused.
    read_only: bool,
    /// Whether the worker's binding carried literals; a worker RPC fault
    /// then withholds the peer's message.
    literals: bool,
    began: Mutex<Option<Instant>>,
    /// Per-worker turn counter; `begin_turn` advances it from zero.
    turn: Arc<AtomicU64>,
    first_answer: AtomicBool,
    permission_total: Mutex<Duration>,
    tool_keys: Mutex<HashMap<String, Tool>>,
    /// The worker's control group, sampled at turn admission and completion.
    cgroup: PathBuf,
    /// The measurements of the last completed turn.
    telemetry: Mutex<Option<TurnTelemetry>>,
}

impl Control {
    fn cancel_requested(&self) -> bool {
        self.closing.load(Ordering::Acquire) || self.cancel_requested.load(Ordering::Acquire)
    }

    fn cancel_deadline_passed(&self) -> bool {
        self.agent
            .cancel_deadline()
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// The counter of the current turn: 1-based per worker, 0 before the
    /// first turn.
    fn turn(&self) -> u64 {
        self.turn.load(Ordering::Acquire)
    }

    /// Marks cancellation accepted and captures the generation for dispatch.
    fn begin_cancel(&self) -> Option<(u64, String)> {
        self.cancel_requested.store(true, Ordering::Release);
        lock(&self.acp_session)
            .clone()
            .map(|session_id| (self.turn(), session_id))
    }

    /// Asks the running turn to end: the worker keeps `grace` to answer its
    /// prompt before the turn ends cancelled without an answer.
    fn request_cancel(&self, grace: Duration) {
        if let Some((turn, session_id)) = self.begin_cancel() {
            self.agent.cancel(turn, &session_id, grace);
        }
    }

    /// Clears turn-scoped state under the caller's phase lock, before the
    /// phase admits cancels, so no deadline from the previous turn leaks
    /// into this one and no new cancel is erased.
    fn begin_turn(&self) {
        let turn = self.turn.fetch_add(1, Ordering::AcqRel) + 1;
        self.cancel_requested.store(false, Ordering::Release);
        // A new turn starts with no prompt frame on the wire: a cancel
        // that raced the previous turn's teardown must not slip past this
        // turn's prompt.
        self.agent.reset_cancel_gate(turn);
        self.overflow.store(false, Ordering::Release);
        *lock(&self.began) = Some(Instant::now());
        self.first_answer.store(false, Ordering::Release);
        *lock(&self.permission_total) = Duration::ZERO;
        lock(&self.tool_keys).clear();
    }
}

/// Updates the per-turn tool map for one `Update::ToolCall` notification and
/// returns the telemetry triple when the tool is new, learns its kind, or
/// changes status; duplicate ticks with unchanged status are suppressed.
fn track_tool_call(
    keys: &mut HashMap<String, Tool>,
    id: &str,
    kind: Option<&str>,
    status: Option<&str>,
) -> Option<(u32, ToolKind, ToolStatus)> {
    let next_status = ToolStatus::of(status);
    match keys.get_mut(id) {
        Some(tool) => {
            let kind_changed = tool.kind.is_none() && kind.is_some();
            if kind_changed {
                tool.kind = Some(ToolKind::of(kind));
            }
            let status_changed = tool.last_status != Some(next_status);
            tool.last_status = Some(next_status);
            (kind_changed || status_changed).then_some((
                tool.key,
                tool.kind.unwrap_or(ToolKind::Unknown),
                next_status,
            ))
        }
        None => {
            if keys.len() >= TOOL_CAP {
                Some((0, ToolKind::Unknown, next_status))
            } else {
                let key = keys.len() as u32 + 1;
                let parsed_kind = kind.map(|name| ToolKind::of(Some(name)));
                keys.insert(
                    id.to_owned(),
                    Tool {
                        key,
                        kind: parsed_kind,
                        last_status: Some(next_status),
                    },
                );
                Some((key, parsed_kind.unwrap_or(ToolKind::Unknown), next_status))
            }
        }
    }
}

/// Forwards sink events, accumulates the answer within `MAX_ANSWER`, and
/// turns overflow into an immediate turn cancel. A read-only worker's
/// permission request is refused without reaching the client.
struct Assembler<'a> {
    inner: &'a mut dyn TurnSink,
    control: &'a Control,
    observer: Arc<dyn Observer>,
    worker: WorkerId,
    answer: String,
}

impl TurnSink for Assembler<'_> {
    fn update(&mut self, update: Update) {
        self.observer.fact(Fact::Activity {
            worker: self.worker,
        });
        if let Update::Message { text } = &update {
            if !self.control.first_answer.swap(true, Ordering::AcqRel) {
                let elapsed = turn_elapsed(self.control);
                self.observer.fact(Fact::FirstAnswer {
                    worker: self.worker,
                    turn: self.control.turn(),
                    elapsed,
                });
            }
            if self.answer.len() + text.len() > MAX_ANSWER {
                self.control.overflow.store(true, Ordering::Release);
                self.control.request_cancel(Duration::ZERO);
            } else {
                self.answer.push_str(text);
            }
        }
        if let Update::ToolCall {
            id, kind, status, ..
        } = &update
        {
            let tracked = {
                let mut keys = lock(&self.control.tool_keys);
                track_tool_call(&mut keys, id, kind.as_deref(), status.as_deref())
            };
            if let Some((key, kind, status)) = tracked {
                self.observer.fact(Fact::ToolCall {
                    worker: self.worker,
                    turn: self.control.turn(),
                    key,
                    kind,
                    status,
                });
            }
        }
        self.inner.update(update);
    }

    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        if self.control.overflow.load(Ordering::Acquire) || self.control.cancel_requested() {
            return Decision::Cancel;
        }
        // Capture the option classes before the request moves into the
        // client; the decision maps back through them after the call.
        let classes: HashMap<String, PermissionOutcome> = request
            .options
            .iter()
            .map(|option| (option.id.clone(), permission_outcome(Some(&option.kind))))
            .collect();
        self.observer.fact(Fact::PermissionBegan {
            worker: self.worker,
            turn: self.control.turn(),
        });
        let began = Instant::now();
        let control = self.control;
        let mut outcome = PermissionOutcome::Other;
        let decision = if control.read_only {
            // An approved call would run outside the source's own sandbox.
            request.decline()
        } else {
            let decision = self
                .inner
                .permission(request, &|| cancelled() || control.cancel_requested());
            if self.inner.permission_expired() {
                // Expiry outranks whatever decision raced with it.
                outcome = PermissionOutcome::Expired;
                self.observer.fact(Fact::Deadline {
                    worker: self.worker,
                    turn: control.turn(),
                    phase: DeadlinePhase::Permission,
                    elapsed: began.elapsed(),
                });
            } else {
                outcome = match &decision {
                    Decision::Cancel => PermissionOutcome::Cancel,
                    Decision::Select(id) => classes
                        .get(id.as_str())
                        .copied()
                        .unwrap_or(PermissionOutcome::Other),
                };
            }
            decision
        };
        let elapsed = began.elapsed();
        *lock(&control.permission_total) += elapsed;
        self.observer.fact(Fact::PermissionEnded {
            worker: self.worker,
            turn: control.turn(),
            elapsed,
            outcome,
        });
        decision
    }
}

type ReviewKey = (PathBuf, String, String);

fn review_key(workspace: &Path, controller: Option<&str>, agent: &str) -> ReviewKey {
    (
        workspace.to_path_buf(),
        controller.unwrap_or("default").to_owned(),
        agent.to_owned(),
    )
}

struct BudgetEntry {
    window: Duration,
    stamps: VecDeque<SystemTime>,
}

struct ReviewBudget {
    rounds: Mutex<HashMap<ReviewKey, BudgetEntry>>,
    reset_file: PathBuf,
}

impl ReviewBudget {
    fn new(state_root: &Path) -> Self {
        Self {
            rounds: Mutex::new(HashMap::new()),
            reset_file: state_root.join(".budget-reset"),
        }
    }

    fn reset_mark(&self) -> Option<SystemTime> {
        fs::metadata(&self.reset_file)
            .ok()
            .and_then(|meta| meta.modified().ok())
    }

    fn check_and_record(
        &self,
        key: &ReviewKey,
        max_rounds: usize,
        window: Duration,
        now: SystemTime,
        reset_at: Option<SystemTime>,
    ) -> Result<(), Fault> {
        if max_rounds == 0 {
            return Ok(());
        }
        let agent = &key.2;
        let mut map = lock(&self.rounds);
        // Sweep dormant keys with their own window so a shorter window on
        // another admission never truncates an unrelated controller's budget.
        map.retain(|_, existing| {
            let entry_cutoff = now
                .checked_sub(existing.window)
                .unwrap_or(SystemTime::UNIX_EPOCH);
            while let Some(&front) = existing.stamps.front() {
                if front < entry_cutoff || reset_at.is_some_and(|mark| front <= mark) {
                    existing.stamps.pop_front();
                } else {
                    break;
                }
            }
            !existing.stamps.is_empty()
        });
        let cutoff = now.checked_sub(window).unwrap_or(SystemTime::UNIX_EPOCH);
        let entry = map.entry(key.clone()).or_insert_with(|| BudgetEntry {
            window,
            stamps: VecDeque::new(),
        });
        entry.window = window;
        while let Some(&front) = entry.stamps.front() {
            let expired = front < cutoff || reset_at.is_some_and(|mark| front <= mark);
            if expired {
                entry.stamps.pop_front();
            } else {
                break;
            }
        }
        if entry.stamps.len() >= max_rounds {
            let mins = window.as_secs().div_ceil(60);
            let count = entry.stamps.len();
            return Err(Fault::BudgetExceeded {
                reason: format!(
                    "review budget exceeded for `{agent}` ({count}/{max_rounds} rounds in {mins}m); \
                     escalate remaining findings to the user instead of looping (reset with `touch {}`)",
                    self.reset_file.display()
                ),
            });
        }
        entry.stamps.push_back(now);
        Ok(())
    }

    fn rollback(&self, key: &ReviewKey, stamp: SystemTime) {
        let mut map = lock(&self.rounds);
        let remove = if let Some(entry) = map.get_mut(key) {
            if let Some(pos) = entry.stamps.iter().rposition(|t| *t == stamp) {
                entry.stamps.remove(pos);
            }
            entry.stamps.is_empty()
        } else {
            false
        };
        if remove {
            map.remove(key);
        }
    }
}

/// One review round reserved before a prompt was dispatched. Dropping a
/// reservation that was never retained returns the round to the budget, so
/// every failure or cancellation before the prompt reaches the worker frees
/// it while a dispatched attempt stays charged.
struct ReviewReservation<'a> {
    budget: &'a ReviewBudget,
    key: ReviewKey,
    stamp: SystemTime,
    retained: bool,
}

impl<'a> ReviewReservation<'a> {
    fn new(budget: &'a ReviewBudget, key: ReviewKey, stamp: SystemTime) -> Self {
        Self {
            budget,
            key,
            stamp,
            retained: false,
        }
    }

    fn retain(mut self) {
        self.retained = true;
    }
}

impl Drop for ReviewReservation<'_> {
    fn drop(&mut self) {
        if !self.retained {
            self.budget.rollback(&self.key, self.stamp);
        }
    }
}

struct RuntimeConfig {
    registry: Registry,
    identity_approval: IdentityApproval,
    limits: Limits,
}

const REAPER_WORKERS: usize = 4;
const REAPER_QUEUE: usize = 64;

struct FencedObserver {
    stopped: RwLock<bool>,
    inner: Arc<dyn Observer>,
}

impl FencedObserver {
    fn new(inner: Arc<dyn Observer>) -> Self {
        Self {
            stopped: RwLock::new(false),
            inner,
        }
    }

    fn fence(&self) {
        *self.stopped.write().unwrap_or_else(PoisonError::into_inner) = true;
    }
}

impl Observer for FencedObserver {
    fn fact(&self, fact: Fact) {
        let stopped = self.stopped.read().unwrap_or_else(PoisonError::into_inner);
        if *stopped {
            return;
        }
        self.inner.fact(fact);
    }
}

struct CloseCore {
    manager: Manager,
    runtime: RwLock<Arc<RuntimeConfig>>,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    observer: Arc<FencedObserver>,
    log: Log,
}

fn create_state_dir(path: &Path) -> io::Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    if let Err(error) = fs::set_permissions(path, fs::Permissions::from_mode(0o700)) {
        let _ = fs::remove_dir(path);
        return Err(error);
    }
    Ok(())
}

/// Removes a newly created state directory unless a session takes ownership.
struct PendingStateDir {
    path: PathBuf,
    armed: bool,
}

impl PendingStateDir {
    fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingStateDir {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir(&self.path);
        }
    }
}

/// Removes a state directory tree owned by `uid`, relaxing `u+rwx` on owned
/// non-symlink directories after `PermissionDenied` and retrying once.
fn remove_state_dir(path: &Path, uid: u32) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            relax_owned_dirs(path, uid)?;
            fs::remove_dir_all(path)
        }
        Err(error) => Err(error),
    }
}

fn relax_owned_dirs(path: &Path, uid: u32) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink() || !metadata.is_dir() || metadata.uid() != uid {
        return Ok(());
    }
    let mode = metadata.mode() & 0o7777;
    if mode & 0o700 != 0o700 {
        fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o700))?;
    }
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let child = entry.path();
        let metadata = match fs::symlink_metadata(&child) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.file_type().is_symlink() || !metadata.is_dir() || metadata.uid() != uid {
            continue;
        }
        relax_owned_dirs(&child, uid)?;
    }
    Ok(())
}

fn unit_is_reclaimable(info: &UnitInfo) -> bool {
    matches!(info.load.as_str(), "not-found" | "loaded")
        && matches!(info.active.as_str(), "inactive" | "failed")
}

/// Emits `Fact::Ready` only while the session is still `Starting` and has not
/// been aborted. The phase lock is held across the transition so a concurrent
/// close cannot emit `Fact::Closed` first.
fn announce_ready(
    session: &Session,
    control: &Control,
    abort: &dyn Fn() -> bool,
    observer: &dyn Observer,
    ready: Fact,
) -> bool {
    let mut phase = lock(&session.phase);
    if abort() || !matches!(*phase, Phase::Starting) {
        return false;
    }
    control.begin_turn();
    *phase = Phase::Busy;
    observer.fact(ready);
    true
}

impl CloseCore {
    fn runtime(&self) -> Arc<RuntimeConfig> {
        Arc::clone(&self.runtime.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn finish_close(
        &self,
        session: &Session,
        control: Option<&Control>,
        expected: bool,
    ) -> Result<UnitExit, ManagerError> {
        let ended = self.shutdown(session, control).inspect_err(|error| {
            (self.log)(&format!("worker {} stop failed ({error})", session.unit));
            *lock(&session.phase) = Phase::RetryClose { expected };
        })?;
        self.observer.fact(Fact::Closed {
            worker: session.worker,
            expected,
            exit: ended.exit,
        });
        lock(&self.sessions).remove(&session.handle);
        Ok(ended)
    }

    fn close_unclaimed(&self, handle: &str) -> Result<(), Fault> {
        let session = lock(&self.sessions)
            .get(handle)
            .cloned()
            .ok_or(Fault::UnknownHandle)?;
        let launching = lock(&session.launching);
        let control = session.claim_close(false)?;
        drop(launching);
        self.finish_close(&session, control.as_deref(), true)?;
        Ok(())
    }

    fn shutdown(
        &self,
        session: &Session,
        control: Option<&Control>,
    ) -> Result<UnitExit, ManagerError> {
        if let Some(control) = control {
            control.closing.store(true, Ordering::Release);
            let session_id = lock(&control.acp_session).clone();
            if let Some(session_id) = session_id {
                control.agent.cancel_unordered(&session_id);
            }
            control.agent.close_input();
            control.agent.wait_end(self.runtime().limits.close_grace);
        }
        let stopped = self.manager.stop(&session.unit);
        if let Some(control) = control {
            join_waiter(control);
        }
        stopped?;
        let info = self.manager.show(&session.unit).unwrap_or_default();
        if info.active == "failed" {
            self.manager.reset_failed(&session.unit);
        }
        let outcome = unit_outcome(&info);
        (self.log)(&format!("worker {} ended ({outcome})", session.unit));
        remove_state_dir(&session.state_dir, self.manager.uid())
            .map_err(|source| ManagerError::Io { source })?;
        Ok(UnitExit {
            outcome,
            exit: unit_exit(&info),
        })
    }
}

type ReaperJob = Box<dyn FnOnce() + Send>;

struct ReaperState {
    queue: VecDeque<ReaperJob>,
    reserved: usize,
    active: usize,
    closed: bool,
}

struct ReaperPool {
    state: Mutex<ReaperState>,
    cv: Condvar,
    idle_cv: Condvar,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
}

struct ReaperPermit<'a> {
    pool: &'a ReaperPool,
    submitted: bool,
}

impl<'a> ReaperPermit<'a> {
    fn submit(mut self, job: ReaperJob) -> Option<(ReaperJob, ActiveGuard<'a>)> {
        self.submitted = true;
        let mut state = lock(&self.pool.state);
        state.reserved -= 1;
        if state.closed {
            state.active += 1;
            let guard = ActiveGuard(self.pool);
            drop(state);
            return Some((job, guard));
        }
        state.queue.push_back(job);
        drop(state);
        self.pool.cv.notify_one();
        None
    }
}

impl Drop for ReaperPermit<'_> {
    fn drop(&mut self) {
        if !self.submitted {
            let mut state = lock(&self.pool.state);
            state.reserved -= 1;
            let idle = state.reserved == 0 && state.active == 0 && state.queue.is_empty();
            drop(state);
            if idle {
                self.pool.idle_cv.notify_all();
            }
        }
    }
}

struct ActiveGuard<'a>(&'a ReaperPool);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.0.state);
        state.active -= 1;
        let idle = state.reserved == 0 && state.active == 0 && state.queue.is_empty();
        drop(state);
        if idle {
            self.0.idle_cv.notify_all();
        }
    }
}

impl ReaperPool {
    fn new(workers_count: usize) -> Arc<Self> {
        let pool = Arc::new(Self {
            state: Mutex::new(ReaperState {
                queue: VecDeque::new(),
                reserved: 0,
                active: 0,
                closed: false,
            }),
            cv: Condvar::new(),
            idle_cv: Condvar::new(),
            workers: Mutex::new(Vec::new()),
        });
        let mut handles = Vec::with_capacity(workers_count);
        for index in 0..workers_count {
            let shared = Arc::clone(&pool);
            let handle = thread::Builder::new()
                .name(format!("reaper-{index}"))
                .spawn(move || shared.run_worker())
                .expect("spawn reaper worker");
            handles.push(handle);
        }
        *lock(&pool.workers) = handles;
        pool
    }

    fn run_worker(&self) {
        loop {
            let job = {
                let mut state = lock(&self.state);
                loop {
                    if let Some(job) = state.queue.pop_front() {
                        state.active += 1;
                        break job;
                    }
                    if state.closed {
                        let idle =
                            state.reserved == 0 && state.active == 0 && state.queue.is_empty();
                        drop(state);
                        if idle {
                            self.idle_cv.notify_all();
                        }
                        return;
                    }
                    state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
                }
            };
            let active = ActiveGuard(self);
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
            drop(active);
        }
    }

    fn try_reserve_cap(&self, cap: usize) -> Option<ReaperPermit<'_>> {
        let mut state = lock(&self.state);
        if state.closed || state.queue.len() + state.reserved >= cap {
            return None;
        }
        state.reserved += 1;
        Some(ReaperPermit {
            pool: self,
            submitted: false,
        })
    }

    fn try_reserve(&self) -> Option<ReaperPermit<'_>> {
        self.try_reserve_cap(REAPER_QUEUE)
    }

    fn close(&self) {
        let mut state = lock(&self.state);
        state.closed = true;
        drop(state);
        self.cv.notify_all();
        self.idle_cv.notify_all();
    }

    fn wait_idle(&self, deadline: Instant) -> bool {
        let mut state = lock(&self.state);
        while state.active > 0 || !state.queue.is_empty() || state.reserved > 0 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            state = self
                .idle_cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    fn join_all(&self) {
        let handles: Vec<_> = lock(&self.workers).drain(..).collect();
        for handle in handles {
            let _ = handle.join();
        }
    }
}

pub struct Supervisor {
    core: Arc<CloseCore>,
    reaper: Arc<ReaperPool>,
    state_root: PathBuf,
    search_path: OsString,
    inherited: Inherited,
    next_worker: AtomicU64,
    stopping: AtomicBool,
    review_budget: ReviewBudget,
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.reaper.close();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn turn_elapsed(control: &Control) -> Duration {
    match lock(&control.began).as_ref() {
        Some(began) => began.elapsed(),
        None => Duration::ZERO,
    }
}

/// Canonicalizes an absolute existing directory path for workspace scoping.
pub fn canonical_workspace(path: &Path) -> Result<PathBuf, Fault> {
    canonical_dir(path)
}

fn canonical_dir(path: &Path) -> Result<PathBuf, Fault> {
    if !path.is_absolute() {
        return Err(Fault::InvalidWorkspace);
    }
    let real = fs::canonicalize(path).map_err(|_| Fault::InvalidWorkspace)?;
    if !real.is_dir() {
        return Err(Fault::InvalidWorkspace);
    }
    Ok(real)
}

/// Why a release write failed: the pipe broke, the startup deadline passed,
/// or the spawn was cancelled while the write was blocked.
enum ReleaseFailure {
    Pipe(io::Error),
    Expired,
    Cancelled,
}

const RELEASE_POLL_SLICE_MS: i32 = 50;
const REAP_BACKOFF_MS: [u64; 4] = [2, 5, 10, 20];
const STOP_RETRY_DELAY: Duration = Duration::from_millis(250);

fn write_release(
    child: &mut Child,
    payload: Option<&[u8]>,
    deadline: Instant,
    abort: &dyn Fn() -> bool,
) -> Result<(), ReleaseFailure> {
    let stdin = child.stdin.as_mut().ok_or_else(|| {
        ReleaseFailure::Pipe(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the worker stdin is closed",
        ))
    })?;
    set_nonblocking(stdin).map_err(ReleaseFailure::Pipe)?;
    // The worker gate reads the release only after containment succeeded,
    // so a slow pipe is bounded by the remaining startup deadline instead
    // of blocking forever.
    match payload {
        None => write_all(stdin, b"go\n", deadline, abort)?,
        Some(payload) => {
            let header = format!("go {}\n", payload.len());
            write_all(stdin, header.as_bytes(), deadline, abort)?;
            write_all(stdin, payload, deadline, abort)?;
        }
    }
    stdin.flush().map_err(ReleaseFailure::Pipe)
}

fn write_all(
    stdin: &mut std::process::ChildStdin,
    mut rest: &[u8],
    deadline: Instant,
    abort: &dyn Fn() -> bool,
) -> Result<(), ReleaseFailure> {
    while !rest.is_empty() {
        // A writable pipe would take the whole rest in one pass, so the
        // cancellation and deadline checks must run before every attempt,
        // not only on a blocked one.
        if abort() {
            return Err(ReleaseFailure::Cancelled);
        }
        if Instant::now() >= deadline {
            return Err(ReleaseFailure::Expired);
        }
        match stdin.write(rest) {
            Ok(0) => {
                return Err(ReleaseFailure::Pipe(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "the worker stdin accepted no bytes",
                )));
            }
            Ok(count) => rest = &rest[count..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(ReleaseFailure::Expired);
                }
                let slice = remaining
                    .as_millis()
                    .clamp(1, RELEASE_POLL_SLICE_MS as u128) as i32;
                let mut pfd = libc::pollfd {
                    fd: stdin.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                };
                // SAFETY: `pfd` references `stdin` which remains open for the call.
                let _ = unsafe { libc::poll(&mut pfd, 1, slice) };
            }
            Err(error) => return Err(ReleaseFailure::Pipe(error)),
        }
    }
    Ok(())
}

/// Waits up to 2 seconds for the `systemd-run` wrapper via `pidfd_open` +
/// `poll(2)` (with adaptive backoff fallback), then kills and reaps it.
fn reap_child(child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut pidfd = crate::manager::open_pidfd(child.id());
    let mut step = 0usize;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let _ = child.kill();
                    let _ = child.wait();
                    return;
                }
                if let Some(fd) = pidfd.as_ref() {
                    let ms = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
                    let mut pfd = libc::pollfd {
                        fd: fd.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: `pfd` points to valid `pidfd` owned for this function.
                    let ready = unsafe { libc::poll(&mut pfd, 1, ms) };
                    if ready < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted
                    {
                        pidfd = None;
                    }
                } else {
                    let delay = Duration::from_millis(REAP_BACKOFF_MS[step]);
                    step = (step + 1).min(REAP_BACKOFF_MS.len() - 1);
                    thread::sleep(delay.min(remaining));
                }
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
        }
    }
}

fn join_waiter(control: &Control) {
    let mut child = lock(&control.waiter).take();
    if let Some(child) = child.as_mut() {
        reap_child(child);
    }
}

/// Reads the first 8 KiB of a terminated manager child's stderr within one
/// second and without leaving a reader thread behind.
///
/// The worker gate holds the source until release, so this text comes from
/// `systemd-run` alone. Source stderr and environment values never reach it.
fn manager_diagnostic(child: &mut Child) -> String {
    const CAP: usize = 8192;
    let Some(mut stderr) = child.stderr.take() else {
        return String::new();
    };
    if crate::manager::set_nonblocking(&stderr).is_err() {
        return String::new();
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    while buffer.len() < CAP {
        match stderr.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => {
                let keep = (CAP - buffer.len()).min(count);
                buffer.extend_from_slice(&chunk[..keep]);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let milliseconds = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
                let mut pfd = libc::pollfd {
                    fd: stderr.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: `pfd` references `stderr`, which stays open for the call.
                let ready = unsafe { libc::poll(&mut pfd, 1, milliseconds) };
                if ready < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                    break;
                }
                if ready == 0 {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buffer).into_owned()
}

/// Keeps a few printable diagnostic lines within a fixed length.
fn sanitize_diagnostic(text: &str) -> String {
    const MAX_LINES: usize = 6;
    const MAX_LINE: usize = 200;
    let mut lines = Vec::new();
    for line in text.lines() {
        let clean: String = line
            .chars()
            .filter(|character| !character.is_control())
            .collect();
        let clean = clean.trim();
        if clean.is_empty() {
            continue;
        }
        lines.push(clean.chars().take(MAX_LINE).collect::<String>());
        if lines.len() == MAX_LINES {
            break;
        }
    }
    lines.join(" | ")
}

/// The characters a fault clause must never carry: a label holding any of
/// them reads like a command fragment instead of a name.
fn is_shell_character(character: char) -> bool {
    matches!(
        character,
        ' ' | '\t'
            | '\r'
            | '\n'
            | '|'
            | '&'
            | ';'
            | '<'
            | '>'
            | '('
            | ')'
            | '$'
            | '`'
            | '\\'
            | '"'
            | '\''
            | '*'
            | '?'
            | '~'
            | '#'
            | '!'
            | '['
            | ']'
            | '{'
            | '}'
    )
}

/// A source label lands in a fault clause; anything path-shaped,
/// shell-bearing or oversized shows the fixed placeholder instead.
fn source_label(label: &str) -> String {
    if label.contains('/')
        || label.contains('.')
        || label.chars().count() > 64
        || label.chars().any(is_shell_character)
    {
        String::from("<source>")
    } else {
        label.to_owned()
    }
}

const SKIP_CLAUSE_CAP: usize = 8;
/// The wire budget of one refusal message, including the prefix below.
const SKIP_MESSAGE_CAP: usize = 1400;
const SKIP_PREFIX: &str = "the agent has no runnable binding: ";

/// Joins the skip clauses of one refusal: the first 8 bindings, kept within
/// the fixed message budget.
fn skip_clauses(skips: &[BodySkip]) -> String {
    let mut joined = String::new();
    for skip in skips.iter().take(SKIP_CLAUSE_CAP) {
        let clause = format!(
            "binding {} ({}): body {}",
            skip.index,
            source_label(&skip.source),
            skip.reason.as_str(),
        );
        let separator = if joined.is_empty() { "" } else { "; " };
        if SKIP_PREFIX.chars().count()
            + joined.chars().count()
            + separator.chars().count()
            + clause.chars().count()
            > SKIP_MESSAGE_CAP
        {
            break;
        }
        joined.push_str(separator);
        joined.push_str(&clause);
    }
    joined
}

/// The worker controls the message of an RPC error; when the session's
/// plan carried literals, that text is replaced by this fixed description
/// so no literal can reach a diagnostic.
const WITHHELD_RPC_MESSAGE: &str = "the worker message is withheld";

fn start_fault(error: AcpError, literals: bool) -> Fault {
    match error {
        AcpError::Timeout => Fault::Timeout,
        AcpError::Rpc { code, .. } if literals => Fault::StartFailed {
            reason: format!("the worker rejected the request: {code}"),
        },
        error => Fault::StartFailed {
            reason: error.to_string(),
        },
    }
}

/// Protocol errors, a version mismatch, and an `initialize` RPC rejection end
/// startup without failover; timeout and other startup failures may fail over
/// when configured.
fn initialize_failure_fallbacks(error: &AcpError) -> bool {
    !matches!(
        error,
        AcpError::Protocol { .. } | AcpError::ProtocolVersion { .. } | AcpError::Rpc { .. }
    )
}

/// Maps a permission option kind to its allowlisted outcome class; other
/// kinds stay unclassified.
fn permission_outcome(kind: Option<&str>) -> PermissionOutcome {
    match kind {
        Some("allow_once" | "allow_always") => PermissionOutcome::Allow,
        Some("reject_once" | "reject_always") => PermissionOutcome::Reject,
        _ => PermissionOutcome::Other,
    }
}

/// Classifies a finished turn without touching any lock its callers hold.
fn outcome_of(
    result: &Result<String, AcpError>,
    control: &Control,
    abort: &dyn Fn() -> bool,
) -> Outcome {
    if control.overflow.load(Ordering::Acquire) {
        return Outcome::OutputLimit;
    }
    match result {
        Ok(stop_reason) => {
            if abort() {
                return Outcome::Cancelled;
            }
            match stop_reason.as_str() {
                "end_turn" => Outcome::EndTurn,
                "cancelled" => Outcome::Cancelled,
                _ => Outcome::Other,
            }
        }
        Err(AcpError::Timeout) => Outcome::Timeout,
        Err(AcpError::Closed | AcpError::Io { .. }) => {
            if control.closing.load(Ordering::Acquire) || control.cancel_requested() || abort() {
                Outcome::Cancelled
            } else {
                Outcome::Failed
            }
        }
        Err(AcpError::Rpc { .. }) => Outcome::WorkerError,
        Err(AcpError::Protocol { .. }) => Outcome::Protocol,
        Err(AcpError::ProtocolVersion { .. }) => Outcome::Protocol,
        Err(AcpError::SessionRejected { .. }) => Outcome::Protocol,
    }
}

fn read_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn cpu_usage(cgroup_dir: &Path) -> Option<u64> {
    let stat = fs::read_to_string(cgroup_dir.join("cpu.stat")).ok()?;
    stat.lines()
        .find_map(|line| line.strip_prefix("usage_usec "))
        .and_then(|value| value.trim().parse().ok())
}

/// One control-group sample: cumulative CPU microseconds and current
/// memory bytes.
fn resources(cgroup_dir: &Path) -> (Option<u64>, Option<u64>) {
    (
        cpu_usage(cgroup_dir),
        read_u64(&cgroup_dir.join("memory.current")),
    )
}

/// The CPU a turn added: only when both samples exist and usage did not
/// move backwards between them.
fn cpu_delta(admitted: Option<u64>, completion: Option<u64>) -> Option<u64> {
    match (admitted, completion) {
        (Some(admitted), Some(completion)) if completion >= admitted => Some(completion - admitted),
        _ => None,
    }
}

/// The unit cgroup must already enforce the requested limits; anything else
/// means the user manager cannot isolate sessions.
fn verify_limits(cgroup_dir: &Path, limits: &Limits) -> Result<(), String> {
    match read_limit_value(cgroup_dir, "memory.max") {
        Ok(Some(value)) if value == limits.memory_max => {}
        Ok(Some(value)) => {
            return Err(format!(
                "memory.max is {value}, expected {}",
                limits.memory_max
            ));
        }
        _ => return Err("the memory controller is not enabled for the user manager".into()),
    }
    match read_limit_value(cgroup_dir, "pids.max") {
        Ok(Some(value)) if value == limits.tasks_max => {}
        Ok(Some(value)) => {
            return Err(format!(
                "pids.max is {value}, expected {}",
                limits.tasks_max
            ));
        }
        _ => return Err("the task controller is not enabled for the user manager".into()),
    }
    match read_limit_value(cgroup_dir, "memory.swap.max") {
        Ok(Some(value)) if value == limits.memory_swap_max => {}
        Ok(Some(value)) => {
            return Err(format!(
                "memory.swap.max is {value}, expected {}",
                limits.memory_swap_max
            ));
        }
        Ok(None) => {
            return Err(format!(
                "memory.swap.max is max, expected {}",
                limits.memory_swap_max
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) if error.kind() == io::ErrorKind::InvalidData => {
            return Err("memory.swap.max is not a decimal limit".into());
        }
        Err(_) => return Err("memory.swap.max could not be read".into()),
    }
    Ok(())
}

/// Every worker process must cover the workspace with an exact read-only
/// mount in its own namespace, and no descendant of it may be writable;
/// anything else means the read-only plan is not isolated.
fn verify_read_only(proc: &Path, cgroup_dir: &Path, workspace: &Path) -> Result<(), String> {
    let procs = fs::read_to_string(cgroup_dir.join("cgroup.procs"))
        .map_err(|_| "no worker process exposes its mount table".to_string())?;
    let escaped = mountinfo_path(workspace);
    let prefix = if escaped == "/" {
        String::from("/")
    } else {
        format!("{escaped}/")
    };
    const NOT_READ_ONLY: &str = "the workspace mount is not read-only in the worker namespace";
    let mut tables = 0usize;
    for pid in procs.split_whitespace() {
        let Ok(table) = fs::read_to_string(proc.join(pid).join("mountinfo")) else {
            continue;
        };
        tables += 1;
        let mut effective: BTreeMap<&str, &str> = BTreeMap::new();
        for line in table.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let Some(mount) = fields.get(4).copied() else {
                continue;
            };
            let Some(options) = fields.get(5).copied() else {
                continue;
            };
            effective.insert(mount, options);
        }
        let mut exact = false;
        for (mount, options) in effective {
            if mount == escaped.as_str() {
                exact = true;
            } else if !mount.starts_with(prefix.as_str()) {
                continue;
            }
            if !options.split(',').any(|flag| flag == "ro") {
                return Err(NOT_READ_ONLY.into());
            }
        }
        if !exact {
            return Err(NOT_READ_ONLY.into());
        }
    }
    if tables == 0 {
        return Err("no worker process exposes its mount table".into());
    }
    Ok(())
}

/// Every worker process must carry a mount over the user runtime directory
/// in its own namespace; systemd mounts its inaccessible node there, and
/// anything else means a worker command could reach the user manager.
fn verify_inaccessible(proc: &Path, cgroup_dir: &Path, path: &Path) -> Result<(), String> {
    let procs = fs::read_to_string(cgroup_dir.join("cgroup.procs"))
        .map_err(|_| "no worker process exposes its mount table".to_string())?;
    let escaped = mountinfo_path(path);
    const VISIBLE: &str = "the user runtime directory is visible in the worker namespace";
    let mut tables = 0usize;
    for pid in procs.split_whitespace() {
        let Ok(table) = fs::read_to_string(proc.join(pid).join("mountinfo")) else {
            continue;
        };
        tables += 1;
        let mut seen = false;
        let mut hidden = false;
        for line in table.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.get(4).copied() != Some(escaped.as_str()) {
                continue;
            }
            seen = true;
            let root = fields.get(3).copied().unwrap_or_default();
            let options = fields.get(5).copied().unwrap_or_default();
            hidden = root != "/" && options.split(',').any(|flag| flag == "ro");
        }
        if !seen || !hidden {
            return Err(VISIBLE.into());
        }
    }
    if tables == 0 {
        return Err("no worker process exposes its mount table".into());
    }
    Ok(())
}

/// A read-only workspace path travels into one systemd unit property and
/// the mountinfo comparison, both text; a lossy conversion would mount a
/// different path, so a path outside UTF-8 or carrying control characters
/// is refused before any state or process exists.
fn read_only_workspace_prerequisite(workspace: &Path) -> Option<String> {
    let text = match workspace.to_str() {
        Some(text) => text,
        None => return Some("the read-only workspace path is not valid UTF-8".into()),
    };
    text.chars()
        .any(char::is_control)
        .then(|| "the read-only workspace path contains control characters".into())
}

/// Whether a failed unit reports the namespace setup exit: systemd ends a
/// service whose namespace cannot be built with `ExecMainCode=exited` and
/// exit status 226 (NAMESPACE).
fn namespace_setup_failed(info: &UnitInfo) -> bool {
    matches!(info.exec_main_code.trim(), "exited" | "1") && info.exec_main_status.trim() == "226"
}

/// Writes one mount point the way `/proc/<pid>/mountinfo` escapes spaces,
/// tabs, newlines, and backslashes.
fn mountinfo_path(path: &Path) -> String {
    let mut out = String::new();
    for character in path.to_string_lossy().chars() {
        match character {
            ' ' => out.push_str("\\040"),
            '\t' => out.push_str("\\011"),
            '\n' => out.push_str("\\012"),
            '\\' => out.push_str("\\134"),
            _ => out.push(character),
        }
    }
    out
}

impl Supervisor {
    pub fn start(manager: Manager, config: Config) -> Result<Supervisor, Fault> {
        let Config {
            registry,
            limits,
            state_root,
            search_path,
            inherited,
            log,
            observer,
        } = config;
        let uid = manager.uid();
        match fs::symlink_metadata(&state_root) {
            Ok(meta) => {
                let safe = meta.is_dir() && meta.uid() == uid && meta.mode() & 0o7777 == 0o700;
                if !safe {
                    return Err(Fault::StartFailed {
                        reason: "the state directory must be a 0700 directory owned by this user"
                            .into(),
                    });
                }
            }
            Err(_) => {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&state_root)
                    .map_err(|error| Fault::StartFailed {
                        reason: format!("cannot create the state directory: {error}"),
                    })?;
                fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).map_err(
                    |error| Fault::StartFailed {
                        reason: format!("cannot create the state directory: {error}"),
                    },
                )?;
            }
        }
        let units = manager.owned_units()?;
        for unit in &units {
            manager.stop(unit)?;
            manager.reset_failed(unit);
        }
        let mut directories = 0usize;
        let entries = fs::read_dir(&state_root).map_err(|error| Fault::StartFailed {
            reason: format!("cannot list the state directory: {error}"),
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| Fault::StartFailed {
                reason: format!("cannot inspect {}: {error}", state_root.display()),
            })?;
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            if !Manager::is_unit_id(name) {
                continue;
            }
            let unit = format!("{UNIT_PREFIX}{name}{UNIT_SUFFIX}");
            match manager.show(&unit) {
                Ok(info) if unit_is_reclaimable(&info) => {}
                Ok(_) | Err(_) => continue,
            }
            let meta = fs::symlink_metadata(entry.path()).map_err(|error| Fault::StartFailed {
                reason: format!("cannot inspect {}: {error}", entry.path().display()),
            })?;
            if !meta.is_dir() || meta.uid() != uid {
                continue;
            }
            if directories == RECLAIM_LIMIT {
                return Err(Fault::StartFailed {
                    reason: format!("more than {RECLAIM_LIMIT} state directories remain"),
                });
            }
            remove_state_dir(&entry.path(), uid).map_err(|error| Fault::StartFailed {
                reason: format!("cannot remove {}: {error}", entry.path().display()),
            })?;
            directories += 1;
        }
        (log)(&format!(
            "reclaimed {} worker unit(s) and {directories} state directory(s)",
            units.len()
        ));
        let review_budget = ReviewBudget::new(&state_root);
        let runtime = Arc::new(RuntimeConfig {
            identity_approval: IdentityApproval::from_registry(&registry),
            registry,
            limits,
        });
        let core = Arc::new(CloseCore {
            manager,
            runtime: RwLock::new(runtime),
            sessions: Mutex::new(HashMap::new()),
            observer: Arc::new(FencedObserver::new(observer)),
            log,
        });
        Ok(Supervisor {
            core,
            reaper: ReaperPool::new(REAPER_WORKERS),
            state_root,
            search_path,
            inherited,
            next_worker: AtomicU64::new(1),
            stopping: AtomicBool::new(false),
            review_budget,
        })
    }

    fn runtime(&self) -> Arc<RuntimeConfig> {
        self.core.runtime()
    }

    pub fn limits(&self) -> Limits {
        self.runtime().limits.clone()
    }

    /// Atomically swaps the registry, identity approval table, and limits for
    /// future spawns and reaps without disrupting running sessions.
    pub fn reload(&self, registry: Registry, limits: Limits) {
        let next = Arc::new(RuntimeConfig {
            identity_approval: IdentityApproval::from_registry(&registry),
            registry,
            limits,
        });
        *self
            .core
            .runtime
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next;
    }

    /// The `.service` unit of this daemon when it runs under the user manager.
    pub fn daemon_unit(&self) -> Option<&str> {
        self.core.manager.daemon_unit()
    }

    /// Whether a caller control group is one of this supervisor's workers
    /// or below one. `Path::starts_with` compares path components, so a
    /// sub-cgroup of a worker unit matches and a longer sibling name does
    /// not.
    pub fn owns_worker(&self, control_group: &str) -> bool {
        let caller = self.core.manager.cgroup_path(control_group);
        let sessions = lock(&self.core.sessions);
        sessions.values().any(|session| {
            session
                .cgroup
                .get()
                .is_some_and(|worker| caller.starts_with(worker))
        })
    }

    /// Returns the registered session's `(source, agent, controller)` labels
    /// when `handle` belongs to canonical `workspace`.
    pub fn session_labels(
        &self,
        handle: &str,
        workspace: &Path,
    ) -> Option<(String, Option<String>, Option<String>)> {
        let workspace = canonical_dir(workspace).ok()?;
        self.session_labels_canonical(handle, &workspace)
    }

    /// Same as `session_labels` when the caller already canonicalized `workspace`.
    pub fn session_labels_canonical(
        &self,
        handle: &str,
        canonical_workspace: &Path,
    ) -> Option<(String, Option<String>, Option<String>)> {
        let sessions = lock(&self.core.sessions);
        let session = sessions
            .get(handle)
            .filter(|session| session.workspace == canonical_workspace)?;
        Some((
            session.source.clone(),
            session.agent.clone(),
            session.controller.clone(),
        ))
    }

    pub fn worker_session(
        &self,
        worker: WorkerId,
        workspace: Option<&Path>,
    ) -> Result<(String, PathBuf), Fault> {
        let wanted = match workspace {
            Some(path) => Some(canonical_dir(path)?),
            None => None,
        };
        let sessions = lock(&self.core.sessions);
        let session = sessions
            .values()
            .find(|session| session.worker == worker)
            .filter(|session| {
                !matches!(
                    *lock(&session.phase),
                    Phase::Closing | Phase::RetryClose { .. }
                )
            })
            .filter(|session| wanted.as_ref().is_none_or(|dir| session.workspace == *dir))
            .ok_or(Fault::UnknownWorker)?;
        Ok((session.handle.clone(), session.workspace.clone()))
    }

    /// Resolves one spawn to ordered candidate bindings. A pin names one
    /// binding; without a pin all resolvable qualified bindings are returned in
    /// priority order so `spawn` can fall over on configured `fallback_on`
    /// faults.
    fn plan_candidates(&self, registry: &Registry, spawn: &Spawn) -> Result<Vec<Plan>, Fault> {
        let fleet = match spawn {
            Spawn::Source { fleet, .. } | Spawn::Agent { fleet, .. } => match fleet {
                None => &Fleet::DEFAULT,
                Some(name) => registry.fleet(name).ok_or(Fault::UnknownFleet)?,
            },
        };
        match spawn {
            Spawn::Source { source, role, .. } => {
                if !fleet.allows_source(source) && registry.source(source).is_ok() {
                    return Err(Fault::NotInFleet);
                }
                Ok(vec![Plan {
                    source: source.clone(),
                    role: role.clone(),
                    bundle: Vec::new(),
                    agent: None,
                    read_only: false,
                    env: None,
                    body_path: None,
                    index: None,
                    fallback_on: Vec::new(),
                    idle_ttl: None,
                    max_rounds: None,
                    window: None,
                }])
            }
            Spawn::Agent { name, source, .. } => {
                let agent = registry
                    .agent(name)
                    .filter(|agent| !agent.disabled)
                    .ok_or(Fault::UnknownAgent)?;
                if !fleet.allows_agent(name) {
                    return Err(Fault::NotInFleet);
                }
                let mut candidates = Vec::new();
                for (position, binding) in agent.binds.iter().enumerate() {
                    if let Some(pin) = source
                        && binding.source != *pin
                    {
                        continue;
                    }
                    if !fleet.allows_source(&binding.source) {
                        if source.is_some() {
                            return Err(Fault::NotInFleet);
                        }
                        continue;
                    }
                    if !registry.binding_is_qualified(agent, binding)
                        || launch::resolvable(registry, &binding.source, &self.search_path).is_err()
                    {
                        continue;
                    }
                    candidates.push(Plan {
                        source: binding.source.clone(),
                        role: None,
                        bundle: binding.set.clone(),
                        agent: Some(agent.name.clone()),
                        read_only: agent.read_only,
                        env: binding.env.clone(),
                        body_path: binding.body.clone(),
                        index: Some(position + 1),
                        fallback_on: if source.is_some() {
                            Vec::new()
                        } else {
                            agent.fallback_on.clone()
                        },
                        idle_ttl: agent.idle_ttl_secs.map(Duration::from_secs),
                        max_rounds: agent.max_rounds,
                        window: agent.window_secs.map(Duration::from_secs),
                    });
                }
                if candidates.is_empty() {
                    Err(Fault::AgentUnavailable)
                } else {
                    Ok(candidates)
                }
            }
        }
    }

    /// Spawns one worker for a raw source or a catalog agent and runs the
    /// first prompt; an unknown agent, an unavailable binding, or a refused
    /// selection reclaims the worker, and a read-only plan whose workspace
    /// path cannot travel through the unit property is refused as
    /// isolation. `controller` records the parent host the spawning
    /// connection came from, for the board's grouping only.
    pub fn spawn(
        &self,
        sink: &mut dyn TurnSink,
        spawn: &Spawn,
        workspace: &Path,
        prompt: &str,
        abort: &dyn Fn() -> bool,
        controller: Option<&str>,
    ) -> Result<Turn, Fault> {
        let abort = || self.is_stopping() || abort();
        if abort() {
            return Err(Fault::Cancelled);
        }
        let workspace = canonical_dir(workspace)?;
        let runtime = self.runtime();
        if let Some(limit) = runtime.limits.max_prompt_bytes
            && prompt.len() > limit
        {
            return Err(Fault::PromptTooLarge { limit });
        }
        let mut rejected = false;
        {
            let sessions = lock(&self.core.sessions);
            let starting = sessions.values().filter(|s| s.is_starting()).count();
            let in_workspace = sessions
                .values()
                .filter(|s| s.workspace == workspace)
                .count();
            if starting >= runtime.limits.max_pending_starts
                || sessions.len() >= runtime.limits.max_sessions
                || runtime
                    .limits
                    .max_per_workspace
                    .is_some_and(|max| in_workspace >= max)
            {
                rejected = true;
            }
        }
        if rejected {
            self.core.observer.fact(Fact::Capacity {
                workspace: workspace.clone(),
            });
            return Err(Fault::Capacity);
        }
        let candidates = self.plan_candidates(&runtime.registry, spawn)?;
        if abort() {
            return Err(Fault::Cancelled);
        }
        let mut body_skips = Vec::new();
        let mut last_fault = None;
        let mut pending_fallback: Option<PendingFallback> = None;
        let mut idx = 0;
        while idx < candidates.len() {
            let candidate = &candidates[idx];
            let body_text = match candidate.body_path.as_deref() {
                None => None,
                Some(path) => match body::read(Path::new(path)) {
                    Ok(text) => Some(text),
                    Err(reason) => {
                        if let (Some(agent_name), Some(index)) =
                            (candidate.agent.as_deref(), candidate.index)
                        {
                            (self.core.log)(&format!(
                                "agent {agent_name} skipped binding {index} ({}): body {}",
                                source_label(&candidate.source),
                                reason.as_str(),
                            ));
                            body_skips.push(BodySkip {
                                index,
                                source: candidate.source.clone(),
                                reason,
                            });
                        }
                        idx += 1;
                        continue;
                    }
                },
            };
            if let Some(pending) = pending_fallback.take()
                && let Some(agent_name) = pending.agent
            {
                (self.core.log)(&format!(
                    "agent {agent_name} failed over from {} to {} ({})",
                    source_label(&pending.from_source),
                    source_label(&candidate.source),
                    pending.reason,
                ));
                self.core.observer.fact(Fact::Fallback {
                    workspace: workspace.clone(),
                    agent: agent_name,
                    controller: controller.map(str::to_owned),
                    from_source: pending.from_source,
                    to_source: candidate.source.clone(),
                    reason: pending.reason,
                });
            }
            let has_next = idx + 1 < candidates.len();
            let defer_started = has_next && !candidate.fallback_on.is_empty();
            let mut wrapper = FallbackSink {
                inner: sink,
                defer_started,
                pending_started: None,
                committed: false,
            };
            let result = self.spawn_plan(
                &runtime,
                &mut wrapper,
                candidate,
                body_text.as_deref(),
                &workspace,
                prompt,
                &abort,
                controller,
            );
            match result {
                Ok(turn) => {
                    wrapper.flush_started();
                    return Ok(turn);
                }
                Err(failure) => {
                    if has_next
                        && !wrapper.committed
                        && spawn_failure_triggers(&failure, &candidate.fallback_on)
                    {
                        pending_fallback = Some(PendingFallback {
                            from_source: candidate.source.clone(),
                            agent: candidate.agent.clone(),
                            reason: failure.fault.code().to_owned(),
                        });
                        last_fault = Some(failure.fault);
                        idx += 1;
                        continue;
                    }
                    return Err(failure.fault);
                }
            }
        }
        if let Some(fault) = last_fault {
            Err(fault)
        } else if !body_skips.is_empty() {
            Err(Fault::AgentBodySkipped(body_skips))
        } else {
            Err(Fault::AgentUnavailable)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_plan(
        &self,
        runtime: &RuntimeConfig,
        sink: &mut dyn TurnSink,
        resolved: &Plan,
        body_text: Option<&str>,
        workspace: &Path,
        prompt: &str,
        abort: &dyn Fn() -> bool,
        controller: Option<&str>,
    ) -> Result<Turn, SpawnFailure> {
        let failure = |fault: Fault| SpawnFailure {
            fault,
            may_fallback: true,
        };
        if resolved.read_only
            && let Some(prerequisite) = read_only_workspace_prerequisite(workspace)
        {
            return Err(failure(Fault::Isolation { prerequisite }));
        }
        let exe = std::env::current_exe().map_err(|_| {
            failure(Fault::StartFailed {
                reason: "cannot locate the daemon executable".into(),
            })
        })?;
        let missing_random = || {
            failure(Fault::StartFailed {
                reason: "cannot read the system random source".into(),
            })
        };
        let id = random_hex(16).ok_or_else(&missing_random)?;
        let handle = random_hex(32).ok_or_else(missing_random)?;
        let unit = format!("{UNIT_PREFIX}{id}{UNIT_SUFFIX}");
        let state_dir = self.state_root.join(&id);
        let empty: BTreeMap<String, String> = BTreeMap::new();
        let literals = resolved.env.as_ref().unwrap_or(&empty);
        let command = launch::command_with(
            &runtime.registry,
            &resolved.source,
            &self.search_path,
            &state_dir,
            |name| (self.inherited)(name),
            literals,
        )
        .map_err(|e| failure(e.into()))?;
        let payload = match (!literals.is_empty()).then(|| serde_json::to_vec(&literals)) {
            Some(Ok(bytes)) => Some(bytes),
            Some(Err(_)) => {
                return Err(failure(Fault::StartFailed {
                    reason: "cannot release the worker gate".into(),
                }));
            }
            None => None,
        };
        let mut gate_argv = vec![exe.into_os_string(), OsString::from("gate")];
        let mut env = Vec::new();
        for (name, value) in command.get_envs() {
            let Some(value) = value else { continue };
            // Literals travel on the release pipe only; their names still
            // reach the gate so the payload keys are authorized there.
            if !name
                .to_str()
                .is_some_and(|text| literals.contains_key(text))
            {
                env.push((name.to_os_string(), value.to_os_string()));
            }
            gate_argv.push(OsString::from("--env"));
            gate_argv.push(name.to_os_string());
        }
        gate_argv.push(OsString::from("--"));
        gate_argv.push(command.get_program().to_os_string());
        gate_argv.extend(command.get_args().map(|arg| arg.to_os_string()));
        let plan = UnitPlan {
            memory_max: runtime.limits.memory_max,
            memory_swap_max: runtime.limits.memory_swap_max,
            tasks_max: runtime.limits.tasks_max,
            stop_timeout: runtime.limits.stop_timeout,
            bind_to: self.core.manager.daemon_unit().map(str::to_string),
            workspace: workspace.to_path_buf(),
            read_only: resolved.read_only.then(|| workspace.to_path_buf()),
            inaccessible: if resolved.read_only {
                vec![self.core.manager.user_runtime_dir()]
            } else {
                Vec::new()
            },
        };
        let worker = self.next_worker.fetch_add(1, Ordering::Relaxed);
        let session = Arc::new(Session {
            handle: handle.clone(),
            unit: unit.clone(),
            source: resolved.source.clone(),
            workspace: workspace.to_path_buf(),
            state_dir: state_dir.clone(),
            cgroup: OnceLock::new(),
            model: OnceLock::new(),
            agent: resolved.agent.clone(),
            read_only: resolved.read_only,
            idle_ttl: resolved.idle_ttl,
            max_rounds: resolved.max_rounds,
            window: resolved.window,
            controller: controller.map(str::to_owned),
            worker,
            phase: Mutex::new(Phase::Starting),
            launching: Mutex::new(()),
            control: Mutex::new(None),
            admitted: Mutex::new(None),
        });
        let effective_max_rounds = resolved
            .max_rounds
            .unwrap_or(runtime.limits.review_max_rounds);
        let effective_window = resolved.window.unwrap_or(runtime.limits.review_window);
        let review_agent = resolved
            .agent
            .as_deref()
            .unwrap_or(resolved.source.as_str());
        let reset_at = (resolved.read_only && effective_max_rounds > 0)
            .then(|| self.review_budget.reset_mark())
            .flatten();
        create_state_dir(&state_dir).map_err(|error| {
            failure(Fault::StartFailed {
                reason: format!("cannot create the state directory: {error}"),
            })
        })?;
        let mut state_dir_claim = PendingStateDir::new(&state_dir);
        let launching = lock(&session.launching);
        let mut capacity = false;
        let mut reservation: Option<ReviewReservation<'_>> = None;
        {
            let mut sessions = lock(&self.core.sessions);
            if self.is_stopping() {
                return Err(failure(Fault::Cancelled));
            }
            let starting = sessions.values().filter(|s| s.is_starting()).count();
            let in_workspace = sessions
                .values()
                .filter(|s| s.workspace == workspace)
                .count();
            if starting >= runtime.limits.max_pending_starts
                || sessions.len() >= runtime.limits.max_sessions
                || runtime
                    .limits
                    .max_per_workspace
                    .is_some_and(|max| in_workspace >= max)
            {
                capacity = true;
            } else {
                if resolved.read_only && effective_max_rounds > 0 {
                    if runtime.limits.duplicate_open_review == DuplicateReviewPolicy::Reject
                        && let Some(existing) = sessions.values().find(|s| {
                            s.read_only
                                && s.workspace == workspace
                                && s.agent.as_deref().unwrap_or(s.source.as_str()) == review_agent
                                && s.controller.as_deref() == controller
                                && !matches!(
                                    *lock(&s.phase),
                                    Phase::Closing | Phase::RetryClose { .. }
                                )
                        })
                    {
                        return Err(failure(Fault::BudgetExceeded {
                            reason: format!(
                                "review agent `{review_agent}` already has open handle `{}` in this workspace; \
                                 reuse it via acp_send with the incremental diff instead of cold-spawning a duplicate reviewer",
                                existing.handle
                            ),
                        }));
                    }
                    let key = review_key(workspace, controller, review_agent);
                    let now = SystemTime::now();
                    self.review_budget
                        .check_and_record(
                            &key,
                            effective_max_rounds,
                            effective_window,
                            now,
                            reset_at,
                        )
                        .map_err(failure)?;
                    reservation = Some(ReviewReservation::new(&self.review_budget, key, now));
                }
                sessions.insert(handle.clone(), session.clone());
                state_dir_claim.disarm();
            }
        }
        if capacity {
            self.core.observer.fact(Fact::Capacity {
                workspace: workspace.to_path_buf(),
            });
            return Err(failure(Fault::Capacity));
        }
        let launched = Instant::now();
        self.core.observer.fact(Fact::Starting {
            worker,
            source: resolved.source.clone(),
            workspace: workspace.to_path_buf(),
            controller: controller.map(str::to_owned),
            agent: resolved.agent.clone(),
        });
        let mut child = match self.core.manager.start(&unit, &gate_argv, &env, &plan) {
            Ok(child) => child,
            Err(error) => {
                self.release(&session, false);
                return Err(failure(Fault::StartFailed {
                    reason: format!("cannot start {unit}: {error}"),
                }));
            }
        };
        if abort() {
            let _ = self.abandon(&session, &mut child, true);
            return Err(failure(Fault::Cancelled));
        }
        let start_deadline = Instant::now() + runtime.limits.start_timeout;
        let cgroup = match self
            .core
            .manager
            .wait_active(&unit, start_deadline, launched, abort)
        {
            Ok(cgroup) => cgroup,
            Err(UnitEvent::Failed) => {
                let info = self.core.manager.show(&unit).unwrap_or_default();
                let diagnostic = self.abandon(&session, &mut child, false);
                let mut detail = format!(
                    "worker {unit} start failed (unit {}/{} result {})",
                    info.load, info.active, info.result
                );
                if !diagnostic.is_empty() {
                    detail.push_str(": ");
                    detail.push_str(&diagnostic);
                }
                (self.core.log)(&detail);
                if resolved.read_only && namespace_setup_failed(&info) {
                    return Err(failure(Fault::Isolation {
                        prerequisite: "the worker unit could not set up its namespace \
                                      (systemd exit status 226)"
                            .into(),
                    }));
                }
                return Err(failure(Fault::StartFailed {
                    reason: format!("unit {}", info.result),
                }));
            }
            Err(UnitEvent::Timeout) => {
                if abort() {
                    let _ = self.abandon(&session, &mut child, true);
                    return Err(failure(Fault::Cancelled));
                }
                self.startup_deadline(worker, 0, launched);
                let diagnostic = self.abandon(&session, &mut child, false);
                if !diagnostic.is_empty() {
                    (self.core.log)(&format!("worker {unit} start timed out: {diagnostic}"));
                }
                return Err(failure(Fault::Timeout));
            }
        };
        let cgroup_dir = self
            .core
            .manager
            .cgroup_path(cgroup.to_string_lossy().as_ref());
        if let Err(reason) = verify_limits(&cgroup_dir, &runtime.limits) {
            let _ = self.abandon(&session, &mut child, false);
            return Err(failure(Fault::Isolation {
                prerequisite: reason,
            }));
        }
        if resolved.read_only
            && let Err(prerequisite) = verify_read_only(Path::new("/proc"), &cgroup_dir, workspace)
        {
            let _ = self.abandon(&session, &mut child, false);
            return Err(failure(Fault::Isolation { prerequisite }));
        }
        if resolved.read_only
            && let Err(prerequisite) = verify_inaccessible(
                Path::new("/proc"),
                &cgroup_dir,
                &self.core.manager.user_runtime_dir(),
            )
        {
            let _ = self.abandon(&session, &mut child, false);
            return Err(failure(Fault::Isolation { prerequisite }));
        }
        let _ = session.cgroup.set(cgroup_dir.clone());
        if abort() {
            let _ = self.abandon(&session, &mut child, true);
            return Err(failure(Fault::Cancelled));
        }
        match write_release(&mut child, payload.as_deref(), start_deadline, abort) {
            Ok(()) => {}
            Err(ReleaseFailure::Cancelled) => {
                let _ = self.abandon(&session, &mut child, true);
                return Err(failure(Fault::Cancelled));
            }
            Err(ReleaseFailure::Pipe(error)) => {
                (self.core.log)(&format!("cannot release the worker gate: {error}"));
                let _ = self.abandon(&session, &mut child, false);
                return Err(failure(Fault::StartFailed {
                    reason: "cannot release the worker gate".into(),
                }));
            }
            Err(ReleaseFailure::Expired) => {
                if abort() {
                    let _ = self.abandon(&session, &mut child, true);
                    return Err(failure(Fault::Cancelled));
                }
                self.startup_deadline(worker, 0, launched);
                let _ = self.abandon(&session, &mut child, false);
                return Err(failure(Fault::Timeout));
            }
        }
        let turn = Arc::new(AtomicU64::new(0));
        let transfers: observe::TransferSink = {
            let observer = Arc::clone(&self.core.observer);
            let turn = Arc::clone(&turn);
            Arc::new(move |transfer: observe::Transfer| {
                if transfer.direction == Direction::Out && transfer.retries > 0 {
                    observer.fact(Fact::Backpressure {
                        worker,
                        turn: turn.load(Ordering::Acquire),
                    });
                }
                observer.fact(Fact::Transfer {
                    worker,
                    direction: transfer.direction,
                    bytes: transfer.bytes,
                    frames: transfer.frames,
                });
            })
        };
        let agent = match Agent::from_child(&mut child, transfers) {
            Ok(agent) => agent,
            Err(error) => {
                let _ = self.abandon(&session, &mut child, false);
                return Err(failure(Fault::StartFailed {
                    reason: format!("cannot connect to the worker: {error}"),
                }));
            }
        };
        let control = Arc::new(Control {
            agent,
            acp_session: Mutex::new(None),
            waiter: Mutex::new(Some(child)),
            closing: AtomicBool::new(false),
            cancel_requested: AtomicBool::new(false),
            overflow: AtomicBool::new(false),
            worker,
            turn,
            read_only: resolved.read_only,
            literals: !literals.is_empty(),
            began: Mutex::new(None),
            first_answer: AtomicBool::new(false),
            permission_total: Mutex::new(Duration::ZERO),
            tool_keys: Mutex::new(HashMap::new()),
            cgroup: cgroup_dir,
            telemetry: Mutex::new(None),
        });
        *lock(&session.control) = Some(control.clone());
        drop(launching);
        let remaining = || start_deadline.saturating_duration_since(Instant::now());
        if let Err(error) = control.agent.initialize(remaining(), abort) {
            if abort() && matches!(error, AcpError::Closed) {
                self.release(&session, true);
                return Err(failure(Fault::Cancelled));
            }
            if matches!(error, AcpError::Timeout) {
                self.startup_deadline(control.worker, control.turn(), launched);
            }
            let may_fallback = initialize_failure_fallbacks(&error);
            let fault = start_fault(error, !literals.is_empty());
            self.release(&session, false);
            return Err(SpawnFailure {
                fault,
                may_fallback,
            });
        }
        if body_text.is_some()
            && let (Some(agent), Some(index)) = (resolved.agent.clone(), resolved.index)
            && !control.agent.session_capability("systemPrompt")
        {
            self.release(&session, false);
            return Err(failure(Fault::AgentNoCapability {
                agent,
                index,
                r#source: resolved.source.clone(),
                capability: "systemPrompt",
            }));
        }
        let opened = if resolved.agent.is_some() {
            control.agent.new_session_with_bundle(
                workspace,
                &resolved.bundle,
                body_text,
                remaining(),
                abort,
            )
        } else {
            control.agent.new_session_with_role(
                workspace,
                resolved.role.as_deref(),
                remaining(),
                abort,
            )
        };
        let ready_ms;
        match opened {
            Ok((session_id, startup)) => {
                *lock(&control.acp_session) = Some(session_id);
                let identity = runtime.identity_approval.approve_startup(
                    &resolved.source,
                    &startup,
                    resolved.agent.is_some(),
                );
                if let Some(name) = identity.model.as_deref() {
                    let _ = session.model.set(name.to_owned());
                }
                let ready = launched.elapsed();
                let ready_fact = Fact::Ready {
                    worker,
                    elapsed: ready,
                    identity,
                    read_only: resolved.read_only,
                };
                if !announce_ready(
                    &session,
                    &control,
                    abort,
                    self.core.observer.as_ref(),
                    ready_fact,
                ) {
                    self.release(&session, true);
                    return Err(failure(Fault::Cancelled));
                }
                ready_ms = Some(ready.as_millis() as u64);
            }
            Err(error) => {
                if abort() && matches!(error, AcpError::Closed) {
                    self.release(&session, true);
                    return Err(failure(Fault::Cancelled));
                }
                if matches!(error, AcpError::Timeout) {
                    self.startup_deadline(control.worker, control.turn(), launched);
                }
                self.release(&session, false);
                return Err(failure(match error {
                    AcpError::Protocol { reason } if resolved.agent.is_some() => {
                        Fault::Protocol { reason }
                    }
                    error => start_fault(error, !literals.is_empty()),
                }));
            }
        }
        let turn_number = control.turn();
        (self.core.log)(&format!(
            "worker {unit} started as {}",
            sanitize_diagnostic(&resolved.source)
        ));
        self.core.observer.fact(Fact::TurnBegan {
            worker,
            turn: turn_number,
            warm: false,
            prompt_bytes: prompt.len() as u64,
        });
        sink.started(&SessionStarted {
            handle: &handle,
            worker,
            source: &session.source,
            agent: session.agent.as_deref(),
            model: session.model.get().map(String::as_str),
        });
        let result = self.run_turn(&control, prompt, sink, abort, ready_ms);
        if control.agent.prompt_dispatched(turn_number)
            && let Some(reservation) = reservation.take()
        {
            reservation.retain();
        }
        match result {
            Ok(done) => {
                self.set_idle(&session);
                Ok(Turn {
                    handle: Some(handle),
                    stop_reason: done.stop_reason,
                    answer: done.answer,
                    telemetry: done.telemetry,
                })
            }
            Err(TurnError::Fault(Fault::Cancelled)) if control.closing.load(Ordering::Acquire) => {
                Err(failure(Fault::Cancelled))
            }
            Err(TurnError::Ended) => Err(failure(Fault::WorkerFailed {
                reason: self.release(&session, false),
            })),
            Err(TurnError::Fault(error)) => {
                self.release(&session, matches!(error, Fault::Cancelled));
                Err(failure(error))
            }
        }
    }

    /// Sends one follow-up prompt to an idle session. Admission turns the
    /// session busy under the phase lock; `abort()` true before admission
    /// refuses the turn with `Fault::Cancelled`.
    pub fn send(
        &self,
        sink: &mut dyn TurnSink,
        handle: &str,
        workspace: &Path,
        prompt: &str,
        abort: &dyn Fn() -> bool,
    ) -> Result<Turn, Fault> {
        self.send_with(sink, handle, workspace, prompt, None, abort)
    }

    /// The daemon-facing variant: `token` is bound to the admitted turn
    /// under the phase lock, so `cancel_with_token` reaches exactly the
    /// turn this call started. A token already marked cancelled refuses
    /// the admission with `Fault::Cancelled`.
    pub fn send_with_token(
        &self,
        sink: &mut dyn TurnSink,
        handle: &str,
        workspace: &Path,
        prompt: &str,
        token: &Arc<TurnToken>,
        abort: &dyn Fn() -> bool,
    ) -> Result<Turn, Fault> {
        self.send_with(sink, handle, workspace, prompt, Some(token), abort)
    }

    fn send_with(
        &self,
        sink: &mut dyn TurnSink,
        handle: &str,
        workspace: &Path,
        prompt: &str,
        token: Option<&Arc<TurnToken>>,
        abort: &dyn Fn() -> bool,
    ) -> Result<Turn, Fault> {
        let workspace = canonical_dir(workspace)?;
        let reset_at = self.review_budget.reset_mark();
        let mut reservation: Option<ReviewReservation<'_>> = None;
        let (session, control, busy) = {
            let sessions = lock(&self.core.sessions);
            if self.is_stopping() {
                return Err(Fault::Cancelled);
            }
            let session = sessions
                .get(handle)
                .filter(|session| session.workspace == workspace)
                .cloned()
                .ok_or(Fault::UnknownHandle)?;
            let runtime = self.runtime();
            if let Some(limit) = runtime.limits.max_prompt_bytes
                && prompt.len() > limit
            {
                return Err(Fault::PromptTooLarge { limit });
            }
            let control = lock(&session.control).clone().ok_or(Fault::UnknownHandle)?;
            let mut busy = None;
            {
                let mut phase = lock(&session.phase);
                match &*phase {
                    Phase::Idle { .. } => {
                        // Admission and the token bind share the phase lock:
                        // a cancelled operation never turns the session
                        // busy, and the token a turn admits is exactly the
                        // one a cancel can stop.
                        if token.is_some_and(|token| token.is_cancelled()) || abort() {
                            return Err(Fault::Cancelled);
                        }
                        if session.read_only {
                            let agent_name =
                                session.agent.as_deref().unwrap_or(session.source.as_str());
                            let max_rounds = session
                                .max_rounds
                                .unwrap_or(runtime.limits.review_max_rounds);
                            let window = session.window.unwrap_or(runtime.limits.review_window);
                            let key = review_key(
                                &session.workspace,
                                session.controller.as_deref(),
                                agent_name,
                            );
                            let now = SystemTime::now();
                            self.review_budget
                                .check_and_record(&key, max_rounds, window, now, reset_at)?;
                            reservation =
                                Some(ReviewReservation::new(&self.review_budget, key, now));
                        }
                        control.begin_turn();
                        // Every admission rebinds the slot, so a turn sent
                        // without a token clears it and a late token cancel
                        // can never spill onto that turn.
                        *lock(&session.admitted) = token.cloned();
                        *phase = Phase::Busy;
                    }
                    Phase::Busy => busy = Some(session.worker),
                    Phase::Starting | Phase::Closing | Phase::RetryClose { .. } => {
                        return Err(Fault::UnknownHandle);
                    }
                }
            }
            (session, control, busy)
        };
        if let Some(worker) = busy {
            self.core.observer.fact(Fact::Busy { worker });
            return Err(Fault::Busy);
        }
        let turn = control.turn();
        self.core.observer.fact(Fact::TurnBegan {
            worker: control.worker,
            turn,
            warm: true,
            prompt_bytes: prompt.len() as u64,
        });
        let result = self.run_turn(&control, prompt, sink, &abort, None);
        if control.agent.prompt_dispatched(turn)
            && let Some(reservation) = reservation.take()
        {
            reservation.retain();
        }
        match result {
            Ok(done) => {
                self.set_idle(&session);
                Ok(Turn {
                    handle: None,
                    stop_reason: done.stop_reason,
                    answer: done.answer,
                    telemetry: done.telemetry,
                })
            }
            // The close that set `closing` owns the cleanup.
            Err(TurnError::Fault(Fault::Cancelled)) if control.closing.load(Ordering::Acquire) => {
                Err(Fault::Cancelled)
            }
            Err(TurnError::Fault(error @ Fault::WorkerRpc { .. })) => {
                self.set_idle(&session);
                Err(error)
            }
            Err(TurnError::Ended) => Err(Fault::WorkerFailed {
                reason: self.release(&session, false),
            }),
            Err(TurnError::Fault(error)) => {
                self.release(&session, matches!(error, Fault::Cancelled));
                Err(error)
            }
        }
    }

    /// Cancels the session's current turn: under the phase lock a Busy
    /// session is bound — the worker keeps `close_grace` to answer its
    /// prompt; an answer returns its stop reason and leaves the session
    /// idle, no answer ends the turn cancelled and releases the session.
    /// Any other phase is a no-op.
    pub fn cancel(&self, handle: &str, workspace: &Path) -> Result<(), Fault> {
        self.cancel_with(handle, workspace, None)
    }

    /// The daemon-facing variant: the token is marked first, so a send
    /// that has not been admitted yet ends cancelled at admission, and
    /// only the turn that admitted this token is bound under the phase
    /// lock — a cancel never reaches the turn of another operation.
    pub fn cancel_with_token(
        &self,
        handle: &str,
        workspace: &Path,
        token: &Arc<TurnToken>,
    ) -> Result<(), Fault> {
        token.cancel();
        self.cancel_with(handle, workspace, Some(token))
    }

    fn cancel_with(
        &self,
        handle: &str,
        workspace: &Path,
        token: Option<&Arc<TurnToken>>,
    ) -> Result<(), Fault> {
        let workspace = canonical_dir(workspace)?;
        let (control, cancellation) = {
            let sessions = lock(&self.core.sessions);
            let session = sessions
                .get(handle)
                .filter(|session| session.workspace == workspace)
                .ok_or(Fault::UnknownHandle)?;
            // The Busy verdict and the token identity land in one section
            // so a cancel binds to exactly the turn that is current:
            // admission shares this lock, so a token cancel can neither be
            // erased by the next turn's reset nor spill onto it.
            let phase = lock(&session.phase);
            if !matches!(&*phase, Phase::Busy) {
                return Ok(());
            }
            if let Some(token) = token {
                let admitted = lock(&session.admitted).clone();
                if !admitted.is_some_and(|current| Arc::ptr_eq(&current, token)) {
                    return Ok(());
                }
            }
            let Some(control) = lock(&session.control).clone() else {
                return Ok(());
            };
            let cancellation = control.begin_cancel();
            (control, cancellation)
        };
        // The worker notification takes the frame and stdin locks and can
        // block up to its write budget, so it runs outside every supervisor
        // lock. A notification that raced the prompt frame waits for it:
        // the worker must read the prompt before the cancellation.
        if let Some((turn, session_id)) = cancellation {
            control
                .agent
                .cancel(turn, &session_id, self.runtime().limits.close_grace);
        }
        Ok(())
    }

    pub fn close(&self, handle: &str, workspace: &Path) -> Result<(), Fault> {
        let workspace = canonical_dir(workspace)?;
        let session = lock(&self.core.sessions)
            .get(handle)
            .filter(|session| session.workspace == workspace)
            .cloned()
            .ok_or(Fault::UnknownHandle)?;
        self.close_session(&session)
    }

    /// Reclaims a spawn result owned by the daemon even if its workspace moved.
    pub fn close_unclaimed(&self, handle: &str) -> Result<(), Fault> {
        self.core.close_unclaimed(handle)
    }

    /// Enqueues an unclaimed session close onto the bounded reaper pool
    /// without blocking. Returns `false` if the pool is full or closing.
    pub fn enqueue_unclaimed_reap<F>(&self, handle: String, done: F) -> bool
    where
        F: FnOnce(Result<(), Fault>) + Send + 'static,
    {
        let Some(permit) = self.reaper.try_reserve() else {
            return false;
        };
        let core = Arc::clone(&self.core);
        let job: ReaperJob = Box::new(move || {
            let outcome = core.close_unclaimed(&handle);
            done(outcome);
        });
        if let Some((job, guard)) = permit.submit(job) {
            job();
            drop(guard);
        }
        true
    }

    fn close_session(&self, session: &Session) -> Result<(), Fault> {
        let launching = lock(&session.launching);
        let control = session.claim_close(false)?;
        drop(launching);
        self.finish_close(session, control.as_deref(), true)?;
        Ok(())
    }

    pub fn status(&self, workspace: &Path, handle: Option<&str>) -> Result<Vec<Status>, Fault> {
        let workspace = canonical_dir(workspace)?;
        let mut rows = Vec::new();
        {
            let sessions = lock(&self.core.sessions);
            for session in sessions.values() {
                if session.workspace != workspace {
                    continue;
                }
                if let Some(handle) = handle
                    && session.handle != handle
                {
                    continue;
                }
                let state = match &*lock(&session.phase) {
                    Phase::Starting => "starting",
                    Phase::Idle { .. } => "idle",
                    Phase::Busy => "busy",
                    Phase::Closing | Phase::RetryClose { .. } => continue,
                };
                // Only a handle-scoped query reports the last turn; the
                // unfiltered list stays free of per-turn detail.
                let telemetry = if handle.is_some() {
                    lock(&session.control)
                        .as_ref()
                        .and_then(|control| lock(&control.telemetry).clone())
                } else {
                    None
                };
                rows.push((
                    session.source.clone(),
                    state,
                    session.model.get().cloned(),
                    session.agent.clone(),
                    session.cgroup.get().cloned(),
                    telemetry,
                ));
            }
        }
        if handle.is_some() && rows.is_empty() {
            return Err(Fault::UnknownHandle);
        }
        Ok(rows
            .into_iter()
            .map(|(source, state, model, agent, cgroup, telemetry)| {
                let (memory_bytes, cpu_usec) = match cgroup {
                    Some(dir) => (read_u64(&dir.join("memory.current")), cpu_usage(&dir)),
                    None => (None, None),
                };
                Status {
                    source,
                    state,
                    model,
                    agent,
                    memory_bytes,
                    cpu_usec,
                    telemetry,
                }
            })
            .collect())
    }

    /// Retries pending stops and closes sessions past the idle deadline on
    /// the bounded reaper pool without blocking the caller.
    pub fn reap(&self) {
        let limits = self.runtime().limits.clone();
        let sessions: Vec<_> = lock(&self.core.sessions).values().cloned().collect();
        for session in sessions {
            if self.is_stopping() {
                return;
            }
            let Some(permit) = self.reaper.try_reserve() else {
                return;
            };
            let (control, expected) = {
                let mut phase = lock(&session.phase);
                if self.is_stopping() {
                    return;
                }
                let ttl = session.idle_ttl.unwrap_or(if session.read_only {
                    limits.review_session_idle_ttl
                } else {
                    limits.session_idle_ttl
                });
                let expected = match *phase {
                    Phase::RetryClose { expected } => expected,
                    Phase::Idle { since } if since.elapsed() >= ttl => true,
                    _ => continue,
                };
                (session.begin_close(&mut phase), expected)
            };
            let core = Arc::clone(&self.core);
            let job: ReaperJob = Box::new(move || {
                let _ = core.finish_close(&session, control.as_deref(), expected);
            });
            if let Some((job, guard)) = permit.submit(job) {
                job();
                drop(guard);
            }
        }
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Closes admission, drains the bounded reaper pool, and stops every
    /// owned session under one deadline. On timeout, late observer callbacks
    /// are fenced before returning so telemetry teardown cannot race.
    pub fn stop(self: &Arc<Self>, deadline: Instant) -> Result<(), Fault> {
        let sessions = {
            let sessions = lock(&self.core.sessions);
            self.stopping.store(true, Ordering::Release);
            self.reaper.close();
            sessions.values().cloned().collect::<Vec<_>>()
        };
        let count = sessions.len();
        let (done, results) = mpsc::channel();
        for session in sessions {
            let supervisor = Arc::clone(self);
            let done = done.clone();
            thread::spawn(move || {
                let _ = done.send(supervisor.stop_session(&session, deadline));
            });
        }
        drop(done);
        let mut outcome = Ok(());
        for _ in 0..count {
            match results.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => outcome = Err(error),
                Err(_) => {
                    self.core.observer.fence();
                    return Err(Fault::Timeout);
                }
            }
        }
        if !self.reaper.wait_idle(deadline) {
            self.core.observer.fence();
            return Err(Fault::Timeout);
        }
        self.reaper.join_all();
        outcome
    }

    fn stop_session(&self, session: &Session, deadline: Instant) -> Result<(), Fault> {
        loop {
            let launching = lock(&session.launching);
            if Instant::now() >= deadline {
                return Err(Fault::Timeout);
            }
            let control = session.claim_close(true);
            drop(launching);
            let delay = match control {
                Ok(control) => {
                    if self.finish_close(session, control.as_deref(), true).is_ok() {
                        return Ok(());
                    }
                    STOP_RETRY_DELAY
                }
                Err(_) if !lock(&self.core.sessions).contains_key(&session.handle) => {
                    return Ok(());
                }
                Err(_) => Duration::from_millis(10),
            };
            thread::sleep(delay.min(deadline.saturating_duration_since(Instant::now())));
        }
    }

    fn run_turn(
        &self,
        control: &Control,
        prompt: &str,
        sink: &mut dyn TurnSink,
        abort: &dyn Fn() -> bool,
        spawn_ms: Option<u64>,
    ) -> Result<TurnDone, TurnError> {
        let session_id =
            lock(&control.acp_session)
                .clone()
                .ok_or(TurnError::Fault(Fault::Protocol {
                    reason: "session id",
                }))?;
        let mut assembler = Assembler {
            inner: sink,
            control,
            observer: Arc::clone(&self.core.observer) as Arc<dyn Observer>,
            worker: control.worker,
            answer: String::new(),
        };
        // One admission instant: the meter counts the first update and
        // the usage from it, and the turn measures its span from the same
        // value. A warm turn also samples the CPU counter here, so its
        // delta covers only this turn; a cold one keeps the cumulative
        // completion value.
        let admitted = match *lock(&control.began) {
            Some(admitted) => admitted,
            None => Instant::now(),
        };
        control.agent.admit_turn(&session_id, admitted);
        let admitted_cpu = if spawn_ms.is_none() {
            resources(&control.cgroup).0
        } else {
            None
        };
        let ended = || {
            control.closing.load(Ordering::Acquire) || control.cancel_deadline_passed() || abort()
        };
        let result = control.agent.prompt(
            &session_id,
            prompt,
            &mut assembler,
            self.runtime().limits.turn_timeout,
            &ended,
        );
        let completed = Instant::now();
        let answer = assembler.answer;
        // Classify before the match consumes the result.
        let outcome = outcome_of(&result, control, &abort);
        if matches!(&result, Err(AcpError::Timeout)) {
            self.core.observer.fact(Fact::Deadline {
                worker: control.worker,
                turn: control.turn(),
                phase: DeadlinePhase::Turn,
                elapsed: turn_elapsed(control),
            });
        }
        self.core.observer.fact(Fact::TurnEnded {
            worker: control.worker,
            turn: control.turn(),
            elapsed: turn_elapsed(control),
            permissions: *lock(&control.permission_total),
            outcome,
            answer_bytes: answer.len() as u64,
        });
        match result {
            Ok(stop_reason) => {
                // A recorded overflow or an observed abort outranks the
                // worker's terminal response.
                if control.overflow.load(Ordering::Acquire) {
                    Err(TurnError::Fault(Fault::OutputLimit))
                } else if abort() {
                    Err(TurnError::Fault(Fault::Cancelled))
                } else {
                    let prompted = control.agent.last_prompt();
                    let (completion_cpu, memory_bytes) = resources(&control.cgroup);
                    let telemetry = TurnTelemetry {
                        spawn_ms,
                        first_update_ms: prompted
                            .first_update
                            .map(|elapsed| elapsed.as_millis() as u64),
                        turn_ms: completed.saturating_duration_since(admitted).as_millis() as u64,
                        // The spawn turn keeps the cumulative counter; a
                        // later turn reports its own delta.
                        cpu_usec: match spawn_ms {
                            Some(_) => completion_cpu,
                            None => cpu_delta(admitted_cpu, completion_cpu),
                        },
                        memory_bytes,
                        usage_source: if prompted.usage.is_some() {
                            UsageSource::AcpContext
                        } else {
                            UsageSource::None
                        },
                        usage: prompted.usage,
                    };
                    // The snapshot lands before the phase turns idle, so a
                    // status query right behind the turn already carries it.
                    *lock(&control.telemetry) = Some(telemetry.clone());
                    Ok(TurnDone {
                        stop_reason,
                        answer,
                        telemetry: Some(telemetry),
                    })
                }
            }
            Err(AcpError::Timeout) => Err(TurnError::Fault(Fault::Timeout)),
            Err(AcpError::Closed | AcpError::Io { .. })
                if control.overflow.load(Ordering::Acquire) =>
            {
                Err(TurnError::Fault(Fault::OutputLimit))
            }
            Err(AcpError::Closed | AcpError::Io { .. })
                if control.closing.load(Ordering::Acquire) =>
            {
                Err(TurnError::Fault(Fault::Cancelled))
            }
            Err(AcpError::Closed | AcpError::Io { .. })
                if control.cancel_requested() || abort() =>
            {
                Err(TurnError::Fault(Fault::Cancelled))
            }
            // No stop here: the cleanup owner captures the unit outcome, so
            // the OOM result survives without a second stop.
            Err(AcpError::Closed) => Err(TurnError::Ended),
            // The session's plan carried literals, so the peer's RPC
            // message — which could echo one back — is replaced by a
            // fixed description.
            Err(AcpError::Rpc { code, .. }) if control.literals => {
                Err(TurnError::Fault(Fault::WorkerRpc {
                    code,
                    message: WITHHELD_RPC_MESSAGE.to_owned(),
                }))
            }
            Err(AcpError::Rpc { code, message }) => {
                Err(TurnError::Fault(Fault::WorkerRpc { code, message }))
            }
            Err(AcpError::Protocol { reason }) => Err(TurnError::Fault(Fault::Protocol { reason })),
            // Version negotiation happens only during initialize, so this
            // arm exists for exhaustiveness and keeps the protocol outcome.
            Err(AcpError::ProtocolVersion { .. }) => Err(TurnError::Fault(Fault::Protocol {
                reason: "protocol version",
            })),
            // Session creation refuses before any turn, so this arm
            // exists for exhaustiveness and keeps the protocol outcome.
            Err(AcpError::SessionRejected { .. }) => Err(TurnError::Fault(Fault::Protocol {
                reason: "session creation",
            })),
            Err(AcpError::Io { ref source }) => Err(TurnError::Fault(Fault::WorkerFailed {
                reason: source.to_string(),
            })),
        }
    }

    fn set_idle(&self, session: &Arc<Session>) {
        let mut phase = lock(&session.phase);
        if matches!(&*phase, Phase::Busy) {
            *phase = Phase::Idle {
                since: Instant::now(),
            };
        }
    }

    /// Reads one memory and CPU sample for every worker with a known
    /// control group. A failed read is `None`, never a zero.
    pub fn sample(&self) -> Vec<(WorkerId, Option<u64>, Option<u64>)> {
        let targets: Vec<(WorkerId, PathBuf)> = {
            let sessions = lock(&self.core.sessions);
            sessions
                .values()
                .filter_map(|session| {
                    session
                        .cgroup
                        .get()
                        .map(|dir| (session.worker, dir.clone()))
                })
                .collect()
        };
        targets
            .into_iter()
            .map(|(worker, dir)| {
                (
                    worker,
                    read_u64(&dir.join("memory.current")),
                    cpu_usage(&dir),
                )
            })
            .collect()
    }

    /// Reports one expired startup deadline.
    fn startup_deadline(&self, worker: WorkerId, turn: u64, launched: Instant) {
        self.core.observer.fact(Fact::Deadline {
            worker,
            turn,
            phase: DeadlinePhase::Startup,
            elapsed: launched.elapsed(),
        });
    }

    /// Tears down one failed startup: closes the release pipe, releases the
    /// unit, reaps `systemd-run`, and returns its bounded stderr diagnostic.
    fn abandon(&self, session: &Arc<Session>, child: &mut Child, expected: bool) -> String {
        drop(child.stdin.take());
        self.release(session, expected);
        reap_child(child);
        sanitize_diagnostic(&manager_diagnostic(child))
    }

    /// Claims cleanup under the session phase lock and returns the outcome the
    /// one authoritative stop captured. A caller that lost the claim to a
    /// concurrent close reports the unit state without stopping it.
    fn release(&self, session: &Arc<Session>, expected: bool) -> String {
        let Ok(control) = session.claim_close(false) else {
            let info = self.core.manager.show(&session.unit).unwrap_or_default();
            return UnitExit::of(&info).outcome;
        };
        match self.finish_close(session, control.as_deref(), expected) {
            Ok(ended) => ended.outcome,
            Err(error) => error.to_string(),
        }
    }

    fn finish_close(
        &self,
        session: &Session,
        control: Option<&Control>,
        expected: bool,
    ) -> Result<UnitExit, ManagerError> {
        self.core.finish_close(session, control, expected)
    }
}

struct OwnedStarted {
    handle: String,
    worker: WorkerId,
    source: String,
    agent: Option<String>,
    model: Option<String>,
}

/// One failed spawn attempt: the fault the caller sees and whether
/// `fallback_on` may continue to another binding.
struct SpawnFailure {
    fault: Fault,
    may_fallback: bool,
}

/// A failure eligible for failover whose target binding has not passed its
/// body check yet.
struct PendingFallback {
    from_source: String,
    agent: Option<String>,
    reason: String,
}

struct FallbackSink<'a> {
    inner: &'a mut dyn TurnSink,
    defer_started: bool,
    pending_started: Option<OwnedStarted>,
    committed: bool,
}

impl FallbackSink<'_> {
    fn flush_started(&mut self) {
        if let Some(started) = self.pending_started.take() {
            self.committed = true;
            self.inner.started(&SessionStarted {
                handle: &started.handle,
                worker: started.worker,
                source: &started.source,
                agent: started.agent.as_deref(),
                model: started.model.as_deref(),
            });
        }
    }
}

impl TurnSink for FallbackSink<'_> {
    fn started(&mut self, session: &SessionStarted) {
        if self.defer_started {
            self.pending_started = Some(OwnedStarted {
                handle: session.handle.to_owned(),
                worker: session.worker,
                source: session.source.to_owned(),
                agent: session.agent.map(str::to_owned),
                model: session.model.map(str::to_owned),
            });
        } else {
            self.committed = true;
            self.inner.started(session);
        }
    }

    fn update(&mut self, update: Update) {
        self.flush_started();
        self.committed = true;
        self.inner.update(update);
    }

    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        self.flush_started();
        self.committed = true;
        self.inner.permission(request, cancelled)
    }

    fn permission_expired(&self) -> bool {
        self.inner.permission_expired()
    }
}

fn fault_matches_triggers(fault: &Fault, triggers: &[FallbackTrigger]) -> bool {
    let needed = match fault {
        Fault::StartFailed { .. } => FallbackTrigger::StartFailed,
        Fault::WorkerFailed { .. } | Fault::WorkerRpc { .. } => FallbackTrigger::WorkerError,
        Fault::Timeout => FallbackTrigger::Timeout,
        _ => return false,
    };
    triggers.contains(&needed)
}

/// Whether a failed spawn attempt may continue to another binding.
fn spawn_failure_triggers(failure: &SpawnFailure, triggers: &[FallbackTrigger]) -> bool {
    failure.may_fallback && fault_matches_triggers(&failure.fault, triggers)
}

#[cfg(test)]
mod tests {
    use std::process::{Command, Stdio};

    use super::*;

    fn write(dir: &Path, name: &str, text: &str) {
        fs::write(dir.join(name), text).unwrap();
    }

    struct RecordingObserver {
        facts: Mutex<Vec<Fact>>,
    }

    impl RecordingObserver {
        fn new() -> Self {
            Self {
                facts: Mutex::new(Vec::new()),
            }
        }
    }

    impl Observer for RecordingObserver {
        fn fact(&self, fact: Fact) {
            lock(&self.facts).push(fact);
        }
    }

    fn test_session(id: &str, phase: Phase, state_dir: PathBuf) -> Arc<Session> {
        Arc::new(Session {
            handle: format!("handle-{id}"),
            unit: format!("{UNIT_PREFIX}{id}{UNIT_SUFFIX}"),
            source: "peer".into(),
            workspace: PathBuf::from("/tmp"),
            state_dir,
            cgroup: OnceLock::new(),
            model: OnceLock::new(),
            agent: None,
            read_only: false,
            idle_ttl: Some(Duration::ZERO),
            max_rounds: None,
            window: None,
            controller: None,
            worker: 1,
            phase: Mutex::new(phase),
            launching: Mutex::new(()),
            control: Mutex::new(None),
            admitted: Mutex::new(None),
        })
    }

    fn test_control(worker: WorkerId) -> Control {
        let mut command = Command::new("/bin/cat");
        test_control_with(worker, &mut command)
    }

    fn test_control_with(worker: WorkerId, command: &mut Command) -> Control {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn control child");
        let agent = Agent::from_child(&mut child, observe::discard_transfers()).expect("agent");
        Control {
            agent,
            acp_session: Mutex::new(None),
            waiter: Mutex::new(Some(child)),
            closing: AtomicBool::new(false),
            cancel_requested: AtomicBool::new(false),
            overflow: AtomicBool::new(false),
            worker,
            turn: Arc::new(AtomicU64::new(0)),
            read_only: false,
            literals: false,
            began: Mutex::new(None),
            first_answer: AtomicBool::new(false),
            permission_total: Mutex::new(Duration::ZERO),
            tool_keys: Mutex::new(HashMap::new()),
            cgroup: PathBuf::from("/nonexistent"),
            telemetry: Mutex::new(None),
        }
    }

    fn install_review_session(
        supervisor: &Supervisor,
        root: &Path,
        workspace: &Path,
        control: Control,
    ) -> Arc<Session> {
        let id = "e".repeat(32);
        let state_dir = root.join("state").join(&id);
        let mut session = test_session(
            &id,
            Phase::Idle {
                since: Instant::now(),
            },
            state_dir,
        );
        let unique = Arc::get_mut(&mut session).expect("unique session");
        unique.workspace = workspace.to_path_buf();
        unique.read_only = true;
        unique.agent = Some("reviewer".into());
        unique.controller = Some("agy".into());
        unique.max_rounds = Some(1);
        unique.window = Some(Duration::from_secs(60));
        *lock(&unique.control) = Some(Arc::new(control));
        lock(&supervisor.core.sessions).insert(session.handle.clone(), Arc::clone(&session));
        session
    }

    fn test_registry(dir: &Path) -> Registry {
        let path = dir.join("sources.toml");
        write(
            dir,
            "sources.toml",
            "[sources.peer]\ncommand = \"/bin/true\"\n",
        );
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        Registry::load(&path, fs::metadata(dir).unwrap().uid()).unwrap()
    }

    fn fake_manager(root: &Path, systemctl_body: &str) -> Manager {
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let run = bin.join("systemd-run");
        write(&bin, "systemd-run", "#!/bin/sh\nexit 0\n");
        fs::set_permissions(&run, fs::Permissions::from_mode(0o755)).unwrap();
        let ctl = bin.join("systemctl");
        write(&bin, "systemctl", systemctl_body);
        fs::set_permissions(&ctl, fs::Permissions::from_mode(0o755)).unwrap();
        let path = bin.into_os_string();
        Manager::connect(|name| match name {
            "PATH" => Some(path.clone()),
            _ => std::env::var_os(name),
        })
        .expect("fake manager connects")
    }

    const MOUNTINFO_FIXTURE: &str = r"702 699 0:0 / @RUNTIME@ rw,nosuid,nodev,relatime - tmpfs none rw,size=3192756k,nr_inodes=798189,mode=700,uid=1000,gid=1000,inode64,huge=advise
747 674 0:0 /home @WORKSPACE@ rw,noatime - btrfs none rw,compress=zstd:1,ssd,space_cache=v2,subvolid=257,subvol=/@home
848 747 0:0 /home @WORKSPACE@ ro,noatime - btrfs none rw,compress=zstd:1,ssd,space_cache=v2,subvolid=257,subvol=/@home
852 702 0:0 /inaccessible @RUNTIME@ ro,nosuid,nodev,noexec,relatime - tmpfs none rw,size=3192756k,nr_inodes=798189,mode=700,uid=1000,gid=1000,inode64,huge=advise
";

    fn mountinfo_fixture(workspace: &Path, runtime: &Path) -> String {
        MOUNTINFO_FIXTURE
            .replace("@WORKSPACE@", &mountinfo_path(workspace))
            .replace("@RUNTIME@", &mountinfo_path(runtime))
    }

    #[test]
    fn identity_approval_skips_disabled_agents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sources.toml");
        write(
            dir.path(),
            "sources.toml",
            r#"
[sources.peer]
command = "/bin/true"

[[agent]]
name = "hidden"
description = "Disabled catalog row"
disabled = true

[[agent.bind]]
source = "peer"
set = [{ id = "model", name = "Disabled Model" }]

[[agent]]
name = "shown"
description = "Enabled catalog row"

[[agent.bind]]
source = "peer"
set = [{ id = "model", name = "Enabled Model" }, { id = "role", value = "Enabled Role" }]
"#,
        );
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let registry = Registry::load(&path, fs::metadata(dir.path()).unwrap().uid()).unwrap();
        let approval = IdentityApproval::from_registry(&registry);

        let disabled = ActiveOption {
            control_id: "model".into(),
            value: "disabled-model".into(),
            name: Some("Disabled Model".into()),
        };
        assert_eq!(approval.approve_option("peer", &disabled), None);

        let enabled = ActiveOption {
            control_id: "model".into(),
            value: "enabled-model".into(),
            name: Some("Enabled Model".into()),
        };
        assert_eq!(
            approval.approve_option("peer", &enabled),
            Some("Enabled Model".into())
        );
        assert_eq!(approval.approve_option("other", &enabled), None);

        let wrong_control = ActiveOption {
            control_id: "mode".into(),
            value: "enabled-model".into(),
            name: Some("Enabled Model".into()),
        };
        assert_eq!(approval.approve_option("peer", &wrong_control), None);

        let role = ActiveOption {
            control_id: "role".into(),
            value: "Enabled Role".into(),
            name: None,
        };
        assert_eq!(
            approval.approve_option("peer", &role),
            Some("Enabled Role".into())
        );

        let legacy = ActiveOption {
            control_id: "model".into(),
            value: "anything".into(),
            name: Some(LEGACY_APPROVED_MODEL.into()),
        };
        assert_eq!(
            approval.approve_option("peer", &legacy),
            Some(LEGACY_APPROVED_MODEL.into())
        );
    }

    #[test]
    fn verify_limits_reports_the_missing_prerequisite() {
        let limits = Limits::default();
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(
            verify_limits(empty.path(), &limits),
            Err("the memory controller is not enabled for the user manager".into())
        );
        let memory_only = tempfile::tempdir().unwrap();
        write(memory_only.path(), "memory.max", "2147483648");
        assert_eq!(
            verify_limits(memory_only.path(), &limits),
            Err("the task controller is not enabled for the user manager".into())
        );
        let unbounded_pids = tempfile::tempdir().unwrap();
        write(unbounded_pids.path(), "memory.max", "2147483648");
        write(unbounded_pids.path(), "pids.max", "max");
        assert_eq!(
            verify_limits(unbounded_pids.path(), &limits),
            Err("the task controller is not enabled for the user manager".into())
        );
        let unbounded_memory = tempfile::tempdir().unwrap();
        write(unbounded_memory.path(), "memory.max", "max");
        assert_eq!(
            verify_limits(unbounded_memory.path(), &limits),
            Err("the memory controller is not enabled for the user manager".into())
        );
        let half_memory = tempfile::tempdir().unwrap();
        write(half_memory.path(), "memory.max", "1073741824");
        assert_eq!(
            verify_limits(half_memory.path(), &limits),
            Err("memory.max is 1073741824, expected 2147483648".into())
        );
        let half_pids = tempfile::tempdir().unwrap();
        write(half_pids.path(), "memory.max", "2147483648");
        write(half_pids.path(), "pids.max", "256");
        assert_eq!(
            verify_limits(half_pids.path(), &limits),
            Err("pids.max is 256, expected 512".into())
        );
        let enforced = tempfile::tempdir().unwrap();
        write(enforced.path(), "memory.max", "2147483648");
        write(enforced.path(), "pids.max", "512");
        assert_eq!(verify_limits(enforced.path(), &limits), Ok(()));
    }

    #[test]
    fn verify_limits_checks_memory_swap_when_present() {
        let limits = Limits::default();
        let absent = tempfile::tempdir().unwrap();
        write(absent.path(), "memory.max", "2147483648");
        write(absent.path(), "pids.max", "512");
        assert_eq!(verify_limits(absent.path(), &limits), Ok(()));
        write(absent.path(), "memory.swap.max", "0");
        assert_eq!(verify_limits(absent.path(), &limits), Ok(()));
        let mismatch = tempfile::tempdir().unwrap();
        write(mismatch.path(), "memory.max", "2147483648");
        write(mismatch.path(), "pids.max", "512");
        write(mismatch.path(), "memory.swap.max", "1073741824");
        assert_eq!(
            verify_limits(mismatch.path(), &limits),
            Err("memory.swap.max is 1073741824, expected 0".into())
        );
        let unbounded = tempfile::tempdir().unwrap();
        write(unbounded.path(), "memory.max", "2147483648");
        write(unbounded.path(), "pids.max", "512");
        write(unbounded.path(), "memory.swap.max", "max");
        assert_eq!(
            verify_limits(unbounded.path(), &limits),
            Err("memory.swap.max is max, expected 0".into())
        );
        let malformed = tempfile::tempdir().unwrap();
        write(malformed.path(), "memory.max", "2147483648");
        write(malformed.path(), "pids.max", "512");
        write(malformed.path(), "memory.swap.max", "lots");
        assert_eq!(
            verify_limits(malformed.path(), &limits),
            Err("memory.swap.max is not a decimal limit".into())
        );
        let unreadable = tempfile::tempdir().unwrap();
        write(unreadable.path(), "memory.max", "2147483648");
        write(unreadable.path(), "pids.max", "512");
        fs::create_dir(unreadable.path().join("memory.swap.max")).unwrap();
        assert_eq!(
            verify_limits(unreadable.path(), &limits),
            Err("memory.swap.max could not be read".into())
        );
    }

    #[test]
    fn verify_read_only_accepts_a_read_only_workspace() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = format!(
            "36 35 0:43 / {} ro,nosuid nodev shared:1 master:1 - tmpfs tmpfs rw\n",
            mountinfo_path(workspace.path())
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Ok(())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_writable_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = format!(
            "36 35 0:43 / {} rw,nosuid nodev shared:1 - tmpfs tmpfs ro\n",
            mountinfo_path(workspace.path())
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("the workspace mount is not read-only in the worker namespace".into())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_writable_descendant_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let escaped = mountinfo_path(workspace.path());
        let table = format!(
            "36 35 0:43 / {escaped} ro nodev - tmpfs tmpfs rw\n36 35 0:43 /sub {escaped}/sub rw nodev - tmpfs tmpfs rw\n",
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("the workspace mount is not read-only in the worker namespace".into())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_descendant_without_the_workspace_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let escaped = mountinfo_path(workspace.path());
        let table = format!("36 35 0:43 /sub {escaped}/sub ro nodev - tmpfs tmpfs rw\n");
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("the workspace mount is not read-only in the worker namespace".into())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_writable_descendant_of_the_root_workspace() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = "36 35 0:43 / / ro nodev - tmpfs tmpfs rw\n36 35 0:43 / /tmp rw nodev - tmpfs tmpfs rw\n";
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), Path::new("/")),
            Err("the workspace mount is not read-only in the worker namespace".into())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_missing_table() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4712\n");
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("no worker process exposes its mount table".into())
        );
        write(cgroup.path(), "cgroup.procs", "");
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("no worker process exposes its mount table".into())
        );
    }

    #[test]
    fn verify_read_only_accepts_a_stacked_workspace_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = mountinfo_fixture(workspace.path(), runtime.path());
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Ok(())
        );
    }

    #[test]
    fn verify_read_only_refuses_a_writable_topmost_workspace_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table =
            mountinfo_fixture(workspace.path(), runtime.path()).replace("ro,noatime", "rw,noatime");
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Err("the workspace mount is not read-only in the worker namespace".into())
        );
    }

    #[test]
    fn verify_read_only_ignores_a_sibling_sharing_the_workspace_prefix() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let escaped = mountinfo_path(workspace.path());
        let table = format!(
            "36 35 0:43 / {escaped} ro nodev - tmpfs tmpfs rw\n36 35 0:43 /sibling {escaped}x rw nodev - tmpfs tmpfs rw\n",
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_read_only(proc.path(), cgroup.path(), workspace.path()),
            Ok(())
        );
    }

    #[test]
    fn verify_inaccessible_accepts_a_mount_over_the_path() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let hidden = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = format!(
            "36 35 0:43 /inaccessible {} ro,nosuid nodev shared:1 master:1 - tmpfs tmpfs rw\n",
            mountinfo_path(hidden.path())
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), hidden.path()),
            Ok(())
        );
    }

    #[test]
    fn verify_inaccessible_refuses_a_visible_path() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let hidden = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(
            proc.path(),
            "4711/mountinfo",
            "36 35 0:43 / / rw nodev - tmpfs tmpfs rw\n",
        );
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), hidden.path()),
            Err("the user runtime directory is visible in the worker namespace".into())
        );
    }

    #[test]
    fn verify_inaccessible_refuses_a_missing_table() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let hidden = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4712\n");
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), hidden.path()),
            Err("no worker process exposes its mount table".into())
        );
        write(cgroup.path(), "cgroup.procs", "");
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), hidden.path()),
            Err("no worker process exposes its mount table".into())
        );
    }

    #[test]
    fn verify_inaccessible_refuses_a_root_mount_over_the_path() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let hidden = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = format!(
            "36 35 0:43 / {} ro,nosuid nodev shared:1 master:1 - tmpfs tmpfs rw\n",
            mountinfo_path(hidden.path())
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), hidden.path()),
            Err("the user runtime directory is visible in the worker namespace".into())
        );
    }

    #[test]
    fn verify_inaccessible_accepts_the_runtime_mount_stack() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = mountinfo_fixture(workspace.path(), runtime.path());
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), runtime.path()),
            Ok(())
        );
    }

    #[test]
    fn verify_inaccessible_refuses_a_writable_topmost_runtime_mount() {
        let cgroup = tempfile::tempdir().unwrap();
        let proc = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = tempfile::tempdir().unwrap();
        write(cgroup.path(), "cgroup.procs", "4711\n");
        let table = mountinfo_fixture(workspace.path(), runtime.path()).replace(
            "ro,nosuid,nodev,noexec,relatime",
            "rw,nosuid,nodev,noexec,relatime",
        );
        fs::create_dir(proc.path().join("4711")).unwrap();
        write(proc.path(), "4711/mountinfo", &table);
        assert_eq!(
            verify_inaccessible(proc.path(), cgroup.path(), runtime.path()),
            Err("the user runtime directory is visible in the worker namespace".into())
        );
    }

    #[test]
    fn mountinfo_path_escapes_the_four_characters() {
        assert_eq!(
            mountinfo_path(Path::new("/a b\tc\nd\\e")),
            "/a\\040b\\011c\\012d\\134e"
        );
    }

    #[test]
    fn namespace_setup_status_names_isolation() {
        let failed = |code: &str, status: &str| UnitInfo {
            load: "loaded".into(),
            active: "failed".into(),
            exec_main_code: code.into(),
            exec_main_status: status.into(),
            ..UnitInfo::default()
        };
        assert!(namespace_setup_failed(&failed("exited", "226")));
        assert!(namespace_setup_failed(&failed("1", "226")));
        assert!(!namespace_setup_failed(&failed("exited", "1")));
        assert!(!namespace_setup_failed(&failed("killed", "226")));
        assert!(!namespace_setup_failed(&failed("exited", "2267")));
        assert!(!namespace_setup_failed(&UnitInfo::default()));
    }

    #[test]
    fn a_read_only_workspace_path_outside_the_unit_syntax_is_refused() {
        use std::os::unix::ffi::OsStrExt;
        assert_eq!(read_only_workspace_prerequisite(Path::new("/tmp/ws")), None);
        let non_utf8 = Path::new(std::ffi::OsStr::from_bytes(b"/tmp/w\xffs"));
        assert_eq!(
            read_only_workspace_prerequisite(non_utf8),
            Some("the read-only workspace path is not valid UTF-8".into())
        );
        assert_eq!(
            read_only_workspace_prerequisite(Path::new("/tmp/w\u{7}s")),
            Some("the read-only workspace path contains control characters".into())
        );
    }

    #[test]
    fn fault_codes_follow_the_wire_names() {
        let unknown = Fault::Launch(LaunchError::Registry(RegistryError::UnknownSource(
            "peer".into(),
        )));
        assert_eq!(unknown.code(), "unknown_source");
        let missing = Fault::Launch(LaunchError::ExecutableNotFound {
            command: "peer".into(),
        });
        assert_eq!(missing.code(), "launch_failed");
        assert_eq!(Fault::UnknownAgent.code(), "unknown_agent");
        assert_eq!(Fault::AgentUnavailable.code(), "agent_unavailable");
        assert_eq!(Fault::UnknownFleet.code(), "unknown_fleet");
        assert_eq!(Fault::NotInFleet.code(), "not_in_fleet");
        assert_eq!(
            Fault::UnknownFleet.to_string(),
            "no configured fleet matches this name"
        );
        assert_eq!(
            Fault::NotInFleet.to_string(),
            "the requested agent or source is outside the selected fleet"
        );
    }

    #[test]
    fn relative_workspaces_are_invalid() {
        assert!(matches!(
            canonical_dir(Path::new(".")),
            Err(Fault::InvalidWorkspace)
        ));
        assert!(matches!(
            canonical_dir(Path::new("relative/dir")),
            Err(Fault::InvalidWorkspace)
        ));
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            canonical_dir(dir.path()).unwrap(),
            dir.path().canonicalize().unwrap()
        );
    }

    #[test]
    fn sanitize_diagnostic_keeps_printable_lines() {
        assert_eq!(sanitize_diagnostic("a\nb\x1b[31m"), "a | b[31m");
    }

    #[test]
    fn source_label_hides_path_shell_and_oversized_labels() {
        assert_eq!(source_label("peer"), "peer");
        assert_eq!(source_label("peer2"), "peer2");
        assert_eq!(source_label("café-menu_2"), "café-menu_2");
        assert_eq!(source_label("/bin/echo"), "<source>");
        assert_eq!(source_label("tools/fx"), "<source>");
        assert_eq!(source_label("."), "<source>");
        assert_eq!(source_label(".."), "<source>");
        assert_eq!(source_label("fx.acp"), "<source>");
        assert_eq!(source_label("two words"), "<source>");
        assert_eq!(source_label("a;b"), "<source>");
        assert_eq!(source_label("$(id)"), "<source>");
        assert_eq!(source_label(&"x".repeat(64)), "x".repeat(64));
        assert_eq!(source_label(&"x".repeat(65)), "<source>");
    }

    #[test]
    fn skip_clauses_join_cap_and_label() {
        let path_like: Vec<BodySkip> = (1..=8)
            .map(|index| BodySkip {
                index,
                source: format!("/opt/tools/source-{index}"),
                reason: body::Reason::Missing,
            })
            .collect();
        assert_eq!(
            skip_clauses(&path_like),
            "binding 1 (<source>): body missing; \
             binding 2 (<source>): body missing; \
             binding 3 (<source>): body missing; \
             binding 4 (<source>): body missing; \
             binding 5 (<source>): body missing; \
             binding 6 (<source>): body missing; \
             binding 7 (<source>): body missing; \
             binding 8 (<source>): body missing"
        );
        let long: Vec<BodySkip> = (1..=9)
            .map(|index| BodySkip {
                index,
                source: "x".repeat(64),
                reason: body::Reason::Untrusted,
            })
            .collect();
        let joined = skip_clauses(&long);
        assert_eq!(
            joined.matches("; ").count(),
            7,
            "nine skips keep eight clauses: {joined}"
        );
        assert!(joined.contains("binding 8 ("));
        assert!(!joined.contains("binding 9"));
        let message = format!("{SKIP_PREFIX}{joined}");
        assert!(message.chars().count() <= 1400, "message fits the budget");
    }

    #[test]
    fn cpu_delta_reports_only_a_non_decreasing_pair() {
        assert_eq!(cpu_delta(None, None), None);
        assert_eq!(cpu_delta(Some(5), None), None);
        assert_eq!(cpu_delta(None, Some(5)), None);
        assert_eq!(cpu_delta(Some(5), Some(5)), Some(0));
        assert_eq!(cpu_delta(Some(7), Some(5)), None);
        assert_eq!(cpu_delta(Some(5), Some(9)), Some(4));
    }

    #[test]
    fn resources_read_cpu_and_memory_from_a_cgroup_directory() {
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(resources(empty.path()), (None, None));
        let cgroup = tempfile::tempdir().unwrap();
        write(
            cgroup.path(),
            "cpu.stat",
            "usage_usec 1234\nuser_usec 900\nsystem_usec 334\nnr_periods 10\n",
        );
        write(cgroup.path(), "memory.current", "4096\n");
        assert_eq!(resources(cgroup.path()), (Some(1234), Some(4096)));
    }

    #[test]
    fn review_budget_caps_single_lens_without_choking_parallel_lenses() {
        let state = tempfile::tempdir().unwrap();
        let budget = ReviewBudget::new(state.path());
        let ws = Path::new("/tmp/ws");
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let window = Duration::from_secs(7200);
        let code = review_key(ws, Some("agy"), "review-code");
        let arch = review_key(ws, Some("agy"), "review-arch");
        let common = review_key(ws, Some("agy"), "review-common");

        for i in 0..3 {
            let now = t0 + Duration::from_secs(i * 60);
            assert!(budget.check_and_record(&code, 3, window, now, None).is_ok());
            assert!(budget.check_and_record(&arch, 3, window, now, None).is_ok());
            assert!(
                budget
                    .check_and_record(&common, 3, window, now, None)
                    .is_ok()
            );
        }

        let err = budget
            .check_and_record(&code, 3, window, t0 + Duration::from_secs(300), None)
            .unwrap_err();
        assert_eq!(err.code(), "budget_exceeded");

        // Another controller or workspace stays independent.
        let droid = review_key(ws, Some("droid"), "review-code");
        assert!(
            budget
                .check_and_record(&droid, 3, window, t0 + Duration::from_secs(300), None)
                .is_ok()
        );

        // Sliding window expiry restores budget.
        assert!(
            budget
                .check_and_record(&code, 3, window, t0 + window + Duration::from_secs(1), None)
                .is_ok()
        );

        // Cap 0 disables enforcement.
        assert!(
            budget
                .check_and_record(&code, 0, window, t0 + Duration::from_secs(300), None)
                .is_ok()
        );
    }

    #[test]
    fn review_budget_reset_file_clears_prior_rounds() {
        let state = tempfile::tempdir().unwrap();
        let budget = ReviewBudget::new(state.path());
        let ws = Path::new("/tmp/ws");
        let key = review_key(ws, Some("agy"), "review-code");
        let past = SystemTime::now() - Duration::from_secs(60);
        let window = Duration::from_secs(7200);

        for i in 0..3 {
            assert!(
                budget
                    .check_and_record(&key, 3, window, past + Duration::from_secs(i), None)
                    .is_ok()
            );
        }
        assert_eq!(
            budget
                .check_and_record(&key, 3, window, SystemTime::now(), None)
                .unwrap_err()
                .code(),
            "budget_exceeded"
        );

        write(state.path(), ".budget-reset", "");
        let reset_at = budget.reset_mark();
        assert!(
            reset_at.is_some(),
            "the reset file carries a modification mark"
        );
        assert!(
            budget
                .check_and_record(
                    &key,
                    3,
                    window,
                    SystemTime::now() + Duration::from_secs(2),
                    reset_at
                )
                .is_ok()
        );
    }

    #[test]
    fn review_budget_sweeps_dormant_keys_by_own_window_and_prunes_rollback() {
        let state = tempfile::tempdir().unwrap();
        let budget = ReviewBudget::new(state.path());
        let ws_a = Path::new("/tmp/ws-a");
        let ws_b = Path::new("/tmp/ws-b");
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let short_window = Duration::from_secs(60);
        let long_window = Duration::from_secs(3600);
        let short = review_key(ws_a, Some("agy"), "review-short");
        let long = review_key(ws_a, Some("droid"), "review-long");
        let other = review_key(ws_b, Some("agy"), "review-other");

        budget
            .check_and_record(&short, 2, short_window, t0, None)
            .unwrap();
        budget
            .check_and_record(&long, 1, long_window, t0, None)
            .unwrap();
        assert_eq!(lock(&budget.rounds).len(), 2);

        // An admission in another workspace with a short window expires the
        // short-window entry without shortening droid's longer window.
        let t1 = t0 + Duration::from_secs(120);
        budget
            .check_and_record(&other, 2, short_window, t1, None)
            .unwrap();
        {
            let map = lock(&budget.rounds);
            assert!(!map.contains_key(&short));
            assert!(map.contains_key(&long));
            assert!(map.contains_key(&other));
        }
        // droid's 1-round long window is still enforced.
        assert_eq!(
            budget
                .check_and_record(&long, 1, long_window, t1, None)
                .unwrap_err()
                .code(),
            "budget_exceeded"
        );
        // Rollback removes the empty key entirely.
        budget.rollback(&other, t1);
        assert!(!lock(&budget.rounds).contains_key(&other));
    }

    #[test]
    fn limits_apply_registry_sets_workspace_and_prompt_limits_and_no_fallback() {
        let mut limits = Limits::default();
        let reg_limits = RegistryLimits {
            max_per_workspace: Some(2),
            max_prompt_bytes: Some(128),
            ..RegistryLimits::default()
        };
        limits.apply_registry(&reg_limits, &RegistryBudgets::default());
        assert_eq!(limits.max_per_workspace, Some(2));
        assert_eq!(limits.max_prompt_bytes, Some(128));
        assert_eq!(
            Fault::PromptTooLarge { limit: 128 }.code(),
            "prompt_too_large"
        );
        let all = [
            FallbackTrigger::StartFailed,
            FallbackTrigger::WorkerError,
            FallbackTrigger::Timeout,
        ];
        assert!(!fault_matches_triggers(
            &Fault::PromptTooLarge { limit: 128 },
            &all
        ));
    }

    #[test]
    fn fallback_trigger_matching_never_masks_budget_isolation_or_cancel() {
        let all = [
            FallbackTrigger::StartFailed,
            FallbackTrigger::WorkerError,
            FallbackTrigger::Timeout,
        ];
        assert!(fault_matches_triggers(
            &Fault::StartFailed {
                reason: "boom".into()
            },
            &all
        ));
        assert!(fault_matches_triggers(
            &Fault::WorkerRpc {
                code: 429,
                message: "rate limit".into()
            },
            &all
        ));
        assert!(fault_matches_triggers(&Fault::Timeout, &all));
        assert!(!fault_matches_triggers(
            &Fault::WorkerRpc {
                code: 429,
                message: "rate limit".into()
            },
            &[FallbackTrigger::StartFailed]
        ));
        assert!(!fault_matches_triggers(&Fault::Cancelled, &all));
        assert!(!fault_matches_triggers(
            &Fault::BudgetExceeded {
                reason: "cap".into()
            },
            &all
        ));
        assert!(!fault_matches_triggers(
            &Fault::Isolation {
                prerequisite: "ro".into()
            },
            &all
        ));
    }

    struct NoSink;

    impl TurnSink for NoSink {}

    const FALLBACK_FAILING_SYSTEMCTL: &str = r#"#!/bin/sh
case "$*" in
  *--property=Version*) echo 255; exit 0 ;;
  *list-units*) exit 0 ;;
  *show*) printf 'LoadState=loaded\nActiveState=inactive\nSubState=dead\nControlGroup=\nResult=success\nExecMainCode=exited\nExecMainStatus=0\n'; exit 0 ;;
  *) exit 0 ;;
esac
"#;

    fn fallback_registry(agents: &str) -> String {
        format!(
            r#"
[sources.peer]
command = "/bin/true"
[sources.peer.read_only]
required = [{{ id = "mode", name = "Read-only" }}]

[sources.peer2]
command = "/bin/true"
[sources.peer2.read_only]
required = [{{ id = "mode", name = "Read-only" }}]

[sources.peer3]
command = "/bin/true"
[sources.peer3.read_only]
required = [{{ id = "mode", name = "Read-only" }}]
{agents}
"#
        )
    }

    fn fallback_supervisor(
        root: &Path,
        registry_text: &str,
        observer: Arc<dyn Observer>,
    ) -> (Arc<Supervisor>, Arc<Mutex<Vec<String>>>) {
        let registry_dir = root.join("registry");
        fs::create_dir_all(&registry_dir).unwrap();
        let registry_file = registry_dir.join("sources.toml");
        write(&registry_dir, "sources.toml", registry_text);
        fs::set_permissions(&registry_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&registry_file, fs::Permissions::from_mode(0o600)).unwrap();
        let registry = Registry::load(&registry_file, fs::metadata(&registry_dir).unwrap().uid())
            .expect("registry");
        let state_root = root.join("state");
        fs::create_dir_all(&state_root).unwrap();
        fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).unwrap();
        let manager = fake_manager(root, FALLBACK_FAILING_SYSTEMCTL);
        let log = Arc::new(Mutex::new(Vec::new()));
        let logs = Arc::clone(&log);
        let supervisor = Arc::new(
            Supervisor::start(
                manager,
                Config {
                    registry,
                    limits: Limits::default(),
                    state_root,
                    search_path: OsString::from("/bin"),
                    inherited: Arc::new(|_| None),
                    log: Arc::new(move |line| lock(&logs).push(line.to_owned())),
                    observer,
                },
            )
            .expect("supervisor"),
        );
        (supervisor, log)
    }

    #[test]
    fn fallback_negative_classifications_exclude_protocol_and_missing_capability() {
        let all = [
            FallbackTrigger::StartFailed,
            FallbackTrigger::WorkerError,
            FallbackTrigger::Timeout,
        ];
        assert!(!fault_matches_triggers(
            &Fault::Protocol {
                reason: "invalid response"
            },
            &all
        ));
        assert!(!fault_matches_triggers(
            &Fault::AgentNoCapability {
                agent: "worker".into(),
                index: 1,
                r#source: "peer".into(),
                capability: "systemPrompt",
            },
            &all
        ));
        let version_mismatch = start_fault(
            AcpError::ProtocolVersion {
                requested: 1,
                returned: "2".into(),
            },
            false,
        );
        assert!(matches!(
            &version_mismatch,
            Fault::StartFailed { reason }
                if reason == "ACP protocol version mismatch: requested 1, agent returned 2"
        ));
        assert_eq!(version_mismatch.code(), "start_failed");
        assert!(!initialize_failure_fallbacks(&AcpError::ProtocolVersion {
            requested: 1,
            returned: "2".into(),
        }));
        let protocol_error = AcpError::Protocol {
            reason: "malformed initialize reply",
        };
        assert!(!initialize_failure_fallbacks(&protocol_error));
        let protocol = start_fault(protocol_error, false);
        assert!(matches!(
            &protocol,
            Fault::StartFailed { reason }
                if reason == "the worker sent an invalid response: malformed initialize reply"
        ));
        assert_eq!(protocol.code(), "start_failed");
        let rejected = AcpError::Rpc {
            code: -32022,
            message: "private message".into(),
        };
        assert!(!initialize_failure_fallbacks(&rejected));
        assert!(initialize_failure_fallbacks(&AcpError::Timeout));
        let redacted = start_fault(
            AcpError::Rpc {
                code: -32022,
                message: "private message".into(),
            },
            true,
        );
        assert!(matches!(
            &redacted,
            Fault::StartFailed { reason } if reason == "the worker rejected the request: -32022"
        ));
        assert_eq!(redacted.code(), "start_failed");
        let plain = start_fault(
            AcpError::Rpc {
                code: -32602,
                message: "plain message".into(),
            },
            false,
        );
        assert!(matches!(
            &plain,
            Fault::StartFailed { reason }
                if reason == "the worker rejected the request: -32602 plain message"
        ));
        assert!(matches!(
            start_fault(AcpError::Timeout, false),
            Fault::Timeout
        ));
        let allowed = SpawnFailure {
            fault: Fault::StartFailed {
                reason: "boom".into(),
            },
            may_fallback: true,
        };
        let refused = SpawnFailure {
            fault: Fault::StartFailed {
                reason: "refused".into(),
            },
            may_fallback: false,
        };
        assert!(spawn_failure_triggers(&allowed, &all));
        assert!(!spawn_failure_triggers(&refused, &all));
        let protocol = SpawnFailure {
            fault: Fault::Protocol {
                reason: "bad reply",
            },
            may_fallback: true,
        };
        assert!(!spawn_failure_triggers(&protocol, &all));
        let worker = SpawnFailure {
            fault: Fault::WorkerRpc {
                code: 429,
                message: "rate limit".into(),
            },
            may_fallback: true,
        };
        assert!(spawn_failure_triggers(
            &worker,
            &[FallbackTrigger::WorkerError]
        ));
        assert!(!spawn_failure_triggers(
            &worker,
            &[FallbackTrigger::StartFailed]
        ));
        let timeout = SpawnFailure {
            fault: Fault::Timeout,
            may_fallback: true,
        };
        assert!(spawn_failure_triggers(
            &timeout,
            &[FallbackTrigger::Timeout]
        ));
        assert!(!spawn_failure_triggers(
            &timeout,
            &[FallbackTrigger::WorkerError]
        ));
    }

    #[test]
    fn fallback_emits_only_for_the_attempted_source_after_body_skip() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let body_dir = tempfile::tempdir().unwrap();
        let missing = body_dir.path().join("missing.md");
        let registry = fallback_registry(&format!(
            r#"
[[agent]]
name = "flaky"
description = "Falls over past a skipped binding"
fallback_on = ["start_failed"]

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}

[[agent.bind]]
source = "peer3"
set = [{{ id = "mode", name = "Read-only" }}]
"#
        ));
        let (supervisor, log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let mut sink = NoSink;
        let error = supervisor
            .spawn(
                &mut sink,
                &Spawn::Agent {
                    name: "flaky".into(),
                    source: None,
                    fleet: None,
                },
                &workspace,
                "prompt",
                &|| false,
                Some("zcode"),
            )
            .unwrap_err();
        assert!(
            matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
            "got {error}"
        );
        let facts = lock(&observer.facts);
        let fallbacks: Vec<_> = facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::Fallback {
                    workspace,
                    agent,
                    controller,
                    from_source,
                    to_source,
                    reason,
                } => Some((
                    workspace.clone(),
                    agent.clone(),
                    controller.clone(),
                    from_source.clone(),
                    to_source.clone(),
                    reason.clone(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            fallbacks,
            vec![(
                workspace,
                "flaky".to_string(),
                Some("zcode".to_string()),
                "peer".to_string(),
                "peer3".to_string(),
                "start_failed".to_string()
            )]
        );
        drop(facts);
        let lines = lock(&log);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("agent flaky skipped binding 2 (peer2): body missing")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|line| line
                    .contains("agent flaky failed over from peer to peer3 (start_failed)")),
            "{lines:?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("failed over") && line.contains("peer2")),
            "{lines:?}"
        );
        drop(lines);
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn fallback_exhaustion_returns_prior_fault_when_later_bodies_skip() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let body_dir = tempfile::tempdir().unwrap();
        let missing = body_dir.path().join("missing.md");
        let registry = fallback_registry(&format!(
            r#"
[[agent]]
name = "flaky"
description = "Exhausts after body skips"
fallback_on = ["start_failed"]

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}

[[agent.bind]]
source = "peer3"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}
"#
        ));
        let (supervisor, log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let mut sink = NoSink;
        let error = supervisor
            .spawn(
                &mut sink,
                &Spawn::Agent {
                    name: "flaky".into(),
                    source: None,
                    fleet: None,
                },
                &workspace,
                "prompt",
                &|| false,
                None,
            )
            .unwrap_err();
        assert!(
            matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
            "got {error}"
        );
        let facts = lock(&observer.facts);
        assert!(
            !facts
                .iter()
                .any(|fact| matches!(fact, Fact::Fallback { .. })),
            "{facts:?}"
        );
        drop(facts);
        let lines = lock(&log);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("agent flaky skipped binding 2 (peer2): body missing")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|line| line.contains("agent flaky skipped binding 3 (peer3): body missing")),
            "{lines:?}"
        );
        assert!(
            !lines.iter().any(|line| line.contains("failed over")),
            "{lines:?}"
        );
        drop(lines);
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn fallback_exhaustion_returns_collected_body_skips_without_attempts() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let body_dir = tempfile::tempdir().unwrap();
        let missing = body_dir.path().join("missing.md");
        let registry = fallback_registry(&format!(
            r#"
[[agent]]
name = "skippy"
description = "Skips every body"

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}
"#
        ));
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let mut sink = NoSink;
        let error = supervisor
            .spawn(
                &mut sink,
                &Spawn::Agent {
                    name: "skippy".into(),
                    source: None,
                    fleet: None,
                },
                &workspace,
                "prompt",
                &|| false,
                None,
            )
            .unwrap_err();
        assert!(
            matches!(
                &error,
                Fault::AgentBodySkipped(skips)
                    if skips.len() == 2
                        && skips[0].index == 1
                        && skips[0].source == "peer"
                        && skips[0].reason == body::Reason::Missing
                        && skips[1].index == 2
                        && skips[1].source == "peer2"
                        && skips[1].reason == body::Reason::Missing
            ),
            "got {error}"
        );
        assert!(
            !lock(&observer.facts)
                .iter()
                .any(|fact| matches!(fact, Fact::Fallback { .. }))
        );
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn fallback_rolls_back_review_budget_before_the_attempted_source() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let body_dir = tempfile::tempdir().unwrap();
        let missing = body_dir.path().join("missing.md");
        let registry = fallback_registry(&format!(
            r#"
[[agent]]
name = "reviewer"
description = "Retries a read-only binding once"
read_only = true
max_rounds = 1
window_secs = 60
fallback_on = ["start_failed"]

[[agent.bind]]
source = "peer"
set = [{{ id = "mode", name = "Read-only" }}]

[[agent.bind]]
source = "peer2"
set = [{{ id = "mode", name = "Read-only" }}]
body = {missing:?}

[[agent.bind]]
source = "peer3"
set = [{{ id = "mode", name = "Read-only" }}]
"#
        ));
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let mut sink = NoSink;
        let error = supervisor
            .spawn(
                &mut sink,
                &Spawn::Agent {
                    name: "reviewer".into(),
                    source: None,
                    fleet: None,
                },
                &workspace,
                "prompt",
                &|| false,
                None,
            )
            .unwrap_err();
        assert!(
            matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
            "got {error}"
        );
        let facts = lock(&observer.facts);
        assert!(
            facts.iter().any(|fact| matches!(
                fact,
                Fact::Fallback {
                    agent,
                    from_source,
                    to_source,
                    reason,
                    ..
                } if agent == "reviewer"
                    && from_source == "peer"
                    && to_source == "peer3"
                    && reason == "start_failed"
            )),
            "{facts:?}"
        );
        drop(facts);
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn send_cancel_before_prompt_dispatch_releases_review_round() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &fallback_registry(""),
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let control = test_control(1);
        *lock(&control.acp_session) = Some("session-1".into());
        let session = install_review_session(&supervisor, root.path(), &workspace, control);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let error = supervisor
            .send(&mut NoSink, &session.handle, &workspace, "prompt", &|| {
                calls.fetch_add(1, Ordering::SeqCst) > 0
            })
            .unwrap_err();
        assert!(matches!(error, Fault::Cancelled), "got {error}");
        assert!(
            lock(&supervisor.review_budget.rounds).is_empty(),
            "a cancelled pre-dispatch send must not keep its round"
        );
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn dispatched_review_prompt_keeps_its_round_charged() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &fallback_registry(""),
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg(
            r#"IFS= read -r line || exit 0
id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
"#,
        );
        let control = test_control_with(1, &mut command);
        *lock(&control.acp_session) = Some("session-1".into());
        let session = install_review_session(&supervisor, root.path(), &workspace, control);
        let turn = supervisor
            .send(&mut NoSink, &session.handle, &workspace, "prompt", &|| {
                false
            })
            .expect("dispatch the prompt");
        assert_eq!(turn.stop_reason, "end_turn");
        let error = supervisor
            .send(&mut NoSink, &session.handle, &workspace, "prompt", &|| {
                false
            })
            .unwrap_err();
        assert_eq!(error.code(), "budget_exceeded");
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn failed_single_binding_review_start_releases_its_round() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let registry = fallback_registry(
            r#"
[[agent]]
name = "reviewer"
description = "Single binding reviewer"
read_only = true
max_rounds = 1
window_secs = 60

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]
"#,
        );
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let spawn = Spawn::Agent {
            name: "reviewer".into(),
            source: None,
            fleet: None,
        };
        for attempt in 0..2 {
            let mut sink = NoSink;
            let error = supervisor
                .spawn(&mut sink, &spawn, &workspace, "prompt", &|| false, None)
                .unwrap_err();
            assert!(
                matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
                "attempt {attempt} got {error}"
            );
        }
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn failed_pinned_review_start_releases_its_round() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let registry = fallback_registry(
            r#"
[[agent]]
name = "reviewer"
description = "Pinned reviewer"
read_only = true
max_rounds = 1
window_secs = 60
fallback_on = ["start_failed"]

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "peer2"
set = [{ id = "mode", name = "Read-only" }]
"#,
        );
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let spawn = Spawn::Agent {
            name: "reviewer".into(),
            source: Some("peer".into()),
            fleet: None,
        };
        for attempt in 0..2 {
            let mut sink = NoSink;
            let error = supervisor
                .spawn(&mut sink, &spawn, &workspace, "prompt", &|| false, None)
                .unwrap_err();
            assert!(
                matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
                "attempt {attempt} got {error}"
            );
        }
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn fallback_exhaustion_releases_every_review_round() {
        let root = tempfile::tempdir().unwrap();
        let observer = Arc::new(RecordingObserver::new());
        let registry = fallback_registry(
            r#"
[[agent]]
name = "reviewer"
description = "Exhausting reviewer"
read_only = true
max_rounds = 1
window_secs = 60
fallback_on = ["start_failed"]

[[agent.bind]]
source = "peer"
set = [{ id = "mode", name = "Read-only" }]

[[agent.bind]]
source = "peer2"
set = [{ id = "mode", name = "Read-only" }]
"#,
        );
        let (supervisor, _log) = fallback_supervisor(
            root.path(),
            &registry,
            Arc::clone(&observer) as Arc<dyn Observer>,
        );
        let ws = tempfile::tempdir().unwrap();
        let workspace = fs::canonicalize(ws.path()).unwrap();
        let spawn = Spawn::Agent {
            name: "reviewer".into(),
            source: None,
            fleet: None,
        };
        for attempt in 0..2 {
            let mut sink = NoSink;
            let error = supervisor
                .spawn(&mut sink, &spawn, &workspace, "prompt", &|| false, None)
                .unwrap_err();
            assert!(
                matches!(&error, Fault::StartFailed { reason } if reason == "unit success"),
                "attempt {attempt} got {error}"
            );
        }
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("stop");
    }

    #[test]
    fn review_budget_rollback_releases_failed_failover_leg() {
        let state = tempfile::tempdir().unwrap();
        let budget = ReviewBudget::new(state.path());
        let ws = Path::new("/tmp/ws");
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(10_000);
        let window = Duration::from_secs(7200);
        let key = review_key(ws, Some("agy"), "review-arch");
        assert!(budget.check_and_record(&key, 1, window, t0, None).is_ok());
        budget.rollback(&key, t0);
        assert!(
            budget
                .check_and_record(&key, 1, window, t0 + Duration::from_secs(1), None)
                .is_ok()
        );
    }

    #[test]
    fn track_tool_call_coalesces_duplicate_status_ticks() {
        let mut keys = HashMap::new();
        assert_eq!(
            track_tool_call(&mut keys, "call-1", None, Some("pending")),
            Some((1, ToolKind::Unknown, ToolStatus::Pending))
        );
        assert_eq!(
            track_tool_call(&mut keys, "call-1", None, Some("pending")),
            None
        );
        assert_eq!(
            track_tool_call(&mut keys, "call-1", Some("execute"), Some("in_progress")),
            Some((1, ToolKind::Execute, ToolStatus::Other))
        );
        for _ in 0..50 {
            assert_eq!(
                track_tool_call(&mut keys, "call-1", Some("execute"), Some("in_progress")),
                None
            );
        }
        assert_eq!(
            track_tool_call(&mut keys, "call-1", Some("execute"), Some("completed")),
            Some((1, ToolKind::Execute, ToolStatus::Completed))
        );
        assert_eq!(
            track_tool_call(&mut keys, "call-1", Some("execute"), Some("completed")),
            None
        );
    }

    #[test]
    fn reaper_pool_bounds_queue_and_fenced_observer_blocks_late_facts() {
        let pool = ReaperPool::new(1);
        let (tx, rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let first = pool.try_reserve_cap(1).expect("first slot");
        assert!(
            first
                .submit(Box::new(move || {
                    let _ = tx.send(());
                    let _ = release_rx.recv();
                }))
                .is_none()
        );
        rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let second = pool.try_reserve_cap(1).expect("queued slot");
        assert!(second.submit(Box::new(|| {})).is_none());
        assert!(
            pool.try_reserve_cap(1).is_none(),
            "queue full must fail nonblocking"
        );
        assert!(
            !pool.wait_idle(Instant::now() + Duration::from_millis(30)),
            "wait_idle must time out while a reaper job is still running"
        );
        let _ = release_tx.send(());
        pool.close();
        assert!(pool.wait_idle(Instant::now() + Duration::from_secs(2)));
        pool.join_all();

        struct CountingObserver(AtomicU64);
        impl Observer for CountingObserver {
            fn fact(&self, _: Fact) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let inner = Arc::new(CountingObserver(AtomicU64::new(0)));
        let fenced = FencedObserver::new(Arc::clone(&inner) as Arc<dyn Observer>);
        fenced.fact(Fact::Activity { worker: 1 });
        assert_eq!(inner.0.load(Ordering::Relaxed), 1);
        fenced.fence();
        fenced.fact(Fact::Activity { worker: 1 });
        assert_eq!(inner.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn ready_is_emitted_only_while_starting_and_not_aborted() {
        let observer = RecordingObserver::new();
        let control = test_control(1);
        let ready = Fact::Ready {
            worker: 1,
            elapsed: Duration::from_millis(1),
            identity: WorkerIdentity::default(),
            read_only: false,
        };
        let starting = test_session("a", Phase::Starting, PathBuf::from("/tmp/unused-a"));
        assert!(announce_ready(
            &starting,
            &control,
            &|| false,
            &observer,
            ready.clone(),
        ));
        assert!(matches!(*lock(&starting.phase), Phase::Busy));
        assert_eq!(control.turn(), 1);
        assert_eq!(lock(&observer.facts).len(), 1);

        let closing = test_session("b", Phase::Closing, PathBuf::from("/tmp/unused-b"));
        assert!(!announce_ready(
            &closing,
            &control,
            &|| false,
            &observer,
            ready.clone(),
        ));
        assert!(matches!(*lock(&closing.phase), Phase::Closing));
        assert_eq!(control.turn(), 1, "refused emission must not admit a turn");

        let aborted = test_session("c", Phase::Starting, PathBuf::from("/tmp/unused-c"));
        assert!(!announce_ready(
            &aborted,
            &control,
            &|| true,
            &observer,
            ready.clone(),
        ));
        assert!(matches!(*lock(&aborted.phase), Phase::Starting));
        assert_eq!(control.turn(), 1, "abort must not admit a turn");
        assert_eq!(lock(&observer.facts).len(), 1);

        let mut child = lock(&control.waiter).take().expect("waiter");
        drop(control);
        let _ = child.wait();
    }

    #[test]
    fn remove_state_dir_relaxes_owned_read_only_dirs_after_permission_denied() {
        let root = tempfile::tempdir().unwrap();
        let uid = fs::metadata(root.path()).unwrap().uid();
        let state = root.path().join("state");
        let nested = state.join("nested");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("data"), "x").unwrap();
        let outside = root.path().join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("keep"), "keep").unwrap();
        std::os::unix::fs::symlink(&outside, state.join("link")).unwrap();
        fs::set_permissions(&nested, fs::Permissions::from_mode(0o500)).unwrap();
        fs::set_permissions(&outside, fs::Permissions::from_mode(0o500)).unwrap();
        remove_state_dir(&state, uid).expect("state removed");
        assert!(!state.exists());
        assert!(outside.join("keep").exists());
        assert_eq!(
            fs::metadata(&outside).unwrap().mode() & 0o777,
            0o500,
            "a symlink target keeps its mode"
        );
        fs::set_permissions(&outside, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn manager_diagnostic_bounds_silent_and_flooding_children() {
        let mut silent = Command::new("/bin/sleep")
            .arg("5")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        assert_eq!(manager_diagnostic(&mut silent), "");
        assert!(started.elapsed() < Duration::from_secs(2));
        let _ = silent.kill();
        let _ = silent.wait();

        let mut flood = Command::new("/bin/sh")
            .args(["-c", "head -c 65536 /dev/zero | tr '\\0' x >&2"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let text = manager_diagnostic(&mut flood);
        assert_eq!(text.len(), 8192);
        let _ = flood.kill();
        let _ = flood.wait();
    }

    #[test]
    fn reaper_submit_returns_work_after_close_and_wakes_idle_waiters() {
        let pool = ReaperPool::new(0);
        let permit = pool.try_reserve().expect("reserved slot");
        let waiting = Arc::clone(&pool);
        let waiter =
            thread::spawn(move || waiting.wait_idle(Instant::now() + Duration::from_secs(2)));
        thread::sleep(Duration::from_millis(50));
        pool.close();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let callback_idle = Arc::new(AtomicBool::new(false));
        let idle_probe = Arc::clone(&callback_idle);
        let probe_pool = Arc::clone(&pool);
        let job: ReaperJob = Box::new(move || {
            flag.store(true, Ordering::Release);
            idle_probe.store(probe_pool.wait_idle(Instant::now()), Ordering::Release);
        });
        let (rejected, guard) = permit.submit(job).expect("closed pool returns the job");
        assert!(
            !pool.wait_idle(Instant::now()),
            "the rejected reservation stays active before the callback runs"
        );
        rejected();
        assert!(ran.load(Ordering::Acquire));
        assert!(
            !callback_idle.load(Ordering::Acquire),
            "the callback observes the guarded active slot"
        );
        assert!(
            !waiter.is_finished(),
            "an idle waiter stays blocked while the inline callback runs"
        );
        drop(guard);
        assert!(
            waiter.join().expect("waiter joined"),
            "guard drop must wake idle waiters"
        );
        let state = lock(&pool.state);
        assert_eq!((state.reserved, state.active, state.queue.len()), (0, 0, 0));
        drop(state);
        assert!(pool.wait_idle(Instant::now() + Duration::from_secs(1)));
        pool.join_all();
    }

    #[test]
    fn reaper_worker_recovers_from_a_panicking_job() {
        let pool = ReaperPool::new(1);
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        assert!(
            pool.try_reserve()
                .expect("first slot")
                .submit(Box::new(|| panic!("reaper job panicked")))
                .is_none()
        );
        assert!(
            pool.try_reserve()
                .expect("second slot")
                .submit(Box::new(move || flag.store(true, Ordering::Release)))
                .is_none()
        );
        pool.close();
        assert!(pool.wait_idle(Instant::now() + Duration::from_secs(2)));
        assert!(
            ran.load(Ordering::Acquire),
            "worker continues after a panic"
        );
        assert_eq!(lock(&pool.state).active, 0);
        pool.join_all();
    }

    #[test]
    fn reap_finishes_closing_inline_when_the_pool_closed_before_submit() {
        let root = tempfile::tempdir().unwrap();
        let state_root = root.path().join("state");
        fs::create_dir_all(&state_root).unwrap();
        fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).unwrap();
        let registry_dir = root.path().join("registry");
        fs::create_dir_all(&registry_dir).unwrap();
        let script = r#"#!/bin/sh
case "$*" in
  *--property=Version*) echo 255; exit 0 ;;
  *list-units*) exit 0 ;;
  *" stop "*) exit 0 ;;
  *show*)
    printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nResult=success\nExecMainCode=exited\nExecMainStatus=0\n'
    exit 0 ;;
esac
exit 0
"#;
        let manager = fake_manager(root.path(), script);
        let observer = Arc::new(RecordingObserver::new());
        let supervisor = Arc::new(
            Supervisor::start(
                manager,
                Config {
                    registry: test_registry(&registry_dir),
                    limits: Limits::default(),
                    state_root: state_root.clone(),
                    search_path: OsString::from("/bin"),
                    inherited: Arc::new(|_| None),
                    log: Arc::new(|_| {}),
                    observer: Arc::clone(&observer) as Arc<dyn Observer>,
                },
            )
            .expect("supervisor"),
        );
        let id = "a".repeat(32);
        let state_dir = state_root.join(&id);
        fs::create_dir(&state_dir).unwrap();
        fs::write(state_dir.join("marker"), "x").unwrap();
        let session = test_session(
            &id,
            Phase::Idle {
                since: Instant::now(),
            },
            state_dir.clone(),
        );
        lock(&supervisor.core.sessions).insert(session.handle.clone(), session.clone());

        let parked = lock(&session.phase);
        let reaper_supervisor = Arc::clone(&supervisor);
        let reaper_thread = thread::spawn(move || reaper_supervisor.reap());
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if lock(&supervisor.reaper.state).reserved == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "reap never reserved a slot");
            thread::yield_now();
        }
        supervisor.reaper.close();
        drop(parked);
        reaper_thread.join().expect("reap thread");

        assert!(lock(&supervisor.core.sessions).is_empty());
        assert!(!state_dir.exists());
        {
            let facts = lock(&observer.facts);
            assert_eq!(facts.len(), 1, "{facts:?}");
            assert!(matches!(
                facts.first(),
                Some(Fact::Closed {
                    worker: 1,
                    expected: true,
                    ..
                })
            ));
        }
        let state = lock(&supervisor.reaper.state);
        assert_eq!((state.reserved, state.active, state.queue.len()), (0, 0, 0));
        drop(state);
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("clean stop");
    }

    #[test]
    fn startup_reclaims_owned_state_dirs_and_keeps_live_ones() {
        let root = tempfile::tempdir().unwrap();
        let state_root = root.path().join("state");
        fs::create_dir_all(&state_root).unwrap();
        fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).unwrap();
        let registry_dir = root.path().join("registry");
        fs::create_dir_all(&registry_dir).unwrap();
        let owned = "c".repeat(32);
        let live = "d".repeat(32);
        let empty = "e".repeat(32);
        let unknown = "f".repeat(32);
        let script = r#"#!/bin/sh
for last; do :; done
case "$*" in
  *--property=Version*) echo 255; exit 0 ;;
  *list-units*)
    printf 'acporter-w-@OWNED@.service loaded active running A\n'
    exit 0 ;;
  *" stop "*) exit 0 ;;
  *show*)
    case "$last" in
      acporter-w-@OWNED@.service)
        printf 'Description=acporter worker\nExecStart={ path=/old/acporter ; argv[]=/old/acporter gate -- /bin/true ; ignore_errors=no }\nLoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nResult=success\nExecMainCode=exited\nExecMainStatus=0\n' ;;
      acporter-w-@LIVE@.service)
        printf 'LoadState=loaded\nActiveState=active\nSubState=running\nControlGroup=/x\nResult=success\nExecMainCode=exited\nExecMainStatus=0\n' ;;
      acporter-w-@EMPTY@.service)
        printf '\n' ;;
      acporter-w-@UNKNOWN@.service)
        printf 'LoadState=loaded\nActiveState=unrecognized\nSubState=running\nControlGroup=/x\nResult=success\nExecMainCode=exited\nExecMainStatus=0\n' ;;
      *) printf '\n' ;;
    esac
    exit 0 ;;
esac
exit 0
"#
        .replace("@OWNED@", &owned)
        .replace("@LIVE@", &live)
        .replace("@EMPTY@", &empty)
        .replace("@UNKNOWN@", &unknown);
        let manager = fake_manager(root.path(), &script);
        let owned_dir = state_root.join(&owned);
        let live_dir = state_root.join(&live);
        let empty_dir = state_root.join(&empty);
        let unknown_dir = state_root.join(&unknown);
        fs::create_dir(&owned_dir).unwrap();
        fs::create_dir(&live_dir).unwrap();
        fs::create_dir(&empty_dir).unwrap();
        fs::create_dir(&unknown_dir).unwrap();
        fs::write(live_dir.join("marker"), "x").unwrap();
        fs::write(empty_dir.join("marker"), "x").unwrap();
        fs::write(unknown_dir.join("marker"), "x").unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let logs = Arc::clone(&log);
        let supervisor = Arc::new(
            Supervisor::start(
                manager,
                Config {
                    registry: test_registry(&registry_dir),
                    limits: Limits::default(),
                    state_root: state_root.clone(),
                    search_path: OsString::from("/bin"),
                    inherited: Arc::new(|_| None),
                    log: Arc::new(move |line| lock(&logs).push(line.to_owned())),
                    observer: Arc::new(RecordingObserver::new()),
                },
            )
            .expect("supervisor"),
        );
        assert!(!owned_dir.exists());
        assert!(live_dir.exists(), "a live unit's state directory stays");
        assert!(
            empty_dir.exists(),
            "an empty unit state keeps its state directory"
        );
        assert!(
            unknown_dir.exists(),
            "an unrecognized unit state keeps its state directory"
        );
        assert!(
            lock(&log)
                .iter()
                .any(|line| line.contains("reclaimed 1 worker unit(s) and 1 state directory(s)")),
            "{:?}",
            lock(&log)
        );
        supervisor
            .stop(Instant::now() + Duration::from_secs(2))
            .expect("clean stop");
    }
}
