use std::io;
use std::path::Path;
use std::time::Duration;

use crate::manager::read_limit_value;
use crate::registry::{DuplicateReviewPolicy, RegistryBudgets, RegistryLimits};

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

impl Default for Limits {
    fn default() -> Self {
        let review_max_rounds = super::review_max_rounds_env().unwrap_or(3);
        let review_window_secs = super::review_window_secs_env().unwrap_or(2 * 60 * 60);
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
        if let Some(v) = super::review_max_rounds_env().or(budgets.review_max_rounds) {
            self.review_max_rounds = v;
        }
        if let Some(v) = super::review_window_secs_env().or(budgets.review_window_secs) {
            self.review_window = Duration::from_secs(v);
        }
        if let Some(v) = budgets.duplicate_open_review {
            self.duplicate_open_review = v;
        }
    }
}

/// The unit cgroup must already enforce the requested limits; anything else
/// means the user manager cannot isolate sessions.
pub(super) fn verify_limits(cgroup_dir: &Path, limits: &Limits) -> Result<(), String> {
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
