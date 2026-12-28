//! Typed, content-free lifecycle facts of supervised sessions.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Identifies one supervised worker within a daemon lifetime.
pub type WorkerId = u64;

/// How a turn ended, from the supervisor's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    EndTurn,
    Cancelled,
    Other,
    Timeout,
    OutputLimit,
    WorkerError,
    Protocol,
    Failed,
}

/// The allowlisted class of a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    Read,
    Edit,
    Execute,
    Other,
    Unknown,
}

impl ToolKind {
    /// Maps an ACP tool kind string; unknown values stay unclassified.
    pub fn of(kind: Option<&str>) -> Self {
        match kind {
            Some("read") => Self::Read,
            Some("edit") => Self::Edit,
            Some("execute") => Self::Execute,
            Some(_) => Self::Other,
            None => Self::Unknown,
        }
    }
}

/// The allowlisted phase of a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Pending,
    Completed,
    Failed,
    Other,
}

impl ToolStatus {
    /// Maps an ACP tool status string; unknown values stay unclassified.
    pub fn of(status: Option<&str>) -> Self {
        match status {
            Some("pending") => Self::Pending,
            Some("completed") => Self::Completed,
            Some("failed") => Self::Failed,
            _ => Self::Other,
        }
    }
}

/// Direction of a wire transfer, from the daemon's perspective.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    In,
    Out,
}

/// Lengths of one wire transfer; the payload itself never travels with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transfer {
    pub direction: Direction,
    pub bytes: u64,
    pub frames: u64,
    pub retries: u32,
}

/// Receives transfer lengths from the ACP wire.
pub type TransferSink = Arc<dyn Fn(Transfer) + Send + Sync>;

/// A transfer sink that accepts and drops every transfer.
pub fn discard_transfers() -> TransferSink {
    Arc::new(|_: Transfer| {})
}

/// How a worker's unit ended, from the manager's record of that unit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Exit {
    /// `ExecMainCode`: 1 exited, 2 killed, 3 core-dumped.
    pub code: Option<u64>,
    /// `ExecMainStatus`: the exit status, or the number of the signal.
    pub status: Option<u64>,
    /// The manager attributed the end to the kernel OOM killer from the
    /// unit cgroup's own OOM event. A signal alone never sets it.
    pub oom: bool,
}

/// The deadline that expired for one worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadlinePhase {
    Startup,
    Turn,
    Permission,
}

/// The allowlisted class of a permission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionOutcome {
    Allow,
    Reject,
    Cancel,
    Expired,
    Other,
}

/// The approved identity labels one worker started with; every slot
/// stays `None` until local approval confirms it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerIdentity {
    pub model: Option<String>,
    pub role: Option<String>,
    pub provider: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
}

/// One content-free fact about a supervised session. No fact carries a
/// handle, a tool call id, a title, a prompt, an answer or stop reason
/// text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fact {
    Capacity {
        workspace: PathBuf,
    },
    Busy {
        worker: WorkerId,
    },
    Starting {
        worker: WorkerId,
        source: String,
        workspace: PathBuf,
        controller: Option<String>,
        agent: Option<String>,
    },
    Ready {
        worker: WorkerId,
        elapsed: Duration,
        identity: WorkerIdentity,
        read_only: bool,
    },
    TurnBegan {
        worker: WorkerId,
        /// The per-worker turn counter, starting at 1; 0 before the first
        /// turn.
        turn: u64,
        warm: bool,
        /// UTF-8 length of the admitted prompt; the prompt never travels.
        prompt_bytes: u64,
    },
    FirstAnswer {
        worker: WorkerId,
        turn: u64,
        elapsed: Duration,
    },
    PermissionBegan {
        worker: WorkerId,
        turn: u64,
    },
    PermissionEnded {
        worker: WorkerId,
        turn: u64,
        elapsed: Duration,
        outcome: PermissionOutcome,
    },
    /// Emitted before the terminal fact of the expired phase.
    Deadline {
        worker: WorkerId,
        turn: u64,
        phase: DeadlinePhase,
        elapsed: Duration,
    },
    ToolCall {
        worker: WorkerId,
        turn: u64,
        /// 0 when the turn already tracks 256 distinct calls: the call has
        /// no identity.
        key: u32,
        kind: ToolKind,
        status: ToolStatus,
    },
    Activity {
        worker: WorkerId,
    },
    Backpressure {
        worker: WorkerId,
        turn: u64,
    },
    TurnEnded {
        worker: WorkerId,
        turn: u64,
        elapsed: Duration,
        permissions: Duration,
        outcome: Outcome,
        /// UTF-8 length of the assembled answer: a whole rejected chunk
        /// counts zero, a failed turn keeps what was assembled.
        answer_bytes: u64,
    },
    Closed {
        worker: WorkerId,
        expected: bool,
        exit: Exit,
    },
    Transfer {
        worker: WorkerId,
        direction: Direction,
        bytes: u64,
        frames: u64,
    },
    Fallback {
        workspace: PathBuf,
        agent: String,
        controller: Option<String>,
        from_source: String,
        to_source: String,
        reason: String,
    },
}

/// Receives the facts of supervised sessions.
pub trait Observer: Send + Sync {
    fn fact(&self, fact: Fact);
}

/// An observer that accepts and drops every fact.
pub fn discard() -> Arc<dyn Observer> {
    Arc::new(Discard)
}

struct Discard;

impl Observer for Discard {
    fn fact(&self, _fact: Fact) {}
}
