//! Native ACP backend: wraps the process supervisor, unclaimed spawn-handle
//! bookkeeping, and the IPC turn sink that forwards progress and permission
//! requests to one connection.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use session::acp::{Decision, Permission, SessionStarted, TurnSink, Update};
use session::manager::Manager;
use session::observe::WorkerId;
use session::registry::Registry;
use session::supervisor::{
    Config, Fault, Limits, Spawn, Status, Supervisor, Turn, TurnToken,
};

use crate::ipc;
use crate::telemetry::Collector;

use super::connection::{
    Connection, Kind, Op, Pending, flush_thought_now, push_thought, route_update,
};
use super::lock;

/// How long a spawn result stays open for a claim before the daemon closes it.
const CLAIM_TTL: Duration = Duration::from_secs(5);
/// Wait slice for a pending permission decision so polled cancellation and
/// connection death remain prompt without busy-spinning.
const PERMISSION_SLICE: Duration = Duration::from_millis(50);

/// Supervisor-backed session operations and unclaimed-handle claims.
pub(super) struct AcpBackend {
    supervisor: Arc<Supervisor>,
    /// Spawn results written but not claimed yet, keyed by handle. The
    /// reaper and the connection sweeps close every entry and leave a
    /// tombstone only while their close runs.
    unclaimed: Arc<Mutex<Unclaimed>>,
}

impl AcpBackend {
    pub(super) fn start(
        registry: Registry,
        limits: Limits,
        state_root: PathBuf,
        search_path: OsString,
        collector: Arc<Collector>,
    ) -> Result<Self, (i32, String)> {
        let manager =
            Manager::connect(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
        let supervisor = Supervisor::start(
            manager,
            Config {
                registry,
                limits,
                state_root,
                search_path,
                inherited: Arc::new(|name| std::env::var_os(name)),
                log: Arc::new(|line| eprintln!("acporter: {line}")),
                observer: collector,
            },
        )
        .map_err(|error| (1, error.to_string()))?;
        if supervisor.daemon_unit().is_none() {
            eprintln!(
                "acporter: the daemon does not run as a systemd user service; worker lifetime is not bound to it"
            );
        }
        Ok(Self {
            supervisor: Arc::new(supervisor),
            unclaimed: Arc::new(Mutex::new(Unclaimed {
                entries: HashMap::new(),
                pending_reap: VecDeque::new(),
            })),
        })
    }

    pub(super) fn limits(&self) -> Limits {
        self.supervisor.limits()
    }

    pub(super) fn reload(&self, registry: Registry, limits: Limits) {
        self.supervisor.reload(registry, limits);
    }

    pub(super) fn owns_worker(&self, control_group: &str) -> bool {
        self.supervisor.owns_worker(control_group)
    }

    pub(super) fn reap(&self) {
        self.supervisor.reap();
    }

    pub(super) fn sample(&self) -> Vec<(WorkerId, Option<u64>, Option<u64>)> {
        self.supervisor.sample()
    }

    pub(super) fn is_stopping(&self) -> bool {
        self.supervisor.is_stopping()
    }

    pub(super) fn stop(&self, deadline: Instant) -> Result<(), Fault> {
        self.supervisor.stop(deadline)
    }

    pub(super) fn session_labels(
        &self,
        handle: &str,
        workspace: &Path,
        canonical: Option<&Path>,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let labels = match canonical {
            Some(path) => self.supervisor.session_labels_canonical(handle, path),
            None => self.supervisor.session_labels(handle, workspace),
        };
        match labels {
            Some((source, agent, controller)) => (Some(source), agent, controller),
            None => (None, None, None),
        }
    }

    pub(super) fn worker_session(
        &self,
        worker: u64,
        cwd: Option<&Path>,
    ) -> Result<(String, PathBuf), Fault> {
        self.supervisor.worker_session(worker, cwd)
    }

    pub(super) fn status(&self, target: &Path, handle: Option<&str>) -> Result<Vec<Value>, Fault> {
        self.supervisor
            .status(target, handle)
            .map(|entries| entries.into_iter().map(entry_frame).collect())
    }

    pub(super) fn cancel(&self, handle: &str, workspace: &Path) -> Result<(), Fault> {
        self.supervisor.cancel(handle, workspace)
    }

    pub(super) fn cancel_with_token(
        &self,
        handle: &str,
        workspace: &Path,
        token: &Arc<TurnToken>,
    ) -> Result<(), Fault> {
        self.supervisor.cancel_with_token(handle, workspace, token)
    }

    pub(super) fn spawn(
        &self,
        sink: &mut IpcSink,
        spawn: &Spawn,
        workspace: &Path,
        prompt: &str,
        abort: &dyn Fn() -> bool,
        controller: Option<&str>,
    ) -> Result<Turn, Fault> {
        self.supervisor
            .spawn(sink, spawn, workspace, prompt, abort, controller)
    }

    pub(super) fn send_with_token(
        &self,
        sink: &mut IpcSink,
        handle: &str,
        workspace: &Path,
        prompt: &str,
        token: &Arc<TurnToken>,
        abort: &dyn Fn() -> bool,
    ) -> Result<Turn, Fault> {
        self.supervisor
            .send_with_token(sink, handle, workspace, prompt, token, abort)
    }

    pub(super) fn close(&self, handle: &str, workspace: &Path) -> Result<(), Fault> {
        self.supervisor.close(handle, workspace)
    }

    pub(super) fn close_unclaimed(&self, handle: &str) -> Result<(), Fault> {
        self.supervisor.close_unclaimed(handle)
    }

    /// Publishes a spawn result for its owner to claim. The dead check and
    /// the insert share the registry lock with `end`'s sweep, so a
    /// connection that ended either refuses the registration or the sweep
    /// still closes the entry.
    pub(super) fn register(
        &self,
        connection: &Connection,
        handle: &str,
        workspace: PathBuf,
    ) -> bool {
        let mut registry = lock(&self.unclaimed);
        if connection.dead.load(Ordering::Acquire) {
            return false;
        }
        registry.entries.insert(
            handle.to_owned(),
            Claim::Live(Entry {
                workspace,
                connection: connection.id,
                deadline: Instant::now() + CLAIM_TTL,
            }),
        );
        // The announcement's busy window ends under the registry lock, the
        // lock the claim and adoption decisions read: once the entry is
        // live, a second claim of the handle takes the status probe and a
        // send or close takes the adoption path.
        connection.mark_registered(handle);
        true
    }

    /// A send or close that names a handle adopts it, so the reaper cannot
    /// reclaim a session now in use. The entry only moves for the workspace
    /// that owns the session; a tombstone never moves.
    pub(super) fn adopt(&self, handle: &str, workspace: &Path) -> bool {
        let mut registry = lock(&self.unclaimed);
        let adopted = match registry.entries.get(handle) {
            Some(Claim::Live(entry)) => same_workspace(&entry.workspace, workspace),
            Some(Claim::Reaped) => return false,
            None => false,
        };
        if adopted {
            registry.entries.remove(handle);
        }
        true
    }

    pub(super) fn has_unclaimed(&self, handle: &str) -> bool {
        lock(&self.unclaimed).entries.contains_key(handle)
    }

    /// Held across the status probe so the reaper cannot reclaim the
    /// session between the probe and the removal. A tombstone means the
    /// reaper won: the session is in teardown and stays unclaimed.
    pub(super) fn claim(&self, target: &Path, handle: &str, announced: bool) -> Result<(), Fault> {
        let mut registry = lock(&self.unclaimed);
        if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
            return Err(Fault::UnknownHandle);
        }
        if announced && !registry.entries.contains_key(handle) {
            return Err(Fault::Busy);
        }
        self.supervisor.status(target, Some(handle))?;
        registry.entries.remove(handle);
        Ok(())
    }

    pub(super) fn drop_connection(&self, connection: u64) {
        self.reclaim_matching(|entry| entry.connection == connection, false);
    }

    pub(super) fn expire_unclaimed(&self) {
        let now = Instant::now();
        let mut batch = {
            let mut registry = lock(&self.unclaimed);
            let due = registry.take_for_reclaim(|entry| entry.deadline <= now);
            registry.pending_reap.extend(due);
            std::mem::take(&mut registry.pending_reap)
        };
        while let Some(handle) = batch.pop_front() {
            let weak = Arc::downgrade(&self.unclaimed);
            let handle_done = handle.clone();
            let enqueued = self
                .supervisor
                .enqueue_unclaimed_reap(handle.clone(), move |outcome| {
                    if outcome.is_ok() {
                        eprintln!("acporter: reclaimed an unclaimed session");
                    }
                    if let Some(unclaimed) = weak.upgrade() {
                        let mut registry = lock(&unclaimed);
                        if matches!(registry.entries.get(&handle_done), Some(Claim::Reaped)) {
                            registry.entries.remove(&handle_done);
                        }
                    }
                });
            if !enqueued {
                batch.push_front(handle);
                break;
            }
        }
        if !batch.is_empty() {
            let mut registry = lock(&self.unclaimed);
            for handle in batch.into_iter().rev() {
                registry.pending_reap.push_front(handle);
            }
        }
    }

    fn reclaim_matching(&self, matches: impl Fn(&Entry) -> bool, announce: bool) {
        let due = lock(&self.unclaimed).take_for_reclaim(matches);
        self.reclaim(due, announce);
    }

    /// Closes the sessions of reaped entries outside the registry lock, then
    /// retires their tombstones. While a tombstone stands, a claim fails
    /// instead of adopting a session in teardown.
    fn reclaim(&self, due: Vec<String>, announce: bool) {
        for handle in &due {
            if self.supervisor.close_unclaimed(handle).is_ok() && announce {
                eprintln!("acporter: reclaimed an unclaimed session");
            }
        }
        if due.is_empty() {
            return;
        }
        let mut registry = lock(&self.unclaimed);
        for handle in &due {
            if matches!(registry.entries.get(handle), Some(Claim::Reaped)) {
                registry.entries.remove(handle);
            }
        }
    }
}

/// The unclaimed spawn results.
struct Unclaimed {
    entries: HashMap<String, Claim>,
    /// Expired handles waiting for reaper pool capacity while their
    /// `Claim::Reaped` tombstones prevent adoption.
    pending_reap: VecDeque<String>,
}

/// A live claim window, or the tombstone the reaper or a connection sweep
/// leaves while its close still runs: a claim in that window must fail
/// instead of adopting a session that is about to disappear.
enum Claim {
    Live(Entry),
    Reaped,
}

struct Entry {
    workspace: PathBuf,
    connection: u64,
    deadline: Instant,
}

impl Unclaimed {
    fn take_for_reclaim(&mut self, matches: impl Fn(&Entry) -> bool) -> Vec<String> {
        let mut due = Vec::new();
        for (handle, claim) in &mut self.entries {
            if let Claim::Live(entry) = claim
                && matches(entry)
            {
                due.push(handle.clone());
                *claim = Claim::Reaped;
            }
        }
        due
    }
}

/// Whether a stored spawn workspace and a request workspace name the same
/// directory, symlinks included.
fn same_workspace(stored: &Path, requested: &Path) -> bool {
    // A path that no longer resolves must not adopt: the entry stays for
    // disconnect or expiry to reclaim.
    match (stored.canonicalize(), requested.canonicalize()) {
        (Ok(stored), Ok(requested)) => stored == requested,
        _ => false,
    }
}

fn entry_frame(entry: Status) -> Value {
    let mut frame = json!({
        "source": entry.source,
        "state": entry.state,
        "model": entry.model,
        "agent": entry.agent,
        "memoryBytes": entry.memory_bytes,
        "cpuUsec": entry.cpu_usec,
    });
    if let Some(telemetry) = &entry.telemetry {
        frame["turnTelemetry"] = ipc::telemetry_value(telemetry);
    }
    frame
}

/// Forwards turn progress and permission requests to the operation's client.
pub(super) struct IpcSink {
    connection: Arc<Connection>,
    op: Arc<Op>,
    id: u64,
    progress: bool,
    deadline_passed: bool,
}

impl IpcSink {
    pub(super) fn new(connection: Arc<Connection>, op: Arc<Op>, id: u64, progress: bool) -> Self {
        Self {
            connection,
            op,
            id,
            progress,
            deadline_passed: false,
        }
    }
}

impl TurnSink for IpcSink {
    fn started(&mut self, session: &SessionStarted) {
        // Record winning labels before emitting `Started`, so `Started`,
        // `Update`, `Permission`, and terminal frames follow fallback.
        if let Kind::Spawn { controller, .. } = &self.op.kind {
            *lock(&self.op.labels) = (
                self.connection.known_source(session.source),
                session.agent.map(str::to_owned),
                controller.clone(),
            );
        }
        // The record precedes the write so a claim racing the frame finds
        // the announcement.
        let _ = self.op.announced.set(session.handle.to_owned());
        let frame = ipc::session_frame(self.id, session);
        let _ = self.connection.write(&frame, self.op.class());
    }

    fn update(&mut self, update: Update) {
        route_update(
            self.progress,
            update,
            |text| push_thought(&self.connection, &self.op, self.id, &text, Instant::now()),
            |other| {
                flush_thought_now(&self.connection, &self.op, self.id, Instant::now());
                if let Some(frame) = ipc::update(self.id, &other) {
                    let _ = self.connection.write(&frame, self.op.class());
                }
            },
        );
    }

    fn permission(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        flush_thought_now(&self.connection, &self.op, self.id, Instant::now());
        self.decide(request, cancelled)
    }

    fn permission_expired(&self) -> bool {
        self.deadline_passed
    }
}

impl IpcSink {
    /// Announces the pending action, then waits on the action condvar for the
    /// client's decision, a cancelled turn, a dead connection, or the deadline.
    /// Whichever fires first is recorded as the action's outcome.
    fn decide(&mut self, request: Permission, cancelled: &dyn Fn() -> bool) -> Decision {
        self.deadline_passed = false;
        let Some(action) = session::random_hex(16) else {
            return request.decline();
        };
        *lock(&self.op.action) = Some(Pending {
            id: action.clone(),
            decision: None,
        });
        let budget = self.connection.shared.live().limits.permission_timeout;
        let frame = ipc::permission(self.id, &action, &request, budget);
        if self.connection.write(&frame, self.op.class()).is_err() {
            let decision = request.decline();
            self.store(&action, &decision);
            return decision;
        }
        let deadline = Instant::now() + budget;
        let mut stored = lock(&self.op.action);
        loop {
            // The client's decision and the deadline fallback land in one
            // section, so exactly one of them wins the action.
            match stored.as_mut() {
                Some(pending) if pending.id == action => {
                    if let Some(decision) = pending.decision.clone() {
                        break decision;
                    }
                    if cancelled()
                        || self.op.abort.load(Ordering::Acquire)
                        || self.connection.dead.load(Ordering::Acquire)
                    {
                        pending.decision = Some(Decision::Cancel);
                        break Decision::Cancel;
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        self.deadline_passed = true;
                        let decision = request.decline();
                        pending.decision = Some(decision.clone());
                        break decision;
                    }
                    let wait = (deadline - now).min(PERMISSION_SLICE);
                    let (next, _) = self
                        .op
                        .action_cv
                        .wait_timeout(stored, wait)
                        .unwrap_or_else(PoisonError::into_inner);
                    stored = next;
                }
                _ => break Decision::Cancel,
            }
        }
    }

    /// Records the outcome of an action that never reached the poll loop.
    fn store(&self, action: &str, decision: &Decision) {
        if let Some(pending) = lock(&self.op.action).as_mut()
            && pending.id == action
            && pending.decision.is_none()
        {
            pending.decision = Some(decision.clone());
            self.op.action_cv.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unclaimed_reap_tombstone_blocks_adoption_and_retries_after_saturation() {
        let now = Instant::now();
        let mut unclaimed = Unclaimed {
            entries: HashMap::new(),
            pending_reap: VecDeque::new(),
        };
        unclaimed.entries.insert(
            "h1".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 1,
                deadline: now - Duration::from_secs(1),
            }),
        );
        unclaimed.entries.insert(
            "h2".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 2,
                deadline: now + Duration::from_secs(60),
            }),
        );

        let due = unclaimed.take_for_reclaim(|entry| entry.deadline <= now);
        assert_eq!(due, vec!["h1".to_owned()]);
        unclaimed.pending_reap.extend(due);
        assert!(matches!(unclaimed.entries.get("h1"), Some(Claim::Reaped)));

        let raced = unclaimed.take_for_reclaim(|entry| entry.connection == 1);
        assert!(raced.is_empty(), "tombstone must not be re-claimed");

        let mut batch = std::mem::take(&mut unclaimed.pending_reap);
        let handle = batch.pop_front().expect("queued handle");
        batch.push_front(handle);
        for item in batch.into_iter().rev() {
            unclaimed.pending_reap.push_front(item);
        }
        assert_eq!(unclaimed.pending_reap, VecDeque::from(["h1".to_owned()]));
        assert!(matches!(unclaimed.entries.get("h1"), Some(Claim::Reaped)));

        let retry = unclaimed.pending_reap.pop_front().expect("retry handle");
        assert_eq!(retry, "h1");
        if matches!(unclaimed.entries.get(&retry), Some(Claim::Reaped)) {
            unclaimed.entries.remove(&retry);
        }
        assert!(!unclaimed.entries.contains_key("h1"));
        assert!(matches!(unclaimed.entries.get("h2"), Some(Claim::Live(_))));
    }
}
