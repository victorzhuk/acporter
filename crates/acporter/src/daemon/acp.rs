//! Native ACP backend: wraps the process supervisor, unclaimed spawn-handle
//! bookkeeping, and the IPC turn sink that forwards progress and permission
//! requests to one connection.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use session::acp::{Decision, Permission, SessionStarted, TurnSink, Update};
use session::manager::Manager;
use session::observe::WorkerId;
use session::registry::Registry;
use session::supervisor::{Config, Fault, Limits, Spawn, Status, Supervisor, Turn, TurnToken};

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
        let manager = Manager::connect(|name| std::env::var_os(name))
            .map_err(|error| (1, error.to_string()))?;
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

    /// Announces a handle before its spawn emits `Started`, so a claim or
    /// handle-taking call from any connection meets the busy window.
    fn announce(&self, handle: &str) {
        lock(&self.unclaimed)
            .entries
            .insert(handle.to_owned(), Claim::Announced);
    }

    /// Removes the announcement of a spawn that ended without publishing its
    /// result; a published or reclaimed entry is left alone.
    fn withdraw_announcement(&self, handle: &str) {
        let mut registry = lock(&self.unclaimed);
        if matches!(registry.entries.get(handle), Some(Claim::Announced)) {
            registry.entries.remove(handle);
        }
    }

    /// Publishes a spawn result for its owner to claim, replacing the sink's
    /// announcement under the registry lock. The dead check and the insert
    /// share that lock with `end`'s sweep, so a connection that ended either
    /// refuses the registration or the sweep still closes the entry.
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
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );
        true
    }

    /// A send or close that names a handle adopts it, so the reaper cannot
    /// reclaim a session now in use. A tombstoned handle is unknown; an
    /// announced handle is busy only for calls that meet the spawn window,
    /// while a kill is exempt. The entry only moves for the workspace that
    /// owns the session, and only while the requesting connection is live.
    pub(super) fn adopt(
        &self,
        connection: &Connection,
        handle: &str,
        workspace: &Path,
        check_busy_window: bool,
    ) -> Result<(), Fault> {
        let Some((stored, reaped)) =
            lock(&self.unclaimed).adopt_snapshot(handle, check_busy_window)?
        else {
            return Ok(());
        };
        let matches = same_workspace(&stored, workspace);
        lock(&self.unclaimed).adopt_finish(
            handle,
            matches,
            &reaped,
            check_busy_window,
            &connection.dead,
        )
    }

    /// Applies the adoption gates without removing a live entry, so a caller
    /// can reject a busy or tombstoned handle before its work starts and
    /// adopt it later under the same gate.
    pub(super) fn check_adoption(
        &self,
        handle: &str,
        check_busy_window: bool,
    ) -> Result<(), Fault> {
        lock(&self.unclaimed).adoption_gate(handle, check_busy_window)
    }

    /// Probes the session state outside the registry lock, so path
    /// canonicalization and the supervisor scan never block the reaper. The
    /// reap marker and gates run again under the lock before removal: a
    /// tombstone, a reap, or an announcement written during the probe still
    /// wins.
    pub(super) fn claim(&self, target: &Path, handle: &str) -> Result<(), Fault> {
        let reaped = lock(&self.unclaimed).claim_snapshot(handle)?;
        self.supervisor.status(target, Some(handle))?;
        lock(&self.unclaimed).claim_finish(handle, reaped.as_ref())
    }

    pub(super) fn drop_connection(&self, connection: u64) {
        let mut registry = lock(&self.unclaimed);
        let due = registry.take_for_reclaim(|entry| entry.connection == connection);
        registry.pending_reap.extend(due);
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
}

/// The unclaimed spawn results.
struct Unclaimed {
    entries: HashMap<String, Claim>,
    /// Reaped handles waiting for reaper pool capacity while their
    /// `Claim::Reaped` tombstones prevent adoption.
    pending_reap: VecDeque<String>,
}

/// A live claim window, an announcement whose spawn still runs its first
/// turn, or the tombstone the reaper or a connection sweep leaves while its
/// close still runs: a claim in that window must fail instead of adopting a
/// session that is about to disappear.
enum Claim {
    Live(Entry),
    Announced,
    Reaped,
}

struct Entry {
    workspace: PathBuf,
    connection: u64,
    deadline: Instant,
    /// Shared with a claim that took its snapshot while this entry was live,
    /// so the claim still fails after the reaper retires its tombstone.
    reaped: Arc<AtomicBool>,
}

impl Unclaimed {
    fn claim_snapshot(&self, handle: &str) -> Result<Option<Arc<AtomicBool>>, Fault> {
        claim_gate(self, handle)?;
        Ok(match self.entries.get(handle) {
            Some(Claim::Live(entry)) => Some(Arc::clone(&entry.reaped)),
            _ => None,
        })
    }

    fn claim_finish(
        &mut self,
        handle: &str,
        reaped: Option<&Arc<AtomicBool>>,
    ) -> Result<(), Fault> {
        if reaped.is_some_and(|marker| marker.load(Ordering::Acquire)) {
            return Err(Fault::UnknownHandle);
        }
        claim_gate(self, handle)?;
        self.entries.remove(handle);
        Ok(())
    }

    /// Snapshots the live entry's workspace and reap marker after the gates,
    /// so path resolution runs outside the registry lock.
    fn adopt_snapshot(
        &self,
        handle: &str,
        check_busy_window: bool,
    ) -> Result<Option<(PathBuf, Arc<AtomicBool>)>, Fault> {
        self.adoption_gate(handle, check_busy_window)?;
        Ok(match self.entries.get(handle) {
            Some(Claim::Live(entry)) => Some((entry.workspace.clone(), Arc::clone(&entry.reaped))),
            _ => None,
        })
    }

    /// Removes the matching live entry from the snapshotted epoch only while
    /// the requesting connection is live. The dead check shares the registry
    /// lock with registration and the disconnect sweep, so an adoption
    /// admitted before disconnect keeps this removal while a late one leaves
    /// the entry for the sweep or TTL.
    fn adopt_finish(
        &mut self,
        handle: &str,
        workspace_matches: bool,
        reaped: &Arc<AtomicBool>,
        check_busy_window: bool,
        dead: &AtomicBool,
    ) -> Result<(), Fault> {
        if reaped.load(Ordering::Acquire) {
            return Err(Fault::UnknownHandle);
        }
        self.adoption_gate(handle, check_busy_window)?;
        let adopted = workspace_matches
            && matches!(
                self.entries.get(handle),
                Some(Claim::Live(entry)) if Arc::ptr_eq(&entry.reaped, reaped)
            );
        if adopted && dead.load(Ordering::Acquire) {
            return Err(Fault::Cancelled);
        }
        if adopted {
            self.entries.remove(handle);
        }
        Ok(())
    }

    fn adoption_gate(&self, handle: &str, check_busy_window: bool) -> Result<(), Fault> {
        match self.entries.get(handle) {
            Some(Claim::Reaped) => Err(Fault::UnknownHandle),
            Some(Claim::Announced) if check_busy_window => Err(Fault::Busy),
            _ => Ok(()),
        }
    }

    fn take_for_reclaim(&mut self, matches: impl Fn(&Entry) -> bool) -> Vec<String> {
        let mut due = Vec::new();
        for (handle, claim) in &mut self.entries {
            if let Claim::Live(entry) = claim
                && matches(entry)
            {
                entry.reaped.store(true, Ordering::Release);
                due.push(handle.clone());
                *claim = Claim::Reaped;
            }
        }
        due
    }
}

/// Rejects a tombstoned handle and an announced handle whose spawn still runs.
fn claim_gate(registry: &Unclaimed, handle: &str) -> Result<(), Fault> {
    match registry.entries.get(handle) {
        Some(Claim::Reaped) => Err(Fault::UnknownHandle),
        Some(Claim::Announced) => Err(Fault::Busy),
        _ => Ok(()),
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
    /// The handle a spawn announced, kept only so an unfinished spawn
    /// withdraws its announcement on drop.
    announced: Option<String>,
}

impl IpcSink {
    pub(super) fn new(connection: Arc<Connection>, op: Arc<Op>, id: u64, progress: bool) -> Self {
        Self {
            connection,
            op,
            id,
            progress,
            deadline_passed: false,
            announced: None,
        }
    }
}

impl Drop for IpcSink {
    fn drop(&mut self) {
        if let Some(handle) = self.announced.take() {
            self.connection
                .shared
                .backends
                .acp
                .withdraw_announcement(&handle);
        }
    }
}

impl TurnSink for IpcSink {
    fn started(&mut self, session: &SessionStarted) {
        // Record winning labels and announce the handle before emitting
        // `Started`, so a claim racing the frame finds the announcement and
        // subsequent frames follow fallback.
        if let Kind::Spawn { controller, .. } = &self.op.kind {
            *lock(&self.op.labels) = (
                self.connection.known_source(session.source),
                session.agent.map(str::to_owned),
                controller.clone(),
            );
            self.connection.shared.backends.acp.announce(session.handle);
            self.announced = Some(session.handle.to_owned());
        }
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
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );
        unclaimed.entries.insert(
            "h2".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 2,
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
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

    #[test]
    fn claim_rejected_after_reap_and_tombstone_removal() {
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
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );

        let reaped = unclaimed.claim_snapshot("h1").expect("live snapshot");
        let due = unclaimed.take_for_reclaim(|entry| entry.connection == 1);
        assert_eq!(due, vec!["h1".to_owned()]);
        assert!(matches!(unclaimed.entries.get("h1"), Some(Claim::Reaped)));
        unclaimed.entries.remove("h1");
        assert!(matches!(
            unclaimed.claim_finish("h1", reaped.as_ref()),
            Err(Fault::UnknownHandle)
        ));
    }

    #[test]
    fn dead_connection_adoption_returns_cancelled_and_preserves_entry() {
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
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );
        let dead = AtomicBool::new(true);
        let (stored, reaped) = unclaimed
            .adopt_snapshot("h1", true)
            .expect("snapshot")
            .expect("live entry");
        let matches = same_workspace(&stored, Path::new("/tmp"));
        assert!(matches);
        assert!(matches!(
            unclaimed.adopt_finish("h1", matches, &reaped, true, &dead),
            Err(Fault::Cancelled)
        ));
        assert!(matches!(
            unclaimed.entries.get("h1"),
            Some(Claim::Live(entry)) if entry.connection == 1
        ));
    }

    #[test]
    fn stale_adoption_snapshot_rejected_after_tombstone_retirement() {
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
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );

        let (stored, reaped) = unclaimed
            .adopt_snapshot("h1", true)
            .expect("snapshot")
            .expect("live entry");
        let matches = same_workspace(&stored, Path::new("/tmp"));
        assert!(matches);

        let due = unclaimed.take_for_reclaim(|entry| entry.connection == 1);
        assert_eq!(due, vec!["h1".to_owned()]);
        unclaimed.entries.remove("h1");

        let fresh = Arc::new(AtomicBool::new(false));
        unclaimed.entries.insert(
            "h1".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 2,
                deadline: now + Duration::from_secs(60),
                reaped: Arc::clone(&fresh),
            }),
        );
        let live = AtomicBool::new(false);
        assert!(matches!(
            unclaimed.adopt_finish("h1", matches, &reaped, true, &live),
            Err(Fault::UnknownHandle)
        ));
        assert!(matches!(
            unclaimed.entries.get("h1"),
            Some(Claim::Live(entry)) if entry.connection == 2 && Arc::ptr_eq(&entry.reaped, &fresh)
        ));
    }

    #[test]
    fn adoption_removes_only_the_snapshotted_epoch() {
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
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );

        let (stored, reaped) = unclaimed
            .adopt_snapshot("h1", true)
            .expect("snapshot")
            .expect("live entry");
        let matches = same_workspace(&stored, Path::new("/tmp"));
        assert!(matches);

        let fresh = Arc::new(AtomicBool::new(false));
        unclaimed.entries.insert(
            "h1".to_owned(),
            Claim::Live(Entry {
                workspace: PathBuf::from("/tmp"),
                connection: 2,
                deadline: now + Duration::from_secs(60),
                reaped: Arc::clone(&fresh),
            }),
        );
        let live = AtomicBool::new(false);
        assert!(
            unclaimed
                .adopt_finish("h1", matches, &reaped, true, &live)
                .is_ok()
        );
        assert!(matches!(
            unclaimed.entries.get("h1"),
            Some(Claim::Live(entry)) if entry.connection == 2 && Arc::ptr_eq(&entry.reaped, &fresh)
        ));
    }

    #[test]
    fn concurrent_claims_of_a_live_handle_both_succeed() {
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
                deadline: now + Duration::from_secs(60),
                reaped: Arc::new(AtomicBool::new(false)),
            }),
        );

        let first = unclaimed.claim_snapshot("h1").expect("first snapshot");
        let second = unclaimed.claim_snapshot("h1").expect("second snapshot");
        assert!(unclaimed.claim_finish("h1", first.as_ref()).is_ok());
        assert!(unclaimed.claim_finish("h1", second.as_ref()).is_ok());
    }
}
