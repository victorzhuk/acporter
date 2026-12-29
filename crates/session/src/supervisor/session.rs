use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use super::budget::ReviewReservation;
use super::{
    Control, Fault, PendingStateDir, Phase, ReleaseFailure, RuntimeConfig, SpawnFailure,
    Supervisor, Turn, TurnError, TurnToken,
};
use crate::acp::{AcpError, Agent, SessionStarted, TurnSink};
use crate::launch;
use crate::manager::{
    UNIT_PREFIX, UNIT_SUFFIX, UnitEvent, UnitInfo, UnitPlan, unit_exit, unit_outcome,
};
use crate::observe::{self, Direction, Exit, Fact, Observer, WorkerId};
use crate::random_hex;
use crate::registry::{DuplicateReviewPolicy, FallbackTrigger, Selection};

pub(super) struct Session {
    pub(super) handle: String,
    pub(super) unit: String,
    pub(super) source: String,
    pub(super) workspace: PathBuf,
    pub(super) state_dir: PathBuf,
    pub(super) cgroup: OnceLock<PathBuf>,
    pub(super) model: OnceLock<String>,
    pub(super) agent: Option<String>,
    pub(super) read_only: bool,
    pub(super) idle_ttl: Option<Duration>,
    pub(super) max_rounds: Option<usize>,
    pub(super) window: Option<Duration>,
    pub(super) controller: Option<String>,
    pub(super) worker: WorkerId,
    pub(super) phase: Mutex<Phase>,
    /// A concurrent close waits for the launcher to hand over the manager child.
    pub(super) launching: Mutex<()>,
    pub(super) control: Mutex<Option<Arc<Control>>>,
    /// The token whose turn is current. Written only under the phase lock
    /// at admission, so a cancel binds to exactly one turn.
    pub(super) admitted: Mutex<Option<Arc<TurnToken>>>,
}

impl Session {
    pub(super) fn claim_close(&self, allow_retry: bool) -> Result<Option<Arc<Control>>, Fault> {
        let mut phase = super::lock(&self.phase);
        if matches!(*phase, Phase::Closing)
            || (!allow_retry && matches!(*phase, Phase::RetryClose { .. }))
        {
            return Err(Fault::UnknownHandle);
        }
        Ok(self.begin_close(&mut phase))
    }

    pub(super) fn begin_close(&self, phase: &mut Phase) -> Option<Arc<Control>> {
        *phase = Phase::Closing;
        let control = super::lock(&self.control).take();
        if let Some(control) = &control {
            control.closing.store(true, Ordering::Release);
        }
        control
    }

    pub(super) fn is_starting(&self) -> bool {
        matches!(&*super::lock(&self.phase), Phase::Starting)
    }
}

/// The resolved spawn: the binding that runs, its confirmed bundle, and the
/// isolation the worker needs.
pub(super) struct Plan {
    pub(super) source: String,
    pub(super) role: Option<String>,
    pub(super) bundle: Vec<Selection>,
    pub(super) agent: Option<String>,
    pub(super) read_only: bool,
    /// The binding's literal environment; `None` for a raw source.
    pub(super) env: Option<BTreeMap<String, String>>,
    /// Path to the binding body; read lazily when the candidate runs.
    pub(super) body_path: Option<String>,
    /// The 1-based index of the resolved binding; `None` for a raw source.
    pub(super) index: Option<usize>,
    pub(super) fallback_on: Vec<FallbackTrigger>,
    pub(super) idle_ttl: Option<Duration>,
    pub(super) max_rounds: Option<usize>,
    pub(super) window: Option<Duration>,
}

/// The outcome and exit record of one authoritative stop.
pub(super) struct UnitExit {
    pub(super) outcome: String,
    pub(super) exit: Exit,
}

impl UnitExit {
    pub(super) fn of(info: &UnitInfo) -> Self {
        Self {
            outcome: unit_outcome(info),
            exit: unit_exit(info),
        }
    }
}

impl Supervisor {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_plan(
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
            && let Some(prerequisite) = super::read_only_workspace_prerequisite(workspace)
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
        super::create_state_dir(&state_dir).map_err(|error| {
            failure(Fault::StartFailed {
                reason: format!("cannot create the state directory: {error}"),
            })
        })?;
        let mut state_dir_claim = PendingStateDir::new(&state_dir);
        let launching = super::lock(&session.launching);
        let mut capacity = false;
        let mut reservation: Option<ReviewReservation<'_>> = None;
        {
            let mut sessions = super::lock(&self.core.sessions);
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
                                    *super::lock(&s.phase),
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
                    let key = super::review_key(workspace, controller, review_agent);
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
                if resolved.read_only && super::namespace_setup_failed(&info) {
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
        if let Err(reason) = super::limits::verify_limits(&cgroup_dir, &runtime.limits) {
            let _ = self.abandon(&session, &mut child, false);
            return Err(failure(Fault::Isolation {
                prerequisite: reason,
            }));
        }
        if resolved.read_only
            && let Err(prerequisite) =
                super::isolation::verify_read_only(Path::new("/proc"), &cgroup_dir, workspace)
        {
            let _ = self.abandon(&session, &mut child, false);
            return Err(failure(Fault::Isolation { prerequisite }));
        }
        if resolved.read_only
            && let Err(prerequisite) = super::isolation::verify_inaccessible(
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
        match super::write_release(&mut child, payload.as_deref(), start_deadline, abort) {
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
        *super::lock(&session.control) = Some(control.clone());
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
            let may_fallback = super::initialize_failure_fallbacks(&error);
            let fault = super::start_fault(error, !literals.is_empty());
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
                *super::lock(&control.acp_session) = Some(session_id);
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
                if !super::announce_ready(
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
                    error => super::start_fault(error, !literals.is_empty()),
                }));
            }
        }
        let turn_number = control.turn();
        (self.core.log)(&format!(
            "worker {unit} started as {}",
            super::sanitize_diagnostic(&resolved.source)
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

    /// Tears down one failed startup: closes the release pipe, releases the
    /// unit, reaps `systemd-run`, and returns its bounded stderr diagnostic.
    pub(super) fn abandon(
        &self,
        session: &Arc<Session>,
        child: &mut Child,
        expected: bool,
    ) -> String {
        drop(child.stdin.take());
        self.release(session, expected);
        super::reaper::reap_child(child);
        super::sanitize_diagnostic(&super::manager_diagnostic(child))
    }
}
