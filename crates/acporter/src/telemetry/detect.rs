//! Built-in advisory detectors: runtime failures and possible retry loops.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::time::{Duration, Instant};

use session::observe::{DeadlinePhase, Exit, ToolKind, ToolStatus, WorkerId};
use session::supervisor::Limits;

/// Distinct failed calls of one turn inside the window that find a loop.
pub(crate) const LOOP_THRESHOLD: usize = 5;
/// How long a failed call stays in the loop window.
pub(crate) const LOOP_WINDOW: Duration = Duration::from_secs(60);

/// One finding a built-in detector derived from facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Detection {
    pub detector: &'static str,
    pub rule: String,
    pub severity: &'static str,
    pub evidence: BTreeMap<String, i64>,
}

/// The finding for one ended worker, or `None` for an ordinary close.
pub(crate) fn exit(expected: bool, exit: Exit, worker: WorkerId) -> Option<Detection> {
    let mut evidence = BTreeMap::new();
    evidence.insert("worker".to_owned(), worker as i64);
    if let Some(code) = exit.code {
        evidence.insert("exitCode".to_owned(), code as i64);
    }
    if let Some(status) = exit.status {
        evidence.insert("exitStatus".to_owned(), status as i64);
    }
    if exit.oom {
        Some(Detection {
            detector: "runtime",
            rule: "worker_oom".to_owned(),
            severity: "critical",
            evidence,
        })
    } else if !expected {
        Some(Detection {
            detector: "runtime",
            rule: "unexpected_exit".to_owned(),
            severity: "warning",
            evidence,
        })
    } else {
        None
    }
}

/// The finding for one expired deadline.
pub(crate) fn deadline(
    phase: DeadlinePhase,
    elapsed: Duration,
    limits: &Limits,
    worker: WorkerId,
) -> Detection {
    let limit = match phase {
        DeadlinePhase::Startup => limits.start_timeout,
        DeadlinePhase::Turn => limits.turn_timeout,
        DeadlinePhase::Permission => limits.permission_timeout,
    };
    let mut evidence = BTreeMap::new();
    evidence.insert("worker".to_owned(), worker as i64);
    evidence.insert("elapsedMs".to_owned(), super::elapsed_ms(elapsed) as i64);
    evidence.insert("limitMs".to_owned(), super::elapsed_ms(limit) as i64);
    Detection {
        detector: "runtime",
        rule: format!("{}_deadline", phase_name(phase)),
        severity: "warning",
        evidence,
    }
}

pub(crate) fn phase_name(phase: DeadlinePhase) -> &'static str {
    match phase {
        DeadlinePhase::Startup => "startup",
        DeadlinePhase::Turn => "turn",
        DeadlinePhase::Permission => "permission",
    }
}

/// Per-turn retry streaks of every busy worker.
#[derive(Default)]
pub(crate) struct Loops {
    turns: HashMap<WorkerId, Turn>,
}

#[derive(Default)]
struct Turn {
    streak: Streak,
    terminal: BTreeSet<u32>,
}

#[derive(Default)]
struct Streak {
    kind: Option<ToolKind>,
    times: VecDeque<Instant>,
    fired: bool,
}

impl Loops {
    pub(crate) fn turn_began(&mut self, worker: WorkerId) {
        self.turns.insert(worker, Turn::default());
    }

    pub(crate) fn turn_ended(&mut self, worker: WorkerId) {
        self.turns.remove(&worker);
    }

    pub(crate) fn tool_call(
        &mut self,
        worker: WorkerId,
        key: u32,
        kind: ToolKind,
        status: ToolStatus,
        now: Instant,
    ) -> Option<Detection> {
        let turn = self.turns.get_mut(&worker)?;
        match status {
            ToolStatus::Pending | ToolStatus::Other => return None,
            ToolStatus::Completed | ToolStatus::Failed => {}
        }
        if key == 0 {
            turn.streak = Streak::default();
            return None;
        }
        if !turn.terminal.insert(key) {
            return None;
        }
        match status {
            ToolStatus::Completed => {
                turn.streak = Streak::default();
                None
            }
            ToolStatus::Failed => {
                if kind == ToolKind::Unknown || turn.streak.kind != Some(kind) {
                    turn.streak = Streak::default();
                }
                turn.streak.kind = Some(kind);
                turn.streak.times.push_back(now);
                while turn.streak.times.len() > LOOP_THRESHOLD
                    || turn.streak.times.front().is_some_and(|front| {
                        now.checked_duration_since(*front)
                            .is_some_and(|age| age > LOOP_WINDOW)
                    })
                {
                    turn.streak.times.pop_front();
                }
                if turn.streak.times.len() < LOOP_THRESHOLD {
                    turn.streak.fired = false;
                    return None;
                }
                if turn.streak.fired {
                    return None;
                }
                turn.streak.fired = true;
                let front = turn.streak.times.front().copied()?;
                let window = now.checked_duration_since(front).unwrap_or_default();
                let mut evidence = BTreeMap::new();
                evidence.insert("worker".to_owned(), worker as i64);
                evidence.insert("failures".to_owned(), LOOP_THRESHOLD as i64);
                evidence.insert("windowMs".to_owned(), super::elapsed_ms(window) as i64);
                Some(Detection {
                    detector: "retry",
                    rule: format!("possible_loop_{}", super::tool_kind_name(kind)),
                    severity: "warning",
                    evidence,
                })
            }
            ToolStatus::Pending | ToolStatus::Other => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(loops: &mut Loops, key: u32, kind: ToolKind, at: Instant) -> Option<Detection> {
        loops.tool_call(1, key, kind, ToolStatus::Failed, at)
    }

    fn rule(detection: Option<Detection>) -> String {
        detection.expect("the loop fires").rule
    }

    #[test]
    fn five_distinct_failures_within_the_window_find_one_loop() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for (key, secs) in [1, 2, 3, 4].into_iter().zip([0, 10, 20, 30]) {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(secs)).is_none());
        }
        let detection = failed(&mut loops, 5, ToolKind::Execute, at(40)).expect("the loop fires");
        assert_eq!(detection.detector, "retry");
        assert_eq!(detection.rule, "possible_loop_execute");
        assert_eq!(detection.severity, "warning");
        assert_eq!(detection.evidence["worker"], 1);
        assert_eq!(detection.evidence["failures"], 5);
        assert_eq!(detection.evidence["windowMs"], 40000);
        assert!(failed(&mut loops, 6, ToolKind::Execute, at(50)).is_none());
    }

    #[test]
    fn progress_and_duplicate_terminals_count_once() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for secs in 0..10 {
            assert!(
                loops
                    .tool_call(1, 1, ToolKind::Execute, ToolStatus::Other, at(secs))
                    .is_none()
            );
        }
        assert!(failed(&mut loops, 1, ToolKind::Execute, at(10)).is_none());
        assert!(failed(&mut loops, 1, ToolKind::Execute, at(11)).is_none());
        for key in 2..=4 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(10 + key as u64)).is_none());
        }
        let detection = failed(&mut loops, 5, ToolKind::Execute, at(20)).expect("the loop fires");
        assert_eq!(detection.evidence["failures"], 5);
    }

    #[test]
    fn success_kind_change_and_new_turn_break_the_run() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for key in 1..=4 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(key as u64)).is_none());
        }
        assert!(
            loops
                .tool_call(1, 5, ToolKind::Execute, ToolStatus::Completed, at(5))
                .is_none()
        );
        for key in 6..=9 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(key as u64)).is_none());
        }
        for key in 10..=13 {
            assert!(failed(&mut loops, key, ToolKind::Read, at(key as u64)).is_none());
        }
        loops.turn_began(1);
        for key in 14..=17 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(key as u64)).is_none());
        }
        assert_eq!(
            rule(failed(&mut loops, 18, ToolKind::Execute, at(18))),
            "possible_loop_execute"
        );
    }

    #[test]
    fn the_window_boundary_is_inclusive() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for (key, secs) in (1..=5).zip([0, 15, 30, 45, 60]) {
            let detection = failed(&mut loops, key, ToolKind::Execute, at(secs));
            if key == 5 {
                assert_eq!(
                    detection.expect("the loop fires").evidence["windowMs"],
                    60000
                );
            } else {
                assert!(detection.is_none());
            }
        }
        let mut loops = Loops::default();
        loops.turn_began(1);
        for (key, secs) in (1..=4).zip([0, 15, 30, 45]) {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(secs)).is_none());
        }
        let late = t0 + Duration::from_secs(60) + Duration::from_millis(1);
        assert!(failed(&mut loops, 5, ToolKind::Execute, late).is_none());
    }

    #[test]
    fn aging_rearms_the_detector() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_millis(secs * 250);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for key in 1..=5 {
            let detection = failed(&mut loops, key, ToolKind::Execute, at(key as u64));
            if key == 5 {
                assert!(detection.is_some(), "the first run fires");
            } else {
                assert!(detection.is_none());
            }
        }
        assert!(
            failed(
                &mut loops,
                6,
                ToolKind::Execute,
                t0 + Duration::from_secs(61)
            )
            .is_none()
        );
        for (key, secs) in (7..=9).zip([62, 63, 64]) {
            assert!(
                failed(
                    &mut loops,
                    key,
                    ToolKind::Execute,
                    t0 + Duration::from_secs(secs)
                )
                .is_none()
            );
        }
        let detection = failed(
            &mut loops,
            10,
            ToolKind::Execute,
            t0 + Duration::from_secs(65),
        )
        .expect("the aged window fires again");
        assert_eq!(detection.evidence["windowMs"], 4000);
    }

    #[test]
    fn unknown_identity_kind_or_worker_breaks_continuity() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let mut loops = Loops::default();
        loops.turn_began(1);
        for key in 1..=4 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(key as u64)).is_none());
        }
        assert!(failed(&mut loops, 0, ToolKind::Execute, at(5)).is_none());
        assert!(failed(&mut loops, 5, ToolKind::Execute, at(6)).is_none());
        let mut loops = Loops::default();
        loops.turn_began(1);
        for key in 1..=4 {
            assert!(failed(&mut loops, key, ToolKind::Execute, at(key as u64)).is_none());
        }
        assert!(failed(&mut loops, 9, ToolKind::Unknown, at(5)).is_none());
        assert!(failed(&mut loops, 10, ToolKind::Execute, at(6)).is_none());
        let mut loops = Loops::default();
        loops.turn_began(1);
        for key in 1..=4 {
            assert!(
                loops
                    .tool_call(
                        2,
                        key,
                        ToolKind::Execute,
                        ToolStatus::Failed,
                        at(key as u64)
                    )
                    .is_none()
            );
        }
        assert!(
            loops
                .tool_call(2, 5, ToolKind::Execute, ToolStatus::Failed, at(5))
                .is_none()
        );
    }

    #[test]
    fn a_silent_turn_makes_no_inference() {
        let t0 = Instant::now();
        let mut loops = Loops::default();
        loops.turn_began(3);
        loops.turn_ended(3);
        for key in 1..=6 {
            assert!(
                loops
                    .tool_call(3, key, ToolKind::Execute, ToolStatus::Failed, t0)
                    .is_none()
            );
        }
        assert!(loops.turns.is_empty());
    }

    #[test]
    fn exit_finding_distinguishes_oom_signal_and_close() {
        assert!(exit(true, Exit::default(), 1).is_none());
        let signal = exit(
            false,
            Exit {
                code: Some(2),
                status: Some(9),
                oom: false,
            },
            4,
        )
        .expect("the signal finds unexpected_exit");
        assert_eq!(signal.detector, "runtime");
        assert_eq!(signal.rule, "unexpected_exit");
        assert_eq!(signal.severity, "warning");
        assert_eq!(signal.evidence["worker"], 4);
        assert_eq!(signal.evidence["exitCode"], 2);
        assert_eq!(signal.evidence["exitStatus"], 9);
        let oom = exit(
            false,
            Exit {
                code: None,
                status: None,
                oom: true,
            },
            5,
        )
        .expect("the oom finds worker_oom");
        assert_eq!(oom.rule, "worker_oom");
        assert_eq!(oom.severity, "critical");
        assert_eq!(oom.evidence.len(), 1);
        assert_eq!(oom.evidence["worker"], 5);
        let expected_oom = exit(
            true,
            Exit {
                code: Some(2),
                status: Some(9),
                oom: true,
            },
            6,
        )
        .expect("an expected oom still finds worker_oom");
        assert_eq!(expected_oom.rule, "worker_oom");
    }

    #[test]
    fn deadline_finding_names_its_phase_and_elapsed() {
        let limits = Limits {
            start_timeout: Duration::from_secs(1),
            turn_timeout: Duration::from_secs(2),
            permission_timeout: Duration::from_secs(3),
            ..Limits::default()
        };
        let elapsed = Duration::from_millis(3210);
        for (phase, rule, limit) in [
            (DeadlinePhase::Startup, "startup_deadline", 1000),
            (DeadlinePhase::Turn, "turn_deadline", 2000),
            (DeadlinePhase::Permission, "permission_deadline", 3000),
        ] {
            let detection = deadline(phase, elapsed, &limits, 9);
            assert_eq!(detection.detector, "runtime");
            assert_eq!(detection.rule, rule);
            assert_eq!(detection.severity, "warning");
            assert_eq!(detection.evidence["worker"], 9);
            assert_eq!(detection.evidence["elapsedMs"], 3210);
            assert_eq!(detection.evidence["limitMs"], limit);
        }
    }
}
