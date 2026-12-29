use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use super::{Fault, ReviewKey};

pub(super) struct BudgetEntry {
    window: Duration,
    stamps: VecDeque<SystemTime>,
}

pub(super) struct ReviewBudget {
    pub(super) rounds: Mutex<HashMap<ReviewKey, BudgetEntry>>,
    reset_file: PathBuf,
}

impl ReviewBudget {
    pub(super) fn new(state_root: &Path) -> Self {
        Self {
            rounds: Mutex::new(HashMap::new()),
            reset_file: state_root.join(".budget-reset"),
        }
    }

    pub(super) fn reset_mark(&self) -> Option<SystemTime> {
        fs::metadata(&self.reset_file)
            .ok()
            .and_then(|meta| meta.modified().ok())
    }

    pub(super) fn check_and_record(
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
        let mut map = super::lock(&self.rounds);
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

    pub(super) fn rollback(&self, key: &ReviewKey, stamp: SystemTime) {
        let mut map = super::lock(&self.rounds);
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
pub(super) struct ReviewReservation<'a> {
    budget: &'a ReviewBudget,
    key: ReviewKey,
    stamp: SystemTime,
    retained: bool,
}

impl<'a> ReviewReservation<'a> {
    pub(super) fn new(budget: &'a ReviewBudget, key: ReviewKey, stamp: SystemTime) -> Self {
        Self {
            budget,
            key,
            stamp,
            retained: false,
        }
    }

    pub(super) fn retain(mut self) {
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
