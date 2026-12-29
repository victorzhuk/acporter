use std::collections::VecDeque;
use std::io;
use std::os::unix::io::AsRawFd;
use std::process::Child;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

pub(super) type ReaperJob = Box<dyn FnOnce() + Send>;

pub(super) struct ReaperState {
    pub(super) queue: VecDeque<ReaperJob>,
    pub(super) reserved: usize,
    pub(super) active: usize,
    closed: bool,
}

pub(super) struct ReaperPool {
    pub(super) state: Mutex<ReaperState>,
    cv: Condvar,
    idle_cv: Condvar,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
}

pub(super) struct ReaperPermit<'a> {
    pool: &'a ReaperPool,
    submitted: bool,
}

impl<'a> ReaperPermit<'a> {
    pub(super) fn submit(mut self, job: ReaperJob) -> Option<(ReaperJob, ActiveGuard<'a>)> {
        self.submitted = true;
        let mut state = super::lock(&self.pool.state);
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
            let mut state = super::lock(&self.pool.state);
            state.reserved -= 1;
            let idle = state.reserved == 0 && state.active == 0 && state.queue.is_empty();
            drop(state);
            if idle {
                self.pool.idle_cv.notify_all();
            }
        }
    }
}

pub(super) struct ActiveGuard<'a>(&'a ReaperPool);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        let mut state = super::lock(&self.0.state);
        state.active -= 1;
        let idle = state.reserved == 0 && state.active == 0 && state.queue.is_empty();
        drop(state);
        if idle {
            self.0.idle_cv.notify_all();
        }
    }
}

impl ReaperPool {
    pub(super) fn new(workers_count: usize) -> Arc<Self> {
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
        *super::lock(&pool.workers) = handles;
        pool
    }

    fn run_worker(&self) {
        loop {
            let job = {
                let mut state = super::lock(&self.state);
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

    pub(super) fn try_reserve_cap(&self, cap: usize) -> Option<ReaperPermit<'_>> {
        let mut state = super::lock(&self.state);
        if state.closed || state.queue.len() + state.reserved >= cap {
            return None;
        }
        state.reserved += 1;
        Some(ReaperPermit {
            pool: self,
            submitted: false,
        })
    }

    pub(super) fn try_reserve(&self) -> Option<ReaperPermit<'_>> {
        self.try_reserve_cap(super::REAPER_QUEUE)
    }

    pub(super) fn close(&self) {
        let mut state = super::lock(&self.state);
        state.closed = true;
        drop(state);
        self.cv.notify_all();
        self.idle_cv.notify_all();
    }

    pub(super) fn wait_idle(&self, deadline: Instant) -> bool {
        let mut state = super::lock(&self.state);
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

    pub(super) fn join_all(&self) {
        let handles: Vec<_> = super::lock(&self.workers).drain(..).collect();
        for handle in handles {
            let _ = handle.join();
        }
    }
}

/// Waits up to 2 seconds for the `systemd-run` wrapper via `pidfd_open` +
/// `poll(2)` (with adaptive backoff fallback), then kills and reaps it.
pub(super) fn reap_child(child: &mut Child) {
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
                    let delay = Duration::from_millis(super::REAP_BACKOFF_MS[step]);
                    step = (step + 1).min(super::REAP_BACKOFF_MS.len() - 1);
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
