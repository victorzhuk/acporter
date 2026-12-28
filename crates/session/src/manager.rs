//! systemd user manager control through `systemd-run` and `systemctl`.

use std::ffi::{CString, OsStr, OsString};
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::observe::Exit;
use crate::peer;

pub const UNIT_PREFIX: &str = "acporter-w-";
pub const UNIT_SUFFIX: &str = ".service";
pub const RECLAIM_LIMIT: usize = 64;

const CGROUP_FS: &str = "/sys/fs/cgroup";
pub(crate) const CONTROL_VARIABLES: [&str; 2] = ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"];
const WAIT_ACTIVE_BACKOFF_MS: [u64; 4] = [2, 5, 10, 20];
const PIDFD_FALLBACK_SLICE_MS: i32 = 10;
const ABORT_POLL_SLICE_MS: i32 = 10;
const VERSION_DEADLINE: Duration = Duration::from_secs(10);
const SHOW_DEADLINE: Duration = Duration::from_secs(10);
const LIST_DEADLINE: Duration = Duration::from_secs(30);
const STOP_DEADLINE: Duration = Duration::from_secs(30);
const RESET_DEADLINE: Duration = Duration::from_secs(10);
const REGISTRATION_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ManagerError {
    #[error("missing prerequisite: systemd-run and systemctl on PATH")]
    Tools,
    #[error("systemd control failed: {source}")]
    Io {
        #[source]
        source: io::Error,
    },
    #[error("`{tool} {args}` exited with {status}")]
    Failed {
        tool: &'static str,
        args: String,
        status: ExitStatus,
    },
    #[error("`{tool} {args}` did not exit before its deadline")]
    Deadline { tool: &'static str, args: String },
    #[error("cannot read {path}: {source}")]
    Cgroup {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("more than {limit} owned worker units remain")]
    ReclaimLimit { limit: usize },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnitInfo {
    pub load: String,
    pub active: String,
    pub sub: String,
    pub control_group: String,
    pub result: String,
    pub exec_main_code: String,
    pub exec_main_status: String,
}

#[derive(Debug)]
pub struct UnitPlan {
    pub memory_max: u64,
    pub memory_swap_max: u64,
    pub tasks_max: u64,
    pub stop_timeout: Duration,
    pub bind_to: Option<String>,
    pub workspace: PathBuf,
    pub read_only: Option<PathBuf>,
    /// Paths the worker cannot reach, hidden by the unit.
    pub inaccessible: Vec<PathBuf>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum UnitEvent {
    Failed,
    Timeout,
}

const DAEMON_CONTROL_SIGNALS: [libc::c_int; 3] = [libc::SIGTERM, libc::SIGINT, libc::SIGHUP];

/// Restores daemon control signal handling in a helper process.
///
/// The daemon blocks `SIGTERM`, `SIGINT`, and `SIGHUP` so signals arrive on
/// its main thread. A launched helper must start with those signals
/// unblocked: an inherited `SIG_IGN` stays ignored, any other disposition
/// resets to `SIG_DFL`, and the three signals unblock. Other signal mask bits
/// and dispositions are untouched.
pub fn restore_daemon_control_signals(command: &mut Command) {
    use std::os::unix::process::CommandExt;

    // SAFETY: the hook runs after fork in the child and calls only
    // async-signal-safe syscalls. It does not allocate or take locks.
    unsafe {
        command.pre_exec(|| {
            for signal in DAEMON_CONTROL_SIGNALS {
                let mut current: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(signal, std::ptr::null(), &mut current) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if current.sa_sigaction != libc::SIG_IGN {
                    let mut reset: libc::sigaction = std::mem::zeroed();
                    reset.sa_sigaction = libc::SIG_DFL;
                    if libc::sigaction(signal, &reset, std::ptr::null_mut()) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
            }
            let mut unblock: libc::sigset_t = std::mem::zeroed();
            if libc::sigemptyset(&mut unblock) != 0 {
                return Err(io::Error::last_os_error());
            }
            for signal in DAEMON_CONTROL_SIGNALS {
                if libc::sigaddset(&mut unblock, signal) != 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            let error = libc::pthread_sigmask(libc::SIG_UNBLOCK, &unblock, std::ptr::null_mut());
            if error != 0 {
                return Err(io::Error::from_raw_os_error(error));
            }
            Ok(())
        });
    }
}

pub struct Manager {
    systemd_run: PathBuf,
    systemctl: PathBuf,
    uid: u32,
    control_env: Vec<(OsString, OsString)>,
    daemon_unit: Option<String>,
}

/// Reads one cgroup limit file: `max` is `None`, a decimal is `Some`.
pub(crate) fn read_limit_value(cgroup_dir: &Path, file: &str) -> io::Result<Option<u64>> {
    let text = fs::read_to_string(cgroup_dir.join(file))?;
    let value = text.trim();
    if value == "max" {
        return Ok(None);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "not a decimal limit"))
}

/// The final outcome text of one unit: its `Result`, else the exit status.
pub(crate) fn unit_outcome(info: &UnitInfo) -> String {
    if info.result != "success" && !info.result.is_empty() {
        info.result.clone()
    } else {
        format!("exit {}", info.exec_main_status)
    }
}

/// Whether `ExecMainCode` records that the main process ended.
fn main_process_exited(code: &str) -> bool {
    matches!(
        code.trim(),
        "1" | "exited" | "2" | "killed" | "3" | "dumped" | "core-dumped"
    )
}

/// The exit record of one ended unit, for `Fact::Closed`.
pub(crate) fn unit_exit(info: &UnitInfo) -> Exit {
    let code = match info.exec_main_code.trim() {
        "1" | "exited" => Some(1),
        "2" | "killed" => Some(2),
        "3" | "core-dumped" => Some(3),
        _ => None,
    };
    Exit {
        code,
        status: info.exec_main_status.trim().parse::<u64>().ok(),
        oom: info.result == "oom-kill",
    }
}

fn is_executable_file(path: &Path) -> bool {
    if !fs::metadata(path).is_ok_and(|meta| meta.is_file()) {
        return false;
    }
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `c_path` is NUL-terminated and valid for the duration of the call.
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

fn resolve_tools(search: &OsStr) -> Result<(PathBuf, PathBuf), ManagerError> {
    let find = |tool: &str| {
        search
            .as_bytes()
            .split(|byte| *byte == b':')
            .find_map(|entry| {
                let dir = Path::new(OsStr::from_bytes(entry));
                if dir.is_relative() {
                    return None;
                }
                let candidate = dir.join(tool);
                is_executable_file(&candidate).then_some(candidate)
            })
    };
    let systemd_run = find("systemd-run").ok_or(ManagerError::Tools)?;
    let systemctl = find("systemctl").ok_or(ManagerError::Tools)?;
    Ok((systemd_run, systemctl))
}

fn self_daemon_unit() -> Option<String> {
    let text = fs::read_to_string("/proc/self/cgroup").ok()?;
    let line = text.lines().find(|line| line.starts_with("0::"))?;
    let path = line.strip_prefix("0::")?;
    let name = path.rsplit('/').find(|part| !part.is_empty())?;
    name.ends_with(".service").then(|| name.to_string())
}

// The pipe end is owned by this reader alone, so the flag changes only
// these reads; the child's write end keeps its own description.
pub(crate) fn set_nonblocking(pipe: &(impl Read + AsRawFd)) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    // SAFETY: `fcntl` runs on a pipe fd this function owns; each call
    // returns the flags or -1.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: same fd, and `flags` came from `F_GETFL` above.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

const OUTPUT_CAP: usize = 4 * 1024 * 1024;
const DRAIN_QUANTUM: usize = 64 * 1024;

pub(crate) fn open_pidfd(pid: u32) -> Option<OwnedFd> {
    // SAFETY: `pidfd_open` takes scalar arguments; a negative return reports
    // unsupported/unavailable kernel support and falls back to `try_wait`.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
    if fd < 0 {
        None
    } else {
        // SAFETY: `fd` is a fresh owned descriptor returned by `pidfd_open`.
        Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
    }
}

fn drain_nonblocking(
    pipe: &mut Option<impl Read>,
    buffer: &mut Vec<u8>,
    chunk: &mut [u8],
    deadline: Instant,
) -> io::Result<()> {
    let Some(reader) = pipe.as_mut() else {
        return Ok(());
    };
    let mut drained = 0usize;
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "tool output deadline exceeded",
            ));
        }
        match reader.read(chunk) {
            Ok(0) => {
                *pipe = None;
                return Ok(());
            }
            Ok(n) => {
                if buffer.len() + n > OUTPUT_CAP {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "systemctl output exceeds 4 MiB",
                    ));
                }
                buffer.extend_from_slice(&chunk[..n]);
                drained += n;
                if drained >= DRAIN_QUANTUM {
                    return Ok(());
                }
            }
            Err(source) if source.kind() == ErrorKind::Interrupted => {}
            Err(source) if source.kind() == ErrorKind::WouldBlock => return Ok(()),
            Err(source) => return Err(source),
        }
    }
}

enum Polled {
    Done(String, String, ExitStatus),
    Cancelled,
}

fn run_command_polled(
    command: &mut Command,
    tool: &'static str,
    args_text: String,
    deadline: Instant,
    allow_pidfd: bool,
) -> Result<(String, String, ExitStatus), ManagerError> {
    match run_command_polled_with_abort(command, tool, args_text, deadline, allow_pidfd, None)? {
        Polled::Done(out, err, status) => Ok((out, err, status)),
        Polled::Cancelled => Err(ManagerError::Io {
            source: io::Error::other("status probe cancelled without an abort check"),
        }),
    }
}

fn run_command_polled_with_abort(
    command: &mut Command,
    tool: &'static str,
    args_text: String,
    deadline: Instant,
    allow_pidfd: bool,
    abort: Option<&dyn Fn() -> bool>,
) -> Result<Polled, ManagerError> {
    let mut child = command
        .spawn()
        .map_err(|source| ManagerError::Io { source })?;
    let fail_kill = |child: &mut Child, error: ManagerError| {
        let _ = child.kill();
        let _ = child.wait();
        Err(error)
    };
    let Some(stdout_pipe) = child.stdout.take() else {
        return fail_kill(
            &mut child,
            ManagerError::Io {
                source: io::Error::new(ErrorKind::InvalidData, "stdout is not piped"),
            },
        );
    };
    let Some(stderr_pipe) = child.stderr.take() else {
        return fail_kill(
            &mut child,
            ManagerError::Io {
                source: io::Error::new(ErrorKind::InvalidData, "stderr is not piped"),
            },
        );
    };
    if let Err(source) = set_nonblocking(&stdout_pipe) {
        return fail_kill(&mut child, ManagerError::Io { source });
    }
    if let Err(source) = set_nonblocking(&stderr_pipe) {
        return fail_kill(&mut child, ManagerError::Io { source });
    }
    let mut stdout = Some(stdout_pipe);
    let mut stderr = Some(stderr_pipe);
    let mut pidfd = allow_pidfd.then(|| open_pidfd(child.id())).flatten();
    let mut status: Option<ExitStatus> = None;
    let mut out_buf = Vec::new();
    let mut err_buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        if abort.is_some_and(|abort| abort()) {
            if status.is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
            return Ok(Polled::Cancelled);
        }
        if let Err(source) = drain_nonblocking(&mut stdout, &mut out_buf, &mut chunk, deadline) {
            if status.is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
            return if source.kind() == ErrorKind::TimedOut {
                Err(ManagerError::Deadline {
                    tool,
                    args: args_text,
                })
            } else {
                Err(ManagerError::Io { source })
            };
        }
        if let Err(source) = drain_nonblocking(&mut stderr, &mut err_buf, &mut chunk, deadline) {
            if status.is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
            return if source.kind() == ErrorKind::TimedOut {
                Err(ManagerError::Deadline {
                    tool,
                    args: args_text,
                })
            } else {
                Err(ManagerError::Io { source })
            };
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(exited)) => {
                    status = Some(exited);
                    pidfd = None;
                }
                Ok(None) => {}
                Err(source) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(ManagerError::Io { source });
                }
            }
        }
        if let Some(exited) = status
            && stdout.is_none()
            && stderr.is_none()
        {
            if !exited.success() {
                return Err(ManagerError::Failed {
                    tool,
                    args: args_text,
                    status: exited,
                });
            }
            return Ok(Polled::Done(
                String::from_utf8_lossy(&out_buf).into_owned(),
                String::from_utf8_lossy(&err_buf).into_owned(),
                exited,
            ));
        }
        let now = Instant::now();
        if now >= deadline {
            if status.is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
            return Err(ManagerError::Deadline {
                tool,
                args: args_text,
            });
        }
        let mut fds = [
            libc::pollfd {
                fd: stdout.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stderr.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: pidfd.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let remaining_ms = deadline
            .saturating_duration_since(now)
            .as_millis()
            .min(i32::MAX as u128) as i32;
        let timeout_ms = if abort.is_some() {
            remaining_ms.clamp(1, ABORT_POLL_SLICE_MS)
        } else if status.is_some() || pidfd.is_some() {
            remaining_ms.max(1)
        } else {
            remaining_ms.clamp(1, PIDFD_FALLBACK_SLICE_MS)
        };
        // SAFETY: `fds` points to 3 valid `pollfd` entries with `-1` for absent slots.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if ready < 0 {
            let source = io::Error::last_os_error();
            if source.kind() == ErrorKind::Interrupted {
                continue;
            }
            if status.is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
            return Err(ManagerError::Io { source });
        }
    }
}

impl Manager {
    pub fn connect(get: impl Fn(&str) -> Option<OsString>) -> Result<Manager, ManagerError> {
        let search = get("PATH").ok_or(ManagerError::Tools)?;
        let (systemd_run, systemctl) = resolve_tools(&search)?;
        let (left, _) = UnixStream::pair().map_err(|source| ManagerError::Io { source })?;
        let uid = peer::credentials(&left)
            .map_err(|source| ManagerError::Io { source })?
            .uid;
        drop(left);
        let mut control_env = Vec::new();
        for name in CONTROL_VARIABLES {
            if let Some(value) = get(name) {
                control_env.push((OsString::from(name), value));
            }
        }
        let manager = Manager {
            systemd_run,
            systemctl,
            uid,
            control_env,
            daemon_unit: self_daemon_unit(),
        };
        let args = ["--user", "show", "--property=Version", "--value"];
        let (version, _, status) =
            manager.run_systemctl(&args, Instant::now() + VERSION_DEADLINE)?;
        if version.trim().is_empty() {
            return Err(ManagerError::Failed {
                tool: "systemctl",
                args: args.join(" "),
                status,
            });
        }
        Ok(manager)
    }

    pub fn uid(&self) -> u32 {
        self.uid
    }

    /// Where the user manager bus and private socket live.
    pub fn user_runtime_dir(&self) -> PathBuf {
        PathBuf::from(format!("/run/user/{}", self.uid))
    }

    pub fn daemon_unit(&self) -> Option<&str> {
        self.daemon_unit.as_deref()
    }

    pub fn is_unit_id(id: &str) -> bool {
        id.len() == 32
            && id
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    pub fn is_unit_name(name: &str) -> bool {
        name.strip_prefix(UNIT_PREFIX)
            .and_then(|rest| rest.strip_suffix(UNIT_SUFFIX))
            .is_some_and(Self::is_unit_id)
    }

    pub fn start(
        &self,
        unit: &str,
        argv: &[OsString],
        env: &[(OsString, OsString)],
        plan: &UnitPlan,
    ) -> io::Result<Child> {
        let mut args: Vec<OsString> = vec![
            "--user".into(),
            "--pipe".into(),
            "--quiet".into(),
            "--expand-environment=no".into(),
            "--service-type=exec".into(),
        ];
        let mut name = OsString::from("--unit=");
        name.push(unit);
        args.push(name);
        let mut directory = OsString::from("--working-directory=");
        directory.push(&plan.workspace);
        args.push(directory);
        // `systemd-run` parses `-p` and its value as separate arguments.
        // One combined argument is rejected as an unknown assignment.
        for property in [
            format!("MemoryMax={}", plan.memory_max),
            format!("MemorySwapMax={}", plan.memory_swap_max),
            format!("TasksMax={}", plan.tasks_max),
            String::from("KillMode=control-group"),
            String::from("OOMPolicy=kill"),
            format!("TimeoutStopSec={}", timeout_stop_value(plan.stop_timeout)),
            String::from("Description=acporter worker"),
        ] {
            args.push("-p".into());
            args.push(property.into());
        }
        if let Some(bind_to) = &plan.bind_to {
            args.push("-p".into());
            args.push(format!("BindsTo={bind_to}").into());
            args.push("-p".into());
            args.push(format!("After={bind_to}").into());
        }
        if let Some(read_only) = &plan.read_only {
            args.push("-p".into());
            args.push(format!("ReadOnlyPaths={}", unit_path_value(read_only)).into());
        }
        for path in &plan.inaccessible {
            args.push("-p".into());
            args.push(format!("InaccessiblePaths={}", unit_path_value(path)).into());
        }
        for (name, _) in env {
            args.push("-E".into());
            args.push(name.clone());
        }
        args.push("--".into());
        args.extend(argv.iter().cloned());

        let mut command = Command::new(&self.systemd_run);
        command.args(&args);
        command.env_clear();
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (name, value) in env {
            command.env(name, value);
        }
        // The manager control variables win so a source environment cannot
        // point the worker at another bus or runtime directory.
        for (name, value) in &self.control_env {
            command.env(name, value);
        }
        command.env("LC_ALL", "C");
        restore_daemon_control_signals(&mut command);
        command.spawn()
    }

    pub fn wait_active(
        &self,
        unit: &str,
        deadline: Instant,
        launched: Instant,
        abort: &dyn Fn() -> bool,
    ) -> Result<PathBuf, UnitEvent> {
        let mut step = 0usize;
        loop {
            if abort() || Instant::now() >= deadline {
                return Err(UnitEvent::Timeout);
            }
            let poll = deadline.min(Instant::now() + SHOW_DEADLINE);
            let info = match self.show_at_cancellable(unit, poll, abort) {
                Ok(Some(info)) => info,
                Ok(None) => return Err(UnitEvent::Timeout),
                Err(ManagerError::Deadline { .. }) => {
                    if abort() || Instant::now() >= deadline {
                        return Err(UnitEvent::Timeout);
                    }
                    continue;
                }
                Err(_) => {
                    if abort() {
                        return Err(UnitEvent::Timeout);
                    }
                    return Err(UnitEvent::Failed);
                }
            };
            if abort() {
                return Err(UnitEvent::Timeout);
            }
            if info.load == "loaded" && info.active == "active" && !info.control_group.is_empty() {
                return Ok(PathBuf::from(info.control_group));
            }
            let loaded_inactive = info.load == "loaded" && info.active == "inactive";
            if info.active == "failed"
                || (loaded_inactive && main_process_exited(&info.exec_main_code))
            {
                return Err(UnitEvent::Failed);
            }
            // A detached unit is invisible to `show` until systemd-run has
            // handed it to the manager, and an inactive sample may predate
            // main-process startup, so both only fail after a grace period.
            let unregistered = info.load == "not-found"
                || (loaded_inactive && !main_process_exited(&info.exec_main_code));
            if unregistered && launched.elapsed() >= REGISTRATION_GRACE {
                return Err(UnitEvent::Failed);
            }
            let delay = Duration::from_millis(WAIT_ACTIVE_BACKOFF_MS[step]);
            step = (step + 1).min(WAIT_ACTIVE_BACKOFF_MS.len() - 1);
            thread::sleep(delay.min(deadline.saturating_duration_since(Instant::now())));
        }
    }

    pub fn show(&self, unit: &str) -> Result<UnitInfo, ManagerError> {
        self.show_at(unit, Instant::now() + SHOW_DEADLINE)
    }

    fn show_at(&self, unit: &str, deadline: Instant) -> Result<UnitInfo, ManagerError> {
        let args = show_args(unit);
        let (out, _, _) = self.run_systemctl(&args, deadline)?;
        Ok(parse_unit_info(&out))
    }

    fn show_at_cancellable(
        &self,
        unit: &str,
        deadline: Instant,
        abort: &dyn Fn() -> bool,
    ) -> Result<Option<UnitInfo>, ManagerError> {
        let args = show_args(unit);
        let Some((out, _, _)) = self.run_systemctl_cancellable(&args, deadline, abort)? else {
            return Ok(None);
        };
        Ok(Some(parse_unit_info(&out)))
    }

    pub fn stop(&self, unit: &str) -> Result<(), ManagerError> {
        let args = ["--user", "stop", unit];
        match self.run_systemctl(&args, Instant::now() + STOP_DEADLINE) {
            Ok(_) => Ok(()),
            Err(error) => {
                // A transient unit unloads itself once it ends, so a stop
                // after that fails even though the worker is gone.
                let gone = self
                    .show(unit)
                    .map(|info| {
                        info.load == "not-found"
                            || matches!(info.active.as_str(), "inactive" | "failed")
                    })
                    .unwrap_or(false);
                if gone { Ok(()) } else { Err(error) }
            }
        }
    }

    pub fn reset_failed(&self, unit: &str) {
        let args = ["--user", "reset-failed", unit];
        let _ = self.run_systemctl(&args, Instant::now() + RESET_DEADLINE);
    }

    pub fn owned_units(&self) -> Result<Vec<String>, ManagerError> {
        let args = [
            "--user",
            "list-units",
            "--all",
            "--plain",
            "--no-legend",
            "--no-pager",
            "acporter-w-*.service",
        ];
        let (out, _, _) = self.run_systemctl(&args, Instant::now() + LIST_DEADLINE)?;
        let mut units = Vec::new();
        for line in out.lines() {
            let Some(name) = line.split_whitespace().next() else {
                continue;
            };
            if !Self::is_unit_name(name) {
                continue;
            }
            if self.exec_start_is(name)? {
                units.push(name.to_string());
                if units.len() > RECLAIM_LIMIT {
                    return Err(ManagerError::ReclaimLimit {
                        limit: RECLAIM_LIMIT,
                    });
                }
            }
        }
        Ok(units)
    }

    pub fn cgroup_path(&self, control_group: &str) -> PathBuf {
        PathBuf::from(CGROUP_FS).join(control_group.strip_prefix('/').unwrap_or(control_group))
    }

    pub fn read_limit(&self, cgroup_dir: &Path, file: &str) -> io::Result<Option<u64>> {
        read_limit_value(cgroup_dir, file)
    }

    fn exec_start_is(&self, unit: &str) -> Result<bool, ManagerError> {
        let args = [
            "--user",
            "show",
            "--no-pager",
            "-p",
            "Description",
            "-p",
            "ExecStart",
            unit,
        ];
        let (out, _, _) = self.run_systemctl(&args, Instant::now() + SHOW_DEADLINE)?;
        let described = out
            .lines()
            .any(|line| line.strip_prefix("Description=") == Some("acporter worker"));
        let Some(line) = out.lines().find(|line| line.starts_with("ExecStart=")) else {
            return Ok(false);
        };
        Ok(exec_start_runs_gate(line, described))
    }

    fn systemctl_command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.systemctl);
        command.args(args);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.env_clear();
        command.env("LC_ALL", "C");
        for (name, value) in &self.control_env {
            command.env(name, value);
        }
        restore_daemon_control_signals(&mut command);
        command
    }

    fn run_systemctl(
        &self,
        args: &[&str],
        deadline: Instant,
    ) -> Result<(String, String, ExitStatus), ManagerError> {
        let mut command = self.systemctl_command(args);
        run_command_polled(&mut command, "systemctl", args.join(" "), deadline, true)
    }

    fn run_systemctl_cancellable(
        &self,
        args: &[&str],
        deadline: Instant,
        abort: &dyn Fn() -> bool,
    ) -> Result<Option<(String, String, ExitStatus)>, ManagerError> {
        let mut command = self.systemctl_command(args);
        match run_command_polled_with_abort(
            &mut command,
            "systemctl",
            args.join(" "),
            deadline,
            true,
            Some(abort),
        )? {
            Polled::Done(out, err, status) => Ok(Some((out, err, status))),
            Polled::Cancelled => Ok(None),
        }
    }
}

fn show_args(unit: &str) -> Vec<&str> {
    vec![
        "--user",
        "show",
        "--no-pager",
        "-p",
        "LoadState",
        "-p",
        "ActiveState",
        "-p",
        "SubState",
        "-p",
        "ControlGroup",
        "-p",
        "Result",
        "-p",
        "ExecMainCode",
        "-p",
        "ExecMainStatus",
        unit,
    ]
}

fn parse_unit_info(out: &str) -> UnitInfo {
    let mut info = UnitInfo::default();
    for line in out.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key {
            "LoadState" => info.load = value.to_string(),
            "ActiveState" => info.active = value.to_string(),
            "SubState" => info.sub = value.to_string(),
            "ControlGroup" => info.control_group = value.to_string(),
            "Result" => info.result = value.to_string(),
            "ExecMainCode" => info.exec_main_code = value.to_string(),
            "ExecMainStatus" => info.exec_main_status = value.to_string(),
            _ => {}
        }
    }
    info
}

fn timeout_stop_value(duration: Duration) -> String {
    if duration.is_zero() {
        return "0s".to_string();
    }
    let millis = duration.as_millis().max(1);
    if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else {
        format!("{millis}ms")
    }
}

fn exec_start_runs_gate(line: &str, described: bool) -> bool {
    let Some(rest) = line.strip_prefix("ExecStart=") else {
        return false;
    };
    let Some((_, path_rest)) = rest.split_once("path=") else {
        return false;
    };
    let Some((path, _)) = path_rest.split_once(" ;") else {
        return false;
    };
    let Some((_, argv_rest)) = rest.split_once("argv[]=") else {
        return false;
    };
    let Some((argv_text, _)) = argv_rest.split_once(" ;") else {
        return false;
    };
    let Some(arguments) = argv_text.strip_prefix(path) else {
        return false;
    };
    let mut args = arguments.split_whitespace();
    if args.next() != Some("gate") {
        return false;
    }
    let gate_form = loop {
        match args.next() {
            Some("--env") => {
                if args.next().is_none() {
                    break false;
                }
            }
            Some("--") => break args.next().is_some(),
            _ => break false,
        }
    };
    if !gate_form {
        return false;
    }
    let executable = Path::new(path);
    if std::env::current_exe().is_ok_and(|current| current.as_path() == executable) {
        return true;
    }
    described && executable.file_name() == Some(OsStr::new("acporter"))
}

/// Encodes one `ReadOnlyPaths` or `InaccessiblePaths` value in systemd's
/// unit syntax: one double quoted literal path with backslashes and double
/// quotes escaped, so a path with spaces stays one literal value.
fn unit_path_value(path: &Path) -> String {
    let mut value = String::from("\"");
    for character in path.to_string_lossy().chars() {
        match character {
            '\\' => value.push_str("\\\\"),
            '"' => value.push_str("\\\""),
            _ => value.push(character),
        }
    }
    value.push('"');
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_path_value_quotes_and_escapes() {
        assert_eq!(unit_path_value(Path::new("/tmp/a b")), "\"/tmp/a b\"");
        assert_eq!(
            unit_path_value(Path::new("/tmp/a\"b\\c")),
            "\"/tmp/a\\\"b\\\\c\""
        );
    }

    #[test]
    fn output_is_bounded_even_while_reads_keep_succeeding() {
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", "head -c 4194305 /dev/zero"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let err = run_command_polled(
            &mut command,
            "systemctl",
            "flood".into(),
            Instant::now() + Duration::from_secs(5),
            true,
        )
        .unwrap_err();
        assert!(
            matches!(err, ManagerError::Io { source } if source.kind() == ErrorKind::InvalidData)
        );
    }

    #[test]
    fn polled_command_handles_deadline_pressure_hangup_and_pidfd_fallback() {
        for allow_pidfd in [true, false] {
            // Simultaneous stdout + stderr pressure past pipe buffer size.
            let mut both = Command::new("/bin/sh");
            both.args([
                "-c",
                "head -c 262144 /dev/zero | tr '\\0' a; head -c 262144 /dev/zero | tr '\\0' b >&2",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
            let (out, err, status) = run_command_polled(
                &mut both,
                "systemctl",
                "both".into(),
                Instant::now() + Duration::from_secs(5),
                allow_pidfd,
            )
            .expect("both streams drain");
            assert!(status.success());
            assert_eq!(out.len(), 262_144);
            assert_eq!(err.len(), 262_144);

            // Deadline kills and reaps a sleeping process promptly.
            let mut slow = Command::new("/bin/sleep");
            slow.arg("30")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let started = Instant::now();
            let err = run_command_polled(
                &mut slow,
                "systemctl",
                "sleep".into(),
                Instant::now() + Duration::from_millis(80),
                allow_pidfd,
            )
            .unwrap_err();
            assert!(matches!(err, ManagerError::Deadline { .. }));
            assert!(started.elapsed() < Duration::from_secs(2));
        }

        // Hangup with buffered output before exit completes cleanly.
        let mut hup = Command::new("/bin/sh");
        hup.args(["-c", "printf 'hello'; exec 1>&-; sleep 0.02"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (out, _, status) = run_command_polled(
            &mut hup,
            "systemctl",
            "hup".into(),
            Instant::now() + Duration::from_secs(5),
            true,
        )
        .expect("buffered bytes survive hangup");
        assert!(status.success());
        assert_eq!(out, "hello");
    }

    #[test]
    fn tool_environment_is_closed() {
        let search = std::env::var_os("PATH").expect("PATH is set for the test");
        let mut tool = None;
        for entry in search.as_os_str().as_bytes().split(|byte| *byte == b':') {
            let dir = Path::new(OsStr::from_bytes(entry));
            if dir.is_relative() {
                continue;
            }
            let candidate = dir.join("env");
            if is_executable_file(&candidate) {
                tool = Some(candidate);
                break;
            }
        }
        let executable = tool.expect("env on PATH");
        let manager = Manager {
            systemd_run: executable.clone(),
            systemctl: executable,
            uid: 0,
            control_env: vec![(
                OsString::from("DBUS_SESSION_BUS_ADDRESS"),
                OsString::from("unix:path=/x"),
            )],
            daemon_unit: None,
        };
        let (out, _, _) = manager
            .run_systemctl(&[], Instant::now() + Duration::from_secs(10))
            .expect("env ran with the closed environment");
        let mut lines: Vec<String> = out.lines().map(str::to_string).collect();
        lines.sort();
        assert_eq!(
            lines,
            vec![
                "DBUS_SESSION_BUS_ADDRESS=unix:path=/x".to_string(),
                "LC_ALL=C".to_string(),
            ]
        );
    }

    use std::os::unix::fs::PermissionsExt;

    fn fake_manager(systemctl: PathBuf) -> Manager {
        Manager {
            systemd_run: systemctl.clone(),
            systemctl,
            uid: 0,
            control_env: Vec::new(),
            daemon_unit: None,
        }
    }

    fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn wait_active_keeps_polling_past_a_slow_start() {
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("count");
        let body = format!(
            "#!/bin/sh\ncount='{}'\nn=0\n[ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1))\nprintf '%s' \"$n\" > \"$count\"\nif [ \"$n\" -lt 7 ]; then\n  sleep 0.06\n  printf 'LoadState=loaded\\nActiveState=activating\\nSubState=start\\nControlGroup=\\n'\nelse\n  printf 'LoadState=loaded\\nActiveState=active\\nSubState=running\\nControlGroup=/user.slice/x\\n'\nfi\n",
            count.display()
        );
        let manager = fake_manager(script(dir.path(), "systemctl", &body));
        let launched = Instant::now();
        let cgroup = manager
            .wait_active(
                "acporter-w-x.service",
                launched + Duration::from_secs(5),
                launched,
                &|| false,
            )
            .expect("slow start becomes active");
        assert_eq!(cgroup, PathBuf::from("/user.slice/x"));
        assert!(launched.elapsed() >= Duration::from_millis(250));
    }

    #[test]
    fn wait_active_maps_a_poll_deadline_to_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let manager = fake_manager(script(
            dir.path(),
            "systemctl",
            "#!/bin/sh\nsleep 1\nprintf 'LoadState=loaded\\nActiveState=active\\nSubState=running\\nControlGroup=/x\\n'\n",
        ));
        let launched = Instant::now();
        let result = manager.wait_active(
            "acporter-w-x.service",
            launched + Duration::from_millis(80),
            launched,
            &|| false,
        );
        assert_eq!(result, Err(UnitEvent::Timeout));
        assert!(launched.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn wait_active_polls_an_initial_loaded_inactive_unit_to_active() {
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("count");
        let body = format!(
            "#!/bin/sh\ncount='{}'\nn=0\n[ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1))\nprintf '%s' \"$n\" > \"$count\"\nif [ \"$n\" -lt 3 ]; then\n  printf 'LoadState=loaded\\nActiveState=inactive\\nSubState=dead\\nControlGroup=\\nResult=success\\nExecMainCode=0\\nExecMainStatus=0\\n'\nelse\n  printf 'LoadState=loaded\\nActiveState=active\\nSubState=running\\nControlGroup=/user.slice/x\\n'\nfi\n",
            count.display()
        );
        let manager = fake_manager(script(dir.path(), "systemctl", &body));
        let launched = Instant::now();
        let cgroup = manager
            .wait_active(
                "acporter-w-x.service",
                launched + Duration::from_secs(5),
                launched,
                &|| false,
            )
            .expect("initial inactive becomes active");
        assert_eq!(cgroup, PathBuf::from("/user.slice/x"));
        assert!(launched.elapsed() < REGISTRATION_GRACE);
    }

    #[test]
    fn wait_active_fails_a_loaded_inactive_unit_with_exit_evidence_promptly() {
        for code in ["1", "exited", "2", "killed", "3", "dumped", "core-dumped"] {
            let dir = tempfile::tempdir().unwrap();
            let manager = fake_manager(script(
                dir.path(),
                "systemctl",
                &format!(
                    "#!/bin/sh\nprintf 'LoadState=loaded\\nActiveState=inactive\\nSubState=dead\\nControlGroup=\\nResult=success\\nExecMainCode={code}\\nExecMainStatus=0\\n'\n"
                ),
            ));
            let launched = Instant::now();
            let result = manager.wait_active(
                "acporter-w-x.service",
                launched + Duration::from_secs(5),
                launched,
                &|| false,
            );
            assert_eq!(result, Err(UnitEvent::Failed), "ExecMainCode={code}");
            assert!(
                launched.elapsed() < Duration::from_millis(500),
                "ExecMainCode={code}"
            );
        }
    }

    #[test]
    fn wait_active_fails_an_unevidenced_loaded_inactive_unit_after_grace() {
        let dir = tempfile::tempdir().unwrap();
        let manager = fake_manager(script(
            dir.path(),
            "systemctl",
            "#!/bin/sh\nprintf 'LoadState=loaded\\nActiveState=inactive\\nSubState=dead\\nControlGroup=\\n'\n",
        ));
        let launched = Instant::now();
        let result = manager.wait_active(
            "acporter-w-x.service",
            launched + Duration::from_secs(5),
            launched,
            &|| false,
        );
        assert_eq!(result, Err(UnitEvent::Failed));
        assert!(launched.elapsed() >= REGISTRATION_GRACE);
        assert!(launched.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn wait_active_fails_a_missing_unit_after_the_registration_grace() {
        let dir = tempfile::tempdir().unwrap();
        let manager = fake_manager(script(
            dir.path(),
            "systemctl",
            "#!/bin/sh\nprintf 'LoadState=not-found\\nActiveState=inactive\\nSubState=dead\\nControlGroup=\\n'\n",
        ));
        let launched = Instant::now();
        let result = manager.wait_active(
            "acporter-w-x.service",
            launched + Duration::from_secs(5),
            launched,
            &|| false,
        );
        assert_eq!(result, Err(UnitEvent::Failed));
        assert!(launched.elapsed() >= REGISTRATION_GRACE);
        assert!(launched.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn wait_active_fails_a_missing_unit_once_the_grace_expired() {
        let dir = tempfile::tempdir().unwrap();
        let manager = fake_manager(script(
            dir.path(),
            "systemctl",
            "#!/bin/sh\nprintf 'LoadState=not-found\\nActiveState=inactive\\nSubState=dead\\nControlGroup=\\n'\n",
        ));
        let launched = Instant::now() - REGISTRATION_GRACE - Duration::from_millis(50);
        let result = manager.wait_active(
            "acporter-w-x.service",
            Instant::now() + Duration::from_secs(5),
            launched,
            &|| false,
        );
        assert_eq!(result, Err(UnitEvent::Failed));
        assert!(launched.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn wait_active_honors_abort_before_polling() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("called");
        let body = format!(
            "#!/bin/sh\ntouch '{}'\nprintf 'LoadState=loaded\\nActiveState=active\\nSubState=running\\nControlGroup=/x\\n'\n",
            marker.display()
        );
        let manager = fake_manager(script(dir.path(), "systemctl", &body));
        let launched = Instant::now();
        let result = manager.wait_active(
            "acporter-w-x.service",
            launched + Duration::from_secs(5),
            launched,
            &|| true,
        );
        assert_eq!(result, Err(UnitEvent::Timeout));
        assert!(!marker.exists());
    }

    #[test]
    fn wait_active_aborts_a_blocked_status_probe_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let entered = dir.path().join("entered");
        let body = format!(
            "#!/bin/sh\nprintf x > '{}'\nexec sleep 30\n",
            entered.display()
        );
        let manager = fake_manager(script(dir.path(), "systemctl", &body));
        let launched = Instant::now();
        let started = Instant::now();
        let result = manager.wait_active(
            "acporter-w-x.service",
            launched + Duration::from_secs(5),
            launched,
            &|| entered.exists(),
        );
        assert_eq!(result, Err(UnitEvent::Timeout));
        assert!(entered.exists());
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn tools_resolve_independently_across_path_entries() {
        let run_dir = tempfile::tempdir().unwrap();
        let ctl_dir = tempfile::tempdir().unwrap();
        let run = script(run_dir.path(), "systemd-run", "#!/bin/sh\nexit 0\n");
        let ctl = script(ctl_dir.path(), "systemctl", "#!/bin/sh\nexit 0\n");
        let search = OsString::from(format!(
            "{}:{}",
            run_dir.path().display(),
            ctl_dir.path().display()
        ));
        let (found_run, found_ctl) = resolve_tools(&search).expect("resolved");
        assert_eq!(found_run, run);
        assert_eq!(found_ctl, ctl);
        assert!(matches!(
            resolve_tools(run_dir.path().as_os_str()),
            Err(ManagerError::Tools)
        ));
        let relative = OsString::from("relative:./also-relative");
        assert!(matches!(resolve_tools(&relative), Err(ManagerError::Tools)));
    }

    #[test]
    fn timeout_stop_uses_milliseconds_for_sub_second_values() {
        assert_eq!(timeout_stop_value(Duration::ZERO), "0s");
        assert_eq!(timeout_stop_value(Duration::from_nanos(1)), "1ms");
        assert_eq!(timeout_stop_value(Duration::from_micros(999)), "1ms");
        assert_eq!(timeout_stop_value(Duration::from_millis(250)), "250ms");
        assert_eq!(timeout_stop_value(Duration::from_millis(1500)), "1500ms");
        assert_eq!(timeout_stop_value(Duration::from_secs(2)), "2s");
    }

    #[test]
    fn start_emits_a_millisecond_timeout_for_sub_second_limits() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("args");
        let run = script(
            dir.path(),
            "systemd-run",
            &format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n", log.display()),
        );
        let manager = Manager {
            systemd_run: run,
            systemctl: dir.path().join("systemctl"),
            uid: 0,
            control_env: Vec::new(),
            daemon_unit: None,
        };
        let plan = UnitPlan {
            memory_max: 1,
            memory_swap_max: 0,
            tasks_max: 1,
            stop_timeout: Duration::from_millis(250),
            bind_to: None,
            workspace: dir.path().to_path_buf(),
            read_only: None,
            inaccessible: Vec::new(),
        };
        let mut child = manager
            .start(
                "acporter-w-x.service",
                &[OsString::from("/bin/true")],
                &[],
                &plan,
            )
            .expect("start");
        let _ = child.wait();
        let args = fs::read_to_string(&log).unwrap();
        assert!(
            args.lines().any(|line| line == "TimeoutStopSec=250ms"),
            "{args}"
        );
    }

    #[test]
    fn owned_units_reclaims_worker_units_after_a_binary_upgrade() {
        let dir = tempfile::tempdir().unwrap();
        let described = "a".repeat(32);
        let undescribed = "b".repeat(32);
        let foreign = "c".repeat(32);
        let other = "d".repeat(32);
        let described_sleep = "e".repeat(32);
        let late_gate = "f".repeat(32);
        let no_separator = "1".repeat(32);
        let body = r#"#!/bin/sh
for last; do :; done
case "$*" in
  *list-units*)
    printf '%s\n' \
      "acporter-w-@DESCRIBED@.service loaded active running A" \
      "acporter-w-@UNDESCRIBED@.service loaded active running B" \
      "acporter-w-@FOREIGN@.service loaded active running C" \
      "other-@OTHER@.service loaded active running D" \
      "acporter-w-@DESCRIBED_SLEEP@.service loaded active running E" \
      "acporter-w-@LATE_GATE@.service loaded active running F" \
      "acporter-w-@NO_SEPARATOR@.service loaded active running G"
    exit 0 ;;
esac
case "$last" in
  acporter-w-@DESCRIBED@.service)
    printf 'Description=acporter worker\nExecStart={ path=/old/acporter ; argv[]=/old/acporter gate --env X -- /bin/true ; ignore_errors=no }\n' ;;
  acporter-w-@UNDESCRIBED@.service)
    printf 'Description=\nExecStart={ path=/old/acporter ; argv[]=/old/acporter gate -- /bin/true ; ignore_errors=no }\n' ;;
  acporter-w-@FOREIGN@.service)
    printf 'Description=some other unit\nExecStart={ path=/bin/sleep ; argv[]=/bin/sleep 30 ; ignore_errors=no }\n' ;;
  acporter-w-@DESCRIBED_SLEEP@.service)
    printf 'Description=acporter worker\nExecStart={ path=/bin/sleep ; argv[]=/bin/sleep 30 ; ignore_errors=no }\n' ;;
  acporter-w-@LATE_GATE@.service)
    printf 'Description=acporter worker\nExecStart={ path=/old/acporter ; argv[]=/old/acporter run gate -- /bin/true ; ignore_errors=no }\n' ;;
  acporter-w-@NO_SEPARATOR@.service)
    printf 'Description=acporter worker\nExecStart={ path=/old/acporter ; argv[]=/old/acporter gate /bin/true ; ignore_errors=no }\n' ;;
  *)
    printf '\n' ;;
esac
"#
        .replace("@DESCRIBED@", &described)
        .replace("@UNDESCRIBED@", &undescribed)
        .replace("@FOREIGN@", &foreign)
        .replace("@OTHER@", &other)
        .replace("@DESCRIBED_SLEEP@", &described_sleep)
        .replace("@LATE_GATE@", &late_gate)
        .replace("@NO_SEPARATOR@", &no_separator);
        let manager = fake_manager(script(dir.path(), "systemctl", &body));
        let units = manager.owned_units().expect("owned units");
        assert_eq!(units, vec![format!("acporter-w-{described}.service")]);
    }

    #[test]
    fn executable_check_requires_a_regular_executable_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("tool");
        fs::write(&file, "x").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!is_executable_file(&file));
        fs::set_permissions(&file, fs::Permissions::from_mode(0o100)).unwrap();
        assert!(is_executable_file(&file));
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::set_permissions(&sub, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(!is_executable_file(&sub));
    }

    extern "C" fn noop_signal_handler(_: libc::c_int) {}

    fn install_signal_disposition(signal: libc::c_int, handler: libc::sighandler_t) {
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = handler;
        assert_eq!(
            unsafe { libc::sigaction(signal, &action, std::ptr::null_mut()) },
            0,
            "install disposition for signal {signal}"
        );
    }

    fn current_signal_disposition(signal: libc::c_int) -> libc::sighandler_t {
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::sigaction(signal, std::ptr::null(), &mut action) },
            0,
            "read disposition for signal {signal}"
        );
        action.sa_sigaction
    }

    fn current_signal_mask() -> libc::sigset_t {
        let mut mask: libc::sigset_t = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, std::ptr::null(), &mut mask) },
            0,
            "read current signal mask"
        );
        mask
    }

    #[test]
    fn daemon_control_signals_restore_in_child() {
        let exe = std::env::current_exe().expect("test binary path");
        let mut command = Command::new(exe);
        command
            .args([
                "--exact",
                "manager::tests::daemon_control_signals_fixture",
                "--nocapture",
            ])
            .env("ACP_TEST_SIGNAL_MODE", "setup")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = command.output().expect("setup process runs");
        assert!(
            output.status.success(),
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn daemon_control_signals_fixture() {
        match std::env::var("ACP_TEST_SIGNAL_MODE").ok().as_deref() {
            Some("setup") => {
                let handler = noop_signal_handler as *const () as libc::sighandler_t;
                install_signal_disposition(libc::SIGINT, handler);
                install_signal_disposition(libc::SIGHUP, handler);
                install_signal_disposition(libc::SIGTERM, libc::SIG_IGN);
                install_signal_disposition(libc::SIGUSR2, libc::SIG_IGN);
                let mut blocked: libc::sigset_t = unsafe { std::mem::zeroed() };
                assert_eq!(unsafe { libc::sigemptyset(&mut blocked) }, 0);
                for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP, libc::SIGUSR1] {
                    assert_eq!(unsafe { libc::sigaddset(&mut blocked, signal) }, 0);
                }
                assert_eq!(
                    unsafe {
                        libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, std::ptr::null_mut())
                    },
                    0,
                    "block control signals before launching the probe"
                );
                let exe = std::env::current_exe().expect("test binary path");
                let mut command = Command::new(exe);
                command
                    .args([
                        "--exact",
                        "manager::tests::daemon_control_signals_fixture",
                        "--nocapture",
                    ])
                    .env("ACP_TEST_SIGNAL_MODE", "probe")
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
                restore_daemon_control_signals(&mut command);
                let output = command.output().expect("probe process runs");
                assert!(
                    output.status.success(),
                    "stdout:\n{}\nstderr:\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            Some("probe") => {
                assert_eq!(
                    current_signal_disposition(libc::SIGTERM),
                    libc::SIG_IGN,
                    "an inherited SIG_IGN stays ignored"
                );
                assert_eq!(
                    current_signal_disposition(libc::SIGINT),
                    libc::SIG_DFL,
                    "a handler resets to SIG_DFL"
                );
                assert_eq!(
                    current_signal_disposition(libc::SIGHUP),
                    libc::SIG_DFL,
                    "a handler resets to SIG_DFL"
                );
                assert_eq!(
                    current_signal_disposition(libc::SIGUSR2),
                    libc::SIG_IGN,
                    "other dispositions stay untouched"
                );
                let mask = current_signal_mask();
                for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
                    assert_eq!(
                        unsafe { libc::sigismember(&mask, signal) },
                        0,
                        "signal {signal} is unblocked"
                    );
                }
                assert_eq!(
                    unsafe { libc::sigismember(&mask, libc::SIGUSR1) },
                    1,
                    "unrelated mask bits stay blocked"
                );
            }
            _ => {}
        }
    }
}
