//! systemd user manager control through `systemd-run` and `systemctl`.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use crate::observe::Exit;
use crate::peer;

pub const UNIT_PREFIX: &str = "acporter-w-";
pub const UNIT_SUFFIX: &str = ".service";
pub const RECLAIM_LIMIT: usize = 64;

const CGROUP_FS: &str = "/sys/fs/cgroup";
pub(crate) const CONTROL_VARIABLES: [&str; 2] = ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"];
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const WAIT_ACTIVE_SLEEP: Duration = Duration::from_millis(20);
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
    fs::metadata(path)
        .map(|meta| meta.is_file() && meta.mode() & 0o111 != 0)
        .unwrap_or(false)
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
fn set_nonblocking(pipe: &(impl Read + AsRawFd)) -> io::Result<()> {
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

fn drain(pipe: impl Read + AsRawFd, deadline: Instant) -> io::Result<String> {
    set_nonblocking(&pipe)?;
    let mut pipe = pipe;
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "tool output deadline exceeded",
            ));
        }
        match pipe.read(&mut chunk) {
            Ok(0) => return Ok(String::from_utf8_lossy(&buffer).into_owned()),
            Ok(n) if buffer.len() + n <= OUTPUT_CAP => buffer.extend_from_slice(&chunk[..n]),
            Ok(_) => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "systemctl output exceeds 4 MiB",
                ));
            }
            Err(source) if source.kind() == ErrorKind::Interrupted => {}
            Err(source) if source.kind() == ErrorKind::WouldBlock => {
                thread::sleep(
                    POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                );
            }
            Err(source) => return Err(source),
        }
    }
}

/// Maps a late or failed output reader onto the tool errors.
fn collected(
    recv: &Receiver<io::Result<String>>,
    deadline: Instant,
    args: &str,
) -> Result<String, ManagerError> {
    let deadline_error = || ManagerError::Deadline {
        tool: "systemctl",
        args: args.to_string(),
    };
    match recv.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(Ok(out)) => Ok(out),
        Ok(Err(source)) if source.kind() == ErrorKind::TimedOut => Err(deadline_error()),
        Ok(Err(source)) => Err(ManagerError::Io { source }),
        Err(RecvTimeoutError::Timeout) => Err(deadline_error()),
        Err(RecvTimeoutError::Disconnected) => Err(ManagerError::Io {
            source: io::Error::new(ErrorKind::BrokenPipe, "the output reader did not finish"),
        }),
    }
}

impl Manager {
    pub fn connect(get: impl Fn(&str) -> Option<OsString>) -> Result<Manager, ManagerError> {
        let search = get("PATH").ok_or(ManagerError::Tools)?;
        let mut tools = None;
        for entry in search.as_os_str().as_bytes().split(|byte| *byte == b':') {
            let entry = OsStr::from_bytes(entry);
            let dir = Path::new(entry);
            if dir.is_relative() {
                continue;
            }
            let run = dir.join("systemd-run");
            let ctl = dir.join("systemctl");
            if is_executable_file(&run) && is_executable_file(&ctl) {
                tools = Some((run, ctl));
                break;
            }
        }
        let Some((systemd_run, systemctl)) = tools else {
            return Err(ManagerError::Tools);
        };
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
            format!("TimeoutStopSec={}s", plan.stop_timeout.as_secs()),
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
        command.spawn()
    }

    pub fn wait_active(&self, unit: &str, deadline: Instant) -> Result<PathBuf, UnitEvent> {
        let began = Instant::now();
        loop {
            if Instant::now() >= deadline {
                return Err(UnitEvent::Timeout);
            }
            let poll = deadline.min(Instant::now() + SHOW_DEADLINE);
            let info = self.show_at(unit, poll).map_err(|_| UnitEvent::Failed)?;
            if info.load == "loaded" && info.active == "active" && !info.control_group.is_empty() {
                return Ok(PathBuf::from(info.control_group));
            }
            if info.active == "failed" {
                return Err(UnitEvent::Failed);
            }
            // A detached unit is invisible to `show` until systemd-run has
            // handed it to the manager, so not-found only fails after a grace
            // period.
            if info.load == "not-found" && began.elapsed() >= REGISTRATION_GRACE {
                return Err(UnitEvent::Failed);
            }
            thread::sleep(
                WAIT_ACTIVE_SLEEP.min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    pub fn show(&self, unit: &str) -> Result<UnitInfo, ManagerError> {
        self.show_at(unit, Instant::now() + SHOW_DEADLINE)
    }

    fn show_at(&self, unit: &str, deadline: Instant) -> Result<UnitInfo, ManagerError> {
        let args = [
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
        ];
        let (out, _, _) = self.run_systemctl(&args, deadline)?;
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
        Ok(info)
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
        let exe = std::env::current_exe()
            .and_then(fs::canonicalize)
            .map_err(|source| ManagerError::Io { source })?;
        let mut units = Vec::new();
        for line in out.lines() {
            let Some(name) = line.split_whitespace().next() else {
                continue;
            };
            if !Self::is_unit_name(name) {
                continue;
            }
            if self.exec_start_is(name, &exe)? {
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

    fn exec_start_is(&self, unit: &str, exe: &Path) -> Result<bool, ManagerError> {
        let args = ["--user", "show", "--no-pager", "-p", "ExecStart", unit];
        let (out, _, _) = self.run_systemctl(&args, Instant::now() + SHOW_DEADLINE)?;
        let Some(line) = out.lines().find(|line| line.starts_with("ExecStart=")) else {
            return Ok(false);
        };
        let Some(rest) = line.strip_prefix("ExecStart={ path=") else {
            return Ok(false);
        };
        let Some(end) = rest.find(" ;") else {
            return Ok(false);
        };
        let Ok(real) = fs::canonicalize(rest[..end].trim()) else {
            return Ok(false);
        };
        Ok(real == exe)
    }

    fn run_systemctl(
        &self,
        args: &[&str],
        deadline: Instant,
    ) -> Result<(String, String, ExitStatus), ManagerError> {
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
        let mut child = command
            .spawn()
            .map_err(|source| ManagerError::Io { source })?;
        let Some(stdout) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(ManagerError::Io {
                source: io::Error::new(ErrorKind::InvalidData, "stdout is not piped"),
            });
        };
        let Some(stderr) = child.stderr.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(ManagerError::Io {
                source: io::Error::new(ErrorKind::InvalidData, "stderr is not piped"),
            });
        };
        let (out_send, out_recv) = std::sync::mpsc::channel();
        let (err_send, err_recv) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = out_send.send(drain(stdout, deadline));
        });
        thread::spawn(move || {
            let _ = err_send.send(drain(stderr, deadline));
        });
        let args_text = args.join(" ");
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    if Instant::now() >= deadline {
                        return Err(ManagerError::Deadline {
                            tool: "systemctl",
                            args: args_text,
                        });
                    }
                    // A process holding a pipe open cannot hang the wait:
                    // the readers stop at the deadline and the failure
                    // surfaces.
                    let out = collected(&out_recv, deadline, &args_text)?;
                    let err = collected(&err_recv, deadline, &args_text)?;
                    if !status.success() {
                        return Err(ManagerError::Failed {
                            tool: "systemctl",
                            args: args_text,
                            status,
                        });
                    }
                    return Ok((out, err, status));
                }
                Ok(None) => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(ManagerError::Deadline {
                            tool: "systemctl",
                            args: args_text,
                        });
                    }
                    thread::sleep(
                        POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                    );
                }
                Err(source) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(ManagerError::Io { source });
                }
            }
        }
    }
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
        let file = tempfile::tempfile().unwrap();
        file.set_len((OUTPUT_CAP + 1) as u64).unwrap();
        let err = drain(file.try_clone().unwrap(), Instant::now()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        let err = drain(file, Instant::now() + Duration::from_secs(2)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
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
}
