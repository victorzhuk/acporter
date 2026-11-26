//! systemd user manager control through `systemd-run` and `systemctl`.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::peer;

pub const UNIT_PREFIX: &str = "acporter-w-";
pub const UNIT_SUFFIX: &str = ".service";

const CGROUP_FS: &str = "/sys/fs/cgroup";
const CONTROL_VARIABLES: [&str; 2] = ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"];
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

fn drain(pipe: impl Read) -> String {
    let mut pipe = pipe;
    let mut buffer = Vec::new();
    let _ = pipe.read_to_end(&mut buffer);
    String::from_utf8_lossy(&buffer).into_owned()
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
        let uid = peer::uid(&left).map_err(|source| ManagerError::Io { source })?;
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
            manager.run_tool("systemctl", &args, Instant::now() + VERSION_DEADLINE)?;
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

    pub fn daemon_unit(&self) -> Option<&str> {
        self.daemon_unit.as_deref()
    }

    pub fn is_unit_name(name: &str) -> bool {
        let Some(hex) = name
            .strip_prefix(UNIT_PREFIX)
            .and_then(|rest| rest.strip_suffix(UNIT_SUFFIX))
        else {
            return false;
        };
        hex.len() == 32
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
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
        for (name, _) in env {
            args.push("-E".into());
            args.push(name.clone());
        }
        args.push("--".into());
        args.extend(argv.iter().cloned());

        for (name, _) in env {
            let Some(name) = name.to_str() else { continue };
            if name == "LC_ALL" || CONTROL_VARIABLES.contains(&name) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("{name} may not be overridden by a source environment"),
                ));
            }
        }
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
            let info = self.show(unit).map_err(|_| UnitEvent::Failed)?;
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
            thread::sleep(WAIT_ACTIVE_SLEEP);
        }
    }

    pub fn show(&self, unit: &str) -> Result<UnitInfo, ManagerError> {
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
        let (out, _, _) = self.run_tool("systemctl", &args, Instant::now() + SHOW_DEADLINE)?;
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
        match self.run_tool("systemctl", &args, Instant::now() + STOP_DEADLINE) {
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
        let _ = self.run_tool("systemctl", &args, Instant::now() + RESET_DEADLINE);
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
        let (out, _, _) = self.run_tool("systemctl", &args, Instant::now() + LIST_DEADLINE)?;
        let Ok(exe) = std::env::current_exe().and_then(fs::canonicalize) else {
            return Ok(Vec::new());
        };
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
        let (out, _, _) = self.run_tool("systemctl", &args, Instant::now() + SHOW_DEADLINE)?;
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

    fn run_tool(
        &self,
        tool: &'static str,
        args: &[&str],
        deadline: Instant,
    ) -> Result<(String, String, ExitStatus), ManagerError> {
        let executable = match tool {
            "systemd-run" => &self.systemd_run,
            _ => &self.systemctl,
        };
        let mut command = Command::new(executable);
        command.args(args);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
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
        let read_out = thread::spawn(move || drain(stdout));
        let read_err = thread::spawn(move || drain(stderr));
        let args_text = args.join(" ");
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    let out = read_out.join().unwrap_or_default();
                    let err = read_err.join().unwrap_or_default();
                    if !status.success() {
                        return Err(ManagerError::Failed {
                            tool,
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
                            tool,
                            args: args_text,
                        });
                    }
                    thread::sleep(POLL_INTERVAL);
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
