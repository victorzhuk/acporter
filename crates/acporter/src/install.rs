//! `acporter install <TAG> --unit <PATH>` installs this executable and the
//! given unit file as the user's `acporter.service`, keeps the previous
//! files and activation until the candidate answers a bounded status
//! request with the tagged build, and restores them when it does not.

use std::{
    env,
    ffi::OsString,
    fmt, fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use thiserror::Error;

use crate::{
    client::{CallError, Client},
    endpoint, help,
    ipc::Request,
    setup::{self, Backup, Installed, SetupError, Snapshot, run_program},
};

/// The systemd user unit the installer replaces.
const UNIT: &str = "acporter.service";
/// Budget of the readiness loop after the service start.
const READY_DEADLINE: Duration = Duration::from_secs(20);
/// Pause between readiness attempts.
const READY_TICK: Duration = Duration::from_millis(250);
/// Budget of one IPC call and of the quick manager queries.
const CALL: Duration = Duration::from_secs(5);
/// Budget of the systemd calls that reload or move the unit.
const SYSTEMCTL: Duration = Duration::from_secs(30);
// The daemon can spend 60 seconds closing workers, then drain telemetry.
const SERVICE_STOP: Duration = Duration::from_secs(70);
/// Budget of the `--version` and manager probes.
const VERSION_DEADLINE: Duration = Duration::from_secs(10);
/// Mode of the installed binary.
const BINARY_MODE: u32 = 0o755;
/// Mode of the installed unit.
const UNIT_MODE: u32 = 0o644;
/// Outcome of every failure before the candidate files were replaced.
const NOTHING_REPLACED: &str = "nothing was replaced";
/// The enablement reports `systemctl --user is-enabled` can give for a
/// unit file; each one classifies by the exit status.
const ENABLED_REPORTS: &[&str] = &[
    "enabled",
    "enabled-runtime",
    "linked",
    "linked-runtime",
    "alias",
    "masked",
    "masked-runtime",
    "static",
    "indirect",
    "disabled",
    "generated",
    "transient",
    "not-found",
];
/// The activation reports `systemctl --user is-active` can give for a
/// unit; each one classifies by the exit status.
const ACTIVE_REPORTS: &[&str] = &[
    "active",
    "reloading",
    "activating",
    "deactivating",
    "inactive",
    "failed",
];

/// Why an install refused to run or rolled back.
#[derive(Debug, Error)]
enum InstallError {
    #[error("{0}")]
    Setup(#[from] SetupError),
    #[error("{}: {reason}", path.display())]
    Candidate { path: PathBuf, reason: String },
    #[error("the candidate binary reports build {found}, expected {expected}")]
    Build { expected: String, found: String },
    #[error("the socket answers with build {found}, expected {expected}")]
    ForeignBuild { expected: String, found: String },
    #[error("the candidate daemon did not answer a status request: {detail}")]
    Status { detail: String },
    #[error("the candidate service did not answer within {secs}s")]
    NotReady { secs: u64 },
    #[error("systemctl {args} failed: {detail}")]
    Systemctl { args: String, detail: String },
    #[error("the memory controller is not enabled for this user session")]
    MemoryController,
    #[error("{}", state_text(.path, .reason))]
    State {
        path: Option<PathBuf>,
        reason: String,
    },
}

fn state_text(path: &Option<PathBuf>, reason: impl fmt::Display) -> String {
    match path {
        Some(path) => format!(
            "cannot use the state directory {}: {reason}",
            path.display()
        ),
        None => "cannot locate the state directory (XDG_STATE_HOME and HOME are unset or relative)"
            .to_owned(),
    }
}

/// A failed install: why it failed and what the recovery left behind.
struct Failure {
    cause: InstallError,
    outcome: String,
}

impl From<InstallError> for Failure {
    fn from(cause: InstallError) -> Self {
        Failure {
            cause,
            outcome: NOTHING_REPLACED.to_owned(),
        }
    }
}

fn render(failure: Failure) -> (i32, String) {
    (
        1,
        format!("install: {}; {}", failure.cause, failure.outcome),
    )
}

fn wrap(error: SetupError) -> Failure {
    Failure {
        cause: error.into(),
        outcome: NOTHING_REPLACED.to_owned(),
    }
}

/// `Concurrent` reports an operator edit that rollback kept in place.
fn candidate_change(error: SetupError) -> InstallError {
    match error {
        SetupError::Concurrent { destination } => InstallError::Candidate {
            path: destination,
            reason: "changed during the install; the edit was kept".to_owned(),
        },
        other => InstallError::Setup(other),
    }
}

/// The filesystem locations the install and its recovery use.
struct Paths {
    binary: PathBuf,
    unit: PathBuf,
    state: PathBuf,
    socket: PathBuf,
}

/// How the unit's activation state was found before the install.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Activity {
    Active,
    Inactive,
}

/// The files and activation the install must restore on failure.
struct Prior {
    binary: Option<Snapshot>,
    unit: Option<Snapshot>,
    enablement: (bool, String),
    activity: Activity,
}

/// What the recovery could not undo. Whether the service stopped is
/// reported on the recovery outcome, never by a problem itself.
enum Problem {
    Kept { path: PathBuf, backup: PathBuf },
    Failed { detail: String },
}

impl fmt::Display for Problem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kept { path, backup } => write!(
                formatter,
                "{} changed during the install; the edit was kept; \
                 previous bytes are in {}/previous; copy them over {}, then run systemctl --user daemon-reload",
                path.display(),
                backup.display(),
                path.display()
            ),
            Self::Failed { detail } => write!(formatter, "{detail}"),
        }
    }
}

/// The replaced files with the backups that cover their recovery.
struct Staged {
    binary: Installed,
    unit: Installed,
    binary_backup: Backup,
    unit_backup: Backup,
}

pub(crate) fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let (version, unit_path) = match parse_args(args) {
        Ok(parsed) => parsed,
        Err(()) => return Err((2, help::usage_error("install"))),
    };
    match install(version, unit_path) {
        Ok(()) => Ok(()),
        Err(failure) => Err(render(failure)),
    }
}

/// Accepts exactly `v<major>.<minor>.<patch> --unit <PATH>`.
fn parse_args(args: &[OsString]) -> Result<(String, PathBuf), ()> {
    let [tag, flag, path] = args else {
        return Err(());
    };
    let version = tag.to_str().and_then(parse_tag).ok_or(())?;
    if *flag != *"--unit" {
        return Err(());
    }
    Ok((version, PathBuf::from(path)))
}

/// `v1.2.3` with each part 1 to 9 ASCII digits becomes `1.2.3`.
fn parse_tag(tag: &str) -> Option<String> {
    let mut parts = tag.strip_prefix('v')?.split('.');
    let major = part(parts.next()?)?;
    let minor = part(parts.next()?)?;
    let patch = part(parts.next()?)?;
    parts
        .next()
        .is_none()
        .then_some(format!("{major}.{minor}.{patch}"))
}

fn part(text: &str) -> Option<&str> {
    ((1..=9).contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(text)
}

fn install(version: String, unit_path: PathBuf) -> Result<(), Failure> {
    let candidate_bytes = candidate(&version)?;
    let unit_bytes = unit_file(&unit_path)?;
    let paths = resolve_paths()?;
    let manager = systemctl(
        &["--user", "show", "-p", "Version", "--value"],
        VERSION_DEADLINE,
    )?;
    if String::from_utf8_lossy(&manager).trim().is_empty() {
        return Err(InstallError::Systemctl {
            args: "--user show -p Version --value".to_owned(),
            detail: "the user manager did not report a version".to_owned(),
        }
        .into());
    }
    memory_controller()?;
    let _lock = setup::lock_file(&paths.state.join("install.lock")).map_err(wrap)?;
    let prior = prior(&paths)?;
    if prior.activity == Activity::Active {
        eprintln!(
            "acporter install: replacing the running daemon expires its active session handles"
        );
    }
    let staged = stage(&paths, &prior, &candidate_bytes, &unit_bytes)?;
    if let Err(cause) = await_ready(&paths.socket, &version) {
        return Err(recover(&paths, &prior, &staged, cause));
    }
    staged.binary_backup.remove();
    staged.unit_backup.remove();
    println!(
        "installed acporter {version}: {}; {}; acporter.service is active (build {version}); \
         host registrations unchanged; register a host with: acporter setup <HOST>",
        paths.binary.display(),
        paths.unit.display()
    );
    Ok(())
}

/// The running executable's bytes, verified to report `version` itself.
fn candidate(version: &str) -> Result<Vec<u8>, Failure> {
    let refused = |reason: String| -> Failure {
        InstallError::Candidate {
            path: PathBuf::from("the running binary"),
            reason,
        }
        .into()
    };
    let exe =
        env::current_exe().map_err(|error| refused(format!("cannot be located ({error})")))?;
    let exe =
        fs::canonicalize(&exe).map_err(|error| refused(format!("cannot be resolved ({error})")))?;
    let metadata =
        fs::metadata(&exe).map_err(|error| refused(format!("cannot be inspected ({error})")))?;
    if !metadata.is_file() {
        return Err(refused("is not a regular file".into()));
    }
    let bytes = fs::read(&exe).map_err(|error| refused(format!("cannot be read ({error})")))?;
    if bytes.is_empty() {
        return Err(refused("is empty".into()));
    }
    let output = run_program(&exe, &["--version"], VERSION_DEADLINE).map_err(wrap)?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    match output.code {
        Some(0) => {}
        Some(code) => {
            return Err(InstallError::Candidate {
                path: exe,
                reason: format!("--version exited with status {code}"),
            }
            .into());
        }
        None => {
            return Err(InstallError::Candidate {
                path: exe,
                reason: "--version exited without a status".to_owned(),
            }
            .into());
        }
    }
    let Some(build) = stdout.strip_prefix("acporter ") else {
        return Err(InstallError::Candidate {
            path: exe,
            reason: format!("--version printed {stdout:?}"),
        }
        .into());
    };
    if build != version {
        return Err(InstallError::Build {
            expected: version.to_owned(),
            found: build.to_owned(),
        }
        .into());
    }
    Ok(bytes)
}

/// The unit file to install, read from a regular file owned by this user.
fn unit_file(path: &Path) -> Result<Vec<u8>, Failure> {
    let refused = |reason: String| -> Failure {
        InstallError::Candidate {
            path: path.to_path_buf(),
            reason,
        }
        .into()
    };
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| refused(format!("cannot be inspected ({error})")))?;
    if !metadata.is_file() {
        return Err(refused("not a regular file".into()));
    }
    let real = fs::canonicalize(path)
        .map_err(|error| refused(format!("cannot be inspected ({error})")))?;
    let metadata =
        fs::metadata(&real).map_err(|error| refused(format!("cannot be inspected ({error})")))?;
    if !metadata.is_file() {
        return Err(refused("not a regular file".into()));
    }
    let uid = endpoint::current_uid()
        .map_err(|error| refused(format!("cannot be inspected ({error})")))?;
    if metadata.uid() != uid {
        return Err(refused("owned by another user".into()));
    }
    let bytes = fs::read(&real).map_err(|error| refused(format!("cannot be read ({error})")))?;
    if bytes.is_empty() {
        return Err(refused("is empty".into()));
    }
    Ok(bytes)
}

/// The binary, unit, state and socket locations from the environment.
fn resolve_paths() -> Result<Paths, Failure> {
    let home = env::var_os("HOME")
        .filter(|home| Path::new(home).is_absolute())
        .ok_or(InstallError::State {
            path: None,
            reason: String::new(),
        })?;
    let home = PathBuf::from(home);
    let config = env::var_os("XDG_CONFIG_HOME")
        .filter(|config| Path::new(config).is_absolute())
        .map_or_else(|| home.join(".config"), PathBuf::from);
    let state_base = env::var_os("XDG_STATE_HOME")
        .filter(|state| Path::new(state).is_absolute())
        .map_or_else(|| home.join(".local/state"), PathBuf::from);
    let state = state_base.join("acporter").join("install");
    setup::ensure_private_dir(&state, &|path, reason| SetupError::State {
        path: Some(path),
        reason,
    })
    .map_err(wrap)?;
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| InstallError::State {
            path: None,
            reason: error.to_string(),
        })?;
    Ok(Paths {
        binary: home.join(".local/bin/acporter"),
        unit: config.join("systemd/user/acporter.service"),
        state,
        socket,
    })
}

/// One bounded `systemctl --user` call; any failure is a `Systemctl`.
fn systemctl(args: &[&str], deadline: Duration) -> Result<Vec<u8>, InstallError> {
    let joined = args.join(" ");
    let output =
        setup::run_host("systemctl", args, deadline).map_err(|error| InstallError::Systemctl {
            args: joined.clone(),
            detail: error.to_string(),
        })?;
    match output.code {
        Some(0) => Ok(output.stdout),
        Some(code) => Err(InstallError::Systemctl {
            args: joined,
            detail: format!("exit status {code}"),
        }),
        None => Err(InstallError::Systemctl {
            args: joined,
            detail: "exited without a status".to_owned(),
        }),
    }
}

/// Whether this user session delegates the memory controller.
fn memory_controller() -> Result<(), InstallError> {
    let cgroup =
        fs::read_to_string("/proc/self/cgroup").map_err(|_| InstallError::MemoryController)?;
    let path = cgroup
        .lines()
        .find(|line| line.starts_with("0::"))
        .ok_or(InstallError::MemoryController)?
        .trim_start_matches("0::")
        .trim_start_matches('/');
    let controllers = fs::read_to_string(
        Path::new("/sys/fs/cgroup")
            .join(path)
            .join("cgroup.controllers"),
    )
    .map_err(|_| InstallError::MemoryController)?;
    has_memory_controller(&controllers)
        .then_some(())
        .ok_or(InstallError::MemoryController)
}

fn has_memory_controller(list: &str) -> bool {
    list.split_whitespace().any(|word| word == "memory")
}

/// One bounded `systemctl --user` state query. The flag is exit status
/// zero against any other exit, so only transport failures are errors;
/// both outcomes carry the trimmed stdout.
fn systemctl_report(args: &[&str], deadline: Duration) -> Result<(bool, String), InstallError> {
    let joined = args.join(" ");
    let output =
        setup::run_host("systemctl", args, deadline).map_err(|error| InstallError::Systemctl {
            args: joined.clone(),
            detail: error.to_string(),
        })?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    match output.code {
        Some(0) => Ok((true, stdout)),
        Some(_) => Ok((false, stdout)),
        None => Err(InstallError::Systemctl {
            args: joined,
            detail: "exited without a status".to_owned(),
        }),
    }
}

/// One bounded `systemctl --user` state query, classified the approved
/// way: exit status zero reports enabled or active, any other exit the
/// opposite one, so a `failed` daemon counts as inactive. An empty or
/// unrecognized report is a transport failure, refused here before any
/// write.
fn checked_report(
    args: &[&str],
    deadline: Duration,
    reports: &[&str],
) -> Result<(bool, String), InstallError> {
    let (exit_zero, stdout) = systemctl_report(args, deadline)?;
    if !reports.contains(&stdout.as_str()) {
        return Err(InstallError::Systemctl {
            args: args.join(" "),
            detail: format!("reports {stdout:?}, expected one of {}", reports.join(", ")),
        });
    }
    Ok((exit_zero, stdout))
}

/// One bounded `systemctl --user` state query, accepted only when the
/// manager reports `expected` exactly. Any other report is an error,
/// not a guess; recovery verifies a disable or an enable with it.
fn systemctl_state(args: &[&str], deadline: Duration, expected: &str) -> Result<(), InstallError> {
    let (_, stdout) = systemctl_report(args, deadline)?;
    if stdout == expected {
        return Ok(());
    }
    Err(InstallError::Systemctl {
        args: args.join(" "),
        detail: format!("reports {stdout:?}, expected {expected:?}"),
    })
}

/// The previous files and the unit's enablement and activation. A
/// `failed` daemon or an unusual enablement classifies by the exit
/// status; an empty or unrecognized report is a transport failure,
/// refused here before anything is written.
fn prior(paths: &Paths) -> Result<Prior, Failure> {
    let binary = setup::snapshot(&paths.binary).map_err(wrap)?;
    let unit = setup::snapshot(&paths.unit).map_err(wrap)?;
    let enablement = checked_report(&["--user", "is-enabled", UNIT], CALL, ENABLED_REPORTS)?;
    let activity = if checked_report(&["--user", "is-active", UNIT], CALL, ACTIVE_REPORTS)?.0 {
        Activity::Active
    } else {
        Activity::Inactive
    };
    Ok(Prior {
        binary,
        unit,
        enablement,
        activity,
    })
}

fn recover_failed_stop(paths: &Paths, prior: &Prior) -> String {
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
        let Some(budget) = remaining(deadline) else {
            return "acporter.service did not finish stopping within the recovery deadline".into();
        };
        match systemctl_report(&["--user", "is-active", UNIT], budget.min(CALL)) {
            Ok((true, state)) if state == "active" => return "acporter.service is active".into(),
            Ok((false, state)) if state == "inactive" || state == "failed" => break,
            Ok((_, state)) if state == "deactivating" => {
                thread::sleep(READY_TICK.min(deadline.saturating_duration_since(Instant::now())));
            }
            _ => return "systemctl cannot confirm the state of acporter.service".into(),
        }
    }
    if !matches!(
        systemctl_report(&["--user", "is-enabled", UNIT], CALL),
        Ok(enablement) if enablement == prior.enablement
    ) {
        return "restart skipped because the previous enablement could not be verified".into();
    }
    if !stopped_confirmed() {
        return "restart skipped because the service state could not be verified".into();
    }
    if let Err(error) = setup::check_unchanged(&paths.binary, &prior.binary)
        .and_then(|()| setup::check_unchanged(&paths.unit, &prior.unit))
    {
        return format!("restart skipped ({error})");
    }
    match systemctl(&["--user", "start", UNIT], SYSTEMCTL) {
        Ok(_) if wait_active() => "previous activation restored".into(),
        Ok(_) => "the previous service did not restart".into(),
        Err(error) => format!("the previous service could not restart ({error})"),
    }
}

/// Stops the running daemon, backs the previous files up, replaces them
/// and starts the candidate. A stop that fails aborts staging before
/// anything is replaced, so readiness cannot accept the still-running
/// previous daemon as the candidate. Every failure restores what it can
/// before returning the failure with the recovery outcome attached.
fn stage(
    paths: &Paths,
    prior: &Prior,
    candidate_bytes: &[u8],
    unit_bytes: &[u8],
) -> Result<Staged, Failure> {
    if prior.activity == Activity::Active
        && let Err(error) = systemctl(&["--user", "stop", UNIT], SERVICE_STOP)
    {
        let service = recover_failed_stop(paths, prior);
        return Err(Failure {
            cause: error,
            outcome: format!("{NOTHING_REPLACED} ({service})"),
        });
    }
    let mut problems = Vec::new();
    let binary_backup = match Backup::create(&paths.state, &paths.binary, &prior.binary) {
        Ok(backup) => backup,
        Err(error) => {
            return Err(Failure {
                cause: candidate_change(error),
                outcome: finish_recovery(false, prior, problems),
            });
        }
    };
    let unit_backup = match Backup::create(&paths.state, &paths.unit, &prior.unit) {
        Ok(backup) => backup,
        Err(error) => {
            binary_backup.remove();
            return Err(Failure {
                cause: candidate_change(error),
                outcome: finish_recovery(false, prior, problems),
            });
        }
    };
    let binary = match setup::install(&paths.binary, &prior.binary, candidate_bytes, BINARY_MODE) {
        Ok(installed) => installed,
        Err(error) => {
            binary_backup.remove();
            unit_backup.remove();
            return Err(Failure {
                cause: candidate_change(error),
                outcome: finish_recovery(false, prior, problems),
            });
        }
    };
    let unit = match setup::install(&paths.unit, &prior.unit, unit_bytes, UNIT_MODE) {
        Ok(installed) => installed,
        Err(error) => {
            unit_backup.remove();
            rollback_file(
                &paths.binary,
                &prior.binary,
                &binary,
                &binary_backup,
                &mut problems,
            );
            return Err(Failure {
                cause: candidate_change(error),
                outcome: finish_recovery(true, prior, problems),
            });
        }
    };
    let staged = Staged {
        binary,
        unit,
        binary_backup,
        unit_backup,
    };
    for args in [
        &["--user", "daemon-reload"][..],
        &["--user", "enable", UNIT][..],
    ] {
        if let Err(error) = systemctl(args, SYSTEMCTL) {
            return Err(recover(paths, prior, &staged, error));
        }
    }
    let _ = systemctl(&["--user", "reset-failed", UNIT], SYSTEMCTL);
    if let Err(error) = systemctl(&["--user", "start", UNIT], SYSTEMCTL) {
        return Err(recover(paths, prior, &staged, error));
    }
    Ok(staged)
}

/// Time left before `deadline`; `None` once the deadline is spent.
fn remaining(deadline: Instant) -> Option<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    (left > Duration::ZERO).then_some(left)
}

/// Waits until the candidate daemon answers a status request with the
/// expected build. Every connect attempt and status round trip carries
/// an absolute cutoff recomputed from the remaining readiness time and
/// capped at `CALL`; within them every socket syscall gets the time
/// still left. Manager queries and the pause between attempts get
/// `min(remaining, CALL)` and `min(remaining, READY_TICK)`, and success
/// is accepted only while `READY_DEADLINE` lasts.
fn await_ready(socket: &Path, expected: &str) -> Result<(), InstallError> {
    let deadline = Instant::now() + READY_DEADLINE;
    let spent = || InstallError::NotReady {
        secs: READY_DEADLINE.as_secs(),
    };
    loop {
        let connect_by = Instant::now() + remaining(deadline).ok_or_else(spent)?.min(CALL);
        match Client::connect_bounded(socket, connect_by) {
            Ok(client) => {
                let found = client.build().to_owned();
                if found != expected {
                    return Err(InstallError::ForeignBuild {
                        expected: expected.to_owned(),
                        found,
                    });
                }
                let cwd = env::current_dir().map_err(|error| InstallError::Status {
                    detail: format!("cannot read the current directory ({error})"),
                })?;
                let request = Request::Status {
                    cwd: cwd.to_string_lossy().into_owned(),
                    handle: None,
                };
                let answer_by = Instant::now() + remaining(deadline).ok_or_else(spent)?.min(CALL);
                client
                    .call_bounded(request, answer_by)
                    .map_err(|error: CallError| InstallError::Status {
                        detail: error.to_string(),
                    })?;
                (Instant::now() < deadline)
                    .then_some(())
                    .ok_or_else(spent)?;
                return Ok(());
            }
            Err(_) => {
                let budget = remaining(deadline).ok_or_else(spent)?;
                let state = systemctl(
                    &["--user", "show", "-p", "ActiveState", "--value", UNIT],
                    budget.min(CALL),
                );
                if let Ok(state) = state
                    && String::from_utf8_lossy(&state).trim() == "failed"
                {
                    return Err(spent());
                }
            }
        }
        let budget = remaining(deadline).ok_or_else(spent)?;
        thread::sleep(READY_TICK.min(budget));
    }
}

/// Restores the previous files and activation after a readiness failure.
fn recover(paths: &Paths, prior: &Prior, staged: &Staged, cause: InstallError) -> Failure {
    let mut problems = Vec::new();
    if let Err(error) = systemctl(&["--user", "stop", UNIT], SYSTEMCTL) {
        problems.push(Problem::Failed {
            detail: error.to_string(),
        });
    }
    if !prior.enablement.0 {
        let _ = systemctl(&["--user", "disable", UNIT], SYSTEMCTL);
        if let Err(error) = systemctl_state(&["--user", "is-enabled", UNIT], CALL, "disabled") {
            problems.push(Problem::Failed {
                detail: error.to_string(),
            });
        }
    }
    rollback_file(
        &paths.binary,
        &prior.binary,
        &staged.binary,
        &staged.binary_backup,
        &mut problems,
    );
    rollback_file(
        &paths.unit,
        &prior.unit,
        &staged.unit,
        &staged.unit_backup,
        &mut problems,
    );
    Failure {
        cause,
        outcome: finish_recovery(true, prior, problems),
    }
}

/// Rolls one file back; a concurrent edit is kept and reported.
fn rollback_file(
    destination: &Path,
    previous: &Option<Snapshot>,
    installed: &Installed,
    backup: &Backup,
    problems: &mut Vec<Problem>,
) {
    match setup::rollback(destination, previous, installed, backup) {
        Ok(()) => {}
        Err(SetupError::Concurrent { destination }) => problems.push(Problem::Kept {
            path: destination,
            backup: backup.path().to_path_buf(),
        }),
        Err(error) => problems.push(Problem::Failed {
            detail: error.to_string(),
        }),
    }
}

/// Reloads the manager and restores the prior activation, reporting what
/// the recovery achieved or left unresolved. An incomplete recovery
/// claims the unit stopped only when a fresh `is-active` report
/// confirms it.
fn finish_recovery(replaced: bool, prior: &Prior, mut problems: Vec<Problem>) -> String {
    if let Err(error) = systemctl(&["--user", "daemon-reload"], SYSTEMCTL) {
        problems.push(Problem::Failed {
            detail: error.to_string(),
        });
    }
    if problems.is_empty() {
        let _ = systemctl(&["--user", "reset-failed", UNIT], SYSTEMCTL);
        if prior.enablement.0 {
            if let Err(error) = systemctl(&["--user", "enable", UNIT], SYSTEMCTL) {
                problems.push(Problem::Failed {
                    detail: error.to_string(),
                });
            } else if let Err(error) =
                systemctl_state(&["--user", "is-enabled", UNIT], CALL, "enabled")
            {
                problems.push(Problem::Failed {
                    detail: error.to_string(),
                });
            }
        }
        if problems.is_empty() && prior.activity == Activity::Active {
            match systemctl(&["--user", "start", UNIT], SYSTEMCTL) {
                Ok(_) if wait_active() => {}
                Ok(_) => problems.push(Problem::Failed {
                    detail: "the previous service did not restart".to_owned(),
                }),
                Err(error) => problems.push(Problem::Failed {
                    detail: error.to_string(),
                }),
            }
        }
    }
    if !problems.is_empty() {
        let _ = systemctl(&["--user", "stop", UNIT], SYSTEMCTL);
        let stopped = if stopped_confirmed() {
            "acporter.service is stopped"
        } else {
            "systemctl cannot confirm acporter.service is stopped"
        };
        return format!(
            "recovery incomplete: {}; {stopped}",
            problems
                .iter()
                .map(Problem::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        );
    }
    if !replaced {
        return "nothing was replaced; previous activation restored".to_owned();
    }
    if prior.binary.is_none() && prior.unit.is_none() {
        "the new files were removed".to_owned()
    } else {
        "previous files and activation restored".to_owned()
    }
}

/// Whether a fresh `is-active` report confirms the unit is no longer
/// active: `inactive` or `failed` confirm it; an active, transitional,
/// empty or unrecognized report cannot confirm it.
fn stopped_confirmed() -> bool {
    match systemctl_report(&["--user", "is-active", UNIT], CALL) {
        Ok((false, stdout)) => stdout == "inactive" || stdout == "failed",
        _ => false,
    }
}

/// Polls `is-active` until it reports `active`, with the remaining-time
/// discipline of `await_ready`; `false` once `READY_DEADLINE` is spent.
fn wait_active() -> bool {
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
        let Some(budget) = remaining(deadline) else {
            return false;
        };
        if systemctl_state(&["--user", "is-active", UNIT], budget.min(CALL), "active").is_ok() {
            return Instant::now() < deadline;
        }
        let Some(budget) = remaining(deadline) else {
            return false;
        };
        thread::sleep(READY_TICK.min(budget));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_memory_controller_needs_the_memory_word() {
        assert!(has_memory_controller("cpuset io.memory memory"));
        assert!(has_memory_controller("memory"));
        assert!(!has_memory_controller("cpuset pids"));
        assert!(!has_memory_controller(""));
    }

    #[test]
    fn tags_parse_to_versions() {
        assert_eq!(parse_tag("v0.1.0").as_deref(), Some("0.1.0"));
        assert_eq!(parse_tag("v10.20.30").as_deref(), Some("10.20.30"));
        assert_eq!(parse_tag("0.1.0"), None);
        assert_eq!(parse_tag("v1.0"), None);
        assert_eq!(parse_tag("v1.0.0-rc.1"), None);
        assert_eq!(parse_tag("vx.0.0"), None);
        assert_eq!(parse_tag("v1.0."), None);
        assert_eq!(parse_tag("v1.0.0.0"), None);
        assert_eq!(parse_tag("v.0.0"), None);
        assert_eq!(parse_tag(""), None);
        assert_eq!(parse_tag(&format!("v{}.0.0", "1".repeat(10))), None);
    }
}
