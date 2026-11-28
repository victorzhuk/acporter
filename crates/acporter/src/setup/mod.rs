//! The `acporter setup <HOST>` engine: one guarded registration write per
//! host, verified by a host readback and recoverable through a private
//! backup.

mod codex;
mod dsh;
mod omp;
mod pi;
mod process;
mod update;
mod yaml;

use std::{
    env,
    ffi::OsString,
    fs::{self, OpenOptions, TryLockError},
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::{USAGE, cli, endpoint};
use process::bridge_lists_tools;
pub(super) use process::{run_host, run_program};
pub(super) use update::{Backup, Installed, install, rollback};

/// The registration write of one host failed or was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum SetupError {
    Conflict {
        source: PathBuf,
    },
    Disabled {
        source: PathBuf,
    },
    Unrecognized {
        source: PathBuf,
        reason: String,
    },
    Shadowed {
        source: PathBuf,
    },
    MissingProfile {
        name: String,
        home: PathBuf,
    },
    HostUnavailable {
        program: String,
    },
    Bridge {
        command: String,
    },
    Reader {
        program: String,
        detail: String,
    },
    Lock,
    State {
        path: Option<PathBuf>,
        reason: String,
    },
    Backup {
        destination: PathBuf,
    },
    Concurrent {
        destination: PathBuf,
    },
    RollbackKept {
        destination: PathBuf,
        backup: PathBuf,
    },
    Install {
        destination: PathBuf,
        reason: String,
    },
}

/// Written by hand because thiserror treats a field named `source` as an
/// error source, and these sources are plain paths and names.
impl std::fmt::Display for SetupError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict { source } => write!(
                formatter,
                "{} already registers acporter with a different command",
                source.display()
            ),
            Self::Disabled { source } => {
                write!(formatter, "{} disables acporter", source.display())
            }
            Self::Unrecognized { source, reason } => {
                write!(formatter, "cannot use {}: {reason}", source.display())
            }
            Self::Shadowed { source } => write!(
                formatter,
                "the effective acporter registration comes from {}",
                source.display()
            ),
            Self::MissingProfile { name, home } => write!(
                formatter,
                "profile {name} does not exist under {}/profiles; create it with dsh first",
                home.display()
            ),
            Self::HostUnavailable { program } => write!(formatter, "{program} is not on PATH"),
            Self::Bridge { command } => write!(
                formatter,
                "{command} stdio-bridge did not list the session tools"
            ),
            Self::Reader { program, detail } => write!(
                formatter,
                "{program} did not report a working acporter registration{}",
                detail_tail(detail)
            ),
            Self::Lock => write!(formatter, "another acporter setup is running"),
            Self::State { path, reason } => write!(formatter, "{}", state_text(path, reason)),
            Self::Backup { destination } => write!(
                formatter,
                "cannot verify a private backup of {}",
                destination.display()
            ),
            Self::Concurrent { destination } => write!(
                formatter,
                "{} changed during setup; the intervening edit was kept",
                destination.display()
            ),
            Self::RollbackKept {
                destination,
                backup,
            } => write!(
                formatter,
                "verification failed and {} changed after the update; previous bytes are in {}",
                destination.display(),
                backup.display()
            ),
            Self::Install {
                destination,
                reason,
            } => {
                write!(
                    formatter,
                    "cannot install {}: {reason}",
                    destination.display()
                )
            }
        }
    }
}

impl std::error::Error for SetupError {}

fn detail_tail(detail: impl std::fmt::Display) -> String {
    let detail = detail.to_string();
    if detail.is_empty() {
        String::new()
    } else {
        format!(" ({detail})")
    }
}

fn state_text(path: &Option<PathBuf>, reason: impl std::fmt::Display) -> String {
    match path {
        Some(path) => format!(
            "cannot use the state directory {}: {reason}",
            path.display()
        ),
        None => "cannot locate the state directory (XDG_STATE_HOME and HOME are unset or relative)"
            .to_owned(),
    }
}

/// The command and arguments a host must launch for this binary.
pub(super) struct Registration {
    pub(super) command: OsString,
    pub(super) args: Vec<OsString>,
}

/// The destination file as it exists, with the identity `install` and
/// `rollback` compare against.
#[derive(Clone)]
pub(super) struct Snapshot {
    /// The canonical path, kept beside the identity for diagnostics;
    /// callers pass the destination separately so this is never read.
    #[allow(dead_code)]
    pub(super) path: PathBuf,
    pub(super) bytes: Vec<u8>,
    pub(super) mode: u32,
    pub(super) dev: u64,
    pub(super) ino: u64,
}

/// The outcome of comparing a host file against the registration.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Classification {
    Add,
    Unchanged { source: PathBuf },
}

/// How one JSON or Codex entry compares against the registration launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Launch {
    Match,
    Mismatch,
    Unknown,
}

/// The destination shape one host registers in.
pub(super) trait Host {
    fn destination(&self) -> &Path;

    fn profile(&self) -> Option<&str>;

    /// The entry as it is reported in the JSON line on stdout.
    fn entry(&self, registration: &Registration) -> Value;

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError>;

    fn candidate(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Vec<u8>, SetupError>;

    fn readback(
        &self,
        registration: &Registration,
        expected_source: &Path,
    ) -> Result<String, SetupError>;
}

/// The entry shape markers every JSON host rejects with `Unknown`.
pub(super) const ENTRY_SHAPE: &str = "the acporter entry has an unknown shape";

/// The four tools the stdio-bridge must list.
pub(super) const TOOLS: [&str; 4] = ["acp_spawn", "acp_send", "acp_close", "acp_status"];

const NOTHING_CHANGED: &str = "; nothing was changed";
const RESTORED: &str = "; previous state restored";

pub(crate) fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let Some((name, flags)) = args.split_first() else {
        return Err((2, USAGE.to_owned()));
    };
    let Some(host_name) = name.to_str() else {
        return Err((2, USAGE.to_owned()));
    };
    let mut profile: Option<String> = None;
    let mut dry_run = false;
    let mut flags = flags.iter();
    while let Some(flag) = flags.next() {
        let Some(flag) = flag.to_str() else {
            return Err((2, USAGE.to_owned()));
        };
        match flag {
            "--profile" => {
                if profile.is_some() {
                    return Err((2, USAGE.to_owned()));
                }
                let value = flags.next().and_then(|value| value.to_str());
                match value.filter(|value| !value.is_empty()) {
                    Some(value) => profile = Some(value.to_owned()),
                    None => return Err((2, USAGE.to_owned())),
                }
            }
            "--dry-run" if dry_run => return Err((2, USAGE.to_owned())),
            "--dry-run" => dry_run = true,
            _ => return Err((2, USAGE.to_owned())),
        }
    }
    if profile
        .as_deref()
        .is_some_and(|name| !is_generic_profile(name))
    {
        return Err((2, USAGE.to_owned()));
    }
    match host_name {
        "pi" if profile.is_some() => return Err((2, USAGE.to_owned())),
        "omp" if profile.as_deref().is_some_and(|name| !is_omp_profile(name)) => {
            return Err((2, USAGE.to_owned()));
        }
        "dsh" if profile.is_none() => return Err((2, USAGE.to_owned())),
        "pi" | "codex" | "omp" | "dsh" => {}
        _ => return Err((2, USAGE.to_owned())),
    }
    let get = |name: &str| env::var_os(name);
    let host: Box<dyn Host> = match host_name {
        "pi" => Box::new(pi::host(get).map_err(|error| fail(host_name, error, NOTHING_CHANGED))?),
        "codex" => Box::new(
            codex::host(profile.as_deref(), get)
                .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?,
        ),
        "omp" => Box::new(
            omp::host(profile.as_deref(), get)
                .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?,
        ),
        _ => Box::new(
            dsh::host(profile.as_deref().expect("dsh requires a profile"), get)
                .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?,
        ),
    };
    let registration = match build_registration() {
        Ok(registration) => registration,
        Err(error) => return Err(fail(host_name, error, NOTHING_CHANGED)),
    };
    let destination = host.destination().to_path_buf();
    if dry_run {
        let previous =
            snapshot(&destination).map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
        let classification = host
            .classify(&previous, &registration)
            .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
        let action = match classification {
            Classification::Add => "add",
            Classification::Unchanged { .. } => "unchanged",
        };
        return print_report(
            host_name,
            host.as_ref(),
            &registration,
            action,
            Some(true),
            None,
        );
    }
    if host_name != "omp" && on_path(host_name, &get).is_none() {
        return Err(fail(
            host_name,
            SetupError::HostUnavailable {
                program: host_name.to_owned(),
            },
            NOTHING_CHANGED,
        ));
    }
    if let Err(error) = endpoint::socket_path(get) {
        return Err(fail(
            host_name,
            SetupError::State {
                path: None,
                reason: error.to_string(),
            },
            NOTHING_CHANGED,
        ));
    }
    let state = state_dir(&get).map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let _lock = lock_file(&state.join("setup.lock"))
        .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let previous =
        snapshot(&destination).map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let classification = host
        .classify(&previous, &registration)
        .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let expected_source = match &classification {
        Classification::Add => destination.clone(),
        Classification::Unchanged { source } => source.clone(),
    };
    if let Classification::Unchanged { .. } = classification {
        bridge_lists_tools(&registration)
            .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
        let evidence = host
            .readback(&registration, &expected_source)
            .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
        return print_report(
            host_name,
            host.as_ref(),
            &registration,
            "unchanged",
            None,
            Some(&evidence),
        );
    }
    bridge_lists_tools(&registration).map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let candidate = host
        .candidate(&previous, &registration)
        .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let backup = Backup::create(&state, &destination, &previous)
        .map_err(|error| fail(host_name, error, NOTHING_CHANGED))?;
    let installed = match install(&destination, &previous, &candidate, 0o600) {
        Ok(installed) => installed,
        Err(error) => {
            backup.remove();
            return Err(fail(host_name, error, NOTHING_CHANGED));
        }
    };
    match host.readback(&registration, &expected_source) {
        Ok(evidence) => {
            backup.remove();
            print_report(
                host_name,
                host.as_ref(),
                &registration,
                "added",
                None,
                Some(&evidence),
            )
        }
        Err(error) => match rollback(&destination, &previous, &installed, &backup) {
            Ok(()) => Err(fail(host_name, error, RESTORED)),
            Err(SetupError::Concurrent { .. }) => Err(fail(
                host_name,
                SetupError::RollbackKept {
                    destination,
                    backup: backup.path().to_path_buf(),
                },
                "",
            )),
            // A rollback that failed without an intervening edit keeps the
            // backup; no restored state is claimed.
            Err(other) => Err(fail(host_name, other, "")),
        },
    }
}

fn fail(host_name: &str, error: SetupError, suffix: &str) -> (i32, String) {
    (1, format!("setup {host_name}: {error}{suffix}"))
}

fn is_generic_profile(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// omp's own profile rule, `^[a-z0-9][a-z0-9._-]{0,63}$`; enforced here so
/// an uppercase `--profile` value is a usage error before any I/O.
fn is_omp_profile(name: &str) -> bool {
    let bytes = name.as_bytes();
    if !(1..=64).contains(&bytes.len()) {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes[1..].iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
    })
}

fn build_registration() -> Result<Registration, SetupError> {
    let refused = |reason: String| SetupError::Unrecognized {
        source: PathBuf::from("the running binary"),
        reason,
    };
    let exe =
        env::current_exe().map_err(|error| refused(format!("cannot be located ({error})")))?;
    let command =
        fs::canonicalize(&exe).map_err(|error| refused(format!("cannot be resolved ({error})")))?;
    let command = command
        .to_str()
        .ok_or_else(|| refused("is not valid UTF-8".into()))?;
    Ok(Registration {
        command: OsString::from(command),
        args: vec![OsString::from("stdio-bridge")],
    })
}

fn print_report(
    host_name: &str,
    host: &dyn Host,
    registration: &Registration,
    action: &str,
    dry_run: Option<bool>,
    evidence: Option<&str>,
) -> Result<(), (i32, String)> {
    let mut report = Map::new();
    report.insert("host".into(), json!(host_name));
    if let Some(profile) = host.profile() {
        report.insert("profile".into(), json!(profile));
    }
    report.insert(
        "destination".into(),
        json!(host.destination().to_string_lossy().into_owned()),
    );
    report.insert("action".into(), json!(action));
    report.insert("entry".into(), host.entry(registration));
    if let Some(true) = dry_run {
        report.insert("dryRun".into(), json!(true));
    }
    if let Some(evidence) = evidence {
        report.insert("evidence".into(), json!(evidence));
    }
    cli::print_result(&Value::Object(report).to_string())
}

/// Inspects the destination, or `None` when it does not exist; the stored
/// path is the canonical path of a regular file owned by this user.
pub(super) fn snapshot(destination: &Path) -> Result<Option<Snapshot>, SetupError> {
    let refused = |reason: String| SetupError::Unrecognized {
        source: destination.to_path_buf(),
        reason,
    };
    match fs::symlink_metadata(destination) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(refused(format!("cannot be inspected ({error})"))),
        Ok(_) => {
            let real = fs::canonicalize(destination)
                .map_err(|error| refused(format!("cannot be resolved ({error})")))?;
            let metadata = fs::metadata(&real)
                .map_err(|error| refused(format!("cannot be inspected ({error})")))?;
            if !metadata.is_file() {
                return Err(SetupError::Unrecognized {
                    source: real.clone(),
                    reason: "not a regular file".into(),
                });
            }
            let uid = endpoint::current_uid()
                .map_err(|error| refused(format!("cannot read the user identity ({error})")))?;
            if metadata.uid() != uid {
                return Err(SetupError::Unrecognized {
                    source: real.clone(),
                    reason: "owned by another user".into(),
                });
            }
            let bytes =
                fs::read(&real).map_err(|error| refused(format!("cannot be read ({error})")))?;
            Ok(Some(Snapshot {
                path: real,
                bytes,
                mode: metadata.permissions().mode() & 0o7777,
                dev: metadata.dev(),
                ino: metadata.ino(),
            }))
        }
    }
}

/// Reads a file, mapping absence to `None` and other errors to
/// `Unrecognized`.
fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, SetupError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(SetupError::Unrecognized {
            source: path.to_path_buf(),
            reason: format!("cannot be read ({error})"),
        }),
    }
}

/// Parses an MCP `mcp.json` file; an absent or blank file is an empty
/// table, and insertion order is kept.
fn parse_mcp_json(bytes: Option<&[u8]>, source: &Path) -> Result<Map<String, Value>, SetupError> {
    let empty = || -> Result<Map<String, Value>, SetupError> { Ok(Map::new()) };
    let Some(bytes) = bytes else {
        return empty();
    };
    if bytes.iter().all(|byte| byte.is_ascii_whitespace()) {
        return empty();
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: "not a JSON object".into(),
    })?;
    value
        .as_object()
        .cloned()
        .ok_or_else(|| SetupError::Unrecognized {
            source: source.to_path_buf(),
            reason: "not a JSON object".into(),
        })
}

/// Inserts `entry` as `mcpServers.acporter`, creating the table at the
/// end when absent.
fn insert_server(
    root: &mut Map<String, Value>,
    entry: Value,
    source: &Path,
) -> Result<(), SetupError> {
    match root.get("mcpServers") {
        Some(Value::Object(_)) => {}
        Some(_) => {
            return Err(SetupError::Unrecognized {
                source: source.to_path_buf(),
                reason: "mcpServers is not a JSON object".into(),
            });
        }
        None => {
            root.insert("mcpServers".into(), json!({}));
        }
    }
    let servers = root
        .get_mut("mcpServers")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| SetupError::Unrecognized {
            source: source.to_path_buf(),
            reason: "mcpServers is not a JSON object".into(),
        })?;
    servers.insert("acporter".into(), entry);
    Ok(())
}

/// Serializes `value` with `indent` and an optional trailing newline.
fn pretty(value: &Value, indent: &[u8], trailing_newline: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(indent);
    let mut serializer = serde_json::Serializer::with_formatter(&mut bytes, formatter);
    value
        .serialize(&mut serializer)
        .expect("serializing to memory cannot fail");
    if trailing_newline {
        bytes.push(b'\n');
    }
    bytes
}

/// The leading whitespace of the first indented line, two spaces by
/// default.
fn indent_of(text: &[u8]) -> Vec<u8> {
    for line in text.split(|byte| *byte == b'\n') {
        let end = line
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())
            .unwrap_or(line.len());
        if end > 0 {
            return line[..end].to_vec();
        }
    }
    b"  ".to_vec()
}

/// Confirms `after` extends the parsed `before` table by exactly `entry`
/// at `mcpServers.acporter` and changes no other key.
fn validate_json_extension(
    before: &Map<String, Value>,
    after: &Value,
    entry: &Value,
) -> Result<(), ()> {
    let after_root = after.as_object().ok_or(())?;
    for (key, value) in after_root {
        if key != "mcpServers" && before.get(key) != Some(value) {
            return Err(());
        }
    }
    for key in before.keys() {
        if key != "mcpServers" && !after_root.contains_key(key) {
            return Err(());
        }
    }
    let empty = Map::new();
    let before_servers = before
        .get("mcpServers")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let after_servers = after_root
        .get("mcpServers")
        .and_then(Value::as_object)
        .ok_or(())?;
    for (key, value) in after_servers {
        let expected = if key == "acporter" {
            Some(entry)
        } else {
            before_servers.get(key)
        };
        if expected != Some(value) {
            return Err(());
        }
    }
    for key in before_servers.keys() {
        if key != "acporter" && !after_servers.contains_key(key) {
            return Err(());
        }
    }
    Ok(())
}

/// Compares one JSON MCP entry against the registration launch; a `url`
/// entry is a conflicting transport, whatever else it holds.
fn launch_of(entry: &Value, registration: &Registration) -> Launch {
    let Some(fields) = entry.as_object() else {
        return Launch::Unknown;
    };
    if fields.contains_key("url") {
        return Launch::Mismatch;
    }
    let command = match fields.get("command") {
        Some(Value::String(command)) => command.as_str(),
        _ => return Launch::Unknown,
    };
    let args = match fields.get("args") {
        None => Vec::new(),
        Some(Value::Array(args)) => {
            let Some(strings) = args.iter().map(Value::as_str).collect::<Option<Vec<_>>>() else {
                return Launch::Unknown;
            };
            strings
        }
        Some(_) => return Launch::Unknown,
    };
    if command != registration.command.to_string_lossy() || args != ["stdio-bridge"] {
        return Launch::Mismatch;
    }
    Launch::Match
}

/// Whether `tools`, a list of names or `{name}` objects, holds `tool`.
fn has_tool(tools: Option<&Value>, tool: &str) -> bool {
    tools.is_some_and(|tools| {
        tools.as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item.as_str() == Some(tool)
                    || item.get("name").and_then(Value::as_str) == Some(tool)
            })
        })
    })
}

fn cannot_extend(source: &Path) -> SetupError {
    SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: "cannot extend this file".into(),
    }
}

fn not_absolute(variable: &str) -> SetupError {
    SetupError::Unrecognized {
        source: PathBuf::from(variable),
        reason: "must be absolute".into(),
    }
}

fn reader(program: &str, detail: String) -> SetupError {
    SetupError::Reader {
        program: program.to_owned(),
        detail,
    }
}

fn shadow(source: &str) -> SetupError {
    SetupError::Shadowed {
        source: PathBuf::from(source),
    }
}

/// The absolute home directory.
fn absolute_home(get: &impl Fn(&str) -> Option<OsString>) -> Result<PathBuf, SetupError> {
    let Some(home) = get("HOME") else {
        return Err(home_error());
    };
    let home = PathBuf::from(home);
    if !home.is_absolute() {
        return Err(home_error());
    }
    Ok(home)
}

fn home_error() -> SetupError {
    SetupError::Unrecognized {
        source: PathBuf::from("HOME"),
        reason: "HOME is unset or relative".into(),
    }
}

/// `$XDG_STATE_HOME/acporter/setup`, else
/// `$HOME/.local/state/acporter/setup`; missing components are created
/// private.
fn state_dir(get: &impl Fn(&str) -> Option<OsString>) -> Result<PathBuf, SetupError> {
    let base = match get("XDG_STATE_HOME") {
        Some(base) if Path::new(&base).is_absolute() => PathBuf::from(base),
        _ => match get("HOME") {
            Some(home) if Path::new(&home).is_absolute() => {
                PathBuf::from(home).join(".local").join("state")
            }
            _ => {
                return Err(SetupError::State {
                    path: None,
                    reason: String::new(),
                });
            }
        },
    };
    let dir = base.join("acporter").join("setup");
    ensure_private_dir(&dir, &|path, reason| SetupError::State {
        path: Some(path),
        reason,
    })?;
    Ok(dir)
}

/// Creates the missing tail of `path` as 0700 directories and refuses an
/// existing path that is not a directory owned by this user.
pub(super) fn ensure_private_dir(
    path: &Path,
    wrap: &impl Fn(PathBuf, String) -> SetupError,
) -> Result<(), SetupError> {
    if let Ok(metadata) = fs::metadata(path) {
        let uid = endpoint::current_uid().map_err(|error| {
            wrap(
                path.to_path_buf(),
                format!("cannot read the user identity ({error})"),
            )
        })?;
        if !metadata.is_dir() {
            return Err(wrap(path.to_path_buf(), "not a directory".into()));
        }
        if metadata.uid() != uid {
            return Err(wrap(path.to_path_buf(), "owned by another user".into()));
        }
        return Ok(());
    }
    if let Some(parent) = path.parent()
        && parent != path
    {
        ensure_private_dir(parent, wrap)?;
    }
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|error| wrap(path.to_path_buf(), error.to_string()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .map_err(|error| wrap(path.to_path_buf(), error.to_string()))?;
    Ok(())
}

/// The exclusive setup lock, held for the rest of the run.
pub(super) struct SetupLock {
    _file: std::fs::File,
}

pub(super) fn lock_file(path: &Path) -> Result<SetupLock, SetupError> {
    let refused = |reason: String| -> SetupError {
        SetupError::State {
            path: Some(path.to_path_buf()),
            reason,
        }
    };
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|error| refused(error.to_string()))?;
    let uid = endpoint::current_uid()
        .map_err(|error| refused(format!("cannot read the user identity ({error})")))?;
    let owner = file
        .metadata()
        .map_err(|error| refused(error.to_string()))?
        .uid();
    if owner != uid {
        return Err(refused("the lock file is owned by another user".into()));
    }
    match file.try_lock() {
        Ok(()) => Ok(SetupLock { _file: file }),
        Err(TryLockError::WouldBlock) => Err(SetupError::Lock),
        Err(TryLockError::Error(error)) => Err(refused(error.to_string())),
    }
}

/// The first absolute `PATH` entry holding an executable `program`.
fn on_path(program: &str, get: &impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let path = get("PATH")?;
    for entry in env::split_paths(&path) {
        if !entry.is_absolute() {
            continue;
        }
        let candidate = entry.join(program);
        if let Ok(metadata) = fs::metadata(&candidate)
            && metadata.is_file()
            && metadata.mode() & 0o111 != 0
        {
            return Some(candidate);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    pub fn test_registration() -> Registration {
        Registration {
            command: OsString::from("/bin/acporter"),
            args: vec![OsString::from("stdio-bridge")],
        }
    }

    fn env(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> + use<> {
        let map: HashMap<String, OsString> = entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), OsString::from(*value)))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn the_state_directory_prefers_an_absolute_xdg() {
        let home = tempfile::tempdir().unwrap();
        let xdg = tempfile::tempdir().unwrap();
        let get = env(&[
            ("HOME", home.path().to_str().unwrap()),
            ("XDG_STATE_HOME", xdg.path().to_str().unwrap()),
        ]);
        let state = state_dir(&get).unwrap();
        assert_eq!(state, xdg.path().join("acporter").join("setup"));
        assert_eq!(
            fs::metadata(&state).unwrap().permissions().mode() & 0o7777,
            0o700
        );
    }

    #[test]
    fn the_state_directory_falls_back_to_the_home() {
        let home = tempfile::tempdir().unwrap();
        let get = env(&[
            ("XDG_STATE_HOME", "state"),
            ("HOME", home.path().to_str().unwrap()),
        ]);
        let state = state_dir(&get).unwrap();
        assert_eq!(
            state,
            home.path()
                .join(".local")
                .join("state")
                .join("acporter")
                .join("setup")
        );
        assert_eq!(
            fs::metadata(&state).unwrap().permissions().mode() & 0o7777,
            0o700
        );
    }

    #[test]
    fn the_state_directory_is_refused_without_an_absolute_home() {
        assert_eq!(
            state_dir(&env(&[])),
            Err(SetupError::State {
                path: None,
                reason: String::new(),
            })
        );
        assert!(matches!(
            state_dir(&env(&[("XDG_STATE_HOME", "state"), ("HOME", "home")])),
            Err(SetupError::State { path: None, .. })
        ));
    }

    #[test]
    fn the_setup_lock_is_exclusive() {
        let state = tempfile::tempdir().unwrap();
        let first = lock_file(&state.path().join("setup.lock")).unwrap();
        assert!(matches!(
            lock_file(&state.path().join("setup.lock")),
            Err(SetupError::Lock)
        ));
        drop(first);
        assert!(lock_file(&state.path().join("setup.lock")).is_ok());
    }

    #[test]
    fn indentation_is_detected_from_the_first_indented_line() {
        assert_eq!(indent_of(b"{\n  \"a\": 1\n}"), b"  ");
        assert_eq!(indent_of(b"{\n    \"a\": 1\n}"), b"    ");
        assert_eq!(indent_of(b"{\n\t\"a\": 1\n}"), b"\t");
        assert_eq!(indent_of(b"{\"a\": 1}"), b"  ");
        assert_eq!(indent_of(b""), b"  ");
    }

    #[test]
    fn pretty_prints_the_requested_trailing_newline() {
        let value = json!({"a": 1});
        let with = pretty(&value, b"  ", true);
        assert_eq!(String::from_utf8(with).unwrap(), "{\n  \"a\": 1\n}\n");
        let without = pretty(&value, b"  ", false);
        assert_eq!(String::from_utf8(without).unwrap(), "{\n  \"a\": 1\n}");
    }

    #[test]
    fn inserting_keeps_the_table_order() {
        let text = "{\"$schema\":\"s\",\"mcpServers\":{\"zeta\":{\"command\":\"z\"},\
                    \"alpha\":{\"command\":\"a\"}},\"extra\":1}";
        let before = parse_mcp_json(Some(text.as_bytes()), Path::new("mcp.json")).unwrap();
        let mut root = before.clone();
        let entry = json!({"command": "/bin/acporter", "args": ["stdio-bridge"]});
        insert_server(&mut root, entry.clone(), Path::new("mcp.json")).unwrap();
        let keys: Vec<&str> = root.keys().map(String::as_str).collect();
        assert_eq!(keys, ["$schema", "mcpServers", "extra"]);
        let servers = root.get("mcpServers").unwrap().as_object().unwrap();
        let server_keys: Vec<&str> = servers.keys().map(String::as_str).collect();
        assert_eq!(server_keys, ["zeta", "alpha", "acporter"]);
        assert_eq!(servers.get("acporter"), Some(&entry));
        let candidate = pretty(&Value::Object(root.clone()), b"  ", true);
        let reparsed: Value = serde_json::from_slice(&candidate).unwrap();
        validate_json_extension(&before, &reparsed, &entry).unwrap();
    }

    #[test]
    fn extensions_are_refused_when_another_entry_changes() {
        let before = parse_mcp_json(
            Some(b"{\"mcpServers\": {\"zeta\": {\"command\": \"z\"}}}".as_slice()),
            Path::new("mcp.json"),
        )
        .unwrap();
        let after = json!({"mcpServers": {"zeta": {"command": "changed"}, "acporter": {}}});
        assert!(validate_json_extension(&before, &after, &json!({})).is_err());
        assert!(validate_json_extension(&Map::new(), &json!([]), &json!({})).is_err());
    }

    #[test]
    fn the_launch_table_rejects_unknown_shapes_and_other_launches() {
        let registration = test_registration();
        let command = registration.command.to_string_lossy().into_owned();
        assert_eq!(
            launch_of(
                &json!({"command": command, "args": ["stdio-bridge"]}),
                &registration
            ),
            Launch::Match
        );
        assert_eq!(
            launch_of(&json!({"command": command}), &registration),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(
                &json!({"command": "/bin/other", "args": ["stdio-bridge"]}),
                &registration
            ),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(
                &json!({"command": "acporter", "args": ["stdio-bridge"]}),
                &registration
            ),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(
                &json!({"command": command, "args": ["other"]}),
                &registration
            ),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(
                &json!({"command": command, "args": ["stdio-bridge"], "url": "http://x"}),
                &registration
            ),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(&json!({"url": "http://x"}), &registration),
            Launch::Mismatch
        );
        assert_eq!(
            launch_of(&json!({"command": 3}), &registration),
            Launch::Unknown
        );
        assert_eq!(
            launch_of(&json!("acporter"), &registration),
            Launch::Unknown
        );
        assert_eq!(
            launch_of(&json!({"command": command, "args": [1]}), &registration),
            Launch::Unknown
        );
    }

    #[test]
    fn tool_names_match_strings_and_named_objects() {
        let tools = json!(["acp_spawn", {"name": "acp_send"}]);
        for tool in TOOLS {
            assert_eq!(
                has_tool(Some(&tools), tool),
                tool == "acp_spawn" || tool == "acp_send"
            );
        }
        assert!(!has_tool(None, "acp_spawn"));
        assert!(!has_tool(Some(&json!({"acp_spawn": {}})), "acp_spawn"));
    }

    #[test]
    fn parse_refuses_non_objects_and_accepts_blank_files() {
        assert!(matches!(
            parse_mcp_json(Some(b"[]".as_slice()), Path::new("mcp.json")),
            Err(SetupError::Unrecognized { reason, .. }) if reason == "not a JSON object"
        ));
        assert_eq!(
            parse_mcp_json(Some(b"  \n".as_slice()), Path::new("mcp.json")).unwrap(),
            Map::new()
        );
        assert_eq!(
            parse_mcp_json(None, Path::new("mcp.json")).unwrap(),
            Map::new()
        );
    }

    #[test]
    fn omp_flag_profiles_reject_uppercase_names() {
        assert!(is_omp_profile("work"));
        assert!(is_omp_profile("0team.v2"));
        assert!(!is_omp_profile("Work"));
        assert!(!is_omp_profile("WORK"));
        assert!(!is_omp_profile("-team"));
        assert!(!is_omp_profile(""));
        assert!(!is_omp_profile(&"a".repeat(65)));
    }

    #[test]
    fn non_utf8_arguments_are_usage_errors() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
        assert_eq!(
            run(&[
                OsString::from("omp"),
                OsString::from(OsStr::from_bytes(b"--\xff"))
            ]),
            Err((2, USAGE.to_owned()))
        );
        assert_eq!(
            run(&[OsString::from(OsStr::from_bytes(b"\xff"))]),
            Err((2, USAGE.to_owned()))
        );
    }
}
