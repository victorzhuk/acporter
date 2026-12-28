//! The `acporter setup <HOST>` engine: the registration each host needs,
//! and `--verify`, which proves it through the host readback and the
//! bridge tool list. Setup writes no host file.

mod agy;
mod codex;
mod droid;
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
    io::{ErrorKind, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::{Map, Value, json};

use crate::{
    board::clean,
    cli,
    client::{CallError, Client},
    endpoint, help,
    ipc::Request,
};
use process::bridge_lists_tools;
pub(super) use process::{run_host, run_program};
pub(super) use update::{Backup, Installed, check_unchanged, install, rollback};

/// The registration write of one host failed or was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum SetupError {
    Conflict {
        name: &'static str,
        source: PathBuf,
    },
    FleetConflict {
        name: &'static str,
        source: PathBuf,
        fleet: String,
    },
    Disabled {
        name: &'static str,
        source: PathBuf,
    },
    Missing {
        name: &'static str,
        source: PathBuf,
    },
    Unrecognized {
        source: PathBuf,
        reason: String,
    },
    Shadowed {
        name: &'static str,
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
        probe: Probe,
    },
    Catalog {
        fleet: String,
        reason: String,
    },
    Reader {
        name: &'static str,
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
            Self::Conflict { name, source } => write!(
                formatter,
                "{} already registers {name} with a different command",
                source.display()
            ),
            Self::FleetConflict {
                name,
                source,
                fleet,
            } => write!(
                formatter,
                "{} already registers {name} with a different command (found --fleet {fleet}; pass --fleet {fleet} to verify)",
                source.display()
            ),
            Self::Disabled { name, source } => {
                write!(formatter, "{} disables {name}", source.display())
            }
            Self::Missing { name, source } => {
                write!(formatter, "{} does not register {name}", source.display())
            }
            Self::Unrecognized { source, reason } => {
                write!(formatter, "cannot use {}: {reason}", source.display())
            }
            Self::Shadowed { name, source } => write!(
                formatter,
                "the effective {name} registration comes from {}",
                source.display()
            ),
            Self::MissingProfile { name, home } => write!(
                formatter,
                "profile {name} does not exist under {}/profiles; create it with dsh first",
                home.display()
            ),
            Self::HostUnavailable { program } => write!(formatter, "{program} is not on PATH"),
            Self::Bridge { command, probe } => write!(
                formatter,
                "{command} {} did not list the {} tools",
                probe.subcommand(),
                probe.tools_word()
            ),
            Self::Catalog { fleet, reason } => {
                write!(formatter, "the daemon cannot list fleet {fleet}: {reason}")
            }
            Self::Reader {
                name,
                program,
                detail,
            } => write!(
                formatter,
                "{program} did not report a working {name} registration{}",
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

/// The server identity, command and arguments a host must launch for
/// this binary: the session bridge, or `--telemetry`'s read-only
/// telemetry bridge.
pub(super) struct Registration {
    pub(super) name: &'static str,
    pub(super) command: OsString,
    pub(super) args: Vec<OsString>,
}

impl Registration {
    /// The single bridge argument: `stdio-bridge` or `telemetry-bridge`.
    fn subcommand(&self) -> std::borrow::Cow<'_, str> {
        self.args[0].to_string_lossy()
    }

    /// The launch arguments, joined by single spaces: the exact text a
    /// native transport prints or reports for the registration.
    fn launch(&self) -> String {
        self.args
            .iter()
            .map(|arg| arg.to_string_lossy())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The launch arguments as shell words, quoted for a shell line.
    fn shell_launch(&self) -> String {
        self.args
            .iter()
            .map(|arg| shell_word(&arg.to_string_lossy()))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The selected fleet, `Some` only when the launch carries
    /// `--fleet <NAME>`.
    fn fleet(&self) -> Option<&str> {
        match self.args.as_slice() {
            [_subcommand, flag, name] if flag == "--fleet" => name.to_str(),
            _ => None,
        }
    }

    /// Whether `args` is exactly this registration's argument list.
    fn has_args<S: AsRef<str>>(&self, args: &[S]) -> bool {
        args.len() == self.args.len()
            && args
                .iter()
                .zip(&self.args)
                .all(|(arg, want)| arg.as_ref() == want.to_string_lossy().as_ref())
    }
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

/// What the effective host file holds for the registration.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Classification {
    Absent,
    Present { source: PathBuf },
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

    /// Step one of the instruction, from `1. Register` to its closing
    /// fence, without a trailing newline.
    fn register(&self, registration: &Registration) -> String;

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError>;

    fn readback(
        &self,
        registration: &Registration,
        expected_source: &Path,
    ) -> Result<String, SetupError>;
}

/// The entry shape diagnostic every JSON host rejects with `Unknown`.
pub(super) fn entry_shape(name: &str) -> String {
    format!("the {name} entry has an unknown shape")
}

/// The four tools the stdio-bridge must list.
pub(super) const TOOLS: [&str; 4] = ["acp_spawn", "acp_send", "acp_close", "acp_status"];

/// The three tools the telemetry-bridge must list exactly.
pub(super) const TELEMETRY_TOOLS: [&str; 3] = ["acp_telemetry", "acp_history", "acp_events"];

/// Which bridge `--verify` proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Probe {
    Session,
    Telemetry,
}

impl Probe {
    /// The probe for `registration`'s server identity.
    pub(super) fn of(registration: &Registration) -> Probe {
        if registration.name == "acporter-telemetry" {
            Probe::Telemetry
        } else {
            Probe::Session
        }
    }

    /// The tool names the probe requires.
    pub(super) fn tools(self) -> &'static [&'static str] {
        match self {
            Probe::Session => &TOOLS,
            Probe::Telemetry => &TELEMETRY_TOOLS,
        }
    }

    /// Whether the listed tools must equal `tools` exactly.
    fn exact(self) -> bool {
        matches!(self, Probe::Telemetry)
    }

    fn subcommand(self) -> &'static str {
        match self {
            Probe::Session => "stdio-bridge",
            Probe::Telemetry => "telemetry-bridge",
        }
    }

    fn tools_word(self) -> &'static str {
        match self {
            Probe::Session => "session",
            Probe::Telemetry => "telemetry",
        }
    }
}

pub(crate) fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let Some((name, flags)) = args.split_first() else {
        return Err((2, help::usage_error("setup")));
    };
    let Some(host_name) = name.to_str() else {
        return Err((2, help::usage_error("setup")));
    };
    let mut profile: Option<String> = None;
    let mut verify = false;
    let mut telemetry = false;
    let mut fleet: Option<String> = None;
    let exclusive = || -> (i32, String) {
        (
            2,
            format!(
                "setup accepts --telemetry or --fleet, not both. {}",
                help::usage("setup")
            ),
        )
    };
    let mut flags = flags.iter();
    while let Some(flag) = flags.next() {
        let Some(flag) = flag.to_str() else {
            return Err((2, help::usage_error("setup")));
        };
        match flag {
            "--profile" => {
                if profile.is_some() {
                    return Err((2, help::usage_error("setup")));
                }
                let value = flags.next().and_then(|value| value.to_str());
                match value.filter(|value| !value.is_empty()) {
                    Some(value) => profile = Some(value.to_owned()),
                    None => return Err((2, help::usage_error("setup"))),
                }
            }
            "--verify" if verify => return Err((2, help::usage_error("setup"))),
            "--verify" => verify = true,
            "--telemetry" if telemetry => return Err((2, help::usage_error("setup"))),
            "--telemetry" => {
                if fleet.is_some() {
                    return Err(exclusive());
                }
                telemetry = true;
            }
            "--fleet" => {
                if telemetry {
                    return Err(exclusive());
                }
                if fleet.is_some() {
                    return Err((2, help::usage_error("setup")));
                }
                let value = flags.next().and_then(|value| value.to_str());
                match value.filter(|value| session::registry::valid_fleet_name(value)) {
                    Some(value) => fleet = Some(value.to_owned()),
                    None => return Err((2, help::usage_error("setup"))),
                }
            }
            _ => return Err((2, help::usage_error("setup"))),
        }
    }
    if profile
        .as_deref()
        .is_some_and(|name| !is_generic_profile(name))
    {
        return Err((2, help::usage_error("setup")));
    }
    match host_name {
        "pi" if profile.is_some() => {
            return Err((
                2,
                format!("pi does not accept --profile. {}", help::usage("setup")),
            ));
        }
        "omp" if profile.as_deref().is_some_and(|name| !is_omp_profile(name)) => {
            return Err((2, help::usage_error("setup")));
        }
        "dsh" if profile.is_none() => {
            return Err((
                2,
                format!("dsh requires --profile <NAME>. {}", help::usage("setup")),
            ));
        }
        "agy" if profile.is_some() => {
            return Err((
                2,
                format!("agy does not accept --profile. {}", help::usage("setup")),
            ));
        }
        "droid" if profile.is_some() => {
            return Err((
                2,
                format!("droid does not accept --profile. {}", help::usage("setup")),
            ));
        }
        "pi" | "codex" | "omp" | "dsh" | "agy" | "droid" => {}
        _ => {
            return Err((
                2,
                format!(
                    "unsupported setup host '{}'. {}",
                    clean(host_name),
                    help::usage("setup")
                ),
            ));
        }
    }
    let context = if telemetry && verify {
        format!("{host_name}: acporter-telemetry")
    } else {
        host_name.to_owned()
    };
    let get = |name: &str| env::var_os(name);
    let host: Box<dyn Host> = match host_name {
        "pi" => Box::new(pi::host(get).map_err(|error| fail(&context, error))?),
        "codex" => {
            Box::new(codex::host(profile.as_deref(), get).map_err(|error| fail(&context, error))?)
        }
        "omp" => {
            Box::new(omp::host(profile.as_deref(), get).map_err(|error| fail(&context, error))?)
        }
        "agy" => Box::new(agy::host(get).map_err(|error| fail(&context, error))?),
        "droid" => {
            let cwd = env::current_dir().map_err(|error| {
                fail(
                    &context,
                    SetupError::Unrecognized {
                        source: PathBuf::from("the working directory"),
                        reason: format!("cannot be located ({error})"),
                    },
                )
            })?;
            Box::new(droid::host(&cwd, get).map_err(|error| fail(&context, error))?)
        }
        _ => Box::new(
            dsh::host(profile.as_deref().expect("dsh requires a profile"), get)
                .map_err(|error| fail(&context, error))?,
        ),
    };
    let registration =
        build_registration(telemetry, fleet.as_deref()).map_err(|error| fail(&context, error))?;
    let probe = Probe::of(&registration);
    if verify {
        verify_registration(host_name, &context, host.as_ref(), &registration, probe)
    } else {
        cli::print_result(
            instructions(host_name, host.as_ref(), &registration, probe).trim_end_matches('\n'),
        )
    }
}

fn fail(context: &str, error: SetupError) -> (i32, String) {
    (1, format!("setup {context}: {error}"))
}

/// The instruction for one host: what to register, where, and how to
/// prove it.
fn instructions(
    host_name: &str,
    host: &dyn Host,
    registration: &Registration,
    probe: Probe,
) -> String {
    let target = match host.profile() {
        Some(profile) if host_name == "dsh" => format!("dsh profile {profile}"),
        Some(profile) => format!("{host_name} profile {profile}"),
        None => host_name.to_owned(),
    };
    let profile_flag = host
        .profile()
        .map(|profile| format!(" --profile {profile}"))
        .unwrap_or_default();
    let mode_flag = match registration.fleet() {
        Some(fleet) => format!(" --fleet {fleet}"),
        None => match probe {
            Probe::Session => String::new(),
            Probe::Telemetry => " --telemetry".to_owned(),
        },
    };
    let read_only = match probe {
        Probe::Session => "",
        Probe::Telemetry => "read-only ",
    };
    format!(
        "Register {name} in {target} as a {read_only}stdio MCP server.\n\n{}\n\n2. Verify, in a shell:\n\n```sh\nacporter setup {host_name}{profile_flag}{mode_flag} --verify\n```\n\n{pass}",
        host.register(registration),
        name = registration.name,
        pass = pass(registration.name),
    )
}

fn pass(name: &str) -> String {
    format!(
        "Pass: exit 0 and one JSON line with \"status\":\"registered\".\n\
If it fails: read stderr, repair only the {name} entry, keep every other\n\
setting, print no secret, and verify again.\n"
    )
}

/// `--verify`: the effective file holds one enabled registration, the
/// bridge lists the tools, and the host sees the registration.
fn verify_registration(
    host_name: &str,
    context: &str,
    host: &dyn Host,
    registration: &Registration,
    probe: Probe,
) -> Result<(), (i32, String)> {
    let destination = host.destination().to_path_buf();
    let previous = snapshot(&destination).map_err(|error| fail(context, error))?;
    let source = match host
        .classify(&previous, registration)
        .map_err(|error| fail(context, error))?
    {
        Classification::Absent => {
            return Err(fail(
                context,
                SetupError::Missing {
                    name: registration.name,
                    source: destination.clone(),
                },
            ));
        }
        Classification::Present { source } => source,
    };
    let inherited = if source == destination {
        None
    } else {
        match snapshot(&source).map_err(|error| fail(context, error))? {
            Some(snapshot) => Some(snapshot),
            None => {
                return Err(fail(
                    context,
                    SetupError::Concurrent {
                        destination: source.clone(),
                    },
                ));
            }
        }
    };
    if host_name != "omp" && on_path(host_name, &|name: &str| env::var_os(name)).is_none() {
        return Err(fail(
            context,
            SetupError::HostUnavailable {
                program: host_name.to_owned(),
            },
        ));
    }
    if let Some(fleet) = registration.fleet() {
        list_fleet(fleet).map_err(|error| fail(context, error))?;
    }
    bridge_lists_tools(registration, probe).map_err(|error| fail(context, error))?;
    let evidence = host
        .readback(registration, &source)
        .map_err(|error| fail(context, error))?;
    if let Some(before) = &inherited {
        let after = snapshot(&source).map_err(|error| fail(context, error))?;
        let same_bytes = after
            .as_ref()
            .is_some_and(|after| after.bytes == before.bytes);
        if !same_bytes {
            return Err(fail(
                context,
                SetupError::Concurrent {
                    destination: source.clone(),
                },
            ));
        }
    }
    let profiled_codex = host_name == "codex" && host.profile().is_some();
    if probe == Probe::Telemetry
        || registration.fleet().is_some()
        || host_name == "droid"
        || inherited.is_some()
        || profiled_codex
    {
        // A native telemetry readback can take minutes, and a profiled
        // Codex entry can inherit its launch from the base file, so the
        // file proof is taken again before success: the destination bytes
        // and the effective source must still be the ones the
        // classification proved. A fleet registration loses its
        // restriction the moment the effective launch turns bare, so it
        // repeats the classification without the byte identity, because
        // the dsh readback rewrites the composed cordis.yml beside the
        // patch. Droid omits argv and runs outside the caller's project.
        // An inherited source repeats the classification so a profile
        // layer cannot replace or hide it during readback.
        let after = snapshot(&destination).map_err(|error| fail(context, error))?;
        if probe == Probe::Telemetry || profiled_codex {
            let same_bytes = match (&previous, &after) {
                (None, None) => true,
                (Some(previous), Some(after)) => previous.bytes == after.bytes,
                _ => false,
            };
            if !same_bytes {
                return Err(fail(context, SetupError::Concurrent { destination }));
            }
        }
        match host
            .classify(&after, registration)
            .map_err(|error| fail(context, error))?
        {
            Classification::Present { source: effective } if effective == source => {}
            Classification::Present { source: effective } => {
                return Err(fail(
                    context,
                    SetupError::Shadowed {
                        name: registration.name,
                        source: effective,
                    },
                ));
            }
            Classification::Absent => {
                return Err(fail(
                    context,
                    SetupError::Missing {
                        name: registration.name,
                        source: destination.clone(),
                    },
                ));
            }
        }
    }
    let mut report = Map::new();
    report.insert("host".into(), json!(host_name));
    if let Some(profile) = host.profile() {
        report.insert("profile".into(), json!(profile));
    }
    if let Some(fleet) = registration.fleet() {
        report.insert("fleet".into(), json!(fleet));
    }
    report.insert(
        "destination".into(),
        json!(destination.to_string_lossy().into_owned()),
    );
    report.insert("status".into(), json!("registered"));
    report.insert("evidence".into(), json!(evidence));
    cli::print_result(&Value::Object(report).to_string())
}

/// Proves the daemon serves the selected fleet: one catalog call before
/// the bridge probe, so an unknown fleet, a fleet-less daemon and an
/// offline daemon each report their actual error.
fn list_fleet(fleet: &str) -> Result<(), SetupError> {
    let refused = |reason: String| SetupError::Catalog {
        fleet: fleet.to_owned(),
        reason,
    };
    let socket = endpoint::socket_path(|name: &str| env::var_os(name))
        .map_err(|error| refused(error.to_string()))?;
    let client = Client::connect(&socket, Duration::from_secs(10))
        .map_err(|error| refused(error.to_string()))?;
    client
        .call(
            Request::Agents {
                fleet: Some(fleet.to_owned()),
            },
            Duration::from_secs(10),
        )
        .map_err(|error| {
            refused(match error {
                CallError::Fault { code, message } => format!("{code}: {message}"),
                error => error.to_string(),
            })
        })?;
    Ok(())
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

fn build_registration(telemetry: bool, fleet: Option<&str>) -> Result<Registration, SetupError> {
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
    let (name, subcommand) = if telemetry {
        ("acporter-telemetry", "telemetry-bridge")
    } else {
        ("acporter", "stdio-bridge")
    };
    let mut args = vec![OsString::from(subcommand)];
    if let Some(fleet) = fleet {
        args.push(OsString::from("--fleet"));
        args.push(OsString::from(fleet));
    }
    Ok(Registration {
        name,
        command: OsString::from(command),
        args,
    })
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
            let mut file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&real)
                .map_err(|error| refused(format!("cannot be read ({error})")))?;
            let metadata = file
                .metadata()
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
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|error| refused(format!("cannot be read ({error})")))?;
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
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(SetupError::Unrecognized {
                source: path.to_path_buf(),
                reason: format!("cannot be read ({error})"),
            });
        }
    };
    let metadata = file.metadata().map_err(|error| SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: format!("cannot be read ({error})"),
    })?;
    if !metadata.is_file() {
        return Err(SetupError::Unrecognized {
            source: path.to_path_buf(),
            reason: "not a regular file".into(),
        });
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| SetupError::Unrecognized {
            source: path.to_path_buf(),
            reason: format!("cannot be read ({error})"),
        })?;
    Ok(Some(bytes))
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
    if command != registration.command.to_string_lossy() || !registration.has_args(&args) {
        return Launch::Mismatch;
    }
    Launch::Match
}

/// Returns the registered fleet name when `entry` runs the same binary and
/// bridge subcommand with `--fleet <NAME>`, so a mismatch diagnostic can
/// hint which `--fleet` flag to pass.
fn detected_fleet(entry: &Value, registration: &Registration) -> Option<String> {
    let fields = entry.as_object()?;
    if fields.contains_key("url") {
        return None;
    }
    let command = fields.get("command").and_then(Value::as_str)?;
    if command != registration.command.to_string_lossy() {
        return None;
    }
    let args: Vec<&str> = fields
        .get("args")
        .and_then(Value::as_array)?
        .iter()
        .map(Value::as_str)
        .collect::<Option<Vec<_>>>()?;
    match args.as_slice() {
        [sub, "--fleet", name]
            if *sub == registration.subcommand() && session::registry::valid_fleet_name(name) =>
        {
            Some((*name).to_owned())
        }
        _ => None,
    }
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

fn not_absolute(variable: &str) -> SetupError {
    SetupError::Unrecognized {
        source: PathBuf::from(variable),
        reason: "must be absolute".into(),
    }
}

/// The POSIX single-quoted form of `word`, bare when every character is
/// plain.
pub(super) fn shell_word(word: &str) -> String {
    if !word.is_empty()
        && word.chars().all(|glyph| {
            glyph.is_ascii_alphanumeric()
                || matches!(
                    glyph,
                    '/' | '.' | '_' | '-' | ':' | '@' | '+' | '=' | '%' | ','
                )
        })
    {
        return word.to_owned();
    }
    format!("'{}'", word.replace('\'', "'\\''"))
}

fn reader(program: &str, detail: String) -> SetupError {
    SetupError::Reader {
        name: "acporter",
        program: program.to_owned(),
        detail,
    }
}

fn named_reader(name: &'static str, program: &str, detail: String) -> SetupError {
    SetupError::Reader {
        name,
        program: program.to_owned(),
        detail,
    }
}

fn shadow(name: &'static str, source: &str) -> SetupError {
    SetupError::Shadowed {
        name,
        source: PathBuf::from(source),
    }
}

/// Whether two paths resolve to the same regular file; a metadata failure
/// is never a match.
pub(super) fn same_regular_file(path: &Path, destination: &Path) -> bool {
    match (fs::metadata(path), fs::metadata(destination)) {
        (Ok(left), Ok(right)) => {
            left.is_file()
                && right.is_file()
                && left.dev() == right.dev()
                && left.ino() == right.ino()
        }
        _ => false,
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

/// Creates the missing tail of `path` as 0700 directories and requires an
/// existing `path` to be a private directory owned by this user: not a
/// symlink, and inaccessible to group and others.
pub(super) fn ensure_private_dir(
    path: &Path,
    wrap: &impl Fn(PathBuf, String) -> SetupError,
) -> Result<(), SetupError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            let uid = endpoint::current_uid().map_err(|error| {
                wrap(
                    path.to_path_buf(),
                    format!("cannot read the user identity ({error})"),
                )
            })?;
            if metadata.file_type().is_symlink() {
                return Err(wrap(path.to_path_buf(), "is a symlink".into()));
            }
            if !metadata.is_dir() {
                return Err(wrap(path.to_path_buf(), "not a directory".into()));
            }
            if metadata.uid() != uid {
                return Err(wrap(path.to_path_buf(), "owned by another user".into()));
            }
            if metadata.mode() & 0o077 != 0 {
                return Err(wrap(
                    path.to_path_buf(),
                    "grants access to group or others".into(),
                ));
            }
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if let Some(parent) = path.parent()
                && parent != path
            {
                ensure_owned_dir(parent, wrap)?;
            }
            create_private_dir(path, wrap)
        }
        Err(error) => Err(wrap(
            path.to_path_buf(),
            format!("cannot be inspected ({error})"),
        )),
    }
}

/// Creates the missing tail of `path` as 0700 directories. An existing
/// directory is accepted when this user owns it, including public install
/// destination parents and paths reached through a symlink.
pub(super) fn ensure_owned_dir(
    path: &Path,
    wrap: &impl Fn(PathBuf, String) -> SetupError,
) -> Result<(), SetupError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            let metadata = if metadata.file_type().is_symlink() {
                fs::metadata(path).map_err(|error| {
                    wrap(path.to_path_buf(), format!("cannot be inspected ({error})"))
                })?
            } else {
                metadata
            };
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
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if let Some(parent) = path.parent()
                && parent != path
            {
                ensure_owned_dir(parent, wrap)?;
            }
            create_private_dir(path, wrap)
        }
        Err(error) => Err(wrap(
            path.to_path_buf(),
            format!("cannot be inspected ({error})"),
        )),
    }
}

fn create_private_dir(
    path: &Path,
    wrap: &impl Fn(PathBuf, String) -> SetupError,
) -> Result<(), SetupError> {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|error| wrap(path.to_path_buf(), error.to_string()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .map_err(|error| wrap(path.to_path_buf(), error.to_string()))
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
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| {
            if error.raw_os_error() == Some(libc::ELOOP) {
                refused("the lock file is a symlink".into())
            } else {
                refused(error.to_string())
            }
        })?;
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
    use std::os::unix::fs::symlink;

    pub fn test_registration() -> Registration {
        Registration {
            name: "acporter",
            command: OsString::from("/bin/acporter"),
            args: vec![OsString::from("stdio-bridge")],
        }
    }

    pub fn test_telemetry_registration() -> Registration {
        Registration {
            name: "acporter-telemetry",
            command: OsString::from("/bin/acporter"),
            args: vec![OsString::from("telemetry-bridge")],
        }
    }

    pub fn test_fleet_registration() -> Registration {
        Registration {
            name: "acporter",
            command: OsString::from("/bin/acporter"),
            args: vec![
                OsString::from("stdio-bridge"),
                OsString::from("--fleet"),
                OsString::from("review"),
            ],
        }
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
    fn a_lock_symlink_is_refused() {
        let state = tempfile::tempdir().unwrap();
        let target = state.path().join("target");
        fs::write(&target, b"untouched").unwrap();
        let link = state.path().join("setup.lock");
        symlink(&target, &link).unwrap();
        assert!(matches!(lock_file(&link), Err(SetupError::State { .. })));
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    fn state_wrap(path: PathBuf, reason: String) -> SetupError {
        SetupError::State {
            path: Some(path),
            reason,
        }
    }

    #[test]
    fn a_new_private_directory_is_created_under_a_public_parent() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().join("parent");
        fs::create_dir(&parent).unwrap();
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        let private = parent.join("state").join("nested");
        ensure_private_dir(&private, &state_wrap).unwrap();
        assert_eq!(
            fs::metadata(&private).unwrap().permissions().mode() & 0o7777,
            0o700
        );
        assert_eq!(
            fs::metadata(parent.join("state"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
        assert_eq!(
            fs::metadata(&parent).unwrap().permissions().mode() & 0o7777,
            0o755
        );
    }

    #[test]
    fn a_loose_private_directory_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            ensure_private_dir(&private, &state_wrap),
            Err(SetupError::State { .. })
        ));
    }

    #[test]
    fn a_symlink_to_a_private_directory_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
        let link = root.path().join("link");
        symlink(&private, &link).unwrap();
        assert!(matches!(
            ensure_private_dir(&link, &state_wrap),
            Err(SetupError::State { .. })
        ));
    }

    #[test]
    fn an_owned_install_parent_may_be_public_or_a_symlink() {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        fs::create_dir(&bin).unwrap();
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
        ensure_owned_dir(&bin, &state_wrap).unwrap();
        let real = root.path().join("real");
        fs::create_dir(&real).unwrap();
        let link = root.path().join("link");
        symlink(&real, &link).unwrap();
        ensure_owned_dir(&link.join("missing"), &state_wrap).unwrap();
        assert_eq!(
            fs::metadata(real.join("missing"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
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

        let telemetry = test_telemetry_registration();
        assert_eq!(
            launch_of(
                &json!({"command": command, "args": ["telemetry-bridge"]}),
                &telemetry
            ),
            Launch::Match
        );
        assert_eq!(
            launch_of(
                &json!({"command": command, "args": ["stdio-bridge"]}),
                &telemetry
            ),
            Launch::Mismatch
        );
    }

    #[test]
    fn shell_words_quote_unsafe_command_and_argument_words() {
        assert_eq!(shell_word("/bin/acporter"), "/bin/acporter");
        assert_eq!(
            shell_word("/opt/my tools/acporter"),
            "'/opt/my tools/acporter'"
        );
        assert_eq!(shell_word("/opt/it's/here"), "'/opt/it'\\''s/here'");
        assert_eq!(shell_word("/opt/back\\slash"), "'/opt/back\\slash'");
        let registration = Registration {
            name: "acporter",
            command: OsString::from("/opt/my tools/ac\"porter\\bin"),
            args: vec![
                OsString::from("stdio-bridge"),
                OsString::from("two words"),
                OsString::from("a'b\\c"),
            ],
        };
        assert_eq!(
            registration.shell_launch(),
            "stdio-bridge 'two words' 'a'\\''b\\c'"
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
            Err((2, help::usage_error("setup")))
        );
        assert_eq!(
            run(&[OsString::from(OsStr::from_bytes(b"\xff"))]),
            Err((2, help::usage_error("setup")))
        );
    }
}
