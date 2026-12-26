//! Child processes for `acporter setup`: bounded host commands, JSONL
//! conversations, and the stdio-bridge handshake.

use std::{
    env,
    ffi::OsStr,
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{Receiver, sync_channel},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::{Probe, Registration, SetupError, reader};

/// One finished host command: captured stdout and its exit status.
pub(crate) struct HostOutput {
    pub(crate) stdout: Vec<u8>,
    pub(crate) code: Option<i32>,
}

/// Stdout is captured up to this size; extra bytes are discarded.
const STDOUT_CAP: usize = 4 * 1024 * 1024;

/// One reply line may hold at most this many bytes.
const LINE_CAP: usize = 4 * 1024 * 1024;

/// At most this many unread reply lines are buffered; a chattier child
/// then blocks on its stdout pipe.
const QUEUE_CAP: usize = 64;

/// The protocol version the probe requests; the telemetry reply must
/// repeat it.
const PROTOCOL: &str = "2025-11-25";

const POLL: Duration = Duration::from_millis(20);

/// Resolves `program` on `PATH`.
fn resolve(program: &str) -> Result<PathBuf, SetupError> {
    super::on_path(program, &|name: &str| env::var_os(name)).ok_or_else(|| {
        SetupError::HostUnavailable {
            program: program.to_owned(),
        }
    })
}

/// Resolves `program` on `PATH` and runs it with `args`.
pub(crate) fn run_host(
    program: &str,
    args: &[&str],
    deadline: Duration,
) -> Result<HostOutput, SetupError> {
    let resolved = resolve(program)?;
    run_with(&resolved, deadline, |command| {
        command.args(args);
    })
}

/// The droid readback command: the host runs in the `C` locale from `/`,
/// so the calling directory cannot add a project registration. A resolved
/// override travels as its absolute path; `None` keeps the variable unset.
pub(crate) fn run_host_c_locale(
    program: &str,
    args: &[&str],
    factory_home: Option<&Path>,
    deadline: Duration,
) -> Result<HostOutput, SetupError> {
    let resolved = resolve(program)?;
    run_with(&resolved, deadline, |command| {
        command
            .args(args)
            .env("LC_ALL", "C")
            .env("LANG", "C")
            .current_dir("/");
        match factory_home {
            Some(home) => {
                command.env("FACTORY_HOME_OVERRIDE", home);
            }
            None => {
                command.env_remove("FACTORY_HOME_OVERRIDE");
            }
        }
    })
}

/// Runs `program` with `args`.
pub(crate) fn run_program(
    program: &Path,
    args: &[&str],
    deadline: Duration,
) -> Result<HostOutput, SetupError> {
    run_with(program, deadline, |command| {
        command.args(args);
    })
}

/// Captures up to 4 MiB of stdout until the command exits and closes its output.
fn run_with(
    program: &Path,
    deadline: Duration,
    configure: impl FnOnce(&mut Command),
) -> Result<HostOutput, SetupError> {
    let end = Instant::now() + deadline;
    let mut command = Command::new(program);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    configure(&mut command);
    let mut child = command.process_group(0).spawn().map_err(|error| {
        reader(
            &program.to_string_lossy(),
            format!("cannot be started ({error})"),
        )
    })?;
    let stdout = child.stdout.take().expect("stdout is piped");
    let (sender, receiver) = sync_channel(1);
    thread::spawn(move || {
        let mut stdout = stdout;
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            match stdout.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    if buffer.len() < STDOUT_CAP {
                        let keep = read.min(STDOUT_CAP - buffer.len());
                        buffer.extend_from_slice(&chunk[..keep]);
                    }
                }
            }
        }
        let _ = sender.send(buffer);
    });
    // Keep the leader unreaped while a descendant can still hold stdout open.
    if let Ok(stdout) = receiver.recv_timeout(end.saturating_duration_since(Instant::now())) {
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    return Ok(HostOutput {
                        stdout,
                        code: status.code(),
                    });
                }
                Ok(None) => {
                    let remaining = end.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    thread::sleep(POLL.min(remaining));
                }
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(reader(
                        &program.to_string_lossy(),
                        format!("cannot be waited ({error})"),
                    ));
                }
            }
        }
    }
    // SAFETY: this child started a private group, and its unreaped PID still
    // reserves that group ID even if the child has already exited.
    let _ = unsafe { libc::killpg(child.id() as libc::pid_t, libc::SIGKILL) };
    let _ = child.kill();
    let _ = child.wait();
    Err(reader(&program.to_string_lossy(), "timeout".into()))
}

/// One JSONL conversation with a spawned helper over piped stdio. The
/// child is stopped on every end, including a caller's early return.
pub(super) struct JsonlTalk {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    receiver: Receiver<Option<String>>,
}

impl JsonlTalk {
    /// Spawns `program` with `args`, piping its newline JSON replies
    /// through a bounded reader thread.
    pub(super) fn spawn<I, S>(program: impl AsRef<OsStr>, args: I) -> io::Result<JsonlTalk>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut child = Command::new(program.as_ref())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take().expect("stdin is piped");
        let stdout = child.stdout.take().expect("stdout is piped");
        let (sender, receiver) = sync_channel(QUEUE_CAP);
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match (&mut reader)
                    .take((LINE_CAP + 1) as u64)
                    .read_line(&mut line)
                {
                    Ok(0) | Err(_) => break,
                    Ok(_) if line.len() > LINE_CAP => break,
                    Ok(_) => {
                        if sender.send(Some(line.clone())).is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = sender.send(None);
        });
        Ok(JsonlTalk {
            child: Some(child),
            stdin: Some(stdin),
            receiver,
        })
    }

    /// Writes one JSON value as a line.
    pub(super) fn send(&mut self, value: &Value) -> io::Result<()> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "stdin is closed"));
        };
        writeln!(stdin, "{value}")?;
        stdin.flush()
    }

    /// The reply line with `id`, skipping unrelated lines; fails once
    /// `deadline` passes or the child closes its output.
    pub(super) fn reply(&mut self, id: i64, deadline: Instant) -> io::Result<Value> {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = self.receiver.recv_timeout(remaining).map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "the reply did not arrive in time")
            })?;
            let Some(line) = line else {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the child closed its output",
                ));
            };
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value.get("id").and_then(Value::as_i64) == Some(id) {
                return Ok(value);
            }
        }
    }

    /// Closes the child's stdin, waits until `deadline`, then kills it.
    pub(super) fn finish(mut self, deadline: Instant) {
        drop(self.stdin.take());
        if let Some(mut child) = self.child.take() {
            let _ = stop(
                &mut child,
                deadline.saturating_duration_since(Instant::now()),
            );
        }
    }
}

impl Drop for JsonlTalk {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Proves the registered command serves the bridge protocol and lists
/// the probe's tools, within a 10 second deadline. The telemetry probe
/// requires exactly its three tools, each named once and read-only, and
/// an initialize reply repeating the requested protocol under its own
/// server identity; the session probe requires all four names, tolerates
/// a superset, and accepts any initialize result.
pub(super) fn bridge_lists_tools(
    registration: &Registration,
    probe: Probe,
) -> Result<(), SetupError> {
    let failure = || SetupError::Bridge {
        command: registration.command.to_string_lossy().into_owned(),
        probe,
    };
    let started = Instant::now();
    let deadline = started + Duration::from_secs(10);
    let mut talk =
        JsonlTalk::spawn(&registration.command, &registration.args).map_err(|_| failure())?;
    let listed = (|| -> Result<(), SetupError> {
        talk.send(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": "acporter-setup", "version": crate::ipc::BUILD},
            },
        }))
        .map_err(|_| failure())?;
        let initialize = talk.reply(1, deadline).map_err(|_| failure())?;
        let result = initialize.get("result");
        // The telemetry probe must repeat the requested protocol and name
        // its own registration; the session probe only needs a result.
        let answered = match probe {
            Probe::Telemetry => {
                result
                    .and_then(|result| result.get("protocolVersion"))
                    .and_then(Value::as_str)
                    == Some(PROTOCOL)
                    && result
                        .and_then(|result| result.get("serverInfo"))
                        .and_then(|info| info.get("name"))
                        .and_then(Value::as_str)
                        == Some(registration.name)
            }
            Probe::Session => result.is_some(),
        };
        if !answered {
            return Err(failure());
        }
        talk.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .map_err(|_| failure())?;
        talk.send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {},
        }))
        .map_err(|_| failure())?;
        let reply = talk.reply(2, deadline).map_err(|_| failure())?;
        let tools = reply
            .get("result")
            .and_then(|result| result.get("tools"))
            .and_then(Value::as_array);
        let expected = probe.tools();
        let listed = tools.is_some_and(|tools| {
            if probe.exact() {
                exact_tools(tools, expected)
            } else {
                let names: Vec<&str> = tools
                    .iter()
                    .filter_map(|item| {
                        item.as_str()
                            .or_else(|| item.get("name").and_then(Value::as_str))
                    })
                    .collect();
                expected.iter().all(|tool| names.contains(tool))
            }
        });
        if listed { Ok(()) } else { Err(failure()) }
    })();
    talk.finish(deadline);
    listed
}

/// The telemetry list must hold exactly the required entries: each an
/// object naming one required tool once, with `readOnlyHint` set.
fn exact_tools(tools: &[Value], expected: &[&str]) -> bool {
    if tools.len() != expected.len() {
        return false;
    }
    let mut seen = Vec::with_capacity(expected.len());
    for item in tools {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            return false;
        };
        if !expected.contains(&name) || seen.contains(&name) {
            return false;
        }
        let read_only = item
            .get("annotations")
            .and_then(|annotations| annotations.get("readOnlyHint"))
            .and_then(Value::as_bool);
        if read_only != Some(true) {
            return false;
        }
        seen.push(name);
    }
    true
}

fn stop(child: &mut Child, grace: Duration) -> io::Result<()> {
    let started = Instant::now();
    while started.elapsed() < grace {
        if child.try_wait()?.is_some() {
            return child.wait().map(|_| ());
        }
        thread::sleep(POLL);
    }
    let _ = child.kill();
    child.wait().map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn native_timeout_reclaims_helpers_even_after_command_exit() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("helper.pid");
        let result = run_with(Path::new("/bin/sh"), Duration::from_secs(1), |command| {
            command
                .args(["-c", "sleep 5 & echo \"$!\" > \"$1\"", "host"])
                .arg(&pid_file);
        });
        let pid: u32 = fs::read_to_string(pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let status = format!("/proc/{pid}/status");
        let end = Instant::now() + Duration::from_secs(1);
        loop {
            match fs::read_to_string(&status) {
                Ok(contents) if contents.lines().any(|line| line.starts_with("State:\tZ")) => break,
                Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                Ok(_) => {}
                Err(error) => panic!("cannot read helper status: {error}"),
            }
            assert!(
                Instant::now() < end,
                "helper {pid} survived its command deadline"
            );
            thread::sleep(POLL);
        }
        assert!(matches!(result, Err(SetupError::Reader { detail, .. }) if detail == "timeout"));
    }

    #[test]
    fn an_oversized_unterminated_reply_is_rejected_with_the_pipe_still_open() {
        let script = format!("head -c {} /dev/zero; read hold", LINE_CAP + 1);
        let mut talk = JsonlTalk::spawn("sh", ["-c", &script]).unwrap();
        let error = talk
            .reply(1, Instant::now() + Duration::from_secs(3))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    /// A past deadline must not grant a fresh stop grace: the child is
    /// killed at once.
    #[test]
    fn finish_kills_immediately_past_the_deadline() {
        let talk = JsonlTalk::spawn("sleep", ["30"]).unwrap();
        let start = Instant::now();
        talk.finish(start);
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    /// A registration whose command is a script answering the MCP
    /// handshake with `tools`; the directory keeps the script alive.
    fn fake_bridge(
        name: &'static str,
        subcommand: &str,
        tools: &[&str],
    ) -> (Registration, tempfile::TempDir) {
        let names = tools
            .iter()
            .map(|tool| format!(r#"{{"name": "{tool}", "annotations": {{"readOnlyHint": true}}}}"#))
            .collect::<Vec<_>>()
            .join(", ");
        fake_bridge_entries(name, subcommand, &names)
    }

    /// A bridge whose `tools/list` reply carries `entries` verbatim and
    /// whose `initialize` reply names the requested protocol and itself.
    fn fake_bridge_entries(
        name: &'static str,
        subcommand: &str,
        entries: &str,
    ) -> (Registration, tempfile::TempDir) {
        fake_bridge_reply(name, subcommand, &handshake_reply(name), entries)
    }

    /// The `initialize` reply line of a conforming bridge for `name`.
    fn handshake_reply(name: &str) -> String {
        format!(
            r#"{{"jsonrpc": "2.0", "id": 1, "result": {{"protocolVersion": "{PROTOCOL}", "serverInfo": {{"name": "{name}"}}}}}}"#
        )
    }

    /// A bridge whose `initialize` reply line is `initialize` verbatim
    /// and whose `tools/list` reply carries `entries`.
    fn fake_bridge_reply(
        name: &'static str,
        subcommand: &str,
        initialize: &str,
        entries: &str,
    ) -> (Registration, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bridge");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\n\
                 IFS= read -r request || exit 1\n\
                 cat <<'EOF'\n{initialize}\nEOF\n\
                 IFS= read -r initialized || exit 1\n\
                 IFS= read -r request || exit 1\n\
                 cat <<'EOF'\n{{\"jsonrpc\": \"2.0\", \"id\": 2, \"result\": {{\"tools\": [{entries}]}}}}\nEOF\n"
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        (
            Registration {
                name,
                command: path.into_os_string(),
                args: vec![OsStr::new(subcommand).to_owned()],
            },
            dir,
        )
    }

    #[test]
    fn the_session_probe_tolerates_extra_tools_and_telemetry_does_not() {
        let (registration, _dir) = fake_bridge(
            "acporter",
            "stdio-bridge",
            &[
                "acp_spawn",
                "acp_send",
                "acp_close",
                "acp_status",
                "acp_extra",
            ],
        );
        assert!(bridge_lists_tools(&registration, Probe::Session).is_ok());

        let (registration, _dir) = fake_bridge(
            "acporter",
            "stdio-bridge",
            &["acp_spawn", "acp_send", "acp_close"],
        );
        assert_eq!(
            bridge_lists_tools(&registration, Probe::Session),
            Err(SetupError::Bridge {
                command: registration.command.to_string_lossy().into_owned(),
                probe: Probe::Session,
            })
        );

        let (registration, _dir) = fake_bridge(
            "acporter-telemetry",
            "telemetry-bridge",
            &["acp_telemetry", "acp_history", "acp_events"],
        );
        assert!(bridge_lists_tools(&registration, Probe::Telemetry).is_ok());

        for tools in [
            &["acp_telemetry", "acp_history", "acp_events", "acp_spawn"][..],
            &["acp_telemetry", "acp_events"][..],
        ] {
            let (registration, _dir) = fake_bridge("acporter-telemetry", "telemetry-bridge", tools);
            assert!(matches!(
                bridge_lists_tools(&registration, Probe::Telemetry),
                Err(SetupError::Bridge {
                    probe: Probe::Telemetry,
                    ..
                })
            ));
        }
    }

    #[test]
    fn the_telemetry_probe_rejects_duplicate_malformed_and_writable_entries() {
        let entry = |name: &str, hint: bool| {
            json!({"name": name, "annotations": {"readOnlyHint": hint}}).to_string()
        };
        let repeated = [
            entry("acp_telemetry", true),
            entry("acp_telemetry", true),
            entry("acp_history", true),
            entry("acp_events", true),
        ]
        .join(", ");
        let malformed = format!(
            r#""acp_telemetry", {}, {}"#,
            entry("acp_history", true),
            entry("acp_events", true)
        );
        let writable = [
            entry("acp_telemetry", false),
            entry("acp_history", true),
            entry("acp_events", true),
        ]
        .join(", ");
        for entries in [repeated, malformed, writable] {
            let (registration, _dir) =
                fake_bridge_entries("acporter-telemetry", "telemetry-bridge", &entries);
            assert!(matches!(
                bridge_lists_tools(&registration, Probe::Telemetry),
                Err(SetupError::Bridge {
                    probe: Probe::Telemetry,
                    ..
                })
            ));
        }
    }

    #[test]
    fn the_probe_requires_the_requested_protocol_and_server_identity() {
        let tools = r#"{"name": "acp_telemetry", "annotations": {"readOnlyHint": true}}, {"name": "acp_history", "annotations": {"readOnlyHint": true}}, {"name": "acp_events", "annotations": {"readOnlyHint": true}}"#;
        let reply = |protocol: &str, server: &str| {
            format!(
                r#"{{"jsonrpc": "2.0", "id": 1, "result": {{"protocolVersion": "{protocol}", "serverInfo": {{"name": "{server}"}}}}}}"#
            )
        };
        for initialize in [
            reply("2025-03-26", "acporter-telemetry"),
            reply("1", "acporter-telemetry"),
            reply("2025-11-25", "acporter"),
            reply("2025-11-25", "other-telemetry"),
            r#"{"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-11-25"}}"#
                .to_owned(),
            r#"{"jsonrpc": "2.0", "id": 1, "error": {"code": -32600, "message": "no"}}"#.to_owned(),
        ] {
            let (registration, _dir) =
                fake_bridge_reply("acporter-telemetry", "telemetry-bridge", &initialize, tools);
            assert!(
                matches!(
                    bridge_lists_tools(&registration, Probe::Telemetry),
                    Err(SetupError::Bridge {
                        probe: Probe::Telemetry,
                        ..
                    })
                ),
                "{initialize}"
            );
        }
        let (registration, _dir) = fake_bridge_reply(
            "acporter-telemetry",
            "telemetry-bridge",
            &handshake_reply("acporter-telemetry"),
            tools,
        );
        assert!(bridge_lists_tools(&registration, Probe::Telemetry).is_ok());

        // The session probe keeps its earlier check: an empty result is
        // an answer, any protocol or identity is tolerated, and a reply
        // without a result is not.
        let session_tools = r#"{"name": "acp_spawn", "annotations": {"readOnlyHint": true}}, {"name": "acp_send", "annotations": {"readOnlyHint": true}}, {"name": "acp_close", "annotations": {"readOnlyHint": true}}, {"name": "acp_status", "annotations": {"readOnlyHint": true}}"#;
        for (initialize, ok) in [
            (
                r#"{"jsonrpc": "2.0", "id": 1, "result": {}}"#.to_owned(),
                true,
            ),
            (reply("2025-03-26", "acporter"), true),
            (
                r#"{"jsonrpc": "2.0", "id": 1, "error": {"code": -32600, "message": "no"}}"#
                    .to_owned(),
                false,
            ),
        ] {
            let (registration, _dir) =
                fake_bridge_reply("acporter", "stdio-bridge", &initialize, session_tools);
            assert_eq!(
                bridge_lists_tools(&registration, Probe::Session).is_ok(),
                ok,
                "{initialize}"
            );
        }
    }
}
