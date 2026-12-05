//! CLI access scenarios: the four one-shot commands, unattended
//! permissions, terminal choices, and the answer budget. Every test needs a
//! user manager and runs `#[ignore]d`, serially, behind the disposable
//! manager wrapper.

mod support;

use std::fs;
use std::io::{BufRead as _, BufReader, ErrorKind, Read as _, Write as _};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

use support::{Daemon, private_dir, wait_until};

/// Manager-tier scenarios assert their prerequisites instead of skipping.
fn require_prerequisites() {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for tool in ["systemd-run", "script", "setsid"] {
        let found = std::env::split_paths(&path).any(|dir| dir.join(tool).is_file());
        assert!(found, "missing prerequisite: {tool} must be on PATH");
    }
}

/// Runs one acporter command in the workspace with no terminal attached.
fn cli(daemon: &Daemon, workspace: &Path, args: &[&str]) -> Output {
    let mut command = daemon.command(args);
    command.current_dir(workspace);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.output().expect("the acporter command runs")
}

fn result(output: &Output) -> Value {
    json_result(&String::from_utf8_lossy(&output.stdout))
}

/// Parses exactly one compact, newline-terminated JSON line; anything
/// else, including multi-line or pretty-printed output, fails.
fn json_result(stdout: &str) -> Value {
    let Some(line) = stdout.strip_suffix('\n') else {
        panic!("stdout {stdout:?} is not newline-terminated");
    };
    assert!(
        !line.contains('\n'),
        "stdout {stdout:?} is not one JSON line"
    );
    let value: Value = serde_json::from_str(line)
        .unwrap_or_else(|error| panic!("stdout {stdout:?} is not one JSON line: {error}"));
    assert_eq!(
        serde_json::to_string(&value).unwrap(),
        line,
        "stdout {stdout:?} is not compact JSON"
    );
    value
}

fn is_handle(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|handle| handle.len() == 64 && handle.chars().all(|c| c.is_ascii_hexdigit()))
}

/// The telemetry object a successful turn reply carries: the seven keys
/// in wire order, a measured turn length, one of the two usage sources,
/// and usage either an object or null.
fn turn_telemetry(reply: &Value) -> &Value {
    let telemetry = reply
        .get("turnTelemetry")
        .expect("the turn reply carries turnTelemetry");
    assert_eq!(
        telemetry
            .as_object()
            .expect("the turn telemetry object")
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "spawnMs",
            "firstUpdateMs",
            "turnMs",
            "cpuUsec",
            "memoryBytes",
            "usageSource",
            "usage"
        ],
        "the telemetry keys keep the wire order: {telemetry}"
    );
    assert!(
        telemetry["turnMs"].is_u64(),
        "the turn length is a number: {telemetry}"
    );
    assert!(
        matches!(
            telemetry["usageSource"].as_str(),
            Some("acp_context" | "none")
        ),
        "the usage source is one of the two names: {telemetry}"
    );
    assert!(
        telemetry["usage"].is_object() || telemetry["usage"].is_null(),
        "usage is an object or null: {telemetry}"
    );
    telemetry
}

fn state_dir(daemon: &Daemon) -> PathBuf {
    let dirs = daemon.state_dirs();
    assert_eq!(dirs.len(), 1, "expected one state directory: {dirs:?}");
    daemon.runtime.join("acporter").join(&dirs[0])
}

/// Copies the daemon environment and workspace onto a wrapper command
/// (`setsid`, `script`); the caller owns the wrapper's own arguments.
fn wrapped(mut command: Command, base: &Command) -> Command {
    command.current_dir(base.get_current_dir().expect("the workspace is set"));
    for (key, value) in base.get_envs() {
        if let Some(value) = value {
            command.env(key, value);
        }
    }
    command
}

#[ignore]
#[test]
fn cli_runs_the_four_operations() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let output = cli(&daemon, ws.path(), &["spawn", "peer", "notify"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");
    let spawned = result(&output);
    assert!(is_handle(&spawned["handle"]), "stdout: {spawned}");
    assert_eq!(
        spawned,
        json!({
            "answer": "hello world",
            "handle": spawned["handle"],
            "stopReason": "end_turn",
            "turnTelemetry": turn_telemetry(&spawned),
        }),
    );
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let output = cli(&daemon, ws.path(), &["status"]);
    let listed = result(&output);
    let sessions = listed["sessions"].as_array().expect("the sessions array");
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["source"], "peer");
    assert_eq!(sessions[0]["state"], "idle");

    let output = cli(&daemon, ws.path(), &["send", &handle, "reply hi"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let sent = result(&output);
    assert_eq!(
        sent,
        json!({
            "answer": "hi",
            "stopReason": "end_turn",
            "turnTelemetry": turn_telemetry(&sent),
        }),
    );

    let output = cli(&daemon, ws.path(), &["close", &handle]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output), json!({}));

    let output = cli(&daemon, ws.path(), &["status"]);
    let listed = result(&output);
    assert_eq!(
        listed["sessions"].as_array().map(Vec::len),
        Some(0),
        "{listed}"
    );

    let output = cli(&daemon, ws.path(), &["send", &handle, "echo"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: no session matches this handle in the workspace\n"
    );
}

#[ignore]
#[test]
fn cli_unattended_permission_grants_nothing() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let mut base = daemon.command(&["spawn", "peer", "permission"]);
    base.current_dir(ws.path());
    let mut command = wrapped(Command::new("setsid"), &base);
    command
        .arg("-w")
        .arg(base.get_program())
        .args(base.get_args());
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = command.output().expect("setsid runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output)["stopReason"], "end_turn");

    let state = state_dir(&daemon);
    assert_eq!(
        fs::read_to_string(state.join("permission.txt")).expect("permission.txt"),
        "selected:reject\n"
    );
    assert_eq!(
        fs::read_to_string(state.join("decisions.log")).expect("decisions.log"),
        "call_2 selected:reject\n"
    );
}

#[ignore]
#[test]
fn cli_terminal_choice_reaches_only_its_action() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let mut base = daemon.command(&["spawn", "peer", "permission"]);
    base.current_dir(ws.path());
    // `script` runs the CLI on a pty it owns, so /dev/tty answers the
    // permission prompt; -q -e keeps the output quiet and propagates the
    // exit code.
    let mut command = script(&base, script_line(&base));
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("script starts");

    let mut stdin = child.stdin.take().expect("script stdin");
    let mut stdout = child.stdout.take().expect("script stdout");
    let stderr = child.stderr.take().expect("script stderr");
    // The choice goes out only once the prompt is on the pty; the pipe
    // stays open until the child exits, so the pty never sees an early
    // EOF.
    let mut pty = String::new();
    loop {
        let mut chunk = [0u8; 4096];
        let read = stdout.read(&mut chunk).expect("the pty output is read");
        if read == 0 {
            break;
        }
        pty.push_str(&String::from_utf8_lossy(&chunk[..read]));
        if pty.contains("Choice (Enter cancels): ") {
            break;
        }
    }
    assert!(
        pty.contains("Choice (Enter cancels): "),
        "the prompt appears: {pty}"
    );
    stdin.write_all(b"2\n").expect("the choice is written");
    stdin.flush().expect("the choice is flushed");
    let status = child.wait().expect("script exits");
    drop(stdin);

    let mut rest = String::new();
    stdout
        .read_to_string(&mut rest)
        .expect("the pty output is read");
    pty.push_str(&rest);
    drop(stderr);
    assert_eq!(status.code(), Some(0), "pty: {pty}");
    assert!(pty.contains("Permission: Run tests (call_2)"), "pty: {pty}");
    let handle_line = pty
        .lines()
        .find(|line| line.starts_with("Handle: "))
        .unwrap_or_else(|| panic!("the pty output carries the spawn handle: {pty}"));
    let handle = handle_line
        .strip_prefix("Handle: ")
        .expect("the handle")
        .trim();
    assert!(
        handle.len() == 64 && handle.chars().all(|c| c.is_ascii_hexdigit()),
        "line: {handle_line}"
    );
    assert!(pty.contains("Stop: end_turn"), "pty: {pty}");

    let state = state_dir(&daemon);
    assert_eq!(
        fs::read_to_string(state.join("permission.txt")).expect("permission.txt"),
        "selected:reject\n"
    );
    assert_eq!(
        fs::read_to_string(state.join("decisions.log")).expect("decisions.log"),
        "call_2 selected:reject\n"
    );
}

#[ignore]
#[test]
fn cli_permission_menu_stays_on_the_terminal() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let stdout_path = ws.path().join("result.json");
    let mut base = daemon.command(&["spawn", "peer", "permission"]);
    base.current_dir(ws.path());
    // stdout lands in a file inside the script line, so the CLI sees a
    // redirected stdout: the menu goes to /dev/tty, the result to the
    // file as machine output.
    let line = format!(
        "{} >{}",
        script_line(&base),
        shell_quote(&stdout_path.display().to_string())
    );
    let mut command = script(&base, line);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("script starts");

    let mut stdin = child.stdin.take().expect("script stdin");
    let mut stdout = child.stdout.take().expect("script stdout");
    let stderr = child.stderr.take().expect("script stderr");
    let mut pty_out = String::new();
    loop {
        let mut chunk = [0u8; 4096];
        let read = stdout.read(&mut chunk).expect("the pty output is read");
        if read == 0 {
            break;
        }
        pty_out.push_str(&String::from_utf8_lossy(&chunk[..read]));
        if pty_out.contains("Choice (Enter cancels): ") {
            break;
        }
    }
    assert!(
        pty_out.contains("Permission: Run tests (call_2)"),
        "the menu appears on the terminal: {pty_out}"
    );
    assert!(
        pty_out.contains("Choice (Enter cancels): "),
        "the prompt appears on the terminal: {pty_out}"
    );
    stdin.write_all(b"2\n").expect("the choice is written");
    stdin.flush().expect("the choice is flushed");
    let status = child.wait().expect("script exits");
    drop(stdin);
    drop(stderr);
    assert_eq!(status.code(), Some(0), "pty: {pty_out}");

    let redirected = fs::read_to_string(&stdout_path).expect("the redirected result");
    let result = json_result(&redirected);
    assert!(is_handle(&result["handle"]), "result: {result}");
    assert_eq!(result["stopReason"], "end_turn");

    let state = state_dir(&daemon);
    assert_eq!(
        fs::read_to_string(state.join("permission.txt")).expect("permission.txt"),
        "selected:reject\n"
    );
    assert_eq!(
        fs::read_to_string(state.join("decisions.log")).expect("decisions.log"),
        "call_2 selected:reject\n"
    );
}

#[ignore]
#[test]
fn cli_reports_output_limit_and_progress_rules() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let output = cli(&daemon, ws.path(), &["spawn", "peer", "answer 1048576"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: the answer exceeds the output budget\n"
    );
    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "state dirs never emptied: {:?}",
        daemon.state_dirs()
    );

    let output = cli(&daemon, ws.path(), &["spawn", "peer", "flood 5"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");
}

/// One POSIX shell word: single-quoted, embedded quotes split apart.
fn shell_quote(word: &str) -> String {
    format!("'{}'", word.replace('\'', r"'\''"))
}

/// The `sh -c` line for `script`: the program and its operands, each
/// quoted so spaces and metacharacters stay one argument.
fn script_line(base: &Command) -> String {
    let mut line = shell_quote(&base.get_program().to_string_lossy());
    for arg in base.get_args() {
        line.push(' ');
        line.push_str(&shell_quote(&arg.to_string_lossy()));
    }
    line
}

/// `script -qec LINE /dev/null` carrying the workspace and daemon
/// environment: a pty whose shell runs `LINE`.
fn script(base: &Command, line: String) -> Command {
    let mut command = wrapped(Command::new("script"), base);
    command.arg("-qec").arg(line);
    command.arg("/dev/null");
    command.env("SHELL", "/bin/sh");
    command
}

/// Runs one command on a pty and returns its output with CRLF line
/// endings normalized.
fn pty(daemon: &Daemon, ws: &Path, args: &[&str]) -> String {
    let mut base = daemon.command(args);
    base.current_dir(ws);
    pty_command(&base)
}

/// Runs one prepared command on a pty and returns its output with CRLF
/// line endings normalized.
fn pty_command(base: &Command) -> String {
    let mut command = script(base, script_line(base));
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = command.output().expect("script runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n")
}

/// Splits one table row into its trimmed cells: columns separate on two
/// or more spaces, so a cell keeps single spaces inside itself.
fn table_cells(row: &str) -> Vec<&str> {
    row.split("  ")
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
        .collect()
}

/// Builds one acporter command whose daemon socket lives in `runtime`:
/// the client environment reduces to HOME, PATH, LANG, and the runtime
/// directory, the way the harness prepares daemon children.
fn legacy_command(runtime: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(PathBuf::from(env!("CARGO_BIN_EXE_acporter")));
    command.args(args);
    command.env_clear();
    command.env("HOME", std::env::var_os("HOME").expect("HOME is not set"));
    command.env("PATH", std::env::var_os("PATH").expect("PATH is not set"));
    command.env("LANG", "C");
    command.env("XDG_RUNTIME_DIR", runtime);
    command
}

/// Runs one acporter command against the legacy socket with no terminal
/// attached, so redirected stdout carries the machine output.
fn legacy_cli(runtime: &Path, ws: &Path, args: &[&str]) -> Output {
    let mut command = legacy_command(runtime, args);
    command.current_dir(ws);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.output().expect("the acporter command runs")
}

/// Answers one connection the way a daemon built before the additive
/// `model` status field: every hello is accepted and every other frame
/// is answered with the canned session entry under the request id,
/// until the client disconnects.
fn serve_legacy(stream: UnixStream, entry: &Value) {
    let mut writer = stream
        .try_clone()
        .expect("the legacy connection is duplicated");
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        let reply = if frame.get("op").and_then(Value::as_str) == Some("hello") {
            json!({"ok": {"revision": 1, "build": "legacy-shape"}})
        } else {
            json!({
                "id": frame.get("id").cloned().unwrap_or(json!(0)),
                "ok": {"sessions": [entry]},
            })
        };
        writeln!(writer, "{reply}").expect("the legacy reply is written");
        line.clear();
    }
}

/// A private runtime directory whose socket serves `entry` the way a
/// legacy daemon would, until `stop` flips. The caller stops the server
/// thread before the directory drops.
fn legacy_runtime(entry: Value) -> (tempfile::TempDir, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the legacy socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                // One thread per connection: a client that stays
                // connected must not block the stop check.
                Ok((stream, _)) => {
                    let entry = entry.clone();
                    thread::spawn(move || serve_legacy(stream, &entry));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (dir, stop, server)
}

#[ignore]
#[test]
fn cli_terminal_results_are_human() {
    require_prerequisites();
    let daemon = Daemon::start(&[], &[], &[]);
    let ws = private_dir();

    let pty_out = pty(&daemon, ws.path(), &["spawn", "peer", "notify"]);
    let handle_line = pty_out
        .lines()
        .find(|line| line.starts_with("Handle: "))
        .unwrap_or_else(|| panic!("the pty output carries the handle: {pty_out}"));
    let handle = handle_line.strip_prefix("Handle: ").expect("the handle");
    assert!(
        handle.len() == 64 && handle.chars().all(|c| c.is_ascii_hexdigit()),
        "line: {handle_line}"
    );
    assert!(pty_out.contains("Stop: end_turn"), "{pty_out}");
    assert!(pty_out.contains("\n\nhello world"), "{pty_out}");

    let pty_out = pty(&daemon, ws.path(), &["status"]);
    assert!(
        pty_out
            .lines()
            .any(|line| line == "SOURCE  STATE  AGENT  MODEL  MEMORY (B)  CPU (us)"),
        "{pty_out}"
    );
    let session_row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the pty output carries the session row: {pty_out}"));
    let cells: Vec<&str> = session_row.split_whitespace().collect();
    assert_eq!(cells[0], "peer");
    assert_eq!(cells[1], "idle");
    assert_eq!(cells[2], "-", "the agent cell");
    assert_eq!(cells[3], "-", "the model cell");
    let memory_cell = cells[4];
    let cpu_cell = cells[5];
    assert!(
        memory_cell.parse::<u64>().is_ok() || memory_cell == "-",
        "memory cell {memory_cell:?}"
    );
    assert!(
        cpu_cell.parse::<u64>().is_ok() || cpu_cell == "-",
        "cpu cell {cpu_cell:?}"
    );

    let pty_out = pty(&daemon, ws.path(), &["status", handle]);
    assert!(
        pty_out
            .lines()
            .any(|line| line == "SOURCE  STATE  AGENT  MODEL  MEMORY (B)  CPU (us)"),
        "{pty_out}"
    );
    let row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the single-session table shows the row: {pty_out}"));
    assert_eq!(row.split_whitespace().nth(1), Some("idle"), "{row}");

    let pty_out = pty(&daemon, ws.path(), &["send", handle, "reply hi"]);
    assert!(pty_out.contains("Stop: end_turn"), "{pty_out}");
    assert!(pty_out.contains("\n\nhi"), "{pty_out}");
    assert!(!pty_out.contains("Handle: "), "{pty_out}");

    let pty_out = pty(&daemon, ws.path(), &["--json", "status"]);
    let listed = json_result(&pty_out);
    assert_eq!(
        listed["sessions"].as_array().map(Vec::len),
        Some(1),
        "{listed}"
    );

    let pty_out = pty(&daemon, ws.path(), &["close", handle]);
    assert!(pty_out.contains("Session closed."), "{pty_out}");

    let pty_out = pty(&daemon, ws.path(), &["status"]);
    assert!(
        pty_out.contains("No sessions in this workspace."),
        "{pty_out}"
    );
}

#[ignore]
#[test]
fn cli_role_selection_reaches_the_worker_before_prompting() {
    require_prerequisites();
    let daemon = Daemon::start(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "z-architect,standard")],
        &[],
    );
    let ws = private_dir();

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--role", "z-architect", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    assert_eq!(
        spawned,
        json!({
            "answer": "hello worldconfig:role=z-architect;",
            "handle": spawned["handle"],
            "stopReason": "end_turn",
            "turnTelemetry": turn_telemetry(&spawned),
        }),
    );
    let prompts = fs::read_to_string(state_dir(&daemon).join("prompts.log"))
        .expect("the confirmed selection prompts");
    assert!(prompts.ends_with(" 1\n"), "prompts: {prompts}");

    let output = cli(&daemon, ws.path(), &["spawn", "peer", "notify"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output)["stopReason"], "end_turn");
}

#[ignore]
#[test]
fn cli_an_unconfirmed_role_is_refused_and_reclaims_the_worker() {
    require_prerequisites();
    let daemon = Daemon::start(
        &["ACP_PEER_ROLES", "ACP_PEER_UNCONFIRMED"],
        &[
            ("ACP_PEER_ROLES", "z-architect"),
            ("ACP_PEER_UNCONFIRMED", "1"),
        ],
        &[],
    );
    let ws = private_dir();

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--role", "z-architect", "peer", "notify"],
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("requested role was not confirmed"),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "stderr: {stderr}");
    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "state dirs never emptied: {:?}",
        daemon.state_dirs()
    );

    let output = cli(&daemon, ws.path(), &["spawn", "peer", "notify"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output)["stopReason"], "end_turn");
    let prompts = fs::read_to_string(state_dir(&daemon).join("prompts.log"))
        .expect("the ordinary spawn prompts");
    assert!(prompts.ends_with(" 1\n"), "prompts: {prompts}");
}

/// A daemon built before the additive `model` and `agent` status fields
/// omits both: the terminal renders `-` cells, redirected stdout and the
/// explicit JSON prefix pass the legacy shape through untouched, and no
/// handle field appears anywhere.
#[ignore]
#[test]
fn cli_status_keeps_legacy_shapes_without_model() {
    require_prerequisites();
    let legacy = json!({
        "source": "peer",
        "state": "idle",
        "memoryBytes": 4096,
        "cpuUsec": 1500,
    });
    let (runtime, stop, server) = legacy_runtime(legacy.clone());
    let ws = private_dir();

    let pty_out = {
        let mut base = legacy_command(runtime.path(), &["status"]);
        base.current_dir(ws.path());
        pty_command(&base)
    };
    assert!(
        pty_out
            .lines()
            .any(|line| line == "SOURCE  STATE  AGENT  MODEL  MEMORY (B)  CPU (us)"),
        "{pty_out}"
    );
    let session_row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the pty output carries the session row: {pty_out}"));
    assert_eq!(
        table_cells(session_row),
        ["peer", "idle", "-", "-", "4096", "1500"],
        "the legacy session renders the missing agent and model as -: {session_row}"
    );

    let output = legacy_cli(runtime.path(), ws.path(), &["status"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let listed = result(&output);
    assert_eq!(
        listed,
        json!({"sessions": [legacy]}),
        "the legacy reply passes through without a model field: {listed}"
    );
    let session = listed["sessions"][0].as_object().expect("the session");
    assert!(
        !session.contains_key("model"),
        "the legacy session omits model: {session:?}"
    );
    assert!(
        !session.contains_key("handle"),
        "the legacy session grows no handle field: {session:?}"
    );

    let pty_out = {
        let mut base = legacy_command(runtime.path(), &["--json", "status"]);
        base.current_dir(ws.path());
        pty_command(&base)
    };
    assert_eq!(
        json_result(&pty_out),
        json!({"sessions": [legacy]}),
        "the explicit JSON prefix keeps the legacy shape: {pty_out}"
    );

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the legacy server stops");
}

/// The approved multiword display label publishes under status on every
/// CLI surface; a confirmed unapproved path stays null and the name is
/// never disclosed. Filtered status carries no handle field.
#[ignore]
#[test]
fn cli_status_publishes_approved_and_hides_unapproved_models() {
    require_prerequisites();
    let approved = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "Gemini 3.8 Flash=gemini-3-8-flash")],
        &[],
    );
    let ws = private_dir();

    let output = cli(
        &approved,
        ws.path(),
        &["spawn", "--role", "Gemini 3.8 Flash", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    assert_eq!(
        spawned,
        json!({
            "answer": "hello worldconfig:model=gemini-3-8-flash;",
            "handle": spawned["handle"],
            "stopReason": "end_turn",
            "turnTelemetry": turn_telemetry(&spawned),
        }),
    );
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let output = cli(&approved, ws.path(), &["status"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let listed = result(&output);
    assert_eq!(
        listed["sessions"][0]["model"],
        json!("Gemini 3.8 Flash"),
        "{listed}"
    );
    assert!(
        listed["sessions"][0]
            .as_object()
            .expect("the session")
            .keys()
            .all(|key| key != "handle"),
        "status grows no handle field: {listed}"
    );

    let pty_out = pty(&approved, ws.path(), &["status"]);
    let session_row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the pty output carries the session row: {pty_out}"));
    let cells = table_cells(session_row);
    assert_eq!(cells.len(), 6, "the row keeps its columns: {session_row}");
    assert_eq!(
        cells[3], "Gemini 3.8 Flash",
        "the model cell: {session_row}"
    );

    let pty_out = pty(&approved, ws.path(), &["--json", "status"]);
    assert_eq!(
        json_result(&pty_out)["sessions"][0]["model"],
        json!("Gemini 3.8 Flash"),
        "{pty_out}"
    );

    let output = cli(&approved, ws.path(), &["status", &handle]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let listed = json_result(&stdout);
    assert_eq!(
        listed["sessions"].as_array().map(Vec::len),
        Some(1),
        "{listed}"
    );
    assert_eq!(listed["sessions"][0]["model"], json!("Gemini 3.8 Flash"));
    assert!(
        !stdout.contains(&handle),
        "the filtered status leaks the handle: {stdout}"
    );

    let unapproved = Daemon::start(
        &["ACP_PEER_META_MODELS"],
        &[("ACP_PEER_META_MODELS", "secret/model=secret/model")],
        &[],
    );
    let ws = private_dir();

    let output = cli(
        &unapproved,
        ws.path(),
        &["spawn", "--role", "secret/model", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output)["stopReason"], "end_turn");

    let output = cli(&unapproved, ws.path(), &["status"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let listed = json_result(&stdout);
    assert_eq!(
        listed["sessions"][0]["model"],
        Value::Null,
        "the unapproved path stays null: {listed}"
    );
    assert!(
        !stdout.contains("secret/model"),
        "the unapproved name is disclosed: {stdout}"
    );

    let pty_out = pty(&unapproved, ws.path(), &["status"]);
    let session_row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the pty output carries the session row: {pty_out}"));
    let cells = table_cells(session_row);
    assert_eq!(cells.len(), 6, "the row keeps its columns: {session_row}");
    assert_eq!(cells[3], "-", "the unapproved model cell: {session_row}");
    assert!(
        !pty_out.contains("secret/model"),
        "the terminal discloses the unapproved name: {pty_out}"
    );

    let pty_out = pty(&unapproved, ws.path(), &["--json", "status"]);
    let stdout = pty_out.clone();
    let listed = json_result(&pty_out);
    assert_eq!(listed["sessions"][0]["model"], Value::Null, "{listed}");
    assert!(
        !stdout.contains("secret/model"),
        "the explicit JSON discloses the unapproved name: {stdout}"
    );
}

/// One enabled agent bound to the peer fixture's role control, and one
/// read-only agent whose binding cannot qualify while the proven
/// read-only table stays empty.
const AGENT_TOML: &str = "
[[agent]]
name = \"probe\"
description = \"Probes bundles\"

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"

[[agent]]
name = \"frozen\"
description = \"Frozen probe\"
read_only = true

[[agent.bind]]
source = \"peer\"

[[agent.bind.set]]
id = \"role\"
name = \"plan\"
";

/// The agent fixture plus one fleet that keeps the enabled probe on
/// the peer source.
fn fleet_toml() -> String {
    format!(
        "{AGENT_TOML}\n\
         [fleets.review]\n\
         description = \"Review fleet\"\n\
         agents = [\"probe\"]\n\
         sources = [\"peer\"]\n"
    )
}

#[ignore]
#[test]
fn cli_agent_spawn_selects_a_binding_and_reports_identity() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        AGENT_TOML,
    );
    daemon.await_ready();
    let ws = private_dir();

    let output = cli(&daemon, ws.path(), &["spawn", "--agent", "probe", "notify"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    assert!(is_handle(&spawned["handle"]), "stdout: {spawned}");
    assert_eq!(
        spawned,
        json!({
            "answer": "hello worldconfig:role=plan;",
            "handle": spawned["handle"],
            "stopReason": "end_turn",
            "turnTelemetry": turn_telemetry(&spawned),
        }),
    );
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();

    let output = cli(&daemon, ws.path(), &["status"]);
    let listed = result(&output);
    let sessions = listed["sessions"].as_array().expect("the sessions array");
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["agent"], "probe", "{listed}");
    assert_eq!(sessions[0]["source"], "peer", "{listed}");

    let prompts = fs::read_to_string(state_dir(&daemon).join("prompts.log"))
        .expect("the confirmed bundle prompts");
    assert!(prompts.ends_with(" 1\n"), "prompts: {prompts}");

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--agent", "probe", "--source", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output)["stopReason"], "end_turn");

    let output = cli(&daemon, ws.path(), &["status"]);
    let listed = result(&output);
    let sessions = listed["sessions"].as_array().expect("the sessions array");
    assert_eq!(sessions.len(), 2, "{listed}");
    assert!(
        sessions
            .iter()
            .all(|session| session["agent"] == "probe" && session["source"] == "peer"),
        "{listed}"
    );

    let output = cli(&daemon, ws.path(), &["close", &handle]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(result(&output), json!({}));
}

#[ignore]
#[test]
fn cli_agent_pins_unknown_and_unavailable_results() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        AGENT_TOML,
    );
    daemon.await_ready();
    let ws = private_dir();

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--agent", "probe", "--source", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    let handle = spawned["handle"].as_str().expect("the handle").to_owned();
    let output = cli(&daemon, ws.path(), &["close", &handle]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    for (args, message) in [
        (
            vec!["spawn", "--agent", "probe", "--source", "dsh", "notify"],
            "the agent has no runnable binding",
        ),
        (
            vec!["spawn", "--agent", "ghost", "notify"],
            "no enabled agent matches this name",
        ),
        (
            vec!["spawn", "--agent", "frozen", "notify"],
            "the agent has no runnable binding",
        ),
        (
            vec!["spawn", "--agent", "frozen", "--source", "peer", "notify"],
            "the agent has no runnable binding",
        ),
    ] {
        let output = cli(&daemon, ws.path(), &args);
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("acporter: {message}\n"),
            "args {args:?}"
        );
    }

    assert!(
        wait_until(Duration::from_secs(5), || daemon.state_dirs().is_empty()),
        "the refused spawns reclaimed their workers: {:?}",
        daemon.state_dirs()
    );
}

#[ignore]
#[test]
fn cli_agents_prints_the_table_on_a_terminal() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), AGENT_TOML);
    daemon.await_ready();
    let ws = private_dir();

    let pty_out = pty(&daemon, ws.path(), &["agents"]);
    let lines: Vec<&str> = pty_out.lines().collect();
    assert_eq!(
        table_cells(lines[0]),
        ["AGENT", "STATE", "BINDINGS", "DESCRIPTION"],
        "{pty_out}"
    );
    let frozen = lines
        .iter()
        .copied()
        .find(|line| line.starts_with("frozen "))
        .unwrap_or_else(|| panic!("the table shows the frozen row: {pty_out}"));
    assert_eq!(
        frozen, "frozen  unavailable  peer      Frozen probe",
        "{pty_out}"
    );
    let probe = lines
        .iter()
        .copied()
        .find(|line| line.starts_with("probe "))
        .unwrap_or_else(|| panic!("the table shows the probe row: {pty_out}"));
    assert_eq!(
        probe, "probe   enabled      peer      Probes bundles",
        "{pty_out}"
    );
    assert!(
        pty_out
            .lines()
            .any(|line| line == "Sources: agy, droid, dsh, omp, peer"),
        "{pty_out}"
    );
}

#[ignore]
#[test]
fn cli_agents_prints_json_when_redirected_or_with_the_prefix() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), AGENT_TOML);
    daemon.await_ready();
    let ws = private_dir();

    let expected = json!({
        "agents": [
            {
                "name": "frozen",
                "description": "Frozen probe",
                "disabled": false,
                "readOnly": true,
                "eligible": false,
                "binds": [{"source": "peer", "set": [{"id": "role", "name": "plan"}]}],
            },
            {
                "name": "probe",
                "description": "Probes bundles",
                "disabled": false,
                "readOnly": false,
                "eligible": true,
                "binds": [{"source": "peer", "set": [{"id": "role", "name": "plan"}]}],
            },
        ],
        "sources": ["agy", "droid", "dsh", "omp", "peer"],
    });

    let output = cli(&daemon, ws.path(), &["agents"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        result(&output),
        expected,
        "redirected stdout is one JSON line"
    );

    let pty_out = pty(&daemon, ws.path(), &["--json", "agents"]);
    assert_eq!(
        json_result(&pty_out),
        expected,
        "the prefix forces machine output on a terminal: {pty_out}"
    );
}

/// A leading `--fleet` pair restricts the catalog on a terminal and
/// in the redirected and prefixed JSON reads.
#[ignore]
#[test]
fn cli_agents_select_a_fleet() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon =
        Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), &fleet_toml());
    daemon.await_ready();
    let ws = private_dir();

    let expected = json!({
        "agents": [
            {
                "name": "probe",
                "description": "Probes bundles",
                "disabled": false,
                "readOnly": false,
                "eligible": true,
                "binds": [{"source": "peer", "set": [{"id": "role", "name": "plan"}]}],
            },
        ],
        "sources": ["peer"],
    });

    let pty_out = pty(&daemon, ws.path(), &["agents", "--fleet", "review"]);
    let lines: Vec<&str> = pty_out.lines().collect();
    assert_eq!(
        table_cells(lines[0]),
        ["AGENT", "STATE", "BINDINGS", "DESCRIPTION"],
        "{pty_out}"
    );
    assert_eq!(lines.len(), 3, "the fleet table keeps one row: {pty_out}");
    assert!(
        !pty_out.contains("frozen"),
        "outside agents stay hidden: {pty_out}"
    );
    assert_eq!(
        table_cells(lines[1]),
        ["probe", "enabled", "peer", "Probes bundles"],
        "{pty_out}"
    );
    assert!(
        pty_out.lines().any(|line| line == "Sources: peer"),
        "{pty_out}"
    );

    let output = cli(&daemon, ws.path(), &["agents", "--fleet", "review"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        result(&output),
        expected,
        "redirected stdout is one JSON line"
    );

    let pty_out = pty(
        &daemon,
        ws.path(),
        &["--json", "agents", "--fleet", "review"],
    );
    assert_eq!(
        json_result(&pty_out),
        expected,
        "the prefix forces machine output on a terminal: {pty_out}"
    );
}

/// Leading `--fleet` pairs select the fleet for raw and agent spawns
/// on the real daemon.
#[ignore]
#[test]
fn cli_spawn_passes_a_leading_fleet() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(
        &["ACP_PEER_ROLES"],
        &[("ACP_PEER_ROLES", "plan")],
        &[],
        &[],
        Some(dir.path()),
        &fleet_toml(),
    );
    daemon.await_ready();
    let ws = private_dir();

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--fleet", "review", "peer", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    assert!(is_handle(&spawned["handle"]), "stdout: {spawned}");
    assert_eq!(spawned["answer"], json!("hello world"), "{spawned}");

    let output = cli(
        &daemon,
        ws.path(),
        &["spawn", "--fleet", "review", "--agent", "probe", "notify"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spawned = result(&output);
    assert!(is_handle(&spawned["handle"]), "stdout: {spawned}");
    assert_eq!(spawned["stopReason"], json!("end_turn"), "{spawned}");
}

/// Fleet commands against no daemon exit 1 once, printing nothing.
#[ignore]
#[test]
fn cli_fleet_commands_report_an_unavailable_daemon() {
    require_prerequisites();
    let runtime = private_dir();
    let ws = private_dir();

    for args in [
        vec!["agents", "--fleet", "review"],
        vec!["spawn", "--fleet", "review", "peer", "hi"],
    ] {
        let output = legacy_cli(runtime.path(), ws.path(), &args);
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.starts_with("acporter: cannot connect to the daemon: "),
            "args {args:?}: stderr: {stderr}"
        );
        assert_eq!(stderr.lines().count(), 1, "stderr: {stderr}");
    }
}

#[ignore]
#[test]
fn cli_agents_on_a_legacy_daemon_exits_one() {
    require_prerequisites();
    let legacy = json!({
        "source": "peer",
        "state": "idle",
        "memoryBytes": 4096,
        "cpuUsec": 1500,
    });
    let (runtime, stop, server) = legacy_runtime(legacy);
    let ws = private_dir();

    let output = legacy_cli(runtime.path(), ws.path(), &["agents"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("does not support the agent catalog"),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "stderr: {stderr}");

    stop.store(true, Ordering::Relaxed);
    server.join().expect("the legacy server stops");
}

/// No daemon answers in the isolated runtime directory: `agents` exits 1,
/// prints nothing, and names the connect failure once.
#[ignore]
#[test]
fn cli_agents_without_a_daemon_exits_one() {
    require_prerequisites();
    let runtime = private_dir();
    let ws = private_dir();

    let output = legacy_cli(runtime.path(), ws.path(), &["agents"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: cannot connect to the daemon: "),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "stderr: {stderr}");
}

#[ignore]
#[test]
fn cli_agent_prompts_keep_flag_looking_data() {
    require_prerequisites();
    let dir = private_dir();
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), AGENT_TOML);
    daemon.await_ready();
    let ws = private_dir();

    for args in [
        vec!["spawn", "--agent", "x", "--help"],
        vec!["--json", "spawn", "--agent", "x", "--help"],
    ] {
        let output = cli(&daemon, ws.path(), &args);
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(
            output.stdout.is_empty(),
            "args {args:?} printed the help page"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("no enabled agent matches this name"),
            "args {args:?}: stderr: {stderr}"
        );
    }
}
