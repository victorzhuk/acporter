//! CLI access scenarios: the four one-shot commands, unattended
//! permissions, terminal choices, and the answer budget. Every test needs a
//! user manager and runs `#[ignore]d`, serially, behind the disposable
//! manager wrapper.

mod support;

use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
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
        json!({"answer": "hello world", "handle": spawned["handle"], "stopReason": "end_turn"}),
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
    assert_eq!(
        result(&output),
        json!({"answer": "hi", "stopReason": "end_turn"}),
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
    let mut command = script(&base, script_line(&base));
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
            .any(|line| line == "SOURCE  STATE  MODEL  MEMORY (B)  CPU (us)"),
        "{pty_out}"
    );
    let session_row = pty_out
        .lines()
        .find(|line| line.starts_with("peer "))
        .unwrap_or_else(|| panic!("the pty output carries the session row: {pty_out}"));
    let cells: Vec<&str> = session_row.split_whitespace().collect();
    assert_eq!(cells[0], "peer");
    assert_eq!(cells[1], "idle");
    assert_eq!(cells[2], "-", "the model cell");
    let memory_cell = cells[3];
    let cpu_cell = cells[4];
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
            .any(|line| line == "SOURCE  STATE  MODEL  MEMORY (B)  CPU (us)"),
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
        json!({"answer": "hello world", "handle": spawned["handle"], "stopReason": "end_turn"}),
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
