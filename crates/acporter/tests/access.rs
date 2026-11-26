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
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(stdout.trim())
        .unwrap_or_else(|error| panic!("stdout {stdout:?} is not one JSON line: {error}"))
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
    let program = base.get_program().to_owned();
    let mut command = wrapped(Command::new("script"), &base);
    // `script` runs the CLI on a pty it owns, so /dev/tty answers the
    // permission prompt; -q -e keeps the output quiet and propagates the
    // exit code.
    command.arg("-qec").arg(format!(
        "'{}' spawn peer permission",
        program.to_string_lossy()
    ));
    command.arg("/dev/null");
    command.env("SHELL", "/bin/sh");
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
        if pty.contains("Choice: ") {
            break;
        }
    }
    assert!(pty.contains("Choice: "), "the prompt appears: {pty}");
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
    assert!(
        pty.contains("Permission requested: Run tests (call_2)"),
        "pty: {pty}"
    );
    let line = pty
        .lines()
        .find(|line| {
            serde_json::from_str::<Value>(line)
                .is_ok_and(|value| value["stopReason"] == "end_turn" && is_handle(&value["handle"]))
        })
        .unwrap_or_else(|| panic!("the pty output carries the spawn result: {pty}"));
    let spawned: Value = serde_json::from_str(line).expect("the spawn result line is valid JSON");
    assert!(is_handle(&spawned["handle"]), "line: {line}");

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
