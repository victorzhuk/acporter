use std::{
    fs,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

const GATE_USAGE: &str = "acporter: invalid arguments. Usage: acporter gate [--env NAME]... -- PROGRAM [ARG...]. See 'acporter gate --help'.\n";

fn peer_path() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_acporter")).with_file_name("acp_peer")
}

fn gate(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_acporter"));
    command.args(args);
    command
}

fn test_environment(command: &mut Command) {
    command.env("HOME", std::env::var_os("HOME").expect("HOME is not set"));
    command.env("PATH", std::env::var_os("PATH").expect("PATH is not set"));
    command.env(
        "LANG",
        std::env::var_os("LANG").unwrap_or_else(|| "C".into()),
    );
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        command.env("TMPDIR", tmpdir);
    }
}

fn report_gate(home: &Path) -> (Command, PathBuf) {
    let report = home.join("report.json");
    let mut command = gate(&[
        "gate",
        "--env",
        "ACP_PEER_REPORT",
        "--env",
        "ACP_PEER_TOKEN",
        "--",
    ]);
    command.arg(peer_path());
    test_environment(&mut command);
    command.env("ACP_PEER_TOKEN", "x");
    command.env("ACP_PEER_REPORT", &report);
    command.env("UNAPPROVED_KEY", "leak");
    command.current_dir(home);
    command.stdin(Stdio::piped());
    (command, report)
}

#[test]
fn gate_runs_the_source_with_only_listed_names() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"go\n").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !report.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(report.exists(), "the peer did not write its report");
    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let report: Value = serde_json::from_str(&fs::read_to_string(&report).unwrap()).unwrap();
    let peer = peer_path().to_str().unwrap().to_string();
    let cwd = home
        .path()
        .canonicalize()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(report["argv"], json!([peer]));
    assert_eq!(
        report["env_names"],
        json!(["ACP_PEER_REPORT", "ACP_PEER_TOKEN"])
    );
    assert_eq!(report["cwd"], cwd);
}

#[test]
fn gate_forwards_json_after_the_boundary_as_data() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    command.arg("--json");
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"go\n").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !report.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(report.exists(), "the peer did not write its report");
    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let report: Value = serde_json::from_str(&fs::read_to_string(&report).unwrap()).unwrap();
    let peer = peer_path().to_str().unwrap().to_string();
    assert_eq!(report["argv"], json!([peer, "--json"]));
}

#[test]
fn gate_exits_without_release_on_eof() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    let mut child = command.spawn().unwrap();
    drop(child.stdin.take());
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    assert!(!report.exists(), "the source ran without a release");
}

#[test]
fn gate_refuses_an_unexpected_release() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    command.stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"now\n").unwrap();
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(1), "gate exited with {output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("unexpected release"), "{stderr}");
    assert!(!report.exists(), "the source ran without a release");
}

#[test]
fn gate_requires_a_command() {
    for args in [vec!["gate"], vec!["gate", "--env"], vec!["gate", "name"]] {
        let mut command = gate(&args);
        test_environment(&mut command);
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(2),
            "gate {args:?} exited with {output:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            GATE_USAGE,
            "gate {args:?} stderr"
        );
        assert!(output.stdout.is_empty(), "gate {args:?} wrote stdout");
    }
}

#[test]
fn gate_help_prints_before_the_release() {
    for args in [vec!["gate", "-h"], vec!["gate", "--help"]] {
        let mut command = gate(&args);
        test_environment(&mut command);
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(0),
            "gate {args:?} exited with {output:?}"
        );
        assert!(output.stderr.is_empty(), "gate {args:?} wrote stderr");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.starts_with("Usage: acporter gate [--env NAME]... -- PROGRAM [ARG...]\n\n"),
            "gate {args:?}: {stdout}"
        );
        assert!(stdout.contains("Example:"), "{stdout}");
        assert!(stdout.ends_with('\n'), "{stdout}");
        assert!(!stdout.ends_with("\n\n"), "{stdout}");
    }
}

#[test]
fn gate_help_after_the_boundary_is_data() {
    let mut command = gate(&["gate", "--", "--help"]);
    test_environment(&mut command);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    child.stdin.take().unwrap().write_all(b"go\n").unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(1), "gate exited with {output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("cannot start --help"), "{stderr}");
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn release_keeps_queued_bytes_for_the_source() {
    let peer = peer_path();
    assert!(
        peer.exists(),
        "build the fixture first: cargo build --locked -p session --bin acp_peer -j 2"
    );
    let home = tempfile::tempdir().unwrap();
    let mut command = gate(&["gate", "--env", "ACP_PEER_TOKEN", "--"]);
    command.arg(&peer);
    test_environment(&mut command);
    command.env("ACP_PEER_TOKEN", "t");
    command.current_dir(home.path());
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut queued = b"go\n".to_vec();
    queued.extend_from_slice(
        br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"probe","version":"0"}}}"#,
    );
    queued.push(b'\n');
    stdin.write_all(&queued).unwrap();
    let stdout = child.stdout.take().unwrap();
    let (sent, answer) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = io::BufReader::new(stdout);
        let mut line = String::new();
        let read = reader.read_line(&mut line).unwrap_or(0);
        let _ = sent.send((read, line));
    });
    let (read, line) = answer
        .recv_timeout(Duration::from_secs(20))
        .expect("the gate did not produce an answer for the queued request");
    assert!(read > 0, "the source saw no request after the release");
    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let response: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(response["id"], json!(1), "response: {line}");
    assert_eq!(
        response["result"]["protocolVersion"],
        json!(1),
        "response: {line}"
    );
}
