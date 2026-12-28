use std::{
    fs,
    io::{self, BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};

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
        "--env",
        "ACP_PEER_LITERAL",
        "--env",
        "ACP_PEER_BULK",
        "--",
    ]);
    command.arg(peer_path());
    test_environment(&mut command);
    command.env("ACP_PEER_TOKEN", "x");
    command.env("ACP_PEER_REPORT", &report);
    command.env("ACP_PEER_LITERAL", "gate-side");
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
        json!(["ACP_PEER_LITERAL", "ACP_PEER_REPORT", "ACP_PEER_TOKEN"])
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

#[test]
fn an_overlay_release_keeps_queued_bytes_for_the_source() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    command.stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // One write: the overlay release and the peer's first request. The
    // gate reads exactly the announced payload bytes and leaves the rest
    // of the stream for the source.
    let mut queued = release_with(&json!({"ACP_PEER_LITERAL": "queued literal"}));
    queued.extend_from_slice(
        br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"probe","version":"0"}}}"#,
    );
    queued.push(b'\n');
    stdin.write_all(&queued).unwrap();
    let stdout = child.stdout.take().unwrap();
    let (sent, answer) = mpsc::channel();
    let reader_handle = std::thread::spawn(move || {
        let mut reader = io::BufReader::new(stdout);
        let mut line = String::new();
        let read = reader.read_line(&mut line).unwrap_or(0);
        let _ = sent.send((read, line));
        reader
    });
    let (read, line) = answer
        .recv_timeout(Duration::from_secs(20))
        .expect("the gate did not answer the request queued behind the overlay");
    assert!(
        read > 0,
        "the source saw no request after the overlay release"
    );
    let response: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(response["id"], json!(1), "response: {line}");
    assert_eq!(
        response["result"]["protocolVersion"],
        json!(1),
        "response: {line}"
    );
    let mut reader = reader_handle.join().expect("the reader thread ends");
    let text = binding_turn_from_session(stdin, &mut reader, home.path());
    assert_eq!(
        text, "binding-probe: literal=queued literal token=x",
        "the overlay literal reached the worker alongside the queued bytes"
    );
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let report: Value = serde_json::from_str(&fs::read_to_string(&report).unwrap()).unwrap();
    assert_eq!(
        report["env_names"],
        json!(["ACP_PEER_LITERAL", "ACP_PEER_REPORT", "ACP_PEER_TOKEN"])
    );
}

/// The release wire bytes for one overlay: `go {len}` followed by exactly
/// `len` bytes of JSON.
fn release_with(overlay: &Value) -> Vec<u8> {
    let payload = serde_json::to_vec(overlay).unwrap();
    let mut bytes = format!("go {}\n", payload.len()).into_bytes();
    bytes.extend_from_slice(&payload);
    bytes
}

/// Waits until the peer has written its report, panicking at the deadline.
fn await_report(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "the peer did not write its report"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn reply_of(reader: &mut BufReader<ChildStdout>, id: u64, line: &mut String) -> Value {
    loop {
        line.clear();
        if reader.read_line(line).unwrap_or(0) == 0 {
            panic!("the peer closed its output before the reply to {id}");
        }
        let Ok(message) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if message.get("id") == Some(&json!(id)) {
            assert!(
                message.get("error").is_none(),
                "request {id} failed: {message}"
            );
            return message["result"].clone();
        }
    }
}

/// Drives `initialize`, `session/new` and one `binding` prompt through the
/// released child and returns the message text the peer produced. Takes
/// the release stdin so dropping it ends the peer after the turn.
fn binding_turn(mut stdin: ChildStdin, child: &mut Child, cwd: &Path) -> String {
    let mut reader = BufReader::new(child.stdout.take().expect("peer stdout"));
    let mut line = String::new();
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
               "params": {"protocolVersion": 1, "clientCapabilities": {}}})
    )
    .unwrap();
    stdin.flush().unwrap();
    let initialize = reply_of(&mut reader, 1, &mut line);
    assert_eq!(initialize["protocolVersion"], json!(1), "{initialize}");
    binding_turn_from_session(stdin, &mut reader, cwd)
}

/// Continues one binding turn after its initialize reply: `session/new`
/// and the `binding` prompt over an existing reader, so a test that
/// queued the initialize behind a release payload drives the rest itself.
fn binding_turn_from_session(
    mut stdin: ChildStdin,
    reader: &mut BufReader<ChildStdout>,
    cwd: &Path,
) -> String {
    let mut line = String::new();
    let mut send = |id: u64, method: &str, params: Value| {
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        writeln!(stdin, "{request}").unwrap();
        stdin.flush().unwrap();
    };
    send(2, "session/new", json!({"cwd": cwd, "mcpServers": []}));
    let created = reply_of(reader, 2, &mut line);
    let session_id = created["sessionId"].as_str().expect("sessionId");
    send(
        3,
        "session/prompt",
        json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "binding"}]}),
    );
    let mut text = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            panic!("the peer closed its output before the prompt reply");
        }
        let Ok(message) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if message.get("id") == Some(&json!(3)) {
            assert!(
                message.get("error").is_none(),
                "the binding prompt failed: {message}"
            );
            assert_eq!(message["result"]["stopReason"], json!("end_turn"));
            return text;
        }
        if message["method"] == "session/update"
            && message["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
        {
            text.push_str(
                message["params"]["update"]["content"]["text"]
                    .as_str()
                    .unwrap_or(""),
            );
        }
    }
}

/// A gate over `/usr/bin/env`: the release decides the whole child
/// environment and `env` prints it in the canonical order.
fn overlay_probe(home: &Path) -> Command {
    let mut command = gate(&[
        "gate",
        "--env",
        "ACP_PEER_TOKEN",
        "--env",
        "ACP_PEER_BULK",
        "--env",
        "ACP_PEER_REPORT",
        "--env",
        "ACP_PEER_LITERAL",
        "--",
    ]);
    command.arg("/usr/bin/env");
    test_environment(&mut command);
    command.env("ACP_PEER_TOKEN", "x");
    command.env("ACP_PEER_REPORT", home.join("gate-report.json"));
    command.env("ACP_PEER_LITERAL", "gate-side");
    command.env("UNAPPROVED_KEY", "leak");
    command.current_dir(home);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

#[test]
fn an_overlay_reaches_the_worker_and_wins_over_the_gate_env() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, gate_report) = report_gate(home.path());
    let overlay_report = home.path().join("overlay-report.json");
    let exotic = "has space, \"quotes\", $dollar, é";
    let bulk = "b".repeat(1024);
    let overlay = json!({
        "ACP_PEER_REPORT": overlay_report.to_string_lossy(),
        "ACP_PEER_LITERAL": exotic,
        "ACP_PEER_BULK": bulk,
    });
    command.stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&release_with(&overlay)).unwrap();
    await_report(&overlay_report);
    assert!(
        !gate_report.exists(),
        "the gate environment kept the report path"
    );
    let answer = binding_turn(stdin, &mut child, home.path());
    assert_eq!(
        answer,
        format!("binding-probe: literal={exotic} token=x"),
        "the peer did not receive the overlay literal"
    );
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let report: Value =
        serde_json::from_str(&fs::read_to_string(&overlay_report).unwrap()).unwrap();
    assert_eq!(
        report["env_names"],
        json!([
            "ACP_PEER_BULK",
            "ACP_PEER_LITERAL",
            "ACP_PEER_REPORT",
            "ACP_PEER_TOKEN"
        ]),
        "the worker environment names"
    );

    let mut command = overlay_probe(home.path());
    let mut child = command.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&release_with(&overlay))
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "gate exited with {:?}",
        output.status
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!(
            "ACP_PEER_BULK={bulk}\nACP_PEER_LITERAL={exotic}\nACP_PEER_REPORT={}\nACP_PEER_TOKEN=x\n",
            overlay_report.to_string_lossy(),
        ),
        "the exact child environment"
    );
}

#[test]
fn a_malformed_or_oversized_overlay_exits_with_the_fixed_text() {
    let mut truncated = release_with(&json!({"ACP_PEER_LITERAL": "value"}));
    truncated.truncate(truncated.len() - 3);
    let cases = vec![
        truncated,
        b"go 8{\"k\":\"v\"}".to_vec(),
        b"go{\"x\":1}".to_vec(),
        release_with(&json!(["x"])),
        release_with(&json!({"ACP_PEER_SECRET": "v"})),
        b"go 16385\n".to_vec(),
        b"go -1\n".to_vec(),
        b"go +8\n".to_vec(),
        b"go abc\n".to_vec(),
    ];
    for bytes in cases {
        let home = tempfile::tempdir().unwrap();
        let (mut command, report) = report_gate(home.path());
        command.stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        child.stdin.take().unwrap().write_all(&bytes).unwrap();
        let output = child.wait_with_output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(1),
            "gate answered {bytes:?} with {output:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("gate: unexpected release"),
            "{bytes:?}: {stderr}"
        );
        assert!(!report.exists(), "the source ran after {bytes:?}");
    }
}

#[test]
fn a_release_without_overlay_keeps_todays_behavior() {
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    command.stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"go\n").unwrap();
    await_report(&report);
    let answer = binding_turn(stdin, &mut child, home.path());
    assert_eq!(answer, "binding-probe: literal=gate-side token=x");
    let status = child.wait().unwrap();
    assert!(status.success(), "gate exited with {status}");
    let report: Value = serde_json::from_str(&fs::read_to_string(&report).unwrap()).unwrap();
    assert_eq!(
        report["env_names"],
        json!(["ACP_PEER_LITERAL", "ACP_PEER_REPORT", "ACP_PEER_TOKEN"])
    );
}

#[test]
fn values_with_a_multibyte_name_boundary() {
    let multibyte = format!("{}é", "A".repeat(62));
    assert_eq!(multibyte.len(), 64);

    // A multibyte name stays a legal launch variable but never an overlay
    // key: binding literals are ASCII identifiers of at most 64 bytes.
    let home = tempfile::tempdir().unwrap();
    let (mut command, report) = report_gate(home.path());
    command.stderr(Stdio::piped());
    let mut overlay = Map::new();
    overlay.insert(multibyte.clone(), json!("x"));
    let mut child = command.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&release_with(&Value::Object(overlay)))
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "gate accepted the overlay key: {output:?}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("gate: unexpected release"), "{stderr}");
    assert!(!report.exists(), "the source ran without a valid release");

    // A legacy launch name outside the identifier shape still reaches the
    // worker with the gate's own value.
    let home = tempfile::tempdir().unwrap();
    let mut command = gate(&[
        "gate",
        "--env",
        "APP.STATE",
        "--env",
        multibyte.as_str(),
        "--",
        "/usr/bin/env",
    ]);
    test_environment(&mut command);
    command.env("APP.STATE", "legacy value");
    command.env(multibyte.as_str(), "wide");
    command.current_dir(home.path());
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    child.stdin.take().unwrap().write_all(b"go\n").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "gate exited with {:?}",
        output.status
    );
    let printed = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        printed.lines().count(),
        2,
        "the child environment: {printed}"
    );
    assert!(
        printed.contains("APP.STATE=legacy value\n"),
        "the legacy launch name reached the worker: {printed}"
    );
    assert!(
        printed.contains(&format!("{multibyte}=wide\n")),
        "the 64-byte multibyte launch name reached the worker: {printed}"
    );

    let ascii = "N".repeat(64);
    let mut command = gate(&["gate", "--env", ascii.as_str(), "--"]);
    command.arg("/usr/bin/env");
    test_environment(&mut command);
    command.current_dir(home.path());
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut overlay = Map::new();
    overlay.insert(ascii.clone(), json!("via overlay"));
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&release_with(&Value::Object(overlay)))
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "gate exited with {:?}",
        output.status
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{ascii}=via overlay\n"),
        "the 64-byte name reached the worker"
    );
}

#[test]
fn gate_execs_preserving_pid_stdin_and_native_sigkill_status() {
    use std::os::unix::process::ExitStatusExt;

    // Worker inherits gate PID and receives bytes queued immediately after release.
    let mut cmd = gate(&["gate", "--", "/bin/sh", "-c", "echo $$; cat"]);
    test_environment(&mut cmd);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let gate_pid = child.id();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"go\nafter-release\n").unwrap();
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut lines = stdout.lines();
    assert_eq!(
        lines.next(),
        Some(gate_pid.to_string().as_str()),
        "worker must exec in place with the gate PID: {stdout}"
    );
    assert_eq!(lines.next(), Some("after-release"));

    // SIGKILL on the worker delivers native signal 9 instead of exit 137.
    let mut cmd = gate(&["gate", "--", "/bin/sleep", "30"]);
    test_environment(&mut cmd);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let pid = child.id();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"go\n").unwrap();
    // Wait briefly until exec replaces the gate process with sleep.
    let comm_path = format!("/proc/{pid}/comm");
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if fs::read_to_string(&comm_path)
            .map(|s| s.trim() == "sleep")
            .unwrap_or(false)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fs::read_to_string(&comm_path).unwrap_or_default().trim(),
        "sleep",
        "gate never exec'd into sleep"
    );
    // SAFETY: pid belongs to our spawned child and has not been waited on yet.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) }, 0);
    let status = child.wait().unwrap();
    assert_eq!(status.code(), None, "expected killed status, got {status}");
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}
