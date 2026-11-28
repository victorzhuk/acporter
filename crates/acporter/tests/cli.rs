//! Command-line grammar and one-line error output of the acporter binary.

use std::process::{Command, Output};

const USAGE: &str = "usage: acporter daemon [--memory-max-mib <MiB>] [--permission-timeout-secs <S>] | acporter spawn <SOURCE> <PROMPT> | acporter send <HANDLE> <PROMPT> | acporter close <HANDLE> | acporter status [HANDLE] | acporter board [--all] | acporter stdio-bridge | acporter setup <HOST> [--profile <NAME>] [--verify] | acporter install <TAG> --unit <PATH> | acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(args)
        .env_clear()
        .output()
        .unwrap()
}

fn assert_usage(args: &[&str]) {
    let output = run(args);
    assert_eq!(
        output.status.code(),
        Some(2),
        "args {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("acporter: {USAGE}\n"),
        "args {args:?}"
    );
}

#[test]
fn daemon_argument_grammar() {
    for args in [
        vec!["daemon", "--memory-max-mib", "15"],
        vec!["daemon", "--memory-max-mib", "1048577"],
        vec!["daemon", "--memory-max-mib", "+16"],
        vec!["daemon", "--memory-max-mib", "16x"],
        vec!["daemon", "--memory-max-mib", "16", "--memory-max-mib", "32"],
        vec!["daemon", "--permission-timeout-secs", "0"],
        vec!["daemon", "--permission-timeout-secs", "3601"],
        vec!["daemon", "--permission-timeout-secs", "x"],
        vec![
            "daemon",
            "--permission-timeout-secs",
            "300",
            "--permission-timeout-secs",
            "900",
        ],
        vec![],
        vec!["bogus"],
    ] {
        assert_usage(&args);
    }

    let output = run(&["daemon", "--memory-max-mib", "16"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: XDG_RUNTIME_DIR is not set; a shared fallback is refused\n"
    );
}

#[test]
fn cli_argument_grammar() {
    for args in [
        vec!["spawn"],
        vec!["spawn", "peer"],
        vec!["spawn", "peer", "hi", "extra"],
        vec!["send"],
        vec!["send", "handle"],
        vec!["send", "handle", "hi", "extra"],
        vec!["close"],
        vec!["close", "handle", "extra"],
        vec!["status", "handle", "extra"],
        vec!["board", "--bogus"],
        vec!["board", "--all", "x"],
        vec!["board", "all"],
        vec!["stdio-bridge", "x"],
        vec!["mcp"],
        vec!["mcp", "x"],
        vec!["setup"],
        vec!["setup", "nope"],
        vec!["setup", "pi", "--profile", "x"],
        vec!["setup", "agy", "--profile", "x"],
        vec!["setup", "dsh"],
        vec!["setup", "omp", "--profile"],
        vec!["setup", "omp", "--profile", "a", "--profile", "b"],
        vec!["setup", "omp", "--verify", "--verify"],
        vec!["setup", "omp", "--dry-run"],
        vec!["setup", "omp", "--bogus"],
        vec!["setup", "omp", "--profile", "../x"],
        vec!["setup", "omp", "extra"],
        vec!["install"],
        vec!["install", "v0.1.0"],
        vec!["install", "0.1.0", "--unit", "x"],
        vec!["install", "v1.0", "--unit", "x"],
        vec!["install", "v1.0.0", "--unit"],
        vec!["install", "v1.0.0", "--unit", "x", "--unit", "y"],
        vec!["install", "v1.0.0", "--bogus", "x"],
        vec!["install", "v1.0.0-rc.1", "--unit", "x"],
    ] {
        assert_usage(&args);
    }
}

#[test]
fn board_needs_a_terminal() {
    let output = run(&["board"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: the board needs a terminal\n"
    );
}

#[test]
fn spawn_without_runtime_dir_is_one_line() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["spawn", "peer", "hi"])
        .env_clear()
        .env("XDG_RUNTIME_DIR", "/nonexistent")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: cannot connect to the daemon: "),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1);
}

#[test]
fn errors_are_one_stderr_line() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["daemon"])
        .env_clear()
        .env("XDG_RUNTIME_DIR", "/nonexistent/\n/runtime")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr,
        "acporter: /nonexistent/ /runtime: unsafe runtime directory: not a directory\n"
    );
    assert_eq!(stderr.lines().count(), 1);
}

#[test]
fn version_line() {
    let output = run(&["--version"]);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("acporter {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn install_preflight_fails_before_any_change() {
    let output = run(&[
        "install",
        "v0.1.0",
        "--unit",
        "/nonexistent/acporter.service",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: install: /nonexistent/acporter.service: "),
        "stderr: {stderr}"
    );
    assert!(
        stderr.ends_with("; nothing was replaced\n"),
        "stderr: {stderr}"
    );
    assert_eq!(stderr.lines().count(), 1);
}
