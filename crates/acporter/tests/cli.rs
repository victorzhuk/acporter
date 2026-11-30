//! Command-line grammar, help pages and one-line diagnostics of the
//! acporter binary.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;
use std::process::{Command, Output};

const DAEMON: &str = "acporter daemon [--memory-max-mib <MiB>] [--permission-timeout-secs <S>]";
const SPAWN: &str = "acporter spawn [--role ROLE] <SOURCE> <PROMPT> | acporter spawn --agent <NAME> [--source <SOURCE>] <PROMPT>";
const AGENTS: &str = "acporter agents";
const SEND: &str = "acporter send <HANDLE> <PROMPT>";
const CLOSE: &str = "acporter close <HANDLE>";
const STATUS: &str = "acporter status [HANDLE]";
const BOARD: &str = "acporter board [--all]";
const SWARM: &str = "acporter swarm [--watch | --roster-only] [--db <PATH>] <ID>...";
const SWARM_SETUP: &str = "acporter swarm-setup --conversation <ID> [--app-data-dir <PATH>]";
const BRIDGE: &str = "acporter stdio-bridge";
const SETUP: &str = "acporter setup <HOST> [--profile <NAME>] [--verify]";
const INSTALL: &str = "acporter install <TAG> --unit <PATH>";
const GATE: &str = "acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(args)
        .env_clear()
        .output()
        .unwrap()
}

fn usage_line(synopsis: &str, command: &str) -> String {
    format!("acporter: invalid arguments. Usage: {synopsis}. See 'acporter {command} --help'.\n")
}

/// Exit 2, the one diagnostic line on stderr, and nothing on stdout.
fn assert_usage(args: &[&str], expected: &str) {
    let output = run(args);
    assert_eq!(
        output.status.code(),
        Some(2),
        "args {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        expected,
        "args {args:?}"
    );
    assert!(output.stdout.is_empty(), "args {args:?} wrote stdout");
}

#[test]
fn missing_command_points_at_help() {
    assert_usage(&[], "acporter: missing command. Run 'acporter --help'.\n");
}

#[test]
fn unknown_commands_point_at_help() {
    for (args, name) in [
        (vec!["bogus"], "bogus"),
        (vec!["mcp"], "mcp"),
        (vec!["mcp", "x"], "mcp"),
        (vec!["--version", "x"], "--version"),
    ] {
        assert_usage(
            &args,
            &format!("acporter: unknown command '{name}'. Run 'acporter --help'.\n"),
        );
    }
}

#[test]
fn invalid_command_names_stay_generic() {
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg(OsString::from(OsStr::from_bytes(b"\xff")))
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: invalid command name. Run 'acporter --help'.\n"
    );
    assert!(output.stdout.is_empty());
}

#[test]
fn unknown_command_names_escape_control_characters() {
    assert_usage(
        &["\u{7}bell"],
        "acporter: unknown command '\u{FFFD}bell'. Run 'acporter --help'.\n",
    );
}

#[test]
fn command_grammar_errors_name_their_syntax() {
    for (args, synopsis, command) in [
        (vec!["daemon", "--memory-max-mib", "15"], DAEMON, "daemon"),
        (
            vec!["daemon", "--memory-max-mib", "1048577"],
            DAEMON,
            "daemon",
        ),
        (vec!["daemon", "--memory-max-mib", "+16"], DAEMON, "daemon"),
        (vec!["daemon", "--memory-max-mib", "16x"], DAEMON, "daemon"),
        (
            vec!["daemon", "--memory-max-mib", "16", "--memory-max-mib", "32"],
            DAEMON,
            "daemon",
        ),
        (
            vec!["daemon", "--permission-timeout-secs", "0"],
            DAEMON,
            "daemon",
        ),
        (
            vec!["daemon", "--permission-timeout-secs", "3601"],
            DAEMON,
            "daemon",
        ),
        (
            vec!["daemon", "--permission-timeout-secs", "x"],
            DAEMON,
            "daemon",
        ),
        (
            vec![
                "daemon",
                "--permission-timeout-secs",
                "300",
                "--permission-timeout-secs",
                "900",
            ],
            DAEMON,
            "daemon",
        ),
        (vec!["spawn"], SPAWN, "spawn"),
        (vec!["spawn", "peer"], SPAWN, "spawn"),
        (vec!["spawn", "peer", "hi", "extra"], SPAWN, "spawn"),
        (vec!["spawn", "--role"], SPAWN, "spawn"),
        (
            vec!["spawn", "--agent", "a", "--agent", "b", "p"],
            SPAWN,
            "spawn",
        ),
        (
            vec!["spawn", "--agent", "a", "--role", "r", "p"],
            SPAWN,
            "spawn",
        ),
        (vec!["spawn", "--source", "s", "p"], SPAWN, "spawn"),
        (vec!["spawn", "--agent", "", "p"], SPAWN, "spawn"),
        (
            vec!["spawn", "--source", "", "--agent", "a", "p"],
            SPAWN,
            "spawn",
        ),
        (
            vec!["spawn", "--role", "", "--agent", "a", "p"],
            SPAWN,
            "spawn",
        ),
        (vec!["spawn", "--agent", "a"], SPAWN, "spawn"),
        (vec!["spawn", "--agent", "a", "p", "q"], SPAWN, "spawn"),
        (vec!["spawn", "", "p"], SPAWN, "spawn"),
        (vec!["agents", "extra"], AGENTS, "agents"),
        (vec!["send"], SEND, "send"),
        (vec!["send", "handle"], SEND, "send"),
        (vec!["send", "handle", "hi", "extra"], SEND, "send"),
        (vec!["close"], CLOSE, "close"),
        (vec!["close", "handle", "extra"], CLOSE, "close"),
        (vec!["status", "handle", "extra"], STATUS, "status"),
        (vec!["board", "--bogus"], BOARD, "board"),
        (vec!["board", "--all", "x"], BOARD, "board"),
        (vec!["board", "all"], BOARD, "board"),
        (vec!["swarm"], SWARM, "swarm"),
        (vec!["swarm", "--json"], SWARM, "swarm"),
        (vec!["swarm", "--bogus"], SWARM, "swarm"),
        (vec!["swarm", "--watch", "a", "b"], SWARM, "swarm"),
        (
            vec!["swarm", "--watch", "--roster-only", "x"],
            SWARM,
            "swarm",
        ),
        (vec!["swarm", "--db"], SWARM, "swarm"),
        (vec!["swarm-setup"], SWARM_SETUP, "swarm-setup"),
        (
            vec!["swarm-setup", "--conversation"],
            SWARM_SETUP,
            "swarm-setup",
        ),
        (
            vec!["swarm-setup", "--conversation", "a", "--conversation", "b"],
            SWARM_SETUP,
            "swarm-setup",
        ),
        (
            vec!["swarm-setup", "--bogus", "x"],
            SWARM_SETUP,
            "swarm-setup",
        ),
        (vec!["stdio-bridge", "x"], BRIDGE, "stdio-bridge"),
        (vec!["setup"], SETUP, "setup"),
        (vec!["setup", "omp", "--profile"], SETUP, "setup"),
        (
            vec!["setup", "omp", "--profile", "a", "--profile", "b"],
            SETUP,
            "setup",
        ),
        (vec!["setup", "omp", "--verify", "--verify"], SETUP, "setup"),
        (vec!["setup", "omp", "--dry-run"], SETUP, "setup"),
        (vec!["setup", "omp", "--bogus"], SETUP, "setup"),
        (vec!["setup", "omp", "--profile", "../x"], SETUP, "setup"),
        (vec!["setup", "omp", "extra"], SETUP, "setup"),
        (vec!["install"], INSTALL, "install"),
        (vec!["install", "v0.1.0"], INSTALL, "install"),
        (vec!["install", "0.1.0", "--unit", "x"], INSTALL, "install"),
        (vec!["install", "v1.0", "--unit", "x"], INSTALL, "install"),
        (vec!["install", "v1.0.0", "--unit"], INSTALL, "install"),
        (
            vec!["install", "v1.0.0", "--unit", "x", "--unit", "y"],
            INSTALL,
            "install",
        ),
        (
            vec!["install", "v1.0.0", "--bogus", "x"],
            INSTALL,
            "install",
        ),
        (
            vec!["install", "v1.0.0-rc.1", "--unit", "x"],
            INSTALL,
            "install",
        ),
    ] {
        assert_usage(&args, &usage_line(synopsis, command));
    }
}

#[test]
fn setup_mistakes_get_specific_reasons() {
    let suffix = format!("Usage: {SETUP}. See 'acporter setup --help'.\n");
    for (args, reason) in [
        (vec!["setup", "nope"], "unsupported setup host 'nope'"),
        (
            vec!["setup", "pi", "--profile", "x"],
            "pi does not accept --profile",
        ),
        (
            vec!["setup", "agy", "--profile", "x"],
            "agy does not accept --profile",
        ),
        (vec!["setup", "dsh"], "dsh requires --profile <NAME>"),
        (
            vec!["setup", "droid", "--profile", "x"],
            "droid does not accept --profile",
        ),
    ] {
        assert_usage(&args, &format!("acporter: {reason}. {suffix}"));
    }
}

#[test]
fn setup_help_names_droid() {
    let output = run(&["help", "setup"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("droid"), "{stdout}");
    assert!(stdout.contains("\n  acporter setup droid\n"), "{stdout}");
}

#[test]
fn root_help_is_the_only_stdout_of_the_entry_points() {
    for args in [
        vec!["--help"],
        vec!["-h"],
        vec!["help"],
        vec!["help", "-h"],
        vec!["help", "--help"],
    ] {
        let output = run(&args);
        assert_eq!(output.status.code(), Some(0), "args {args:?}");
        assert!(output.stderr.is_empty(), "args {args:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.starts_with("acporter "), "args {args:?}: {stdout}");
        assert!(
            stdout.contains("Usage: acporter [--json] COMMAND [ARGS]"),
            "args {args:?}: {stdout}"
        );
        for section in [
            "Sessions:",
            "Setup and service:",
            "Integration:",
            "Options:",
            "Next steps:",
        ] {
            assert!(stdout.contains(section), "args {args:?} misses {section}");
        }
        assert!(stdout.contains("acporter setup codex"), "{stdout}");
        assert!(stdout.contains("acporter help spawn"), "{stdout}");
        assert!(stdout.ends_with('\n'), "args {args:?}");
        assert!(
            !stdout.ends_with("\n\n"),
            "args {args:?} ends in a blank line"
        );
    }
}

#[test]
fn every_command_has_a_help_page() {
    for (name, synopsis, marker) in [
        ("daemon", DAEMON, "--permission-timeout-secs"),
        ("spawn", SPAWN, "<SOURCE>"),
        ("send", SEND, "<HANDLE>"),
        ("close", CLOSE, "<HANDLE>"),
        ("status", STATUS, "[HANDLE]"),
        ("agents", AGENTS, "STATE"),
        ("board", BOARD, "--all"),
        ("swarm", SWARM, "--roster-only"),
        ("swarm-setup", SWARM_SETUP, "--conversation <ID>"),
        ("stdio-bridge", BRIDGE, "stdio-bridge"),
        ("setup", SETUP, "--verify"),
        ("install", INSTALL, "--unit <PATH>"),
        ("gate", GATE, "--env NAME"),
    ] {
        for args in [vec!["help", name], vec![name, "-h"], vec![name, "--help"]] {
            let output = run(&args);
            assert_eq!(output.status.code(), Some(0), "{name} {args:?}");
            assert!(output.stderr.is_empty(), "{name} {args:?}");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let heading = format!("Usage: {synopsis}\n\n");
            assert!(stdout.starts_with(&heading), "{name} {args:?}: {stdout}");
            assert!(stdout.contains(marker), "{name} misses {marker}");
            assert!(stdout.contains("Example:"), "{name} misses an example");
            assert!(stdout.ends_with('\n'), "{name} {args:?}");
            assert!(!stdout.ends_with("\n\n"), "{name} ends in a blank line");
        }
    }
}

#[test]
fn help_topics_are_usage_errors_like_unknown_commands() {
    assert_usage(
        &["help", "bogus"],
        "acporter: unknown command 'bogus'. Run 'acporter --help'.\n",
    );
    for args in [vec!["-h", "x"], vec!["--help", "x"], vec!["help", "a", "b"]] {
        assert_usage(
            &args,
            "acporter: invalid arguments. Usage: acporter help [COMMAND]. See 'acporter --help'.\n",
        );
    }
}

#[test]
fn command_help_with_extra_operands_is_a_usage_error() {
    for (command, synopsis) in [
        ("daemon", DAEMON),
        ("close", CLOSE),
        ("status", STATUS),
        ("board", BOARD),
        ("swarm", SWARM),
        ("swarm-setup", SWARM_SETUP),
        ("stdio-bridge", BRIDGE),
        ("setup", SETUP),
        ("install", INSTALL),
        ("gate", GATE),
    ] {
        for flag in ["-h", "--help"] {
            assert_usage(&[command, flag, "extra"], &usage_line(synopsis, command));
        }
    }
}

#[test]
fn help_flags_in_data_positions_stay_data() {
    for args in [
        vec!["spawn", "peer", "--help"],
        vec!["send", "handle", "--help"],
        vec!["spawn", "--help", "peer"],
        vec!["send", "--help", "extra"],
        vec!["--json", "spawn", "peer", "--help"],
        vec!["spawn", "--agent", "x", "--help"],
        vec!["--json", "spawn", "--agent", "x", "--help"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
            .args(&args)
            .env_clear()
            .env("XDG_RUNTIME_DIR", "/nonexistent")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
    }
}

#[test]
fn role_flag_stays_a_prefix_and_empty_roles_fail_before_contact() {
    assert_usage(
        &["spawn", "--role", "", "peer", "hi"],
        &usage_line(SPAWN, "spawn"),
    );
    for args in [
        vec!["spawn", "peer", "--role"],
        vec!["spawn", "--role", "z-architect", "peer", "--role"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
            .args(&args)
            .env_clear()
            .env("XDG_RUNTIME_DIR", "/nonexistent")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
    }
}

#[test]
fn the_global_json_prefix_dispatches_the_session_command() {
    for args in [vec!["--json", "status"], vec!["--json", "agents"]] {
        let output = run(&args);
        assert_eq!(
            output.status.code(),
            Some(1),
            "args {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stdout.is_empty(), "args {args:?}");
    }
}

#[test]
fn the_global_json_prefix_stays_scoped() {
    let scope = "acporter: --json applies only to spawn, send, status, close, agents. Run 'acporter --help'.\n";
    for args in [
        vec!["--json"],
        vec!["--json", "help"],
        vec!["--json", "board"],
        vec!["--json", "daemon"],
        vec!["--json", "setup", "codex"],
        vec!["--json", "install", "v1.0.0", "--unit", "x"],
        vec!["--json", "gate", "--", "true"],
        vec!["--json", "stdio-bridge"],
    ] {
        assert_usage(&args, scope);
    }
    for args in [
        vec!["--json", "--json", "status"],
        vec!["--json", "--json", "agents"],
    ] {
        assert_usage(
            &args,
            "acporter: --json given more than once. Run 'acporter --help'.\n",
        );
    }
}

#[test]
fn daemon_argument_boundaries_stay_runtime_errors() {
    let output = run(&["daemon", "--memory-max-mib", "16"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: XDG_RUNTIME_DIR is not set; a shared fallback is refused\n"
    );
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
