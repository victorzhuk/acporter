//! Command-line grammar, help pages and one-line diagnostics of the
//! acporter binary.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;
use std::process::{Command, Output, Stdio};

const DAEMON: &str = "acporter daemon [--memory-max-mib <MiB>] [--permission-timeout-secs <S>]";
const SPAWN: &str = "acporter spawn [--fleet <NAME>] [--role ROLE] <SOURCE> <PROMPT> | acporter spawn [--fleet <NAME>] --agent <NAME> [--source <SOURCE>] <PROMPT>";
const AGENTS: &str = "acporter agents [--fleet <NAME>]";
const SEND: &str = "acporter send <HANDLE> <PROMPT>";
const CLOSE: &str = "acporter close <HANDLE>";
const STATUS: &str = "acporter status [HANDLE]";
const BOARD: &str = "acporter board [--all]";
const SWARM: &str = "acporter swarm [--watch | --roster-only] [--db <PATH>] <ID>...";
const SWARM_PAGE: &str = "acporter swarm [--json] [--watch | --roster-only] [--db <PATH>] <ID>...";
const SWARM_SETUP: &str = "acporter swarm-setup --conversation <ID> [--app-data-dir <PATH>]";
const BRIDGE: &str = "acporter stdio-bridge [--fleet <NAME>]";
const SETUP: &str =
    "acporter setup <HOST> [--profile <NAME>] [--telemetry | --fleet <NAME>] [--verify]";
const CONFIG: &str = "acporter config check [--file PATH]";
const CONFIG_PAGE: &str = "acporter config check [--file PATH] [--drop-in-dir DIR]";
const TELEMETRY: &str = "acporter telemetry [--all | --workspace <PATH>]";
const HISTORY: &str = "acporter history [--all | --workspace <PATH>] [--source <S>] [--agent <A>] [--controller <C>] [--from <MIN>] [--to <MIN>] [--limit <N>] [--cursor <T>]";
const EVENTS: &str = "acporter events [--all | --workspace <PATH>] [--from <MS>] [--to <MS>] [--source <S>] [--agent <A>] [--controller <C>] [--instance <I>] [--worker <N>] [--kind <K>] [--limit <N>] [--cursor <T>]";
const TELEMETRY_BRIDGE: &str = "acporter telemetry-bridge";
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
    ] {
        assert_usage(
            &args,
            &format!("acporter: unknown command '{name}'. Run 'acporter --help'.\n"),
        );
    }
}

#[test]
fn version_extra_operand_is_a_usage_error() {
    assert_usage(
        &["--version", "x"],
        "acporter: invalid arguments. Usage: acporter --version. See 'acporter --help'.\n",
    );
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
        (
            vec!["telemetry", "--all", "--workspace", "/w"],
            TELEMETRY,
            "telemetry",
        ),
        (vec!["telemetry", "--workspace"], TELEMETRY, "telemetry"),
        (vec!["telemetry", "--workspace", ""], TELEMETRY, "telemetry"),
        (vec!["telemetry", "--all", "--all"], TELEMETRY, "telemetry"),
        (vec!["telemetry", "extra"], TELEMETRY, "telemetry"),
        (
            vec!["history", "--cursor", "t", "--from", "5"],
            HISTORY,
            "history",
        ),
        (vec!["history", "--limit", "x"], HISTORY, "history"),
        (vec!["history", "--source", ""], HISTORY, "history"),
        (vec!["history", "--agent"], HISTORY, "history"),
        (
            vec!["events", "--from", "2000", "--to", "1000"],
            EVENTS,
            "events",
        ),
        (
            vec!["events", "--from", "0", "--to", "86400001"],
            EVENTS,
            "events",
        ),
        (vec!["events", "--limit", "0"], EVENTS, "events"),
        (vec!["events", "--limit", "2001"], EVENTS, "events"),
        (vec!["events", "--worker", "2"], EVENTS, "events"),
        (
            vec!["events", "--worker", "0", "--instance", "i"],
            EVENTS,
            "events",
        ),
        (
            vec!["events", "--cursor", "t", "--to", "5"],
            EVENTS,
            "events",
        ),
        (vec!["events", "--instance", ""], EVENTS, "events"),
        (vec!["events", "--from", "0"], EVENTS, "events"),
        (
            vec!["telemetry-bridge", "x"],
            TELEMETRY_BRIDGE,
            "telemetry-bridge",
        ),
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
        assert!(stdout.contains("Analyst:"), "args {args:?} misses Analyst:");
        for command in ["telemetry", "history", "events", "telemetry-bridge"] {
            assert!(
                stdout.contains(&format!("\n  {command} ")),
                "args {args:?} misses the analyst command {command}"
            );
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
        ("swarm", SWARM_PAGE, "--roster-only"),
        ("swarm-setup", SWARM_SETUP, "--conversation <ID>"),
        ("stdio-bridge", BRIDGE, "stdio-bridge"),
        ("telemetry", TELEMETRY, "--workspace PATH"),
        ("history", HISTORY, "--from MIN"),
        ("events", EVENTS, "--instance I"),
        ("telemetry-bridge", TELEMETRY_BRIDGE, "acp_events"),
        ("setup", SETUP, "--verify"),
        ("config", CONFIG_PAGE, "--file"),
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
            if matches!(name, "spawn" | "agents" | "stdio-bridge" | "setup") {
                assert!(
                    stdout.contains("--fleet <NAME>"),
                    "{name} misses --fleet <NAME>"
                );
            }
            if matches!(name, "agents" | "spawn") {
                let prefixed = format!("acporter --json {name} [--fleet <NAME>]");
                assert!(
                    stdout.contains(&prefixed),
                    "{name} misses the global --json prefixed synopsis"
                );
            }
            assert!(stdout.contains("Example:"), "{name} misses an example");
            assert!(stdout.ends_with('\n'), "{name} {args:?}");
            assert!(!stdout.ends_with("\n\n"), "{name} ends in a blank line");
        }
    }
}

#[test]
fn help_documents_new_option_descriptions() {
    for (command, markers) in [
        (
            "setup",
            vec!["--telemetry", "Register the read-only telemetry bridge"],
        ),
        (
            "spawn",
            vec![
                "--role ROLE",
                "Without AGENT: role the source advertises.",
                "--agent <NAME>",
                "Catalog agent to start; see 'acporter agents'.",
            ],
        ),
        (
            "swarm",
            vec![
                "--json",
                "Accepted for the board protocol; output is always",
            ],
        ),
        (
            "config",
            vec![
                "--drop-in-dir <DIR>",
                "Check drop-ins from DIR instead of sibling conf.d.",
            ],
        ),
        (
            "history",
            vec![
                "--all",
                "Read every workspace.",
                "--workspace PATH",
                "Read this workspace only.",
            ],
        ),
        (
            "events",
            vec![
                "--all",
                "Read every workspace.",
                "--workspace PATH",
                "Read this workspace only.",
            ],
        ),
    ] {
        let output = run(&["help", command]);
        assert_eq!(output.status.code(), Some(0), "{command}");
        assert!(output.stderr.is_empty(), "{command}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        for marker in markers {
            assert!(
                stdout.contains(marker),
                "{command} help misses {marker}: {stdout}"
            );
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
        ("telemetry", TELEMETRY),
        ("history", HISTORY),
        ("events", EVENTS),
        ("telemetry-bridge", TELEMETRY_BRIDGE),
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
    let scope = "acporter: --json applies only to spawn, send, status, close, agents, peers, peer-send, config, reload, telemetry, history, events. Run 'acporter --help'.\n";
    for args in [
        vec!["--json"],
        vec!["--json", "help"],
        vec!["--json", "board"],
        vec!["--json", "daemon"],
        vec!["--json", "setup", "codex"],
        vec!["--json", "install", "v1.0.0", "--unit", "x"],
        vec!["--json", "gate", "--", "true"],
        vec!["--json", "stdio-bridge"],
        vec!["--json", "telemetry-bridge"],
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
    for (args, synopsis, command) in [
        (vec!["--json", "spawn", "-h"], SPAWN, "spawn"),
        (vec!["--json", "config", "--help"], CONFIG, "config"),
        (vec!["--json", "config", "check", "-h"], CONFIG, "config"),
        (
            vec!["--json", "config", "check", "--help"],
            CONFIG,
            "config",
        ),
    ] {
        assert_usage(&args, &usage_line(synopsis, command));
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
fn version_write_failure_is_one_line() {
    let full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .arg("--version")
        .stdout(Stdio::from(full))
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: cannot write the result: "),
        "{stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
}

#[test]
fn install_preflight_fails_before_any_change() {
    let output = run(&[
        "install",
        concat!("v", env!("CARGO_PKG_VERSION")),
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

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead as _, BufReader, BufWriter, Write as _};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

mod support;

use support::{Pty, private_dir};

/// One scripted reply of the fixture daemon: the payload under `ok`,
/// or the static code and message under `error`.
enum Scripted {
    Ok(Value),
    Error(&'static str, &'static str),
}

/// A scripted daemon socket in a private runtime directory: hello
/// always answers with revision 1, every non-hello frame and every
/// connection is recorded, so a test proves exactly how many requests
/// one analyst command made.
struct Fixture {
    _dir: tempfile::TempDir,
    requests: Arc<Mutex<Vec<Value>>>,
    connections: Arc<Mutex<usize>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Fixture {
    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn connections(&self) -> usize {
        *self.connections.lock().unwrap()
    }
}

/// The hello reply of a daemon that serves the agent catalog and the
/// fleet-scoped frames.
const FLEET_HELLO: &str =
    r#"{"ok":{"revision":1,"build":"fixture","spawnAgent":true,"fleets":true}}"#;

/// The hello reply of a daemon that serves the agent catalog but
/// announces no `fleets` capability.
const CATALOG_HELLO: &str = r#"{"ok":{"revision":1,"build":"fixture","spawnAgent":true}}"#;

fn fixture_daemon(script: Vec<(&'static str, Scripted)>) -> Fixture {
    fixture_daemon_with_hello(r#"{"ok":{"revision":1,"build":"fixture"}}"#, script)
}

/// `fixture_daemon` answering an explicit hello reply.
fn fixture_daemon_with_hello(
    hello: &'static str,
    script: Vec<(&'static str, Scripted)>,
) -> Fixture {
    let dir = private_dir();
    let listener =
        UnixListener::bind(dir.path().join("acporter.sock")).expect("the fixture socket binds");
    listener
        .set_nonblocking(true)
        .expect("the socket turns nonblocking");
    let mut queue: HashMap<String, VecDeque<Scripted>> = HashMap::new();
    for (op, reply) in script {
        queue.entry(op.to_owned()).or_default().push_back(reply);
    }
    let queue = Arc::new(Mutex::new(queue));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let connections = Arc::new(Mutex::new(0usize));
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = Arc::clone(&stop);
    let server_requests = Arc::clone(&requests);
    let server_connections = Arc::clone(&connections);
    let handle = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    *server_connections.lock().unwrap() += 1;
                    serve(
                        stream,
                        hello,
                        Arc::clone(&queue),
                        Arc::clone(&server_requests),
                    );
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    Fixture {
        _dir: dir,
        requests,
        connections,
        stop,
        handle: Some(handle),
    }
}

/// A fixture whose daemon announces the fleet capability.
fn fleet_fixture_daemon(script: Vec<(&'static str, Scripted)>) -> Fixture {
    fixture_daemon_with_hello(FLEET_HELLO, script)
}

fn serve(
    stream: UnixStream,
    hello: &'static str,
    queue: Arc<Mutex<HashMap<String, VecDeque<Scripted>>>>,
    requests: Arc<Mutex<Vec<Value>>>,
) {
    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
        let Ok(frame) = serde_json::from_str::<Value>(line.trim()) else {
            break;
        };
        if frame.get("op").and_then(Value::as_str) == Some("hello") {
            writeln!(writer, "{hello}").expect("the hello reply is written");
            writer.flush().expect("the hello reply is flushed");
        } else {
            requests.lock().unwrap().push(frame.clone());
            let op = frame
                .get("op")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let id = frame.get("id").cloned().unwrap_or(json!(0));
            let scripted = queue
                .lock()
                .unwrap()
                .get_mut(&op)
                .and_then(VecDeque::pop_front);
            let reply = match scripted {
                Some(Scripted::Ok(value)) => json!({"id": id, "ok": value}),
                Some(Scripted::Error(code, message)) => {
                    json!({"id": id, "error": {"code": code, "message": message}})
                }
                None => json!({
                    "id": id,
                    "error": {"code": "unscripted", "message": "the fixture has no reply"},
                }),
            };
            writeln!(writer, "{reply}").expect("the fixture reply is written");
            writer.flush().expect("the fixture reply is flushed");
        }
        line.clear();
    }
}

fn run_in(args: &[&str], runtime: &std::path::Path, cwd: Option<&std::path::Path>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_acporter"));
    command
        .args(args)
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime);
    if let Some(dir) = cwd {
        command.current_dir(dir);
    }
    command.output().expect("the binary runs")
}

#[test]
fn analyst_reads_print_compact_json_and_scoped_frames() {
    let ws = private_dir();
    let snapshot_ok = json!({"scope": {"workspace": "abc"}, "slots": {"used": 1}});
    let events_ok = json!({"events": [], "coverage": {"gaps": 0}});
    let fixture = fixture_daemon(vec![
        ("analyst-snapshot", Scripted::Ok(snapshot_ok.clone())),
        (
            "analyst-history",
            Scripted::Ok(json!({"rows": [], "findings": []})),
        ),
        ("events", Scripted::Ok(events_ok.clone())),
        ("events", Scripted::Ok(events_ok.clone())),
    ]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "telemetry", "--workspace", "/w"], dir, None);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{snapshot_ok}\n"),
        "--json prints the daemon ok value as one compact line"
    );

    let output = run_in(
        &["--json", "history", "--all", "--source", "peer"],
        dir,
        None,
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"rows\":[],\"findings\":[]}\n"
    );

    let output = run_in(
        &["events", "--from", "1000", "--to", "2000"],
        dir,
        Some(ws.path()),
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "Coverage: gaps=0 lost=- retainedFrom=-\n",
        "an empty page still prints its coverage footer"
    );

    let output = run_in(
        &[
            "events",
            "--cursor",
            "t1",
            "--instance",
            "i",
            "--worker",
            "1",
        ],
        dir,
        None,
    );
    assert_eq!(output.status.code(), Some(0));

    let requests = fixture.requests();
    assert_eq!(requests.len(), 4, "one daemon frame per read");
    assert_eq!(requests[0]["op"], json!("analyst-snapshot"));
    assert_eq!(requests[0]["cwd"], json!("/w"));
    assert_eq!(requests[1]["op"], json!("analyst-history"));
    assert!(requests[1].get("cwd").is_none(), "--all sends no cwd");
    assert_eq!(requests[1]["source"], json!("peer"));
    assert_eq!(requests[2]["op"], json!("events"));
    assert_eq!(
        requests[2]["cwd"],
        json!(ws.path().to_str().unwrap()),
        "the default scope is the current directory"
    );
    assert_eq!(requests[2]["from"], json!(1000));
    assert_eq!(requests[2]["to"], json!(2000));
    assert!(
        requests[2].get("limit").is_none(),
        "an omitted limit stays unset"
    );
    assert!(requests[2].get("workspace").is_none());
    assert_eq!(requests[3]["cursor"], json!("t1"));
    assert_eq!(requests[3]["instance"], json!("i"));
    assert_eq!(requests[3]["worker"], json!(1));
    assert!(
        ["from", "to", "limit"]
            .iter()
            .all(|field| requests[3].get(*field).is_none()),
        "a cursor page keeps the frozen range"
    );
    assert_eq!(fixture.connections(), 4, "one connection per read");
}

#[test]
fn an_old_daemon_refusal_ends_one_analyst_read_without_a_fallback() {
    let fixture = fixture_daemon(vec![(
        "analyst-snapshot",
        Scripted::Error(
            "invalid_request",
            "op must be one of status, spawn, send, close, decision, cancel, claim, snapshot, history, events, observe, interrupt, kill, message, agents",
        ),
    )]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "telemetry", "--workspace", "/w"], dir, None);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: telemetry: invalid_request\n",
        "the old daemon's refusal prints as its static code"
    );
    assert!(output.stdout.is_empty());

    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "exactly one request");
    assert_eq!(requests[0]["op"], json!("analyst-snapshot"));
    assert_eq!(fixture.connections(), 1, "no retry under the legacy tag");
}

#[test]
fn analyst_failures_print_one_static_line_without_retry() {
    let fixture = fixture_daemon(vec![
        (
            "analyst-history",
            Scripted::Error(
                "invalid_workspace",
                "the daemon's own words are never echoed",
            ),
        ),
        (
            "events",
            Scripted::Error("foreign_cursor", "more daemon words"),
        ),
    ]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "history", "--workspace", "/w"], dir, None);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: history: invalid_workspace\n",
        "the daemon refusal prints as its static code"
    );
    assert!(output.stdout.is_empty());

    let output = run_in(
        &[
            "events",
            "--instance",
            "i",
            "--from",
            "1000",
            "--to",
            "2000",
        ],
        dir,
        None,
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: events: foreign_cursor\n"
    );

    assert_eq!(
        fixture.requests().len(),
        2,
        "one request per command, no retry"
    );
    assert_eq!(fixture.connections(), 2);
}

#[test]
fn a_non_utf8_working_directory_is_a_static_failure() {
    let dir = private_dir();
    let bad = dir.path().join(OsStr::from_bytes(b"\xff"));
    std::fs::create_dir(&bad).expect("the fixture directory is created");
    let output = run_in(&["telemetry"], dir.as_ref(), Some(&bad));
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: the working directory is not valid UTF-8\n",
        "the operating system error is never echoed"
    );
    assert!(output.stdout.is_empty());
}

#[test]
fn analyst_reads_fail_as_one_static_line_without_a_daemon() {
    for (args, line) in [
        (vec!["telemetry"], "acporter: telemetry: daemon_unavailable"),
        (
            vec!["--json", "telemetry"],
            "acporter: telemetry: daemon_unavailable",
        ),
        (
            vec!["history", "--all"],
            "acporter: history: daemon_unavailable",
        ),
        (
            vec!["events", "--limit", "5"],
            "acporter: events: daemon_unavailable",
        ),
    ] {
        let output = run_in(&args, std::path::Path::new("/nonexistent"), None);
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("{line}\n"),
            "args {args:?}"
        );
        assert!(output.stdout.is_empty(), "args {args:?}");
    }
}

#[test]
fn unknown_fault_codes_collapse_to_daemon_error() {
    let fixture = fixture_daemon(vec![
        (
            "history",
            Scripted::Error("MARK_CODE_4a7f", "MARK_WORDS probe-parent/probe-ws"),
        ),
        (
            "events",
            Scripted::Error("leave_MARK_9c1d:path", "more marker words"),
        ),
    ]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "history", "--workspace", "/w"], dir, None);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(stderr, "acporter: history: daemon_error\n", "{stderr}");
    assert!(
        !stderr.contains("MARK"),
        "the marker never prints: {stderr}"
    );
    assert!(output.stdout.is_empty());

    let output = run_in(&["events", "--from", "1000", "--to", "2000"], dir, None);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: events: daemon_error\n"
    );
    assert_eq!(
        fixture.requests().len(),
        2,
        "one request per command, no retry"
    );
    assert_eq!(fixture.connections(), 2);
}

#[test]
fn an_unresolvable_endpoint_is_daemon_unavailable() {
    let dir = private_dir();
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["--json", "telemetry"])
        .env_clear()
        .current_dir(dir.path())
        .output()
        .expect("the binary runs");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: telemetry: daemon_unavailable\n",
        "endpoint resolution never echoes its own detail"
    );
    assert!(output.stdout.is_empty());
}

#[test]
fn a_relative_workspace_joins_the_calling_directory() {
    let fixture = fixture_daemon(vec![
        ("analyst-snapshot", Scripted::Ok(json!({"scope": {}}))),
        ("analyst-snapshot", Scripted::Ok(json!({"scope": {}}))),
        (
            "analyst-history",
            Scripted::Ok(json!({"rows": [], "findings": []})),
        ),
    ]);
    let dir = fixture._dir.path();
    let sub = dir.join("probe-rel");
    std::fs::create_dir(&sub).expect("the relative workspace exists");

    let output = run_in(
        &["--json", "telemetry", "--workspace", "probe-rel"],
        dir,
        Some(dir),
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = run_in(&["--json", "telemetry", "--workspace", "."], dir, Some(dir));
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = run_in(
        &["--json", "history", "--workspace", sub.to_str().unwrap()],
        dir,
        Some(dir),
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = fixture.requests();
    assert_eq!(
        requests[0]["cwd"],
        json!(sub.to_str().unwrap()),
        "a relative path travels joined to the calling directory"
    );
    assert_eq!(
        requests[1]["cwd"],
        json!(format!("{}/.", dir.to_str().unwrap())),
        "the dot directory joins too; the daemon canonicalizes"
    );
    assert_eq!(
        requests[2]["cwd"],
        json!(sub.to_str().unwrap()),
        "an absolute path passes through unchanged"
    );
}

#[test]
fn a_misplaced_json_marker_is_a_usage_error() {
    assert_usage(
        &["telemetry", "--workspace", "--json"],
        &usage_line(TELEMETRY, "telemetry"),
    );
    assert_usage(
        &["history", "--source", "--json"],
        &usage_line(HISTORY, "history"),
    );
    assert_usage(
        &["events", "--kind", "--json"],
        &usage_line(EVENTS, "events"),
    );
    assert_usage(
        &["--json", "history", "--source", "--json"],
        &usage_line(HISTORY, "history"),
    );

    // Another flag-looking value stays filter data: the grammar
    // passes and the failure is the daemon connection, not the usage.
    let output = run_in(
        &["history", "--source", "--all"],
        std::path::Path::new("/nonexistent"),
        None,
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: history: daemon_unavailable\n"
    );
}

#[test]
fn human_events_name_their_daemon_instance_across_restarts() {
    let row = |instance: &str| {
        json!({
            "seq": 7,
            "at": "2026-01-01T00:00:07Z",
            "atMs": 7000,
            "kind": "turn_ended",
            "source": "peer",
            "agent": "probe",
            "controller": "omp",
            "worker": 1,
            "instance": instance,
            "outcome": "end_turn",
        })
    };
    let fixture = fixture_daemon(vec![
        (
            "events",
            Scripted::Ok(json!({
                "events": [row("c0d1e2f3-0001")],
                "coverage": {"gaps": 0, "lost": null},
            })),
        ),
        (
            "events",
            Scripted::Ok(json!({
                "events": [row("c0d1e2f3-0002")],
                "coverage": {"gaps": 0, "lost": null},
            })),
        ),
    ]);
    let dir = fixture._dir.path();

    let first = run_in(&["events", "--from", "1000", "--to", "2000"], dir, None);
    let second = run_in(&["events", "--from", "1000", "--to", "2000"], dir, None);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_eq!(
        second.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );

    let out = format!(
        "{}{}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&second.stdout)
    );
    let lines: Vec<&str> = out.lines().filter(|line| line.starts_with("7 ")).collect();
    assert_eq!(lines.len(), 2, "one event line per read: {out}");
    assert!(
        lines[0].contains("instance=c0d1e2f3-0001"),
        "the first restart is named: {out}"
    );
    assert!(
        lines[1].contains("instance=c0d1e2f3-0002"),
        "the same seq and worker carry their own instance per restart: {out}"
    );
    assert_eq!(fixture.requests().len(), 2, "one daemon frame per read");
}

/// Runs the binary on one pseudo-terminal pair and polls the master
/// until the known page has fully rendered, then returns the status
/// and the text with the terminal's CR LF pairs folded to newlines.
fn run_tty(
    args: &[&str],
    runtime: &std::path::Path,
    cwd: Option<&std::path::Path>,
    known: &str,
) -> (std::process::ExitStatus, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_acporter"));
    command
        .args(args)
        .env_clear()
        .env("XDG_RUNTIME_DIR", runtime);
    if let Some(dir) = cwd {
        command.current_dir(dir);
    }
    let mut pty = Pty::spawn(&mut command, 120, 40);
    let status = pty
        .wait(Duration::from_secs(10))
        .unwrap_or_else(|| panic!("args {args:?}: the analyst command finishes"));
    let deadline = Instant::now() + Duration::from_secs(10);
    let text = loop {
        let raw = pty.output();
        let rendered = String::from_utf8_lossy(&raw).replace("\r\n", "\n");
        if rendered == known {
            break String::from_utf8(raw)
                .unwrap_or_else(|error| panic!("args {args:?}: terminal output is UTF-8: {error}"))
                .replace("\r\n", "\n");
        }
        assert!(
            Instant::now() < deadline,
            "args {args:?}: the known page rendered, got {rendered:?}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    (status, text)
}

/// The snapshot page renders bare on a terminal for the human read and
/// under the global JSON prefix through the shared dispatch, one
/// scoped daemon frame per read.
#[test]
fn analyst_page_renders_in_a_terminal_for_human_and_json_reads() {
    let snapshot_ok = json!({
        "scope": {"label": "probe-ws"},
        "slots": {"used": 2, "pendingStarts": 1},
        "turns": {"completed": 5, "outcomes": {"end_turn": 4, "deadline": 1}},
        "rejections": {"capacity": 1, "busy": 2},
        "coverage": {"lost": 1, "overflow": 2, "labels": 0, "tools": 0, "sequence": 41},
        "history": {
            "state": "ok",
            "retainedBytes": 1024,
            "lastError": null,
            "journal": {
                "state": "ok",
                "retainedBytes": 512,
                "dropped": 0,
                "gaps": 0,
                "lastError": null,
            },
        },
        "engines": [{"name": "burst", "state": "ready", "findings": 2, "dropped": 0, "gaps": 0}],
    });
    let human = "\
Scope: probe-ws
Slots: used=2 pending=1
Turns: completed=5 outcomes=end_turn:4,deadline:1
Rejections: capacity:1,busy:2
Coverage: lost=1 overflow=2 labels=0 tools=0 sequence=41
History: ok retainedBytes=1024 lastError=-
Journal: ok retainedBytes=512 dropped=0 gaps=0 lastError=-
Engine: burst ready findings=2 dropped=0 gaps=0
";
    let fixture = fixture_daemon(vec![
        ("analyst-snapshot", Scripted::Ok(snapshot_ok.clone())),
        ("analyst-snapshot", Scripted::Ok(snapshot_ok.clone())),
    ]);
    let dir = fixture._dir.path();
    let ws = dir.join("probe-tty");
    std::fs::create_dir(&ws).expect("the terminal workspace is created");

    let (status, out) = run_tty(&["telemetry"], dir, Some(&ws), human);
    assert_eq!(status.code(), Some(0), "telemetry: {status}");
    assert_eq!(
        out, human,
        "the snapshot page renders bare, with no escape decoration"
    );

    let json_page = format!("{snapshot_ok}\n");
    let (status, out) = run_tty(&["--json", "telemetry"], dir, Some(&ws), &json_page);
    assert_eq!(status.code(), Some(0), "--json telemetry: {status}");
    assert_eq!(
        out, json_page,
        "--json prints the compact ok value in a terminal too"
    );
    assert_eq!(out.lines().count(), 1, "the json page is one terminal line");

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "one scoped daemon frame per read");
    assert_eq!(requests[0]["op"], json!("analyst-snapshot"));
    assert_eq!(
        requests[0]["cwd"],
        json!(ws.to_str().unwrap()),
        "the terminal default scope is the current directory"
    );
    assert_eq!(requests[1]["op"], json!("analyst-snapshot"));
    assert_eq!(requests[1]["cwd"], json!(ws.to_str().unwrap()));
    assert_eq!(fixture.connections(), 2, "one connection per read");
}

/// A turn reply with telemetry passes through `--json` untouched: the
/// compact line is the daemon's ok value byte for byte.
#[test]
fn the_json_prefix_passes_turn_telemetry_through() {
    let turn = json!({
        "handle": "ab", "stopReason": "end_turn", "answer": "hi",
        "turnTelemetry": {
            "spawnMs": 12, "firstUpdateMs": 5, "turnMs": 900,
            "cpuUsec": 7, "memoryBytes": 4096, "usageSource": "acp_context",
            "usage": {"contextUsed": 10, "contextSize": 100,
                      "cost": {"amount": 1.5, "currency": "USD"}}
        }
    });
    let fixture = fixture_daemon(vec![
        ("spawn", Scripted::Ok(turn.clone())),
        ("claim", Scripted::Ok(json!({}))),
    ]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "spawn", "peer", "hi"], dir, None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{turn}\n"),
        "--json prints the turn value untouched"
    );
}

/// The journal page of a completed telemetry-bearing turn prints under
/// `--json events` untouched, and the printed bytes carry none of the
/// turn-telemetry keys.
#[test]
fn turn_telemetry_never_reaches_the_json_events_page() {
    let row = json!({
        "seq": 9,
        "at": "2026-01-01T00:00:09Z",
        "atMs": 9000,
        "kind": "turn_ended",
        "source": "peer",
        "agent": "probe",
        "controller": "omp",
        "worker": 1,
        "instance": "c0d1e2f3-0003",
        "outcome": "end_turn",
    });
    let page = json!({
        "events": [row],
        "coverage": {"gaps": 0, "lost": null},
    });
    let fixture = fixture_daemon(vec![("events", Scripted::Ok(page.clone()))]);
    let dir = fixture._dir.path();

    let output = run_in(
        &["--json", "events", "--from", "1000", "--to", "2000"],
        dir,
        None,
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout,
        format!("{page}\n"),
        "--json prints the events page untouched"
    );
    for key in [
        "turnTelemetry",
        "spawnMs",
        "firstUpdateMs",
        "turnMs",
        "cpuUsec",
        "memoryBytes",
        "usageSource",
        "contextUsed",
        "contextSize",
    ] {
        assert!(
            !stdout.contains(key),
            "the events page carries the turn-telemetry key {key}: {stdout}"
        );
    }

    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "one events frame");
    assert_eq!(requests[0]["op"], json!("events"));
    assert_eq!(requests[0]["from"], json!(1000));
    assert_eq!(requests[0]["to"], json!(2000));
}

/// A leading `--fleet` pair reaches the daemon as the scoped catalog
/// request, and the scoped reply prints like any catalog.
#[test]
fn agents_selects_a_fleet() {
    let catalog = json!({
        "agents": [{"name": "probe", "description": "D", "binds": []}],
        "sources": ["peer"],
    });
    let fixture = fleet_fixture_daemon(vec![("agents", Scripted::Ok(catalog.clone()))]);
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "agents", "--fleet", "review"], dir, None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{catalog}\n"),
        "--json prints the scoped catalog as one compact line"
    );

    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "one scoped catalog frame");
    assert_eq!(requests[0]["op"], json!("agents"));
    assert_eq!(requests[0]["fleet"], json!("review"));
    assert!(
        requests[0].get("cwd").is_none(),
        "the catalog frame carries no cwd"
    );
    assert_eq!(fixture.connections(), 1, "one connection per read");
}

/// Leading `--fleet` pairs travel in the spawn frame for the raw and
/// the agent shape.
#[test]
fn spawn_passes_a_leading_fleet() {
    let fixture = fleet_fixture_daemon(vec![
        (
            "spawn",
            Scripted::Ok(json!({"stopReason": "end_turn", "answer": "hi"})),
        ),
        (
            "spawn",
            Scripted::Ok(json!({"stopReason": "end_turn", "answer": "hi"})),
        ),
    ]);
    let dir = fixture._dir.path();

    for args in [
        vec!["spawn", "--fleet", "review", "peer", "hi"],
        vec!["spawn", "--fleet", "review", "--agent", "probe", "hi"],
    ] {
        let output = run_in(&args, dir, None);
        assert_eq!(
            output.status.code(),
            Some(0),
            "args {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "one spawn frame per command");
    assert_eq!(requests[0]["op"], json!("spawn"));
    assert_eq!(requests[0]["fleet"], json!("review"));
    assert_eq!(requests[0]["source"], json!("peer"));
    assert_eq!(requests[0]["prompt"], json!("hi"));
    assert!(
        requests[0].get("agent").is_none() && requests[0].get("role").is_none(),
        "the raw shape names no agent or role"
    );
    assert_eq!(requests[1]["fleet"], json!("review"));
    assert_eq!(requests[1]["agent"], json!("probe"));
    assert_eq!(requests[1]["prompt"], json!("hi"));
    assert!(
        requests[1].get("source").is_none(),
        "the unpinned agent shape names no source"
    );
}

/// A pinned agent spawn carries its source and agent, then claims the
/// returned handle in the same workspace.
#[test]
fn spawn_claims_the_pinned_agent_handle() {
    let fixture = fixture_daemon_with_hello(
        CATALOG_HELLO,
        vec![
            (
                "spawn",
                Scripted::Ok(json!({
                    "handle": "fixture-handle",
                    "stopReason": "end_turn",
                    "answer": "hi",
                })),
            ),
            ("claim", Scripted::Ok(json!({}))),
        ],
    );
    let ws = private_dir();
    let dir = fixture._dir.path();

    let output = run_in(
        &["spawn", "--source", "peer", "--agent", "probe", "hi"],
        dir,
        Some(ws.path()),
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let cwd = ws.path().to_str().unwrap();
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "the spawn is followed by its claim");
    assert_eq!(requests[0]["op"], json!("spawn"));
    assert_eq!(requests[0]["agent"], json!("probe"));
    assert_eq!(requests[0]["source"], json!("peer"));
    assert_eq!(requests[0]["prompt"], json!("hi"));
    assert_eq!(requests[0]["cwd"], json!(cwd));
    assert_eq!(requests[1]["op"], json!("claim"));
    assert_eq!(requests[1]["handle"], json!("fixture-handle"));
    assert_eq!(requests[1]["cwd"], json!(cwd));
}

/// A rejected claim keeps stdout empty and reports the claim failure
/// after the spawn reply arrived.
#[test]
fn a_rejected_claim_fails_before_writing_the_result() {
    let fixture = fixture_daemon_with_hello(
        CATALOG_HELLO,
        vec![
            (
                "spawn",
                Scripted::Ok(json!({
                    "handle": "fixture-handle",
                    "stopReason": "end_turn",
                    "answer": "hi",
                })),
            ),
            (
                "claim",
                Scripted::Error("busy", "the fixture refuses the claim"),
            ),
        ],
    );
    let ws = private_dir();
    let dir = fixture._dir.path();

    let output = run_in(
        &["spawn", "--source", "peer", "--agent", "probe", "hi"],
        dir,
        Some(ws.path()),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(
        output.stdout.is_empty(),
        "no result is written before claim"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: cannot claim the session:"),
        "stderr: {stderr}"
    );

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "the fixture sees spawn then claim");
    assert_eq!(requests[0]["op"], json!("spawn"));
    assert_eq!(requests[1]["op"], json!("claim"));
    assert_eq!(requests[1]["handle"], json!("fixture-handle"));
}

/// When printing the turn result fails, the claimed handle is closed
/// with the same handle and workspace as the claim.
#[test]
fn a_result_write_failure_closes_the_claimed_handle() {
    let fixture = fixture_daemon_with_hello(
        CATALOG_HELLO,
        vec![
            (
                "spawn",
                Scripted::Ok(json!({
                    "handle": "fixture-handle",
                    "stopReason": "end_turn",
                    "answer": "hi",
                })),
            ),
            ("claim", Scripted::Ok(json!({}))),
            (
                "close",
                Scripted::Error("no_such_handle", "the fixture refuses the close"),
            ),
        ],
    );
    let ws = private_dir();
    let full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["spawn", "--source", "peer", "--agent", "probe", "hi"])
        .current_dir(ws.path())
        .env_clear()
        .env("XDG_RUNTIME_DIR", fixture._dir.path())
        .stdout(Stdio::from(full))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("acporter: cannot write the result:"),
        "stderr: {stderr}"
    );

    let cwd = ws.path().to_str().unwrap();
    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        3,
        "the failed write is followed by a close request"
    );
    assert_eq!(requests[0]["op"], json!("spawn"));
    assert_eq!(requests[1]["op"], json!("claim"));
    assert_eq!(requests[2]["op"], json!("close"));
    assert_eq!(
        requests[2]["handle"], requests[1]["handle"],
        "the close names the claimed handle"
    );
    assert_eq!(
        requests[2]["cwd"], requests[1]["cwd"],
        "the close names the claimed workspace"
    );
    assert_eq!(requests[1]["handle"], json!("fixture-handle"));
    assert_eq!(requests[1]["cwd"], json!(cwd));
    assert_eq!(requests[2]["handle"], json!("fixture-handle"));
    assert_eq!(requests[2]["cwd"], json!(cwd));
}

/// A scoped command rejects a non-UTF-8 working directory before any
/// connection, while `agents` and `reload` never read it.
#[test]
fn unscoped_commands_ignore_a_non_utf8_working_directory() {
    let fixture = fixture_daemon_with_hello(
        CATALOG_HELLO,
        vec![
            ("agents", Scripted::Ok(json!({"agents": [], "sources": []}))),
            ("reload", Scripted::Ok(json!({"reloaded": true}))),
        ],
    );
    let dir = private_dir();
    let bad = dir.path().join(OsStr::from_bytes(b"\xff"));
    std::fs::create_dir(&bad).expect("the fixture directory is created");
    let runtime = fixture._dir.path();

    let output = run_in(&["status"], runtime, Some(&bad));
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: the working directory is not valid UTF-8\n"
    );
    assert!(output.stdout.is_empty());
    assert_eq!(
        fixture.connections(),
        0,
        "the scoped command never connects"
    );

    let output = run_in(&["--json", "agents"], runtime, Some(&bad));
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"agents\":[],\"sources\":[]}\n"
    );

    let output = run_in(&["--json", "reload"], runtime, Some(&bad));
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"reloaded\":true}\n"
    );

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "one frame per unscoped command");
    assert_eq!(requests[0]["op"], json!("agents"));
    assert_eq!(requests[1]["op"], json!("reload"));
    for request in &requests {
        assert!(
            request.get("cwd").is_none(),
            "unscoped frames carry no cwd: {request}"
        );
    }
}

/// Malformed leading `--fleet` pairs are usage errors that never
/// touch the runtime directory.
#[test]
fn invalid_fleet_flags_are_usage_errors_before_contact() {
    let runtime = private_dir();
    let dir = runtime.path();
    for (args, expected) in [
        (vec!["agents", "--fleet"], usage_line(AGENTS, "agents")),
        (
            vec!["agents", "--fleet", "a", "--fleet", "b"],
            usage_line(AGENTS, "agents"),
        ),
        (
            vec!["agents", "--fleet", "Bad_Name"],
            usage_line(AGENTS, "agents"),
        ),
        (
            vec!["agents", "--fleet", "a", "extra"],
            usage_line(AGENTS, "agents"),
        ),
        (vec!["spawn", "--fleet"], usage_line(SPAWN, "spawn")),
        (
            vec!["spawn", "--fleet", "review"],
            usage_line(SPAWN, "spawn"),
        ),
        (
            vec!["spawn", "--fleet", "a", "--fleet", "b", "peer", "hi"],
            usage_line(SPAWN, "spawn"),
        ),
    ] {
        let output = run_in(&args, dir, None);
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
    assert!(
        !dir.join("acporter.sock").exists(),
        "the usage errors never create a daemon socket"
    );
}

/// A flag-looking word in the prompt position stays prompt data,
/// whether it is one bare word or one quoted argument.
#[test]
fn flag_looking_prompts_stay_data_with_a_fleet() {
    let fixture = fixture_daemon(vec![
        (
            "spawn",
            Scripted::Ok(json!({"stopReason": "end_turn", "answer": "hi"})),
        ),
        (
            "spawn",
            Scripted::Ok(json!({"stopReason": "end_turn", "answer": "hi"})),
        ),
    ]);
    let dir = fixture._dir.path();

    let output = run_in(&["spawn", "peer", "--fleet"], dir, None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = run_in(&["spawn", "peer", "--fleet review"], dir, None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "one spawn frame per command");
    assert_eq!(requests[0]["prompt"], json!("--fleet"));
    assert!(
        requests[0].get("fleet").is_none(),
        "a trailing bare word is the prompt, not a selection"
    );
    assert_eq!(
        requests[1]["prompt"],
        json!("--fleet review"),
        "one quoted argument stays the prompt"
    );
    assert!(
        requests[1].get("fleet").is_none(),
        "a quoted argument after the source is never a selection"
    );
}

/// A daemon that announces no `fleets` capability takes unscoped
/// reads; every scoped command is refused before a frame is written.
#[test]
fn a_daemon_without_fleets_refuses_before_writing() {
    let fixture = fixture_daemon_with_hello(
        CATALOG_HELLO,
        vec![("agents", Scripted::Ok(json!({"agents": [], "sources": []})))],
    );
    let dir = fixture._dir.path();

    let output = run_in(&["--json", "agents"], dir, None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"agents\":[],\"sources\":[]}\n",
        "the unscoped catalog still works"
    );

    let refusal = "acporter: the connected daemon does not support fleets; upgrade the daemon to use --fleet\n";
    for args in [
        vec!["--json", "agents", "--fleet", "review"],
        vec!["spawn", "--fleet", "review", "peer", "hi"],
    ] {
        let output = run_in(&args, dir, None);
        assert_eq!(output.status.code(), Some(1), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?} wrote stdout");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            refusal,
            "args {args:?}"
        );
    }

    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        1,
        "only the unscoped catalog reached the daemon"
    );
    assert_eq!(requests[0]["op"], json!("agents"));
    assert!(
        requests[0].get("fleet").is_none(),
        "no scoped frame was written"
    );
}

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

/// A 0600 registry file in a 0700 directory, as the trust check requires.
fn config_fixture(content: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("config.toml");
    fs::write(&path, content).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    (dir, path)
}

/// Plants a trusted `acporter/config.toml` under `root` after `nest`.
fn planted_config(root: &Path, nest: &[&str], content: &str) {
    let mut dir = root.to_path_buf();
    for part in nest {
        dir.push(part);
    }
    dir.push("acporter");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.join("config.toml");
    fs::write(&path, content).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
}

/// Runs the binary with a cleared environment plus `env`; `config check`
/// must stay offline, so no daemon is reachable in any of these runs.
fn run_config(args: &[&str], env: &[(&str, &OsString)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_acporter"));
    command.args(args).env_clear();
    for (name, value) in env {
        command.env(name, value);
    }
    command.output().unwrap()
}

fn assert_config_ok(output: &Output) -> Value {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).expect("the report is one JSON line")
}

fn human_lines(expected: &[&str]) -> String {
    let mut text = expected.join("\n");
    text.push('\n');
    text
}

#[test]
fn config_check_reports_the_packaged_defaults() {
    let output = run(&["--json", "config", "check"]);
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"ok\":true,\"sources\":[\"agy\",\"droid\",\"dsh\",\"omp\"],\"agents\":[],\"fleets\":[{\"name\":\"default\",\"configured\":{\"agents\":null,\"sources\":null},\"effective\":{\"agents\":0,\"sources\":4},\"mesh\":false,\"mesh_scope\":\"workspace\"}],\"telemetry\":{\"export\":\"noop\"},\"warnings\":[\"PATH is not set; PATH-relative executables were not checked\"]}\n",
    );

    let human = run(&["config", "check"]);
    assert_eq!(human.status.code(), Some(0));
    assert!(human.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&human.stdout),
        human_lines(&[
            "No agents are defined.",
            "Sources: agy, droid, dsh, omp",
            "Fleets:",
            "  default  agents all  sources all  effective 0 agents, 4 sources  mesh off, scope workspace",
            "Telemetry export: noop",
            "Warnings:",
            "  PATH is not set; PATH-relative executables were not checked",
        ]),
    );
}

#[test]
fn config_check_reports_a_candidate_file() {
    let (dir, path) = config_fixture(
        "[backends.omp-mesh]\nenabled = true\n\n\
         [sources.alpha]\ncommand = \"/nonexistent/acporter-fixture-alpha\"\n\n\
         [sources.beta]\ncommand = \"acporter-fixture-beta\"\n\n\
         [[agent]]\nname = \"sleeper\"\ndescription = \"Fixture sleeper\"\ndisabled = true\n\n\
         [[agent.bind]]\nsource = \"alpha\"\n\n\
         [[agent.bind.set]]\nid = \"role\"\nvalue = \"sleeper\"\n\n\
         [[agent]]\nname = \"writer\"\ndescription = \"Fixture writer\"\n\n\
         [[agent.bind]]\nsource = \"alpha\"\nbody = \"/tmp/roles/writer.md\"\n\
         [agent.bind.env]\nFIXTURE_TOKEN = \"s3cret-value\"\n\n\
         [[agent.bind.set]]\nid = \"role\"\nvalue = \"writer\"\n\n\
         [[agent.bind]]\nsource = \"beta\"\n\n\
         [[agent.bind.set]]\nid = \"mode\"\nname = \"Read-only\"\n\n\
         [fleets.mesh]\nmesh = true\nmesh_scope = \"subtree\"\n\n\
         [fleets.narrow]\nsources = [\"beta\"]\n\n\
         [fleets.open]\ndescription = \"Everything admitted\"\n\n\
         [fleets.shut]\nagents = []\nsources = []\n\n\
         [fleets.unbound]\nsources = [\"agy\"]\n",
    );
    let empty = tempfile::tempdir().unwrap();
    let search = OsString::from(empty.path().as_os_str());
    let file = path.to_str().unwrap();

    let output = run_config(
        &["--json", "config", "check", "--file", file],
        &[("PATH", &search)],
    );
    let report = assert_config_ok(&output);
    assert_eq!(report["ok"], json!(true));
    assert_eq!(
        report["sources"],
        json!(["agy", "alpha", "beta", "droid", "dsh", "omp"])
    );
    let agents = report["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 2);
    assert_eq!(agents[0]["name"], json!("sleeper"));
    assert_eq!(agents[0]["disabled"], json!(true));
    assert_eq!(agents[0]["eligible"], json!(false));
    assert_eq!(
        agents[0]["binds"],
        json!([{ "source": "alpha", "set": [{ "id": "role", "value": "sleeper" }] }])
    );
    assert_eq!(agents[1]["name"], json!("writer"));
    assert_eq!(agents[1]["readOnly"], json!(false));
    assert_eq!(agents[1]["eligible"], json!(true));
    assert_eq!(
        agents[1]["binds"],
        json!([
            {
                "source": "alpha",
                "set": [{ "id": "role", "value": "writer" }],
                "body": "/tmp/roles/writer.md",
                "env": ["FIXTURE_TOKEN"],
            },
            {
                "source": "beta",
                "set": [{ "id": "mode", "name": "Read-only" }],
            },
        ])
    );
    let fleets = report["fleets"].as_array().unwrap();
    let names: Vec<_> = fleets
        .iter()
        .map(|fleet| fleet["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["default", "mesh", "narrow", "open", "shut", "unbound"]
    );
    assert_eq!(fleets[0]["mesh"], json!(true));
    assert_eq!(fleets[0]["mesh_scope"], json!("workspace"));
    assert_eq!(
        fleets[0]["configured"],
        json!({ "agents": null, "sources": null })
    );
    assert_eq!(fleets[0]["effective"], json!({ "agents": 1, "sources": 6 }));
    assert_eq!(fleets[1]["mesh"], json!(true));
    assert_eq!(fleets[1]["mesh_scope"], json!("subtree"));
    assert_eq!(
        fleets[1]["configured"],
        json!({ "agents": null, "sources": null })
    );
    assert_eq!(fleets[1]["effective"], json!({ "agents": 1, "sources": 6 }));
    assert_eq!(fleets[2]["mesh"], json!(false));
    assert_eq!(fleets[2]["mesh_scope"], json!("workspace"));
    assert_eq!(
        fleets[2]["configured"],
        json!({ "agents": null, "sources": 1 })
    );
    assert_eq!(fleets[2]["effective"], json!({ "agents": 1, "sources": 1 }));
    assert_eq!(fleets[3]["mesh"], json!(false));
    assert_eq!(fleets[3]["mesh_scope"], json!("workspace"));
    assert_eq!(
        fleets[3]["configured"],
        json!({ "agents": null, "sources": null })
    );
    assert_eq!(fleets[3]["effective"], json!({ "agents": 1, "sources": 6 }));
    assert_eq!(fleets[4]["mesh"], json!(false));
    assert_eq!(fleets[4]["mesh_scope"], json!("workspace"));
    assert_eq!(
        fleets[4]["configured"],
        json!({ "agents": 0, "sources": 0 })
    );
    assert_eq!(fleets[4]["effective"], json!({ "agents": 0, "sources": 0 }));
    // `unbound` omits the agents list but admits only agy, which no
    // agent binds: the omission alone yields no effective agents.
    assert_eq!(fleets[5]["mesh"], json!(false));
    assert_eq!(fleets[5]["mesh_scope"], json!("workspace"));
    assert_eq!(
        fleets[5]["configured"],
        json!({ "agents": null, "sources": 1 })
    );
    assert_eq!(fleets[5]["effective"], json!({ "agents": 0, "sources": 1 }));
    assert_eq!(report["telemetry"], json!({ "export": "noop" }));
    assert_eq!(
        report["warnings"],
        json!([
            "agent sleeper: source alpha executable not found",
            "agent writer: source alpha executable not found",
            "agent writer: source beta executable not found",
            "source agy executable not found",
            "source droid executable not found",
            "source dsh executable not found",
            "source omp executable not found",
        ])
    );

    let human = run_config(&["config", "check", "--file", file], &[("PATH", &search)]);
    assert_eq!(human.status.code(), Some(0));
    assert!(human.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&human.stdout),
        human_lines(&[
            "AGENT    STATE     BINDINGS     DESCRIPTION",
            "sleeper  disabled  alpha        Fixture sleeper",
            "writer   enabled   alpha, beta  Fixture writer",
            "Sources: agy, alpha, beta, droid, dsh, omp",
            "Fleets:",
            "  default  agents all  sources all  effective 1 agents, 6 sources  mesh on, scope workspace",
            "  mesh     agents all  sources all  effective 1 agents, 6 sources  mesh on, scope subtree",
            "  narrow   agents all  sources 1  effective 1 agents, 1 sources  mesh off, scope workspace",
            "  open     agents all  sources all  effective 1 agents, 6 sources  mesh off, scope workspace",
            "  shut     agents 0  sources 0  effective 0 agents, 0 sources  mesh off, scope workspace",
            "  unbound  agents all  sources 1  effective 0 agents, 1 sources  mesh off, scope workspace",
            "Telemetry export: noop",
            "Warnings:",
            "  agent sleeper: source alpha executable not found",
            "  agent writer: source alpha executable not found",
            "  agent writer: source beta executable not found",
            "  source agy executable not found",
            "  source droid executable not found",
            "  source dsh executable not found",
            "  source omp executable not found",
        ]),
    );
    drop(dir);
}

#[test]
fn config_check_reports_telemetry_export() {
    let (dir, path) =
        config_fixture("[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:4318\"\n");
    let empty = tempfile::tempdir().unwrap();
    let search = OsString::from(empty.path().as_os_str());
    let file = path.to_str().unwrap();

    let output = run_config(
        &["--json", "config", "check", "--file", file],
        &[("PATH", &search)],
    );
    assert_eq!(
        assert_config_ok(&output)["telemetry"],
        json!({ "export": "otlp" })
    );

    let human = run_config(&["config", "check", "--file", file], &[("PATH", &search)]);
    assert_eq!(human.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&human.stdout);
    assert!(stdout.contains("Telemetry export: otlp"), "{stdout}");
    drop(dir);
}

#[test]
fn config_and_startup_reject_the_same_private_endpoint_without_echoing_it() {
    let (dir, path) =
        config_fixture("[telemetry]\nexport = \"otlp\"\nendpoint = \"private-value\"\n");
    let file = path.to_str().unwrap();
    let output = run_config(&["--json", "config", "check", "--file", file], &[]);
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], false);
    assert_eq!(
        report["error"],
        "telemetry.endpoint: must be an http URL on a loopback address"
    );
    assert!(output.stderr.is_empty());
    let config_dir = dir.path().join("acporter");
    fs::create_dir(&config_dir).unwrap();
    fs::copy(path, config_dir.join("config.toml")).unwrap();
    let startup = run_config(
        &["daemon"],
        &[("XDG_CONFIG_HOME", &dir.path().to_owned().into_os_string())],
    );
    assert_eq!(startup.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&startup.stderr).trim(),
        format!("acporter: {}", report["error"].as_str().unwrap())
    );
}

#[test]
fn config_check_rejects_a_missing_explicit_file() {
    let dir = tempfile::tempdir().unwrap();
    let absent = dir.path().join("absent.toml");
    let missing = format!("{}: registry file does not exist", absent.display());

    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            absent.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{{\"ok\":false,\"error\":\"{missing}\"}}\n"),
    );

    let human = run_config(
        &["config", "check", "--file", absent.to_str().unwrap()],
        &[],
    );
    assert_eq!(human.status.code(), Some(1));
    assert!(human.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&human.stderr),
        format!("acporter: config check: {missing}\n"),
    );

    // A flag-looking operand stays file data.
    let output = run_config(&["--json", "config", "check", "--file", "-x"], &[]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"ok\":false,\"error\":\"-x: registry file does not exist\"}\n",
    );

    // A non-UTF-8 path is preserved, lossily displayed.
    let output = Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(["--json", "config", "check", "--file"])
        .arg(OsString::from(OsStr::from_bytes(b"\xff")))
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["error"],
        json!(format!(
            "{}: registry file does not exist",
            Path::new(OsStr::from_bytes(b"\xff")).display()
        )),
    );
}

#[test]
fn config_check_rejects_a_missing_explicit_drop_in_directory() {
    let (dir, path) = config_fixture("[sources.ok]\ncommand = \"/bin/true\"\n");
    let absent = dir.path().join("absent.d");
    let missing = format!("{}: drop-in directory does not exist", absent.display());
    let dir_text = absent.to_str().unwrap();
    let file = path.to_str().unwrap();
    let file_cases: [&[&str]; 2] = [&[], &["--file", file]];

    for file_args in file_cases {
        let mut json = vec!["--json", "config", "check"];
        json.extend_from_slice(file_args);
        json.extend(["--drop-in-dir", dir_text]);
        let output = run_config(&json, &[]);
        assert_eq!(output.status.code(), Some(1), "{json:?}");
        assert!(output.stderr.is_empty(), "{json:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("{{\"ok\":false,\"error\":\"{missing}\"}}\n"),
        );

        let mut human = vec!["config", "check"];
        human.extend_from_slice(file_args);
        human.extend(["--drop-in-dir", dir_text]);
        let output = run_config(&human, &[]);
        assert_eq!(output.status.code(), Some(1), "{human:?}");
        assert!(output.stdout.is_empty(), "{human:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("acporter: config check: {missing}\n"),
        );
    }
    drop(dir);
}

#[test]
fn config_check_rejects_invalid_content() {
    let (dir, path) = config_fixture("[sources.bad\ncommand = \"/x\"\n");
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], json!(false));
    let error = report["error"].as_str().unwrap();
    assert!(
        error.starts_with(&format!("{}: ", path.display())),
        "{error}"
    );
    assert!(error.contains("malformed registry at line"), "{error}");
    drop(dir);
}

#[test]
fn config_check_rejects_an_untrusted_file() {
    let (dir, path) = config_fixture("[sources.ok]\ncommand = \"/bin/true\"\n");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o664)).unwrap();
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["error"],
        json!(format!(
            "{}: untrusted registry: writable by another user",
            path.display()
        )),
    );
    drop(dir);
}

#[test]
fn config_check_resolves_the_implicit_path() {
    let home = tempfile::tempdir().unwrap();
    planted_config(
        home.path(),
        &[".config"],
        "[sources.homeonly]\ncommand = \"/bin/true\"\n",
    );
    let xdg = tempfile::tempdir().unwrap();
    planted_config(
        xdg.path(),
        &[],
        "[sources.xdgonly]\ncommand = \"/bin/true\"\n",
    );
    let empty = tempfile::tempdir().unwrap();
    let search = OsString::from(empty.path().as_os_str());
    let home_var = OsString::from(home.path().as_os_str());
    let xdg_var = OsString::from(xdg.path().as_os_str());
    let relative = OsString::from("relative/config");

    let sources = |output: &Output| -> Vec<String> {
        let report = assert_config_ok(output);
        report["sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect()
    };

    // An absolute XDG_CONFIG_HOME wins over HOME.
    let output = run_config(
        &["--json", "config", "check"],
        &[
            ("HOME", &home_var),
            ("XDG_CONFIG_HOME", &xdg_var),
            ("PATH", &search),
        ],
    );
    let found = sources(&output);
    assert!(found.contains(&"xdgonly".to_owned()), "{found:?}");
    assert!(!found.contains(&"homeonly".to_owned()), "{found:?}");

    // A relative XDG_CONFIG_HOME falls back to an absolute HOME.
    let output = run_config(
        &["--json", "config", "check"],
        &[
            ("HOME", &home_var),
            ("XDG_CONFIG_HOME", &relative),
            ("PATH", &search),
        ],
    );
    let found = sources(&output);
    assert!(found.contains(&"homeonly".to_owned()), "{found:?}");
    assert!(!found.contains(&"xdgonly".to_owned()), "{found:?}");

    // Neither variable resolves: the packaged defaults are checked.
    let output = run_config(
        &["--json", "config", "check"],
        &[("XDG_CONFIG_HOME", &relative), ("PATH", &search)],
    );
    assert_eq!(sources(&output), ["agy", "droid", "dsh", "omp"]);
}

#[test]
fn config_check_warns_about_missing_executables() {
    let empty = tempfile::tempdir().unwrap();
    let search = OsString::from(empty.path().as_os_str());
    let warnings = |output: &Output| -> Vec<String> {
        let report = assert_config_ok(output);
        report["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|warning| warning.as_str().unwrap().to_owned())
            .collect()
    };

    // An unreferenced source with a missing absolute command.
    let (dir, path) =
        config_fixture("[sources.absent]\ncommand = \"/nonexistent/acporter-absent-cmd\"\n");
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[("PATH", &search)],
    );
    assert_eq!(
        warnings(&output),
        [
            "source absent executable not found",
            "source agy executable not found",
            "source droid executable not found",
            "source dsh executable not found",
            "source omp executable not found",
        ],
    );
    drop(dir);

    // A PATH-relative command resolves against the entries.
    let (dir, path) = config_fixture("[sources.rel]\ncommand = \"acporter-rel-cmd\"\n");
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[("PATH", &search)],
    );
    assert_eq!(
        warnings(&output),
        [
            "source agy executable not found",
            "source droid executable not found",
            "source dsh executable not found",
            "source omp executable not found",
            "source rel executable not found",
        ],
    );
    drop(dir);

    // An empty PATH entry stops the relative checks but not the
    // absolute ones.
    let (dir, path) = config_fixture(
        "[sources.absent]\ncommand = \"/nonexistent/acporter-absent-cmd\"\n\n\
         [sources.rel]\ncommand = \"acporter-rel-cmd\"\n",
    );
    let broken = OsString::from(format!("{}::", empty.path().display()));
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[("PATH", &broken)],
    );
    assert_eq!(
        warnings(&output),
        [
            "PATH entry 1 is empty or relative; PATH-relative executables were not checked",
            "source absent executable not found",
        ],
    );
    drop(dir);

    // Eligibility ignores executable availability.
    let (dir, path) = config_fixture(
        "[sources.absent]\ncommand = \"/nonexistent/acporter-absent-cmd\"\n\n\
         [[agent]]\nname = \"hoper\"\ndescription = \"Fixture hoper\"\n\n\
         [[agent.bind]]\nsource = \"absent\"\n\n\
         [[agent.bind.set]]\nid = \"task\"\nvalue = \"hope\"\n",
    );
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[("PATH", &search)],
    );
    let report = assert_config_ok(&output);
    assert_eq!(report["agents"][0]["eligible"], json!(true));
    drop(dir);

    // No PATH at all: relative commands are skipped, absolute ones are
    // still checked.
    let (dir, path) =
        config_fixture("[sources.absent]\ncommand = \"/nonexistent/acporter-absent-cmd\"\n");
    let output = run_config(
        &[
            "--json",
            "config",
            "check",
            "--file",
            path.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(
        warnings(&output),
        [
            "PATH is not set; PATH-relative executables were not checked",
            "source absent executable not found",
        ],
    );
    drop(dir);
}

#[test]
fn config_check_keeps_secrets_out_of_its_output() {
    let body_dir = tempfile::tempdir().unwrap();
    let body = body_dir.path().join("writer.md");
    fs::write(&body, "s3cret-body-content\n").unwrap();
    let (dir, path) = config_fixture(&format!(
        "[sources.secret]\ncommand = \"/nonexistent/acporter-secret-cmd\"\n\
         args = [\"--token\", \"s3cret-args-value\"]\n\n\
         [[agent]]\nname = \"keeper\"\ndescription = \"Fixture keeper\"\n\n\
         [[agent.bind]]\nsource = \"secret\"\nbody = \"{}\"\n\
         [agent.bind.env]\nFIXTURE_SECRET_NAME = \"s3cret-env-value\"\n\n\
         [[agent.bind.set]]\nid = \"task\"\nvalue = \"keeper\"\n",
        body.display()
    ));
    let empty = tempfile::tempdir().unwrap();
    let search = OsString::from(empty.path().as_os_str());
    let file = path.to_str().unwrap();

    let json = run_config(
        &["--json", "config", "check", "--file", file],
        &[("PATH", &search)],
    );
    assert_eq!(json.status.code(), Some(0));
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&json.stdout),
        String::from_utf8_lossy(&json.stderr)
    );
    assert!(!text.contains("s3cret-args-value"), "{text}");
    assert!(!text.contains("s3cret-env-value"), "{text}");
    assert!(!text.contains("s3cret-body-content"), "{text}");
    assert!(text.contains(&body.display().to_string()), "{text}");
    assert!(text.contains("FIXTURE_SECRET_NAME"), "{text}");

    let human = run_config(&["config", "check", "--file", file], &[("PATH", &search)]);
    assert_eq!(human.status.code(), Some(0));
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&human.stdout),
        String::from_utf8_lossy(&human.stderr)
    );
    assert!(!text.contains("s3cret-args-value"), "{text}");
    assert!(!text.contains("s3cret-env-value"), "{text}");
    assert!(!text.contains("s3cret-body-content"), "{text}");
    drop(dir);
}

#[test]
fn config_check_usage_errors() {
    for args in [
        vec!["config"],
        vec!["config", "bogus"],
        vec!["config", "-h", "extra"],
        vec!["config", "check", "--file"],
        vec!["config", "check", "--file", "a", "--file", "b"],
        vec!["config", "check", "--drop-in-dir"],
        vec![
            "config",
            "check",
            "--drop-in-dir",
            "a",
            "--drop-in-dir",
            "b",
        ],
        vec!["config", "check", "--file", "a", "b"],
        vec!["config", "check", "extra"],
        vec!["config", "check", "--json"],
    ] {
        assert_usage(&args, &usage_line(CONFIG, "config"));
    }
}

#[test]
fn config_check_help_forms() {
    let page = run(&["help", "config"]);
    assert_eq!(
        page.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&page.stderr)
    );
    assert!(page.stderr.is_empty());
    let stdout = String::from_utf8_lossy(&page.stdout);
    assert!(
        stdout.starts_with(&format!("Usage: {CONFIG_PAGE}\n\n")),
        "{stdout}"
    );
    assert!(
        stdout.contains("acporter --json config check [--file PATH] [--drop-in-dir DIR]"),
        "{stdout}"
    );
    assert!(
        stdout.contains("Executable checks use the calling process's PATH"),
        "{stdout}"
    );
    assert!(stdout.contains("Example:"), "{stdout}");
    assert!(stdout.ends_with('\n'), "{stdout}");
    assert!(!stdout.ends_with("\n\n"), "{stdout}");

    for args in [
        vec!["config", "-h"],
        vec!["config", "--help"],
        vec!["config", "check", "-h"],
        vec!["config", "check", "--help"],
        vec!["help", "config", "check"],
    ] {
        let output = run(&args);
        assert_eq!(output.status.code(), Some(0), "{args:?}");
        assert!(output.stderr.is_empty(), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), stdout, "{args:?}");
    }

    let root = run(&["--help"]);
    let root = String::from_utf8_lossy(&root.stdout);
    assert!(
        root.contains("\n  config   Check a registry configuration offline."),
        "{root}"
    );
    assert!(
        root.contains(
            "agents, peers, peer-send, config, reload, telemetry,\n              history, events."
        ),
        "{root}"
    );
}

#[test]
fn skill_files_declare_name_and_description() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for dir in ["acporter-analyze", "acporter-configure"] {
        let path = root.join("skills").join(dir).join("SKILL.md");
        let text =
            std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let mut front = text.lines();
        assert_eq!(
            front.next(),
            Some("---"),
            "{}: missing frontmatter",
            path.display()
        );
        let expected = format!("name: {dir}");
        let mut name = false;
        let mut description = None;
        let mut closed = false;
        for line in front {
            if line == "---" {
                closed = true;
                break;
            }
            if line == expected {
                name = true;
            } else if let Some(rest) = line.strip_prefix("description: ") {
                description = Some(rest.trim());
            }
        }
        assert!(closed, "{}: unterminated frontmatter", path.display());
        assert!(
            name,
            "{}: name does not match the directory",
            path.display()
        );
        let description =
            description.unwrap_or_else(|| panic!("{}: missing description", path.display()));
        assert!(
            !description.is_empty()
                && !description.starts_with('>')
                && !description.starts_with('|'),
            "{}: description is not one line of text",
            path.display()
        );
    }
}
