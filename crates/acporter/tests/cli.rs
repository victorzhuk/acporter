//! Command-line grammar and one-line error output of the acporter binary.

use std::process::{Command, Output};

const USAGE: &str = "usage: acporter daemon [--memory-max-mib <MiB>] | acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_acporter"))
        .args(args)
        .env_clear()
        .output()
        .unwrap()
}

#[test]
fn daemon_argument_grammar() {
    for args in [
        vec!["daemon", "--memory-max-mib", "15"],
        vec!["daemon", "--memory-max-mib", "1048577"],
        vec!["daemon", "--memory-max-mib", "+16"],
        vec!["daemon", "--memory-max-mib", "16x"],
        vec!["daemon", "--memory-max-mib", "16", "--memory-max-mib", "32"],
        vec![],
        vec!["bogus"],
    ] {
        let output = run(&args);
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

    let output = run(&["daemon", "--memory-max-mib", "16"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "acporter: XDG_RUNTIME_DIR is not set; a shared fallback is refused\n"
    );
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
