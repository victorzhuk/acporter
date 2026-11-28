mod board;
mod cli;
mod client;
mod daemon;
mod endpoint;
mod gate;
mod install;
mod ipc;
mod mcp;
mod setup;
mod telemetry;

use std::{env, ffi::OsString, process::ExitCode};

pub(crate) const USAGE: &str = "usage: acporter daemon [--memory-max-mib <MiB>] [--permission-timeout-secs <S>] | acporter spawn <SOURCE> <PROMPT> | acporter send <HANDLE> <PROMPT> | acporter close <HANDLE> | acporter status [HANDLE] | acporter board [--all] | acporter stdio-bridge | acporter setup <HOST> [--profile <NAME>] [--dry-run] | acporter install <TAG> --unit <PATH> | acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    if args == [OsString::from("--version")] {
        println!("acporter {}", ipc::BUILD);
        return Ok(());
    }
    let Some((command, rest)) = args.split_first() else {
        return Err((2, USAGE.to_string()));
    };
    match command.to_str() {
        Some("daemon") => daemon::run(rest),
        Some("gate") => gate::run(rest),
        Some("install") => install::run(rest),
        Some("stdio-bridge") => mcp::run(rest),
        Some("setup") => setup::run(rest),
        Some(name @ ("spawn" | "send" | "close" | "status" | "board")) => {
            let Some(rest) = rest
                .iter()
                .map(|arg| arg.to_str())
                .collect::<Option<Vec<_>>>()
            else {
                return Err((2, USAGE.to_string()));
            };
            if name == "board" {
                board::run(&rest)
            } else {
                cli::run(name, &rest)
            }
        }
        _ => Err((2, USAGE.to_string())),
    }
}

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let code = match run(&args) {
        Ok(()) => 0,
        Err((code, message)) => {
            eprintln!("acporter: {}", message.replace(['\n', '\r'], " "));
            code
        }
    };
    ExitCode::from(code as u8)
}
