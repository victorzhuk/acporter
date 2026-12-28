mod analyst;
mod board;
mod cli;
mod config;
mod daemon;
mod gate;
mod help;
mod install;
mod mcp;
mod setup;
mod swarm;
mod telemetry;
mod telemetry_bridge;
use acporter_client::{client, endpoint, ipc};

use std::{env, ffi::OsString, process::ExitCode};

use crate::board::clean;

fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let Some((command, rest)) = args.split_first() else {
        return Err((2, help::MISSING.to_owned()));
    };
    let name = command.to_str();
    if name == Some("--version") {
        return if rest.is_empty() {
            cli::print_result(&format!("acporter {}", ipc::BUILD))
        } else {
            Err((
                2,
                "invalid arguments. Usage: acporter --version. See 'acporter --help'.".to_owned(),
            ))
        };
    }
    if matches!(name, Some("-h" | "--help")) {
        return if rest.is_empty() {
            cli::print_result(help::root())
        } else {
            Err((2, help::ROOT_USAGE.to_owned()))
        };
    }
    if name == Some("help") {
        return help::command(rest);
    }
    let Some(name) = name else {
        return Err((2, help::unknown(None)));
    };
    let (name, rest, json) = global_json(name, rest)?;
    if json
        && let [flag] = rest
        && matches!(flag.to_str(), Some("-h" | "--help"))
    {
        return Err((2, help::usage_error(name)));
    }
    if help::requested(rest)
        && let Some(page) = help::page(name)
        && let [_] = rest
    {
        return cli::print_result(&page);
    }
    match name {
        "config" => config::run(rest, json),
        "daemon" => daemon::run(rest),
        "gate" => gate::run(rest),
        "install" => install::run(rest),
        "stdio-bridge" => mcp::run(rest),
        "setup" => setup::run(rest),
        "spawn" | "send" | "close" | "status" | "board" | "agents" | "reload" | "peers"
        | "peer-send" => {
            let Some(rest) = rest
                .iter()
                .map(|arg| arg.to_str())
                .collect::<Option<Vec<_>>>()
            else {
                return Err((2, help::usage_error(name)));
            };
            if name == "board" {
                board::run(&rest)
            } else {
                cli::run(name, &rest, json)
            }
        }
        "swarm" | "swarm-setup" => swarm::run(name, rest),
        "telemetry" | "history" | "events" => {
            let Some(rest) = rest
                .iter()
                .map(|arg| arg.to_str())
                .collect::<Option<Vec<_>>>()
            else {
                return Err((2, help::usage_error(name)));
            };
            analyst::run(name, &rest, json)
        }
        "telemetry-bridge" => telemetry_bridge::run(rest),
        _ => Err((2, help::unknown(Some(name)))),
    }
}

/// Reserves the global `--json` prefix for the six one-shot commands
/// (`config` included) and the three analyst reads: repeat it, aim it at
/// another command, or give it nothing to aim at, and the command never
/// runs.
fn global_json<'a>(
    name: &'a str,
    rest: &'a [OsString],
) -> Result<(&'a str, &'a [OsString], bool), (i32, String)> {
    if name != "--json" {
        return Ok((name, rest, false));
    }
    let Some((head, tail)) = rest.split_first() else {
        return Err((2, help::JSON_SCOPE.to_owned()));
    };
    // The prefix itself was the first `--json`; another one before the
    // command is a repeat.
    let command = match head.to_str() {
        Some("--json") => return Err((2, help::JSON_REPEATED.to_owned())),
        Some(command) => command,
        None => return Err((2, help::unknown(None))),
    };
    if !matches!(
        command,
        "spawn"
            | "send"
            | "status"
            | "close"
            | "agents"
            | "config"
            | "reload"
            | "telemetry"
            | "history"
            | "events"
            | "peers"
            | "peer-send"
    ) {
        return Err((2, help::JSON_SCOPE.to_owned()));
    }
    Ok((command, tail, true))
}

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let code = match run(&args) {
        Ok(()) => 0,
        Err((code, message)) => {
            if !message.is_empty() {
                let flat = message.replace(['\n', '\r'], " ");
                eprintln!("acporter: {}", clean(&flat));
            }
            code
        }
    };
    ExitCode::from(code as u8)
}
