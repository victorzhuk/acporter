mod daemon;
mod endpoint;
mod gate;
mod ipc;

use std::{env, ffi::OsString, process::ExitCode};

pub(crate) const USAGE: &str = "usage: acporter daemon [--memory-max-mib <MiB>] | acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let Some((command, rest)) = args.split_first() else {
        return Err((2, USAGE.to_string()));
    };
    match command.to_str() {
        Some("daemon") => daemon::run(rest),
        Some("gate") => gate::run(rest),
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
