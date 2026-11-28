use std::{
    env,
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read},
    os::fd::AsFd,
    os::unix::process::ExitStatusExt,
    process::{self, Command},
};

const RELEASE_LIMIT: usize = 64;

/// The one gate synopsis. The session supervisor tests include this
/// file, so the text stays self-contained and identical in both builds.
pub(crate) const SYNOPSIS: &str = "acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn usage_error() -> String {
    format!("invalid arguments. Usage: {SYNOPSIS}. See 'acporter gate --help'.")
}

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let (names, program, arguments) = parse(args)?;
    if !released()? {
        return Ok(());
    }
    let mut command = Command::new(program);
    command.args(arguments).env_clear();
    for name in &names {
        if let Some(value) = env::var_os(name).filter(|value| !value.as_encoded_bytes().is_empty())
        {
            command.env(name, value);
        }
    }
    let mut child = command.spawn().map_err(|error| {
        (
            1,
            format!("gate: cannot start {}: {error}", program.to_string_lossy()),
        )
    })?;
    let status = child.wait().map_err(|error| {
        (
            1,
            format!(
                "gate: cannot wait for {}: {error}",
                program.to_string_lossy()
            ),
        )
    })?;
    exit_with(&status)
}

type Selection<'a> = Result<(Vec<OsString>, &'a OsString, &'a [OsString]), (i32, String)>;

fn parse(args: &[OsString]) -> Selection<'_> {
    let mut names = Vec::new();
    let mut rest = args;
    loop {
        let Some((head, tail)) = rest.split_first() else {
            return Err((2, usage_error()));
        };
        if head == "--env" {
            let Some(name) = tail.first() else {
                return Err((2, usage_error()));
            };
            if !valid_name(name) {
                return Err((2, usage_error()));
            }
            names.push(name.clone());
            rest = &tail[1..];
        } else if head == "--" {
            rest = tail;
            break;
        } else {
            return Err((2, usage_error()));
        }
    }
    let Some((program, arguments)) = rest.split_first() else {
        return Err((2, usage_error()));
    };
    if program.as_encoded_bytes().is_empty() {
        return Err((2, usage_error()));
    }
    Ok((names, program, arguments))
}

fn valid_name(name: &OsStr) -> bool {
    let bytes = name.as_encoded_bytes();
    !bytes.is_empty() && !bytes.contains(&b'=') && !bytes.contains(&0)
}

fn released() -> Result<bool, (i32, String)> {
    let read_error = |error| (1, format!("gate: cannot read the release: {error}"));
    // The duplicate is read one byte at a time: bytes queued past the newline
    // belong to the source, so nothing beyond the release may be consumed.
    let duplicate = io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map_err(read_error)?;
    let mut pipe = File::from(duplicate);
    let mut line = Vec::new();
    let mut byte = [0; 1];
    let mut count = 0;
    let newline = loop {
        let read = pipe.read(&mut byte).map_err(read_error)?;
        if read == 0 {
            break false;
        }
        count += 1;
        if byte[0] == b'\n' {
            break true;
        }
        line.push(byte[0]);
        if line.len() > RELEASE_LIMIT {
            break false;
        }
    };
    if count == 0 {
        return Ok(false);
    }
    if !newline || line != *b"go" {
        return Err((1, "gate: unexpected release".to_string()));
    }
    Ok(true)
}

fn exit_with(status: &process::ExitStatus) -> Result<(), (i32, String)> {
    let code = status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal))
        .unwrap_or(1);
    if code == 0 {
        Ok(())
    } else {
        process::exit(code);
    }
}
