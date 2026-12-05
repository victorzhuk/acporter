use std::{
    collections::BTreeMap,
    env,
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read},
    os::fd::AsFd,
    os::unix::process::ExitStatusExt,
    process::{self, Command},
    str,
};

use serde_json::Value;

const RELEASE_LIMIT: usize = 64;
/// A 16 KiB UTF-8 JSON object covers the largest permitted binding
/// environment; the length is validated before anything is allocated.
const PAYLOAD_LIMIT: usize = 16 << 10;

/// The one gate synopsis. The session supervisor tests include this
/// file, so the text stays self-contained and identical in both builds.
pub(crate) const SYNOPSIS: &str = "acporter gate [--env NAME]... -- PROGRAM [ARG...]";

fn usage_error() -> String {
    format!("invalid arguments. Usage: {SYNOPSIS}. See 'acporter gate --help'.")
}

/// What the release pipe announced: nothing (end of stream), a bare `go`,
/// or a `go {len}` header followed by exactly `len` bytes of one JSON
/// object of variable assignments.
enum Release {
    Absent,
    Plain,
    Overlay(BTreeMap<String, String>),
}

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let (names, program, arguments) = parse(args)?;
    let overlay = match released(&names)? {
        Release::Absent => return Ok(()),
        Release::Plain => BTreeMap::new(),
        Release::Overlay(overlay) => overlay,
    };
    let mut command = Command::new(program);
    command.args(arguments).env_clear();
    for name in &names {
        // An overlay value replaces the gate's own variable.
        let value = overlay
            .get(name.to_str().unwrap_or(""))
            .map(OsString::from)
            .or_else(|| {
                env::var_os(name).filter(|value| !value.as_encoded_bytes().is_empty())
            });
        if let Some(value) = value {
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
    // Launch variables arrive from the registry, whose rule stayed any
    // non-empty name without `=` or NUL; sources written before the
    // binding environment existed keep launching.
    let bytes = name.as_encoded_bytes();
    !bytes.is_empty() && !bytes.contains(&b'=') && !bytes.contains(&0)
}

/// Overlay keys are binding literals, and the registry admits only ASCII
/// identifiers of at most 64 bytes for those.
fn valid_overlay_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let Some((head, tail)) = bytes.split_first() else {
        return false;
    };
    matches!(head, b'A'..=b'Z' | b'a'..=b'z' | b'_')
        && tail.len() <= 63
        && tail
            .iter()
            .all(|byte| matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

fn released(names: &[OsString]) -> Result<Release, (i32, String)> {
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
        return Ok(Release::Absent);
    }
    if !newline {
        return Err(unexpected_release());
    }
    if line == *b"go" {
        return Ok(Release::Plain);
    }
    let Some(rest) = line.strip_prefix(b"go ") else {
        return Err(unexpected_release());
    };
    if rest.is_empty() || !rest.iter().all(u8::is_ascii_digit) {
        return Err(unexpected_release());
    }
    let length: usize = str::from_utf8(rest)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(unexpected_release)?;
    if length > PAYLOAD_LIMIT {
        return Err(unexpected_release());
    }
    let mut payload = vec![0u8; length];
    let mut filled = 0;
    while filled < length {
        let read = pipe.read(&mut payload[filled..]).map_err(|_| unexpected_release())?;
        if read == 0 {
            return Err(unexpected_release());
        }
        filled += read;
    }
    let value: Value = serde_json::from_slice(&payload).map_err(|_| unexpected_release())?;
    let Value::Object(entries) = value else {
        return Err(unexpected_release());
    };
    let mut overlay = BTreeMap::new();
    for (key, value) in entries {
        let Some(text) = value.as_str() else {
            return Err(unexpected_release());
        };
        let authorized = names
            .iter()
            .any(|name| name.as_encoded_bytes() == key.as_bytes());
        if !valid_overlay_name(&key) || !authorized {
            return Err(unexpected_release());
        }
        overlay.insert(key, text.to_owned());
    }
    Ok(Release::Overlay(overlay))
}

fn unexpected_release() -> (i32, String) {
    (1, "gate: unexpected release".to_string())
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
