use std::{
    collections::BTreeMap,
    env,
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read},
    os::fd::AsFd,
    os::unix::process::CommandExt,
    process::Command,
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
            .or_else(|| env::var_os(name).filter(|value| !value.as_encoded_bytes().is_empty()));
        if let Some(value) = value {
            command.env(name, value);
        }
    }
    let error = command.exec();
    Err((
        1,
        format!("gate: cannot start {}: {error}", program.to_string_lossy()),
    ))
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
    // The duplicate is read one byte at a time: bytes queued past the newline
    // belong to the source, so nothing beyond the release may be consumed.
    let duplicate = io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map_err(read_error)?;
    let mut pipe = File::from(duplicate);
    read_release(&mut pipe, names)
}

fn read_error(error: io::Error) -> (i32, String) {
    (1, format!("gate: cannot read the release: {error}"))
}

fn read_release<R: Read>(pipe: &mut R, names: &[OsString]) -> Result<Release, (i32, String)> {
    let mut line = Vec::new();
    let mut byte = [0; 1];
    let mut count = 0;
    let newline = loop {
        let read = match pipe.read(&mut byte) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(read_error(error)),
        };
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
    pipe.read_exact(&mut payload)
        .map_err(|_| unexpected_release())?;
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

#[cfg(test)]
#[allow(dead_code)]
mod tests {
    use super::*;

    /// Returns `Interrupted` before every underlying read.
    struct Interrupting<R> {
        inner: R,
        interrupt_next: bool,
        interrupted: usize,
    }

    impl<R: Read> Read for Interrupting<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if std::mem::take(&mut self.interrupt_next) {
                self.interrupted += 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.interrupt_next = true;
            self.inner.read(buf)
        }
    }

    #[test]
    fn release_reads_retry_interrupted_reads_without_overreading() {
        let names = [OsString::from("ACP_PEER_TOKEN")];
        let payload = br#"{"ACP_PEER_TOKEN":"hidden"}"#;
        let mut input = format!("go {}\n", payload.len()).into_bytes();
        input.extend_from_slice(payload);
        input.extend_from_slice(b"TRAILING");
        let mut reader = Interrupting {
            inner: io::Cursor::new(input),
            interrupt_next: true,
            interrupted: 0,
        };
        let Release::Overlay(overlay) = read_release(&mut reader, &names).unwrap() else {
            panic!("expected an overlay release");
        };
        assert_eq!(
            overlay.get("ACP_PEER_TOKEN").map(String::as_str),
            Some("hidden")
        );
        assert!(reader.interrupted >= 2);
        assert_eq!(
            &reader.inner.get_ref()[reader.inner.position() as usize..],
            b"TRAILING"
        );
    }

    #[test]
    fn release_reads_treat_interrupted_eof_as_absent() {
        let names = [OsString::from("ACP_PEER_TOKEN")];
        let mut reader = Interrupting {
            inner: io::Cursor::new(Vec::new()),
            interrupt_next: true,
            interrupted: 0,
        };
        assert!(matches!(
            read_release(&mut reader, &names).unwrap(),
            Release::Absent
        ));
        assert_eq!(reader.interrupted, 1);
    }
}
