//! The supervised session daemon serving the private socket.

use std::{
    ffi::OsString,
    io::{self, ErrorKind, Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use serde_json::{Value, json};
use session::acp::{Decision, Permission, TurnSink};
use session::manager::Manager;
use session::registry::Registry;
use session::supervisor::{Config, Fault, Limits, Status, Supervisor};

use crate::endpoint::{Endpoint, current_uid};
use crate::ipc::{self, Request};

pub fn run(args: &[OsString]) -> Result<(), (i32, String)> {
    let limits = limits(args)?;
    let uid =
        current_uid().map_err(|error| (1, format!("cannot read the user identity: {error}")))?;
    let registry = Registry::load_user(|name| std::env::var_os(name), uid)
        .map_err(|error| (1, error.to_string()))?;
    let endpoint =
        Endpoint::bind(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let search_path = std::env::var_os("PATH").ok_or_else(|| (1, "PATH is not set".to_string()))?;
    let manager =
        Manager::connect(|name| std::env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let supervisor = Supervisor::start(
        manager,
        Config {
            registry,
            limits,
            state_root: endpoint.state_root.clone(),
            search_path,
            inherited: Arc::new(|name| std::env::var_os(name)),
            log: Arc::new(|line| eprintln!("acporter: {line}")),
        },
    )
    .map_err(|error| (1, error.to_string()))?;
    if supervisor.daemon_unit().is_none() {
        eprintln!(
            "acporter: the daemon does not run as a systemd user service; worker lifetime is not bound to it"
        );
    }
    let supervisor = Arc::new(supervisor);
    let reaper = Arc::clone(&supervisor);
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(1));
            reaper.reap();
        }
    });

    let limits = supervisor.limits().clone();
    let connections = Arc::new(AtomicUsize::new(0));
    eprintln!("acporter: listening on {}", endpoint.socket.display());
    for stream in endpoint.listener.incoming() {
        let Ok(stream) = stream else { continue };
        if !endpoint.admits(&stream) {
            continue;
        }
        if connections.fetch_add(1, Ordering::SeqCst) >= limits.max_connections {
            connections.fetch_sub(1, Ordering::SeqCst);
            let refusal = ipc::error(None, "busy", "connection limit reached");
            let _ = write_frame(&stream, &refusal);
            continue;
        }
        let _ = stream.set_read_timeout(Some(limits.connection_idle_ttl));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let supervisor = Arc::clone(&supervisor);
        let connections = Arc::clone(&connections);
        thread::spawn(move || {
            let _guard = ConnectionGuard(&connections);
            handle(stream, supervisor);
        });
    }
    Ok(())
}

/// The one operator knob: `--memory-max-mib <MiB>` clamps every worker's
/// memory limit so resource exhaustion stays observable.
fn limits(args: &[OsString]) -> Result<Limits, (i32, String)> {
    let mut limits = Limits::default();
    let mut rest = args;
    let mut given = false;
    while let Some(flag) = rest.first() {
        if flag != "--memory-max-mib" {
            return Err((2, super::USAGE.to_string()));
        }
        if given {
            return Err((2, super::USAGE.to_string()));
        }
        given = true;
        let Some(value) = rest.get(1).and_then(|value| value.to_str()) else {
            return Err((2, super::USAGE.to_string()));
        };
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err((2, super::USAGE.to_string()));
        }
        let mib = match value.parse::<u64>() {
            Ok(mib) if (16..=1_048_576).contains(&mib) => mib,
            _ => return Err((2, super::USAGE.to_string())),
        };
        limits.memory_max = mib << 20;
        rest = &rest[2..];
    }
    Ok(limits)
}

fn handle(stream: UnixStream, supervisor: Arc<Supervisor>) {
    loop {
        let line = match read_frame(&stream) {
            Ok(Some(line)) => line,
            Ok(None) => return,
            Err(error) => return refuse(&stream, &error.to_string()),
        };
        let (id, request) = match serde_json::from_str::<Value>(&line) {
            Ok(value) => match ipc::parse(&value) {
                Ok(parsed) => parsed,
                Err(message) => return refuse(&stream, message),
            },
            Err(_) => return refuse(&stream, "request must be a JSON object"),
        };
        let reply = match request {
            Request::Status { cwd, handle } => {
                match supervisor.status(Path::new(&cwd), handle.as_deref()) {
                    Ok(entries) => ipc::ok(
                        id,
                        ipc::status_reply(entries.into_iter().map(entry_frame).collect()),
                    ),
                    Err(fault) => fault_frame(id, &fault),
                }
            }
            Request::Spawn {
                cwd,
                source,
                prompt,
            } => match supervisor.spawn(&mut Decline, &source, Path::new(&cwd), &prompt) {
                Ok(turn) => ipc::ok(
                    id,
                    ipc::turn_reply(turn.handle.as_deref(), &turn.stop_reason),
                ),
                Err(fault) => fault_frame(id, &fault),
            },
            Request::Send {
                cwd,
                handle,
                prompt,
            } => match supervisor.send(&mut Decline, &handle, Path::new(&cwd), &prompt) {
                Ok(turn) => ipc::ok(id, ipc::turn_reply(None, &turn.stop_reason)),
                Err(fault) => fault_frame(id, &fault),
            },
            Request::Close { cwd, handle } => match supervisor.close(&handle, Path::new(&cwd)) {
                Ok(()) => ipc::ok(id, json!({})),
                Err(fault) => fault_frame(id, &fault),
            },
        };
        if write_frame(&stream, &reply).is_err() {
            return;
        }
    }
}

fn refuse(stream: &UnixStream, message: &str) {
    let refusal = ipc::error(None, "invalid_request", message);
    let _ = write_frame(stream, &refusal);
}

fn fault_frame(id: u64, fault: &Fault) -> String {
    ipc::error(Some(id), fault.code(), &fault.to_string())
}

fn entry_frame(entry: Status) -> Value {
    json!({
        "source": entry.source,
        "state": entry.state,
        "memoryBytes": entry.memory_bytes,
        "cpuUsec": entry.cpu_usec,
    })
}

/// One JSON object per line. `Ok(None)` ends the connection: EOF or an idle
/// timeout; a line longer than `MAX_FRAME` or not UTF-8 is an error, not a
/// request.
fn read_frame(stream: &UnixStream) -> io::Result<Option<String>> {
    let mut stream = stream;
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => {
                if byte[0] == b'\n' {
                    let text = String::from_utf8(line).map_err(|_| {
                        io::Error::new(ErrorKind::InvalidData, "frame is not UTF-8")
                    })?;
                    return Ok(Some(text));
                }
                line.push(byte[0]);
                if line.len() > ipc::MAX_FRAME {
                    return Err(io::Error::new(ErrorKind::InvalidInput, "frame too large"));
                }
            }
            Err(error)
                if error.kind() == ErrorKind::WouldBlock || error.kind() == ErrorKind::TimedOut =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }
}

fn write_frame(stream: &UnixStream, frame: &str) -> io::Result<()> {
    let mut stream = stream;
    stream.write_all(frame.as_bytes())
}

struct ConnectionGuard<'a>(&'a AtomicUsize);

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Answers every permission request until the access change routes human
/// decisions: the first reject option, else cancel.
struct Decline;

impl TurnSink for Decline {
    fn permission(&mut self, request: Permission) -> Decision {
        for kind in ["reject_once", "reject_always"] {
            if let Some(option) = request.options.iter().find(|option| option.kind == kind) {
                return Decision::Select(option.id.clone());
            }
        }
        Decision::Cancel
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn limits_accept_one_decimal_flag() {
        assert_eq!(limits(&[]).unwrap(), Limits::default());
        assert_eq!(
            limits(&args(&["--memory-max-mib", "64"]))
                .unwrap()
                .memory_max,
            64 << 20
        );
        assert_eq!(
            limits(&args(&["--memory-max-mib", "1048576"]))
                .unwrap()
                .memory_max,
            1_048_576 << 20
        );
        for shape in [
            vec!["--memory-max-mib"],
            vec!["--memory-max-mib", "15"],
            vec!["--memory-max-mib", "1048577"],
            vec!["--memory-max-mib", "+16"],
            vec!["--memory-max-mib", "16x"],
            vec!["--memory-max-mib", "16", "--memory-max-mib", "32"],
            vec!["--memory-max-mib", "16", "extra"],
        ] {
            assert_eq!(
                limits(&args(&shape)),
                Err((2, crate::USAGE.to_string())),
                "shape {shape:?}"
            );
        }
    }

    #[test]
    fn idle_connection_ends_at_the_read_timeout() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let start = Instant::now();
        assert_eq!(read_frame(&mine).unwrap(), None);
        assert!(start.elapsed() >= Duration::from_millis(200));
        drop(theirs);
    }

    #[test]
    fn closed_connection_ends_without_a_frame() {
        let (mine, theirs) = UnixStream::pair().unwrap();
        drop(theirs);
        assert_eq!(read_frame(&mine).unwrap(), None);
    }

    #[test]
    fn frame_then_idle_connection() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        mine.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        theirs.write_all(b"{\"id\":1}\n").unwrap();
        assert_eq!(read_frame(&mine).unwrap(), Some("{\"id\":1}".to_string()));
        assert_eq!(read_frame(&mine).unwrap(), None);
    }

    #[test]
    fn oversize_frame_is_refused() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        let writer = thread::spawn(move || theirs.write_all(&vec![b'a'; ipc::MAX_FRAME + 1]));
        let error = read_frame(&mine).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "frame too large");
        drop(mine);
        let _ = writer.join().unwrap();
    }

    #[test]
    fn invalid_utf8_frame_is_refused() {
        let (mine, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(b"\xff\n").unwrap();
        let error = read_frame(&mine).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "frame is not UTF-8");
    }
}
