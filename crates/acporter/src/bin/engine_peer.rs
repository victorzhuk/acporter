//! A scripted detector executable for the engine scenarios.
//!
//! usage: engine_peer <MODE> <DIR>

use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

const LOUD: [&str; 9] = [
    r#"{"op":"spawn","cwd":"/","source":"peer","prompt":"x"}"#,
    r#"{"type":"spawn"}"#,
    "not json",
    r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{"a":1}}"#,
    r#"{"type":"finding","seq":"1","rule":"x","severity":"info","evidence":{}}"#,
    r#"{"type":"finding","seq":1,"rule":"Bad Rule","severity":"info","evidence":{}}"#,
    r#"{"type":"finding","seq":1,"rule":"x","severity":"fatal","evidence":{}}"#,
    r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{"a":1.5}}"#,
    r#"{"type":"finding","seq":1,"rule":"x","severity":"info","evidence":{},"detector":"loud"}"#,
];

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        exit(2);
    }
    let dir = PathBuf::from(&args[2]);
    write_pid(&dir);
    let mut reader = Reader::new();
    match args[1].as_str() {
        "crash" => exit(1),
        "stall" => {
            handshake(&mut reader, &dir, 1);
            sleep_forever();
        }
        "v2" => {
            handshake(&mut reader, &dir, 2);
            sleep_forever();
        }
        "loud" => {
            handshake(&mut reader, &dir, 1);
            loud_lines();
            loop {
                wait_readable(20);
                answer(&mut reader, &dir);
            }
        }
        "tree" => {
            handshake(&mut reader, &dir, 1);
            spawn_tree(&dir);
            sleep_forever();
        }
        "scripted" => {
            handshake(&mut reader, &dir, 1);
            control(&mut reader, &dir);
        }
        _ => exit(2),
    }
}

fn write_pid(dir: &Path) {
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("engine.pid"))
    {
        let _ = writeln!(file, "{}", std::process::id());
    }
}

fn log(dir: &Path, line: &str) {
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("frames.log"))
    {
        let _ = writeln!(file, "{line}");
    }
}

fn send(frame: &Value) {
    send_raw(&frame.to_string());
}

fn send_raw(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

fn handshake(reader: &mut Reader, dir: &Path, version: u64) {
    let hello = wait_hello(reader, Instant::now() + Duration::from_secs(10));
    log(dir, &hello);
    send(&json!({"type": "ready", "version": version}));
}

fn loud_lines() {
    send_raw(&"x".repeat(70_000));
    for line in LOUD {
        send_raw(line);
    }
}

fn spawn_tree(dir: &Path) {
    if let Ok(child) = Command::new("/bin/sleep").arg("30").spawn() {
        let _ = fs::write(dir.join("child.pid"), format!("{}\n", child.id()));
    }
}

fn sleep_forever() {
    loop {
        thread::sleep(Duration::from_secs(1));
    }
}

fn answer(reader: &mut Reader, dir: &Path) {
    loop {
        reader.pump();
        let Some(line) = reader.line() else { return };
        log(dir, &line);
        if let Ok(frame) = serde_json::from_str::<Value>(&line)
            && frame["type"] == "ping"
        {
            send(&json!({"type": "pong", "nonce": frame["nonce"].clone()}));
        }
    }
}

fn control(reader: &mut Reader, dir: &Path) {
    loop {
        if dir.join("hold").exists() {
            thread::sleep(Duration::from_millis(20));
        } else {
            wait_readable(20);
            answer(reader, dir);
        }
        let cite = dir.join("cite");
        if cite.exists() {
            let text = fs::read_to_string(&cite).unwrap_or_default();
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                if let Ok(object) = serde_json::from_str::<Map<String, Value>>(line) {
                    let mut frame = Map::new();
                    frame.insert("type".to_owned(), json!("finding"));
                    frame.extend(object);
                    send(&Value::Object(frame));
                }
            }
            let _ = fs::remove_file(&cite);
        }
    }
}

fn wait_hello(reader: &mut Reader, deadline: Instant) -> String {
    loop {
        if Instant::now() >= deadline {
            exit(3);
        }
        wait_readable(5);
        reader.pump();
        if let Some(line) = reader.line() {
            let hello = serde_json::from_str::<Value>(&line)
                .map(|frame| frame["type"] == "hello")
                .unwrap_or(false);
            if hello {
                return line;
            }
        }
    }
}

fn wait_readable(millis: i32) {
    let mut fds = [libc::pollfd {
        fd: 0,
        events: libc::POLLIN,
        revents: 0,
    }];
    unsafe { libc::poll(fds.as_mut_ptr(), 1, millis) };
}

struct Reader {
    pending: Vec<u8>,
}

impl Reader {
    fn new() -> Self {
        // The daemon owns the pipe; nothing else reads fd 0, so flipping the
        // whole descriptor to non-blocking cannot disturb a sibling.
        // SAFETY: `0` is the engine stdin pipe owned by the daemon; the call
        // reads only its status flags.
        let flags = unsafe { libc::fcntl(0, libc::F_GETFL) };
        if flags < 0 {
            exit(1);
        }
        // SAFETY: `0` is the engine stdin pipe owned by the daemon; the call
        // only adds `O_NONBLOCK` to its status flags.
        if unsafe { libc::fcntl(0, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            exit(1);
        }
        Self {
            pending: Vec::new(),
        }
    }

    fn pump(&mut self) {
        let mut chunk = [0u8; 8192];
        loop {
            let n =
                unsafe { libc::read(0, chunk.as_mut_ptr().cast::<libc::c_void>(), chunk.len()) };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    return;
                }
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                exit(0);
            }
            if n == 0 {
                exit(0);
            }
            self.pending.extend_from_slice(&chunk[..n as usize]);
        }
    }

    fn line(&mut self) -> Option<String> {
        let end = self.pending.iter().position(|&b| b == b'\n')?;
        let bytes: Vec<u8> = self.pending.drain(..=end).collect();
        Some(String::from_utf8_lossy(&bytes[..end]).into_owned())
    }
}
