#![allow(dead_code)]

use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

pub fn registry_path(dir: &Path, text: &str) -> PathBuf {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.join("config.toml");
    fs::write(&path, text).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    path
}

pub fn owner_of(path: &Path) -> u32 {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).unwrap().uid()
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Result(Value),
    Error(i64),
    Timeout,
    Closed,
}

pub struct Worker {
    child: Option<Child>,
    stdin: ChildStdin,
    replies: Receiver<String>,
}

impl Worker {
    pub fn spawn(command: &mut Command) -> io::Result<Worker> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, replies) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Worker {
            child: Some(child),
            stdin,
            replies,
        })
    }

    pub fn call(&mut self, id: u64, method: &str, params: Value, deadline: Duration) -> Reply {
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let _ = writeln!(self.stdin, "{request}");
        let _ = self.stdin.flush();
        let end = Instant::now() + deadline;
        loop {
            let remaining = end.saturating_duration_since(Instant::now());
            let line = match self.replies.recv_timeout(remaining) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => return Reply::Timeout,
                Err(RecvTimeoutError::Disconnected) => return Reply::Closed,
            };
            let Ok(Value::Object(message)) = serde_json::from_str(&line) else {
                continue;
            };
            if message.get("id") == Some(&json!(id)) {
                return match message.get("error") {
                    Some(Value::Object(error)) => {
                        Reply::Error(error["code"].as_i64().unwrap_or_default())
                    }
                    _ => Reply::Result(message["result"].clone()),
                };
            }
        }
    }

    pub fn finish(&mut self) -> Option<ExitStatus> {
        self.child.as_mut().map(|child| {
            let _ = child.kill();
            child.wait().ok()
        })?
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.finish();
    }
}

pub fn initialize() -> (&'static str, Value) {
    (
        "initialize",
        json!({"protocolVersion": 1, "clientCapabilities": {}}),
    )
}

pub fn session_new(cwd: &Path) -> (&'static str, Value) {
    ("session/new", json!({"cwd": cwd, "mcpServers": []}))
}

pub fn prompt(session_id: &str, text: &str) -> (&'static str, Value) {
    (
        "session/prompt",
        json!({"sessionId": session_id, "prompt": [{"type": "text", "text": text}]}),
    )
}

pub fn contains(dir: &Path, needle: &str) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if kind.is_dir() {
            if contains(&path, needle) {
                return true;
            }
        } else if kind.is_file() && holds(&path, needle.as_bytes()) {
            return true;
        }
    }
    false
}

fn holds(path: &Path, needle: &[u8]) -> bool {
    let Ok(file) = File::open(path) else {
        return false;
    };
    let Ok(size) = file.metadata().map(|meta| meta.len()) else {
        return false;
    };
    if size > 16 << 20 {
        return false;
    }
    let mut bytes = Vec::with_capacity(size as usize);
    io::Read::read_to_end(&mut io::BufReader::new(file), &mut bytes).is_ok()
        && bytes.windows(needle.len()).any(|window| window == needle)
}
