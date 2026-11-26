//! One-shot CLI commands over the shared client: spawn, send, close,
//! status. Errors come back bare; `main` renders the `acporter:` line.

use std::collections::VecDeque;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, BufRead as _, BufReader, IsTerminal as _, Write as _};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use session::acp::{Decision, Permission};

use crate::USAGE;
use crate::client::{CALL, Client, Failure, Frame, Op, TURN};
use crate::endpoint;
use crate::ipc::Request;

/// How often the permission wait checks for a terminal frame.
const POLL: Duration = Duration::from_millis(200);

const CHOOSE_AGAIN: &str = "Choose a listed number.\n";

pub fn run(command: &str, args: &[&str]) -> Result<(), (i32, String)> {
    match (command, args) {
        ("spawn", [_, _])
        | ("send", [_, _])
        | ("close", [_])
        | ("status", [])
        | ("status", [_]) => {}
        _ => return Err((2, USAGE.to_string())),
    }
    let cwd = env::current_dir()
        .map_err(|error| (1, format!("cannot read the working directory: {error}")))?;
    let workspace = cwd.to_string_lossy().into_owned();
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let client = Client::connect(&socket, CALL).map_err(|error| (1, error.to_string()))?;
    match (command, args) {
        ("spawn", [source, prompt]) => turn(
            &client,
            Request::Spawn {
                cwd: workspace.clone(),
                source: source.to_string(),
                prompt: prompt.to_string(),
            },
            true,
            &workspace,
        ),
        ("send", [handle, prompt]) => turn(
            &client,
            Request::Send {
                cwd: workspace.clone(),
                handle: handle.to_string(),
                prompt: prompt.to_string(),
            },
            false,
            &workspace,
        ),
        ("close", [handle]) => simple(
            &client,
            Request::Close {
                cwd: workspace.clone(),
                handle: handle.to_string(),
            },
        ),
        ("status", []) => simple(
            &client,
            Request::Status {
                cwd: workspace.clone(),
                handle: None,
            },
        ),
        ("status", [handle]) => simple(
            &client,
            Request::Status {
                cwd: workspace.clone(),
                handle: Some(handle.to_string()),
            },
        ),
        _ => Err((2, USAGE.to_string())),
    }
}

/// Drives one turn to its terminal frame and prints the `ok` value.
/// Frames that arrive while a permission is being decided wait in the
/// inbox, so a later permission is still asked once this one resolves.
fn turn(
    client: &Client,
    request: Request,
    claim: bool,
    workspace: &str,
) -> Result<(), (i32, String)> {
    let op = client
        .request(request)
        .map_err(|error| (1, error.to_string()))?;
    let mut tty = Tty::open();
    let deadline = Instant::now() + TURN;
    let mut inbox: VecDeque<Frame> = VecDeque::new();
    loop {
        let frame = match inbox.pop_front() {
            Some(frame) => frame,
            None => {
                let now = Instant::now();
                if now >= deadline {
                    return Err((1, "the daemon did not answer in time".to_owned()));
                }
                match op
                    .next(deadline - now)
                    .map_err(|error| (1, error.to_string()))?
                {
                    Some(frame) => frame,
                    None => continue,
                }
            }
        };
        match frame {
            Frame::Ok(value) => return emit_turn(client, &value, claim, workspace),
            Frame::Error { message, .. } => return Err((1, message)),
            Frame::Update(update) => progress(&update),
            Frame::Permission {
                action, request, ..
            } => {
                if let Some(frame) = choose(&op, tty.as_mut(), &action, &request, &mut inbox)
                    .map_err(|error| (1, error.to_string()))?
                {
                    match frame {
                        Frame::Ok(value) => return emit_turn(client, &value, claim, workspace),
                        Frame::Error { message, .. } => return Err((1, message)),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
}

fn emit_turn(
    client: &Client,
    value: &Value,
    claim: bool,
    workspace: &str,
) -> Result<(), (i32, String)> {
    let line = serde_json::to_string(value).expect("ok values are valid JSON");
    print_result(&line)?;
    if claim && let Some(handle) = value.get("handle").and_then(Value::as_str) {
        client
            .claim(workspace, handle)
            .map_err(|error| (1, format!("cannot claim the session: {error}")))?;
    }
    Ok(())
}

fn simple(client: &Client, request: Request) -> Result<(), (i32, String)> {
    let value = client
        .call(request, CALL)
        .map_err(|error| (1, error.to_string()))?;
    let line = serde_json::to_string(&value).expect("ok values are valid JSON");
    print_result(&line)
}

pub(crate) fn print_result(line: &str) -> Result<(), (i32, String)> {
    let mut stdout = io::stdout();
    stdout
        .write_all(line.as_bytes())
        .and_then(|()| stdout.write_all(b"\n"))
        .and_then(|()| stdout.flush())
        .map_err(|error| (1, format!("cannot write the result: {error}")))
}

/// Turn progress reaches stderr only while it is a terminal.
fn progress(update: &Value) {
    if !io::stderr().is_terminal() {
        return;
    }
    match update.get("kind").and_then(Value::as_str) {
        Some("thought") => {
            let text = update
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default();
            eprintln!("[thought] {text}");
        }
        Some("tool_call") => {
            let label = update
                .get("title")
                .and_then(Value::as_str)
                .or_else(|| update.get("toolCallId").and_then(Value::as_str))
                .unwrap_or_default();
            match update.get("status").and_then(Value::as_str) {
                Some(status) => eprintln!("[tool] {label} {status}"),
                None => eprintln!("[tool] {label}"),
            }
        }
        _ => {}
    }
}

/// The controlling terminal, with one reader thread per command that
/// answers exactly one line request at a time.
struct Tty {
    writer: std::fs::File,
    requests: mpsc::Sender<mpsc::Sender<Option<String>>>,
}

impl Tty {
    fn open() -> Option<Tty> {
        let tty = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/tty")
            .ok()?;
        let reader = tty.try_clone().ok()?;
        let (requests, pending) = mpsc::channel::<mpsc::Sender<Option<String>>>();
        thread::spawn(move || {
            let mut reader = BufReader::new(reader);
            for reply in pending {
                let mut line = String::new();
                let outcome = match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => None,
                    Ok(_) => Some(line.trim_end_matches(['\n', '\r']).to_owned()),
                };
                let _ = reply.send(outcome);
            }
        });
        Some(Tty {
            writer: tty,
            requests,
        })
    }

    fn write(&mut self, text: &str) -> bool {
        self.writer
            .write_all(text.as_bytes())
            .and_then(|()| self.writer.flush())
            .is_ok()
    }

    /// Arms one line read. `None` means the reader thread is gone.
    fn ask(&self) -> Option<mpsc::Receiver<Option<String>>> {
        let (sender, receiver) = mpsc::channel::<Option<String>>();
        self.requests.send(sender).ok()?;
        Some(receiver)
    }
}

/// Asks on the terminal for one permission decision. `Some` returns the
/// terminal frame that arrived while the user was deciding; the turn
/// ends either way, so the pending choice is dropped. Frames drained
/// while waiting go back to `inbox` instead of being lost.
fn choose(
    op: &Op,
    tty: Option<&mut Tty>,
    action: &str,
    request: &Permission,
    inbox: &mut VecDeque<Frame>,
) -> Result<Option<Frame>, Failure> {
    let Some(tty) = tty else {
        return decide(op, action, request);
    };
    if !tty.write(&menu(request)) {
        return decide(op, action, request);
    }
    let mut answers = tty.ask();
    loop {
        let line = match answers.as_ref() {
            Some(receiver) => match receiver.recv_timeout(POLL) {
                Ok(line) => line,
                Err(mpsc::RecvTimeoutError::Disconnected) => None,
                Err(mpsc::RecvTimeoutError::Timeout) => match poll_terminal(op, inbox)? {
                    Some(frame) => return Ok(Some(frame)),
                    None => continue,
                },
            },
            None => None,
        };
        let Some(line) = line else {
            return decide(op, action, request);
        };
        match choice(&line, request) {
            Choice::Decide(decision) => return op.decide(action, &decision).map(|()| None),
            Choice::Again => {
                if !tty.write(CHOOSE_AGAIN) {
                    return decide(op, action, request);
                }
                answers = tty.ask();
            }
        }
    }
}

/// Drains queued frames while the user idles; a terminal frame wins and
/// updates and later permissions stay queued in `inbox`.
fn poll_terminal(op: &Op, inbox: &mut VecDeque<Frame>) -> Result<Option<Frame>, Failure> {
    match op.next(Duration::ZERO)? {
        Some(frame @ Frame::Ok(_)) | Some(frame @ Frame::Error { .. }) => Ok(Some(frame)),
        Some(other) => {
            inbox.push_back(other);
            Ok(None)
        }
        None => Ok(None),
    }
}

fn decide(op: &Op, action: &str, request: &Permission) -> Result<Option<Frame>, Failure> {
    op.decide(action, &request.decline()).map(|()| None)
}

fn menu(request: &Permission) -> String {
    let mut menu = format!(
        "Permission requested: {} ({})\n",
        request.title, request.tool_call_id
    );
    for (index, option) in request.options.iter().enumerate() {
        menu.push_str(&format!("{}) {}\n", index + 1, option.name));
    }
    menu.push_str("0) Cancel\nChoice: ");
    menu
}

enum Choice {
    Decide(Decision),
    Again,
}

fn choice(line: &str, request: &Permission) -> Choice {
    let line = line.trim();
    if line.is_empty() {
        return Choice::Decide(Decision::Cancel);
    }
    match line.parse::<usize>() {
        Ok(0) => Choice::Decide(Decision::Cancel),
        Ok(index) if index <= request.options.len() => {
            Choice::Decide(Decision::Select(request.options[index - 1].id.clone()))
        }
        _ => Choice::Again,
    }
}
