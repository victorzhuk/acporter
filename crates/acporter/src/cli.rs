//! One-shot CLI commands over the shared client: spawn, send, close,
//! status, agents. Errors come back bare; `main` renders the `acporter:`
//! line. On a terminal the results are human text; everywhere else, and
//! with the global `--json` prefix, they stay one compact JSON line.

use std::collections::VecDeque;
use std::env;
use std::fs::OpenOptions;
use std::io::{self, BufRead as _, BufReader, IsTerminal as _, Write as _};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use session::acp::{Decision, Permission};

use crate::board::{clean, hostile};
use crate::client::{CALL, Client, Failure, Frame, Op, TURN};
use crate::endpoint;
use crate::help;
use crate::ipc::Request;

/// How often the permission wait checks for a terminal frame.
const POLL: Duration = Duration::from_millis(200);

const CHOOSE_AGAIN: &str = "Choose a listed number.\n";

/// The diagnostic for a working directory the wire cannot carry as UTF-8.
pub(crate) const CWD_UTF8_ERROR: &str = "the working directory is not valid UTF-8";

/// Where a result goes: people read text on a terminal, everywhere
/// else the compact JSON line is kept.
#[derive(Clone, Copy)]
enum Output {
    Human,
    Json,
}

const COLUMNS: [&str; 6] = [
    "SOURCE",
    "STATE",
    "AGENT",
    "MODEL",
    "MEMORY (B)",
    "CPU (us)",
];

pub fn run(command: &str, args: &[&str], json: bool) -> Result<(), (i32, String)> {
    // Only the exact leading `--fleet`, `--role`, `--agent` and
    // `--source` pairs of `spawn` and the leading `--fleet` pair of
    // `agents` are selections; a flag-looking word in the prompt
    // position stays data.
    let (fleet, role, agent, pin, all, wait_secs, args) = match command {
        "spawn" => {
            let mut fleet = None;
            let mut role = None;
            let mut agent = None;
            let mut pin = None;
            let mut rest = args;
            loop {
                match rest {
                    ["--fleet", value, tail @ ..] => {
                        if fleet.is_some() || !session::registry::valid_fleet_name(value) {
                            return Err((2, help::usage_error(command)));
                        }
                        fleet = Some((*value).to_owned());
                        rest = tail;
                    }
                    ["--role", value, tail @ ..] => {
                        if role.is_some() || value.is_empty() {
                            return Err((2, help::usage_error(command)));
                        }
                        role = Some((*value).to_owned());
                        rest = tail;
                    }
                    ["--agent", value, tail @ ..] => {
                        if agent.is_some() || value.is_empty() {
                            return Err((2, help::usage_error(command)));
                        }
                        agent = Some((*value).to_owned());
                        rest = tail;
                    }
                    ["--source", value, tail @ ..] => {
                        if pin.is_some() || value.is_empty() {
                            return Err((2, help::usage_error(command)));
                        }
                        pin = Some((*value).to_owned());
                        rest = tail;
                    }
                    _ => break,
                }
            }
            if (agent.is_some() && role.is_some()) || (pin.is_some() && agent.is_none()) {
                return Err((2, help::usage_error(command)));
            }
            (fleet, role, agent, pin, false, None, rest)
        }
        "agents" => {
            let mut fleet = None;
            let mut rest = args;
            while let ["--fleet", value, tail @ ..] = rest {
                if fleet.is_some() || !session::registry::valid_fleet_name(value) {
                    return Err((2, help::usage_error(command)));
                }
                fleet = Some((*value).to_owned());
                rest = tail;
            }
            (fleet, None, None, None, false, None, rest)
        }
        "peers" | "peer-send" => {
            let mut fleet = None;
            let mut all = false;
            let mut wait_secs = None;
            let mut rest = args;
            loop {
                match rest {
                    ["--all", tail @ ..] => {
                        if all {
                            return Err((2, help::usage_error(command)));
                        }
                        all = true;
                        rest = tail;
                    }
                    ["--fleet", value, tail @ ..] => {
                        if fleet.is_some() || !session::registry::valid_fleet_name(value) || all {
                            return Err((2, help::usage_error(command)));
                        }
                        fleet = Some((*value).to_owned());
                        rest = tail;
                    }
                    ["--wait", value, tail @ ..] if command == "peer-send" => {
                        if wait_secs.is_some()
                            || value.is_empty()
                            || !value.bytes().all(|b| b.is_ascii_digit())
                        {
                            return Err((2, help::usage_error(command)));
                        }
                        let Ok(parsed) = value.parse::<u64>() else {
                            return Err((2, help::usage_error(command)));
                        };
                        if parsed > crate::daemon::omp_mesh::MAX_WAIT_SECS {
                            return Err((2, help::usage_error(command)));
                        }
                        wait_secs = Some(parsed);
                        rest = tail;
                    }
                    [flag, ..] if flag.starts_with('-') => {
                        return Err((2, help::usage_error(command)));
                    }
                    _ => break,
                }
            }
            if all && fleet.is_some() {
                return Err((2, help::usage_error(command)));
            }
            (fleet, None, None, None, all, wait_secs, rest)
        }
        _ => (None, None, None, None, false, None, args),
    };
    match (command, args, agent.is_some()) {
        // An empty source names no profile; the grammar refuses it
        // offline like an empty option value.
        ("spawn", [source, _], false) if !source.is_empty() => {}
        ("peer-send", [peer, prompt], false) if !peer.is_empty() && !prompt.is_empty() => {}
        ("spawn", [_], true)
        | ("send", [_, _], _)
        | ("close", [_], _)
        | ("status", [], _)
        | ("status", [_], _)
        | ("agents", [], _)
        | ("peers", [], _)
        | ("reload", [], _) => {}
        _ => return Err((2, help::usage_error(command))),
    }
    let workspace = if matches!(command, "agents" | "reload")
        || (matches!(command, "peers" | "peer-send") && all)
    {
        None
    } else if matches!(command, "peers" | "peer-send") {
        let cwd = env::current_dir().map_err(|error| {
            (
                1,
                format!("invalid_workspace: cannot read the working directory: {error}"),
            )
        })?;
        Some(
            cwd.to_str()
                .ok_or_else(|| (1, format!("invalid_workspace: {CWD_UTF8_ERROR}")))?
                .to_owned(),
        )
    } else {
        let cwd = env::current_dir()
            .map_err(|error| (1, format!("cannot read the working directory: {error}")))?;
        Some(
            cwd.to_str()
                .ok_or_else(|| (1, CWD_UTF8_ERROR.to_owned()))?
                .to_owned(),
        )
    };
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let client = Client::connect(&socket, CALL).map_err(|error| (1, error.to_string()))?;
    let output = if json || !io::stdout().is_terminal() {
        Output::Json
    } else {
        Output::Human
    };
    match (command, args) {
        ("peers", []) => simple(
            &client,
            Request::Peers {
                cwd: workspace,
                fleet,
            },
            if all { peers_table_all } else { peers_table },
            output,
        ),
        ("peer-send", [peer, prompt]) => peer_send(
            &client,
            workspace.as_deref(),
            fleet.as_deref(),
            peer,
            prompt,
            wait_secs,
            output,
        ),
        ("spawn", [source, prompt]) if agent.is_none() => turn(
            &client,
            Request::Spawn {
                cwd: workspace.clone().expect("scoped command"),
                source: Some(source.to_string()),
                role,
                agent: None,
                fleet,
                prompt: prompt.to_string(),
            },
            true,
            workspace.as_deref().expect("scoped command"),
            output,
        ),
        ("spawn", [prompt]) => turn(
            &client,
            Request::Spawn {
                cwd: workspace.clone().expect("scoped command"),
                source: pin,
                role: None,
                agent,
                fleet,
                prompt: prompt.to_string(),
            },
            true,
            workspace.as_deref().expect("scoped command"),
            output,
        ),
        ("agents", []) => simple(&client, Request::Agents { fleet }, agents_table, output),
        ("reload", []) => simple(&client, Request::Reload, reload_line, output),
        ("send", [handle, prompt]) => turn(
            &client,
            Request::Send {
                cwd: workspace.clone().expect("scoped command"),
                handle: handle.to_string(),
                prompt: prompt.to_string(),
            },
            false,
            workspace.as_deref().expect("scoped command"),
            output,
        ),
        ("close", [handle]) => simple(
            &client,
            Request::Close {
                cwd: workspace.clone().expect("scoped command"),
                handle: handle.to_string(),
            },
            close_line,
            output,
        ),
        ("status", []) => simple(
            &client,
            Request::Status {
                cwd: workspace.clone().expect("scoped command"),
                handle: None,
            },
            status_table,
            output,
        ),
        ("status", [handle]) => simple(
            &client,
            Request::Status {
                cwd: workspace.clone().expect("scoped command"),
                handle: Some(handle.to_string()),
            },
            status_table,
            output,
        ),
        _ => Err((2, help::usage_error(command))),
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
    output: Output,
) -> Result<(), (i32, String)> {
    let op = client
        .request_with_progress(request, io::stderr().is_terminal())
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
            Frame::Ok(value) => return emit_turn(client, &value, claim, workspace, output),
            Frame::Error { message, .. } => return Err((1, message)),
            Frame::Update(update) => progress(&update),
            Frame::Permission {
                action, request, ..
            } => {
                if let Some(frame) = choose(&op, tty.as_mut(), &action, &request, &mut inbox)
                    .map_err(|error| (1, error.to_string()))?
                {
                    match frame {
                        Frame::Ok(value) => {
                            return emit_turn(client, &value, claim, workspace, output);
                        }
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
    output: Output,
) -> Result<(), (i32, String)> {
    let line = match output {
        Output::Json => json_line(value),
        Output::Human => turn_text(value),
    };
    let handle = claim
        .then(|| value.get("handle").and_then(Value::as_str))
        .flatten();
    if let Some(handle) = handle {
        client
            .claim(workspace, handle)
            .map_err(|error| (1, format!("cannot claim the session: {error}")))?;
    }
    if let Err(error) = print_result(&line) {
        if let Some(handle) = handle {
            let _ = client.call(
                Request::Close {
                    cwd: workspace.to_owned(),
                    handle: handle.to_owned(),
                },
                CALL,
            );
        }
        return Err(error);
    }
    Ok(())
}

fn simple(
    client: &Client,
    request: Request,
    render: fn(&Value) -> String,
    output: Output,
) -> Result<(), (i32, String)> {
    let value = client
        .call(request, CALL)
        .map_err(|error| (1, error.to_string()))?;
    let line = match output {
        Output::Json => json_line(&value),
        Output::Human => render(&value),
    };
    print_result(&line)
}

/// One compact JSON line for the machine surface of a result.
fn json_line(value: &Value) -> String {
    serde_json::to_string(value).expect("ok values are valid JSON")
}

/// The turn result as text: the handle when this result carries one,
/// the stop reason, then the answer with its line breaks kept.
fn turn_text(value: &Value) -> String {
    // The daemon's turn shape: a string stopReason, with handle and
    // answer as strings when they appear; any other shape keeps its
    // JSON so no fields are invented.
    let string_or_absent = |key: &str| value.get(key).is_none_or(Value::is_string);
    let Some(stop) = value
        .get("stopReason")
        .and_then(Value::as_str)
        .filter(|_| string_or_absent("handle") && string_or_absent("answer"))
    else {
        return json_line(value);
    };
    let handle = value.get("handle").and_then(Value::as_str);
    let answer = value.get("answer").and_then(Value::as_str);
    let mut text = String::new();
    if let Some(handle) = handle {
        text.push_str("Handle: ");
        text.push_str(&clean(handle));
        text.push('\n');
    }
    text.push_str("Stop: ");
    text.push_str(&clean(stop));
    text.push_str("\n\n");
    match answer {
        Some("") | None => text.push_str("(no answer)"),
        Some(answer) => text.push_str(&answer_text(answer)),
    }
    text
}

/// Clean with line breaks kept: an answer may span lines but carries
/// no control or bidi-directional characters.
fn answer_text(answer: &str) -> String {
    answer
        .chars()
        .map(|c| {
            if c == '\n' || !hostile(c) {
                c
            } else {
                '\u{FFFD}'
            }
        })
        .collect()
}

/// One session table row as rendered cells; missing and null readings
/// print as `-` while zero stays visible.
fn row(session: &Value) -> [String; 6] {
    [
        cell(session, "source"),
        cell(session, "state"),
        cell(session, "agent"),
        cell(session, "model"),
        number(session, "memoryBytes"),
        number(session, "cpuUsec"),
    ]
}

fn cell(session: &Value, key: &str) -> String {
    match session.get(key).and_then(Value::as_str) {
        Some(text) => clean(text),
        None => "-".to_owned(),
    }
}

fn number(session: &Value, key: &str) -> String {
    match session.get(key) {
        Some(number @ Value::Number(_)) => number.to_string(),
        _ => "-".to_owned(),
    }
}

/// The sessions of one status reply as a compact table; any other
/// shape keeps its JSON so nothing is invented.
fn status_table(value: &Value) -> String {
    let Some(sessions) = value.get("sessions").and_then(Value::as_array) else {
        return json_line(value);
    };
    if sessions.is_empty() {
        return "No sessions in this workspace.".to_owned();
    }
    let rows: Vec<[String; 6]> = sessions.iter().map(row).collect();
    let mut widths = [0usize; 6];
    for (column, heading) in COLUMNS.iter().enumerate() {
        widths[column] = heading.chars().count();
    }
    for cells in &rows {
        for (column, cell) in cells.iter().enumerate() {
            widths[column] = widths[column].max(cell.chars().count());
        }
    }
    let mut table = String::new();
    for cells in std::iter::once(COLUMNS.map(str::to_owned)).chain(rows) {
        for (column, cell) in cells.iter().enumerate() {
            if column > 0 {
                table.push_str("  ");
            }
            table.push_str(cell);
            if column < 5 {
                for _ in cell.chars().count()..widths[column] {
                    table.push(' ');
                }
            }
        }
        table.push('\n');
    }
    table.pop();
    table
}

const AGENT_COLUMNS: [&str; 4] = ["AGENT", "STATE", "BINDINGS", "DESCRIPTION"];

fn reload_line(value: &Value) -> String {
    let agents = value.get("agents").and_then(Value::as_u64).unwrap_or(0);
    let sources = value.get("sources").and_then(Value::as_u64).unwrap_or(0);
    let fleets = value.get("fleets").and_then(Value::as_u64).unwrap_or(0);
    format!("Reloaded: {agents} agents, {sources} sources, {fleets} fleets.")
}

/// The agent catalog as a compact table with the sources line; any
/// other shape keeps its JSON so nothing is invented.
pub(crate) fn agents_table(value: &Value) -> String {
    let Some(agents) = value.get("agents").and_then(Value::as_array) else {
        return json_line(value);
    };
    let Some(sources) = value.get("sources").and_then(Value::as_array) else {
        return json_line(value);
    };
    let mut table = if agents.is_empty() {
        "No agents are defined.".to_owned()
    } else {
        let rows: Vec<[String; 4]> = agents.iter().map(agent_row).collect();
        let mut widths = [0usize; 4];
        for (column, heading) in AGENT_COLUMNS.iter().enumerate() {
            widths[column] = heading.chars().count();
        }
        for cells in &rows {
            for (column, cell) in cells.iter().enumerate() {
                widths[column] = widths[column].max(cell.chars().count());
            }
        }
        let mut table = String::new();
        for cells in std::iter::once(AGENT_COLUMNS.map(str::to_owned)).chain(rows) {
            for (column, cell) in cells.iter().enumerate() {
                if column > 0 {
                    table.push_str("  ");
                }
                table.push_str(cell);
                if column < 3 {
                    for _ in cell.chars().count()..widths[column] {
                        table.push(' ');
                    }
                }
            }
            table.push('\n');
        }
        table.pop();
        table
    };
    table.push_str("\nSources: ");
    let sources = sources
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<&str>>()
        .join(", ");
    table.push_str(&sources);
    table
}

/// The state of one agent catalog row: `disabled` outranks `unavailable`,
/// which outranks `read-only`, which outranks `enabled`.
pub(crate) fn agent_state(agent: &Value) -> &'static str {
    if agent.get("disabled") == Some(&Value::Bool(true)) {
        "disabled"
    } else if agent.get("eligible") == Some(&Value::Bool(false)) {
        "unavailable"
    } else if agent.get("readOnly") == Some(&Value::Bool(true)) {
        "read-only"
    } else {
        "enabled"
    }
}

/// One agent catalog row for the agents table.
fn agent_row(agent: &Value) -> [String; 4] {
    let state = agent_state(agent);
    let bindings = agent
        .get("binds")
        .and_then(Value::as_array)
        .map(|bindings| {
            bindings
                .iter()
                .filter_map(|binding| binding.get("source").and_then(Value::as_str))
                .collect::<Vec<&str>>()
                .join(", ")
        })
        .filter(|list| !list.is_empty())
        .unwrap_or_else(|| "-".to_owned());
    [
        cell(agent, "name"),
        state.to_owned(),
        bindings,
        cell(agent, "description"),
    ]
}

/// `Session closed.` for the broker's empty reply; any other shape
/// keeps its JSON.
fn close_line(value: &Value) -> String {
    match value.as_object() {
        Some(map) if map.is_empty() => "Session closed.".to_owned(),
        _ => json_line(value),
    }
}

const PEER_COLUMNS: [&str; 5] = ["PEER", "WORKSPACE", "STATUS", "SUBAGENTS", "TITLE"];

fn peers_table(value: &Value) -> String {
    render_peers(value, "No peers in this workspace.")
}

fn peers_table_all(value: &Value) -> String {
    render_peers(value, "No live peers.")
}

fn render_peers(value: &Value, empty: &str) -> String {
    let Some(peers) = value.get("peers").and_then(Value::as_array) else {
        return json_line(value);
    };
    if peers.is_empty() {
        return empty.to_owned();
    }
    let rows: Vec<[String; 5]> = peers
        .iter()
        .map(|peer| {
            [
                cell(peer, "peer"),
                cell(peer, "workspaceLabel"),
                cell(peer, "status"),
                number(peer, "subagents"),
                cell(peer, "title"),
            ]
        })
        .collect();
    let mut widths = [0usize; 5];
    for (column, heading) in PEER_COLUMNS.iter().enumerate() {
        widths[column] = heading.chars().count();
    }
    for cells in &rows {
        for (column, cell) in cells.iter().enumerate() {
            widths[column] = widths[column].max(cell.chars().count());
        }
    }
    let mut table = String::new();
    for cells in std::iter::once(PEER_COLUMNS.map(str::to_owned)).chain(rows) {
        for (column, cell) in cells.iter().enumerate() {
            if column > 0 {
                table.push_str("  ");
            }
            table.push_str(cell);
            if column < 4 {
                for _ in cell.chars().count()..widths[column] {
                    table.push(' ');
                }
            }
        }
        table.push('\n');
    }
    table.pop();
    table
}

fn peer_send(
    client: &Client,
    workspace: Option<&str>,
    fleet: Option<&str>,
    peer: &str,
    prompt: &str,
    wait_secs: Option<u64>,
    output: Output,
) -> Result<(), (i32, String)> {
    let op = client
        .peer_send_for_fleet(workspace, fleet, peer, prompt, wait_secs)
        .map_err(|error| (1, error.to_string()))?;
    let wait = wait_secs.unwrap_or(crate::daemon::omp_mesh::DEFAULT_WAIT_SECS);
    let deadline = Instant::now() + Duration::from_secs(wait.saturating_add(60));
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err((1, "the daemon did not answer in time".to_owned()));
        }
        match op
            .next(deadline - now)
            .map_err(|error| (1, error.to_string()))?
        {
            Some(Frame::Ok(value)) => return emit_peer_send(&value, output),
            Some(Frame::Error { message, .. }) => return Err((1, message)),
            Some(_) => {}
            None => return Err((1, "the daemon did not answer in time".to_owned())),
        }
    }
}

fn emit_peer_send(value: &Value, output: Output) -> Result<(), (i32, String)> {
    let outcome = value.get("outcome").and_then(Value::as_str).unwrap_or("");
    let ok = matches!(outcome, "replied" | "no_reply");
    match output {
        Output::Json => {
            print_result(&json_line(value))?;
            if ok { Ok(()) } else { Err((1, String::new())) }
        }
        Output::Human => match outcome {
            "replied" => {
                let truncated = value.get("truncated") == Some(&Value::Bool(true));
                let reply = value
                    .get("reply")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let header = if truncated {
                    "Outcome: replied (truncated)"
                } else {
                    "Outcome: replied"
                };
                if reply.is_empty() {
                    print_result(&format!("{header}\n\n(no reply text)"))
                } else {
                    print_result(&format!("{header}\n\n{}", answer_text(reply)))
                }
            }
            "no_reply" => {
                let reason = value
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                print_result(&format!("Outcome: no_reply ({})", clean(reason)))
            }
            "rejected" => {
                let reason = value
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let detail = value
                    .get("detail")
                    .and_then(Value::as_str)
                    .unwrap_or("rejected");
                Err((
                    1,
                    format!("peer-send rejected ({}): {}", clean(reason), clean(detail)),
                ))
            }
            "unconfirmed" => {
                let reason = value
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let warning = value
                    .get("warning")
                    .and_then(Value::as_str)
                    .unwrap_or(crate::daemon::omp_mesh::UNCONFIRMED_WARNING);
                Err((
                    1,
                    format!(
                        "peer-send unconfirmed ({}): {}",
                        clean(reason),
                        clean(warning)
                    ),
                ))
            }
            _ => Err((1, json_line(value))),
        },
    }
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
            eprintln!("Thought: {}", clean(text));
        }
        Some("tool_call") => {
            let label = update
                .get("title")
                .and_then(Value::as_str)
                .or_else(|| update.get("toolCallId").and_then(Value::as_str))
                .unwrap_or_default();
            let status = update.get("status").and_then(Value::as_str);
            eprintln!("{}", tool_line(label, status));
        }
        _ => {}
    }
}

/// One progress line for a tool call: label and status are
/// provider-controlled and carry no controls or bidi marks.
fn tool_line(label: &str, status: Option<&str>) -> String {
    match status {
        Some(status) => format!("Tool: {} [{}]", clean(label), clean(status)),
        None => format!("Tool: {}", clean(label)),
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
        "Permission: {} ({})\n",
        clean(&request.title),
        clean(&request.tool_call_id)
    );
    for (index, option) in request.options.iter().enumerate() {
        menu.push_str(&format!("{}) {}\n", index + 1, clean(&option.name)));
    }
    menu.push_str("0) Cancel\nChoice (Enter cancels): ");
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn human_turns_show_handle_stop_and_answer() {
        let text = turn_text(&json!({
            "handle": "ab", "stopReason": "end_turn", "answer": "one\ntwo"
        }));
        assert_eq!(text, "Handle: ab\nStop: end_turn\n\none\ntwo");
    }

    #[test]
    fn human_sends_omit_the_handle() {
        let text = turn_text(&json!({"stopReason": "end_turn", "answer": "hi"}));
        assert_eq!(text, "Stop: end_turn\n\nhi");
    }

    #[test]
    fn human_turns_scrub_control_characters() {
        let text = turn_text(&json!({
            "handle": "a\u{7}b",
            "stopReason": "end\u{1b}turn",
            "answer": "x\u{1b}y\nz"
        }));
        assert_eq!(
            text,
            "Handle: a\u{FFFD}b\nStop: end\u{FFFD}turn\n\nx\u{FFFD}y\nz"
        );
        let text = turn_text(&json!({"stopReason": "end_turn", "answer": "x\u{202e}y\nz"}));
        assert_eq!(text, "Stop: end_turn\n\nx\u{FFFD}y\nz");
    }

    #[test]
    fn human_turns_name_the_empty_answer() {
        let text = turn_text(&json!({
            "handle": "ab", "stopReason": "cancelled", "answer": ""
        }));
        assert_eq!(text, "Handle: ab\nStop: cancelled\n\n(no answer)");
        let text = turn_text(&json!({"handle": "ab", "stopReason": "end_turn"}));
        assert_eq!(text, "Handle: ab\nStop: end_turn\n\n(no answer)");
    }

    #[test]
    fn human_turns_keep_json_for_unexpected_shapes() {
        assert_eq!(
            turn_text(&json!({"unexpected": true})),
            "{\"unexpected\":true}"
        );
        assert_eq!(turn_text(&json!("end_turn")), "\"end_turn\"");
        assert_eq!(turn_text(&json!({"answer": "hi"})), "{\"answer\":\"hi\"}");
        assert_eq!(
            turn_text(&json!({"stopReason": 3, "answer": "hi"})),
            "{\"stopReason\":3,\"answer\":\"hi\"}"
        );
        assert_eq!(
            turn_text(&json!({"stopReason": "end_turn", "handle": 5})),
            "{\"stopReason\":\"end_turn\",\"handle\":5}"
        );
        assert_eq!(
            turn_text(&json!({"stopReason": "end_turn", "answer": 7})),
            "{\"stopReason\":\"end_turn\",\"answer\":7}"
        );
    }

    #[test]
    fn the_status_table_aligns_and_marks_missing_readings() {
        let value = json!({"sessions": [
            {"source": "peer", "state": "idle", "agent": null, "model": null, "memoryBytes": 0, "cpuUsec": null},
            {
                "source": "a-very-long-source-name",
                "state": "busy",
                "agent": "probe",
                "model": "flash-x",
                "memoryBytes": 1048576,
                "cpuUsec": 42
            },
            {"source": "omp", "state": "idle"}
        ]});
        let table = status_table(&value);
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(
            lines[0],
            "SOURCE                   STATE  AGENT  MODEL    MEMORY (B)  CPU (us)"
        );
        assert_eq!(
            lines[1],
            "peer                     idle   -      -        0           -"
        );
        assert_eq!(
            lines[2],
            "a-very-long-source-name  busy   probe  flash-x  1048576     42"
        );
        assert_eq!(
            lines[3],
            "omp                      idle   -      -        -           -"
        );
    }

    #[test]
    fn the_status_table_reports_the_empty_workspace() {
        assert_eq!(
            status_table(&json!({"sessions": []})),
            "No sessions in this workspace."
        );
    }

    #[test]
    fn the_status_table_keeps_json_for_unexpected_shapes() {
        assert_eq!(
            status_table(&json!({"unexpected": true})),
            "{\"unexpected\":true}"
        );
    }

    #[test]
    fn the_agents_table_ranks_the_state_column() {
        fn cells(row: &str) -> Vec<&str> {
            row.split("  ")
                .map(str::trim)
                .filter(|cell| !cell.is_empty())
                .collect()
        }
        let value = json!({
            "agents": [
                {"name": "off", "description": "D", "disabled": true, "eligible": true,
                 "binds": [{"source": "peer", "set": []}]},
                {"name": "stuck", "description": "D", "eligible": false,
                 "binds": [{"source": "peer", "set": []}]},
                {"name": "frozen", "description": "D", "readOnly": true, "eligible": true,
                 "binds": [{"source": "peer", "set": []}]},
                {"name": "ready", "description": "D",
                 "binds": [{"source": "omp", "set": []}, {"source": "peer", "set": []}]}
            ],
            "sources": ["omp", "peer"]
        });
        let table = agents_table(&value);
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.last(), Some(&"Sources: omp, peer"), "{table}");
        let states: Vec<&str> = lines[1..5].iter().map(|row| cells(row)[1]).collect();
        assert_eq!(states, ["disabled", "unavailable", "read-only", "enabled"]);
        assert_eq!(
            cells(lines[4]),
            ["ready", "enabled", "omp, peer", "D"],
            "{table}"
        );
        assert_eq!(
            agents_table(&json!({"agents": [], "sources": ["omp"]})),
            "No agents are defined.\nSources: omp"
        );
        assert_eq!(
            agents_table(&json!({"unexpected": true})),
            "{\"unexpected\":true}"
        );
    }

    #[test]
    fn human_close_falls_back_to_json() {
        assert_eq!(close_line(&json!({})), "Session closed.");
        assert_eq!(close_line(&json!({"closed": true})), "{\"closed\":true}");
    }

    #[test]
    fn tool_progress_scrubs_label_and_status() {
        assert_eq!(
            tool_line("Run \u{202e}tests", Some("run\u{202c}ning\u{7}")),
            "Tool: Run \u{FFFD}tests [run\u{FFFD}ning\u{FFFD}]"
        );
        assert_eq!(tool_line("call\u{200f}2", None), "Tool: call\u{FFFD}2");
    }

    #[test]
    fn the_status_table_scrubs_hostile_cells() {
        let value = json!({"sessions": [
            {"source": "pe\u{202e}er\u{200f}", "state": "idle\u{7}", "memoryBytes": 0, "cpuUsec": null}
        ]});
        let table = status_table(&value);
        assert!(table.contains("pe\u{FFFD}er\u{FFFD}"), "{table}");
        assert!(table.contains("idle\u{FFFD}"), "{table}");
        assert!(
            !table.contains('\u{202e}') && !table.contains('\u{200f}') && !table.contains('\u{7}'),
            "{table}"
        );
    }

    #[test]
    fn the_permission_menu_scrubs_hostile_labels() {
        use session::acp::PermissionOption;
        let request = Permission::new(
            "call\u{200f}2".to_owned(),
            "Run \u{202e}tests".to_owned(),
            vec![PermissionOption {
                id: "allow".to_owned(),
                name: "\u{061c}allow once".to_owned(),
                kind: "allow_once".to_owned(),
            }],
        );
        let menu = menu(&request);
        assert!(
            menu.starts_with("Permission: Run \u{FFFD}tests (call\u{FFFD}2)\n"),
            "{menu}"
        );
        assert!(menu.contains("1) \u{FFFD}allow once\n"), "{menu}");
        assert!(
            menu.ends_with("0) Cancel\nChoice (Enter cancels): "),
            "{menu}"
        );
        assert!(
            !menu.contains('\u{202e}') && !menu.contains('\u{200f}') && !menu.contains('\u{061c}'),
            "{menu}"
        );
    }

    #[test]
    fn human_turns_and_status_rows_ignore_turn_telemetry() {
        let bare = json!({"handle": "ab", "stopReason": "end_turn", "answer": "hi"});
        let mut with = bare.clone();
        with["turnTelemetry"] = json!({
            "spawnMs": 12, "firstUpdateMs": null, "turnMs": 900,
            "cpuUsec": 7, "memoryBytes": 1, "usageSource": "acp_context",
            "usage": {"contextUsed": 1, "contextSize": 2, "cost": null}
        });
        assert_eq!(turn_text(&with), turn_text(&bare));
        assert_eq!(turn_text(&with), "Handle: ab\nStop: end_turn\n\nhi");

        let session = json!({
            "source": "peer", "state": "idle", "agent": null, "model": null,
            "memoryBytes": 5, "cpuUsec": 7,
            "turnTelemetry": {"turnMs": 9, "usageSource": "none", "usage": null}
        });
        let mut stripped = session.clone();
        stripped
            .as_object_mut()
            .expect("an object")
            .remove("turnTelemetry");
        assert_eq!(row(&session), row(&stripped));
        assert_eq!(
            row(&session),
            [
                String::from("peer"),
                String::from("idle"),
                String::from("-"),
                String::from("-"),
                String::from("5"),
                String::from("7")
            ]
        );
    }
}
