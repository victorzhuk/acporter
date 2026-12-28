//! The live operator board: a keyboard-only operator view over the snapshot
//! and history replies of the daemon, with worker control operations
//! addressed by display id when the daemon advertises them.

mod data;
mod editor;
mod keys;
mod link;
mod model;
mod terminal;
mod theme;
mod update;
mod view;

pub(crate) use data::{clean, hostile};

use std::{
    env, io,
    io::IsTerminal,
    path::PathBuf,
    time::{Duration, Instant},
};

use ratatui::crossterm::event::{self, Event, KeyEventKind};

use link::Link;
use model::{Action, Demand, Model, View};
use terminal::{ExitSignals, Screen, terminal_error};
use theme::Theme;

use crate::{endpoint, help};

const WAKE: Duration = Duration::from_millis(250);

pub fn run(args: &[&str]) -> Result<(), (i32, String)> {
    let all = match args {
        [] => false,
        ["--all"] => true,
        _ => return Err((2, help::usage_error("board"))),
    };
    if !io::stdout().is_terminal() {
        return Err((1, "the board needs a terminal".to_owned()));
    }
    let scope = if all {
        None
    } else {
        let cwd = env::current_dir()
            .map_err(|error| (1, format!("cannot read the working directory: {error}")))?;
        let workspace = cwd
            .to_str()
            .ok_or_else(|| (1, crate::cli::CWD_UTF8_ERROR.to_owned()))?;
        Some(workspace.to_owned())
    };
    let socket =
        endpoint::socket_path(|name| env::var_os(name)).map_err(|error| (1, error.to_string()))?;
    let signals = ExitSignals::install()
        .map_err(|error| (1, format!("cannot install signal handlers: {error}")))?;
    let mut screen =
        Screen::enter().map_err(|error| (1, format!("cannot use the terminal: {error}")))?;
    let result = drive(&mut screen, &signals, scope, socket, all);
    drop(screen);
    drop(signals);
    result
}

/// One pass of the board loop: drain the replies, connect and send the due
/// requests, draw when dirty, and poll dynamically until the next eligible
/// timer or input.
fn drive(
    screen: &mut Screen,
    signals: &ExitSignals,
    cwd: Option<String>,
    socket: PathBuf,
    all: bool,
) -> Result<(), (i32, String)> {
    let terminal = screen
        .terminal
        .as_mut()
        .expect("the terminal lives for the whole session");
    let mut link = Link::new(socket);
    let mut model = Model::new(all);
    model.theme = Theme::from_env();
    let size = terminal.size().map_err(terminal_error)?;
    model.resize(size.width, size.height);
    let mut dirty = true;
    let mut resized = false;
    let mut last_drawn_size: Option<(u16, u16)> = None;
    loop {
        if signals.requested() {
            return Ok(());
        }
        let now = Instant::now();
        // The replies are drained before any queued request is written, so
        // an observable disconnect or instance change revokes the queued
        // control instead of writing it to a dead or replaced backend.
        if link.drain(&mut model, now) {
            dirty = true;
        }
        if signals.requested() {
            return Ok(());
        }
        for demand in model.due_requests(now) {
            match demand {
                Demand::Connect => {
                    link.connect(&mut model, now);
                    dirty = true;
                }
                Demand::Peers => {
                    let available = model.peers.available;
                    let load_state = model.peers.load_state;
                    let error = model.peers.error.is_some();
                    link.send(&mut model, Demand::Peers, cwd.clone(), Instant::now());
                    dirty |= !model.connection.connected
                        || model.peers.available != available
                        || model.peers.load_state != load_state
                        || model.peers.error.is_some() != error;
                }
                other => {
                    let history_loading =
                        matches!(&other, Demand::Page(_)) && model.view == View::History;
                    let control = matches!(
                        &other,
                        Demand::Interrupt(_)
                            | Demand::Kill(_)
                            | Demand::Message(_, _)
                            | Demand::PeerSend(_, _)
                    );
                    let connected = model.connection.connected;
                    link.send(&mut model, other, cwd.clone(), Instant::now());
                    dirty |=
                        history_loading || control || (connected && !model.connection.connected);
                }
            }
        }
        if model.tick(Instant::now()) {
            dirty = true;
        }
        if dirty {
            let size = terminal.size().map_err(terminal_error)?;
            model.resize(size.width, size.height);
            if resized && last_drawn_size == Some((size.width, size.height)) {
                terminal.clear().map_err(terminal_error)?;
            }
            terminal
                .draw(|frame| view::render(&model, frame))
                .map_err(terminal_error)?;
            last_drawn_size = Some((size.width, size.height));
            resized = false;
            dirty = false;
        }
        let now = Instant::now();
        let cap = if link.has_in_flight() {
            WAKE
        } else {
            Duration::from_secs(1)
        };
        let wait = model
            .next_due(now)
            .map_or(cap, |due| cap.min(due.saturating_duration_since(now)));
        let mut pending = match poll_event(wait, signals)? {
            Some(ready) => ready,
            None => return Ok(()),
        };
        while pending {
            if signals.requested() {
                return Ok(());
            }
            let event = match read_event(signals)? {
                Some(event) => event,
                None => return Ok(()),
            };
            if signals.requested() {
                return Ok(());
            }
            let quit = match event {
                Event::Key(key) if key.kind == KeyEventKind::Press => {
                    dirty = true;
                    model.handle(key) == Action::Quit
                }
                Event::Resize(width, height) => {
                    model.resize(width, height);
                    dirty = true;
                    resized = true;
                    false
                }
                Event::Paste(text) => {
                    dirty = true;
                    model.handle_paste(&text);
                    false
                }
                _ => false,
            };
            if quit {
                return Ok(());
            }
            pending = match poll_event(Duration::ZERO, signals)? {
                Some(ready) => ready,
                None => return Ok(()),
            };
        }
    }
}

fn poll_event(wait: Duration, signals: &ExitSignals) -> Result<Option<bool>, (i32, String)> {
    loop {
        if signals.requested() {
            return Ok(None);
        }
        match event::poll(wait) {
            Ok(ready) => return Ok(Some(ready)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                if signals.requested() {
                    return Ok(None);
                }
            }
            Err(error) => return Err(terminal_error(error)),
        }
    }
}

fn read_event(signals: &ExitSignals) -> Result<Option<Event>, (i32, String)> {
    loop {
        match event::read() {
            Ok(event) => return Ok(Some(event)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                if signals.requested() {
                    return Ok(None);
                }
            }
            Err(error) => return Err(terminal_error(error)),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::time::Instant;

    use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use serde_json::{Value, json};

    use super::model::{ControlBinding, MainLine, Model};

    pub(super) fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    pub(super) fn ctrl(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::CONTROL)
    }

    pub(super) fn worker(id: u64, source: Option<&str>, state: &str) -> Value {
        let mut worker = json!({
            "id": id,
            "source": source,
            "workspace": null,
            "label": null,
            "state": state,
            "turnAgeMs": null,
            "permissionWaitMs": null,
            "lastActivityMs": null,
            "lastOutcome": null,
            "resources": {
                "memoryBytes": null,
                "cpuUsec": null,
                "cpuUtil": null,
                "ageMs": null,
                "state": "unavailable",
            },
        });
        if let Some(source) = source {
            worker["source"] = json!(source);
        }
        worker
    }

    pub(super) fn f8() -> Value {
        let mut pi = worker(3, Some("pi"), "busy");
        pi["turnAgeMs"] = json!(80000);
        pi["lastActivityMs"] = json!(5000);
        pi["lastOutcome"] = json!("end_turn");
        pi["resources"] = json!({
            "memoryBytes": 1048576,
            "cpuUsec": 1200000,
            "cpuUtil": 0.12,
            "ageMs": 1000,
            "state": "ok",
        });
        let mut codex = worker(7, Some("codex"), "busy");
        codex["turnAgeMs"] = json!(95000);
        codex["permissionWaitMs"] = json!(80000);
        codex["lastActivityMs"] = json!(90000);
        let starting = worker(9, None, "starting");
        json!({
            "v": 1,
            "instance": "a1",
            "sampleAgeMs": 1000,
            "scope": { "workspace": "key", "label": "own/proj" },
            "limits": { "maxSessions": 16 },
            "slots": { "used": 3, "pendingStarts": 1 },
            "workers": [pi, codex, starting],
            "traffic": {
                "ipc": {
                    "in": { "bytes": 507, "frames": 4 },
                    "out": { "bytes": 538, "frames": 8 },
                },
                "acp": {
                    "in": { "bytes": 1542, "frames": 11 },
                    "out": { "bytes": 611, "frames": 5 },
                },
            },
            "turns": { "completed": 12, "outcomes": {} },
            "history": { "state": "ok", "retainedBytes": 0, "lastError": null },
            "exporter": {
                "mode": "noop",
                "failed": 0,
                "rejected": 0,
                "partial": 0,
                "lastError": null,
            },
            "engines": [],
            "sources": ["codex", "pi"],
        })
    }

    pub(super) fn page_value(from: u64, to: u64, cursor: Option<&str>, rule: &str) -> Value {
        let mut rows = Vec::new();
        for minute in (from..to).rev() {
            rows.push(json!({
                "at": minute * 60,
                "state": "data",
                "turns": 3,
            }));
        }
        rows.push(json!({ "at": from * 60, "state": "gap", "reason": "storage" }));
        json!({
            "v": 1,
            "workspace": null,
            "from": from,
            "to": to,
            "rows": rows,
            "findings": [{
                "at": from * 60,
                "detector": "runtime",
                "rule": rule,
                "severity": "warning",
                "source": "codex",
                "workspace": null,
                "label": null,
                "evidence": { "worker": 7 },
            }],
            "cursor": cursor,
        })
    }

    pub(super) fn model_with_f8() -> (Model, Instant) {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&f8(), now);
        (model, now)
    }

    pub(super) fn binding(model: &Model, worker: u64) -> ControlBinding {
        ControlBinding {
            generation: model.connection.control_generation,
            instance: model.live.instance.clone(),
            worker,
        }
    }

    pub(super) fn visible_ids(model: &Model) -> Vec<u64> {
        model
            .visible_lines()
            .iter()
            .filter_map(|line| match line {
                MainLine::Worker(index) => Some(model.live.rows[*index].id),
                _ => None,
            })
            .collect()
    }

    pub(super) fn worker_of_controller(
        id: u64,
        source: Option<&str>,
        state: &str,
        controller: Option<&str>,
    ) -> Value {
        let mut worker = worker(id, source, state);
        worker["controller"] = match controller {
            Some(name) => json!(name),
            None => Value::Null,
        };
        worker
    }

    pub(super) fn grouped() -> Value {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(3, Some("pi"), "busy", Some("agy")),
            worker_of_controller(7, Some("codex"), "busy", Some("codex")),
            worker_of_controller(9, None, "starting", None),
        ]);
        // resolve_selection prefers the waiting worker 7.
        value["workers"][1]["permissionWaitMs"] = json!(80000);
        value
    }

    pub(super) fn grouped_model() -> Model {
        let mut model = Model::new(false);
        model.connected(Instant::now());
        model.apply_snapshot(&grouped(), Instant::now());
        model
    }

    pub(super) fn line_names(model: &Model) -> Vec<String> {
        model
            .visible_lines()
            .iter()
            .map(|line| match line {
                MainLine::Header(name) => format!("header:{name}"),
                MainLine::Worker(index) => format!("worker:{}", model.live.rows[*index].id),
            })
            .collect()
    }
}
