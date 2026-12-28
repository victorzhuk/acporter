//! The analyst reads: `telemetry`, `history` and `events` over the
//! shared client. Grammar and query validity are checked offline, so a
//! malformed call never reaches the daemon; runtime failures print the
//! command and a static refusal code, never daemon detail. `--json`
//! keeps the daemon's `ok` value as one compact line; otherwise the
//! safe human projection prints on terminals and redirects alike.

use std::env;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::board::clean;
use crate::client::{CallError, Client, ConnectError};
use crate::endpoint;
use crate::help;
use crate::ipc::Request;

/// Budget of one analyst read; every analyst operation is a bounded
/// daemon call.
const CALL: Duration = Duration::from_secs(60);

/// The default events lookback when `--from` is omitted: one hour
/// before the window end.
pub(crate) const EVENT_LOOKBACK_MS: u64 = 60 * 60 * 1000;

/// The largest events window, mirrored from the daemon contract.
pub(crate) const EVENT_MAX_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;

/// The event limit bounds, mirrored from the daemon contract.
pub(crate) const EVENT_MAX_LIMIT: u64 = 2000;

/// The static failures of reading the current directory; the error of
/// the operating system is never echoed.
const CWD_ERROR: &str = "cannot read the working directory";
const CWD_UTF8_ERROR: &str = "the working directory is not valid UTF-8";

/// One flag of an analyst command: its name and whether it takes a
/// value.
type Flag = (&'static str, bool);

const TELEMETRY_FLAGS: [Flag; 2] = [("--all", false), ("--workspace", true)];

const HISTORY_FLAGS: [Flag; 9] = [
    ("--all", false),
    ("--workspace", true),
    ("--source", true),
    ("--agent", true),
    ("--controller", true),
    ("--from", true),
    ("--to", true),
    ("--limit", true),
    ("--cursor", true),
];

const EVENTS_FLAGS: [Flag; 12] = [
    ("--all", false),
    ("--workspace", true),
    ("--from", true),
    ("--to", true),
    ("--source", true),
    ("--agent", true),
    ("--controller", true),
    ("--instance", true),
    ("--worker", true),
    ("--kind", true),
    ("--limit", true),
    ("--cursor", true),
];

/// The string filters every command refuses when empty, mirroring the
/// daemon's non-empty-string fields.
const EMPTY_CHECKS_HISTORY: [&str; 4] = ["--source", "--agent", "--controller", "--cursor"];
const EMPTY_CHECKS_EVENTS: [&str; 6] = [
    "--source",
    "--agent",
    "--controller",
    "--instance",
    "--kind",
    "--cursor",
];

/// The parsed flags of one invocation, in order, each at most once.
struct Given {
    flags: Vec<(&'static str, Option<String>)>,
}

impl Given {
    fn value(&self, name: &str) -> Option<&str> {
        self.flags
            .iter()
            .find(|(flag, _)| *flag == name)
            .and_then(|(_, value)| value.as_deref())
    }

    fn present(&self, name: &str) -> bool {
        self.flags.iter().any(|(flag, _)| *flag == name)
    }

    fn number(&self, name: &str) -> Result<Option<u64>, ()> {
        match self.value(name) {
            None => Ok(None),
            Some(text) => text.parse::<u64>().map(Some).map_err(|_| ()),
        }
    }
}

/// Parses the command's flags: each known flag at most once, values
/// verbatim (a flag-looking value stays data), no operands. The
/// `--json` marker is refused even as a value: the output mode
/// belongs before the command, never inside filter data.
fn parse(args: &[&str], flags: &[Flag]) -> Result<Given, ()> {
    let mut given = Given {
        flags: Vec::with_capacity(args.len()),
    };
    let mut values = args.iter();
    while let Some(arg) = values.next() {
        let Some(&(name, takes_value)) = flags.iter().find(|&&(name, _)| name == *arg) else {
            return Err(());
        };
        if given.present(name) {
            return Err(());
        }
        let value = if takes_value {
            match values.next() {
                Some(&"--json") => return Err(()),
                Some(value) => Some(value.to_owned()),
                None => return Err(()),
            }
        } else {
            None
        };
        given.flags.push((name, value.map(str::to_owned)));
    }
    Ok(given)
}

/// The scope of one read: `--all` and `--workspace` exclude each other
/// and the workspace path must be a non-empty string.
fn scope(given: &Given, command: &str) -> Result<(bool, Option<String>), (i32, String)> {
    let failed = || Err((2, help::usage_error(command)));
    let all = given.present("--all");
    let workspace = given.value("--workspace");
    if all && workspace.is_some() {
        return failed();
    }
    if workspace.is_some_and(str::is_empty) {
        return failed();
    }
    Ok((all, workspace.map(|path| path.to_owned())))
}

/// The workspace selector of one request: `--all` reads every
/// workspace, an absolute path selects it, a relative path joins the
/// current directory, and without either the current directory is
/// read.
fn selector(all: bool, workspace: Option<String>) -> Result<Option<String>, (i32, String)> {
    if all {
        return Ok(None);
    }
    let Some(path) = workspace else {
        return text_path(directory()?).map(Some);
    };
    if Path::new(&path).is_absolute() {
        return Ok(Some(path));
    }
    // The daemon only names absolute paths, so a relative selection
    // travels as the caller's path under the caller's directory.
    let mut dir = directory()?;
    dir.push(&path);
    text_path(dir).map(Some)
}

/// The current directory; the error of the operating system is never
/// echoed.
fn directory() -> Result<PathBuf, (i32, String)> {
    env::current_dir().map_err(|_| (1, CWD_ERROR.to_owned()))
}

/// A path as text; anything the operating system handed over that is
/// not valid UTF-8 stays a static failure.
fn text_path(path: PathBuf) -> Result<String, (i32, String)> {
    path.into_os_string()
        .into_string()
        .map_err(|_| (1, CWD_UTF8_ERROR.to_owned()))
}

fn telemetry_request(args: &[&str]) -> Result<Request, (i32, String)> {
    let given = parse(args, &TELEMETRY_FLAGS).map_err(|()| (2, help::usage_error("telemetry")))?;
    let (all, workspace) = scope(&given, "telemetry")?;
    Ok(Request::AnalystSnapshot {
        cwd: selector(all, workspace)?,
    })
}

fn history_request(args: &[&str]) -> Result<Request, (i32, String)> {
    let given = parse(args, &HISTORY_FLAGS).map_err(|()| (2, help::usage_error("history")))?;
    let (all, workspace) = scope(&given, "history")?;
    if EMPTY_CHECKS_HISTORY
        .iter()
        .any(|name| given.present(name) && given.value(name).is_none_or(str::is_empty))
    {
        return Err((2, help::usage_error("history")));
    }
    let from = given
        .number("--from")
        .map_err(|()| (2, help::usage_error("history")))?;
    let to = given
        .number("--to")
        .map_err(|()| (2, help::usage_error("history")))?;
    let limit = given
        .number("--limit")
        .map_err(|()| (2, help::usage_error("history")))?;
    let cursor = given.value("--cursor").map(str::to_owned);
    if cursor.is_some() && (from.is_some() || to.is_some() || limit.is_some()) {
        return Err((2, help::usage_error("history")));
    }
    if from.zip(to).is_some_and(|(from, to)| from > to) {
        return Err((2, help::usage_error("history")));
    }
    Ok(Request::AnalystHistory {
        cwd: selector(all, workspace)?,
        workspace: None,
        source: given.value("--source").map(str::to_owned),
        agent: given.value("--agent").map(str::to_owned),
        controller: given.value("--controller").map(str::to_owned),
        from,
        to,
        cursor,
        limit,
    })
}

fn events_request(args: &[&str]) -> Result<Request, (i32, String)> {
    let command = "events";
    let given = parse(args, &EVENTS_FLAGS).map_err(|()| (2, help::usage_error(command)))?;
    let (all, workspace) = scope(&given, command)?;
    let failed = || Err((2, help::usage_error(command)));
    if EMPTY_CHECKS_EVENTS
        .iter()
        .any(|name| given.present(name) && given.value(name).is_none_or(str::is_empty))
    {
        return failed();
    }
    let numbered = |name: &str| {
        given
            .number(name)
            .map_err(|()| (2, help::usage_error(command)))
    };
    let from = numbered("--from")?;
    let to = numbered("--to")?;
    let limit = numbered("--limit")?;
    let worker = numbered("--worker")?;
    let cursor = given.value("--cursor").map(str::to_owned);
    if worker == Some(0) {
        return failed();
    }
    if worker.is_some() && !given.present("--instance") {
        return failed();
    }
    if cursor.is_some() && (from.is_some() || to.is_some() || limit.is_some()) {
        return failed();
    }
    if cursor.is_some() {
        return Ok(Request::Events {
            cwd: selector(all, workspace)?.map(PathBuf::from),
            workspace: None,
            from: 0,
            to: None,
            source: given.value("--source").map(str::to_owned),
            agent: given.value("--agent").map(str::to_owned),
            controller: given.value("--controller").map(str::to_owned),
            instance: given.value("--instance").map(str::to_owned),
            worker,
            kind: given.value("--kind").map(str::to_owned),
            limit: 0,
            cursor,
        });
    }
    if limit.is_some_and(|limit| limit == 0 || limit > EVENT_MAX_LIMIT) {
        return failed();
    }
    let now = now_ms().map_err(|error| (1, error))?;
    if events_window_error(from, to, now) {
        return failed();
    }
    let (start, _) = events_window(from, to, now);
    Ok(Request::Events {
        cwd: selector(all, workspace)?.map(PathBuf::from),
        workspace: None,
        from: start,
        to,
        source: given.value("--source").map(str::to_owned),
        agent: given.value("--agent").map(str::to_owned),
        controller: given.value("--controller").map(str::to_owned),
        instance: given.value("--instance").map(str::to_owned),
        worker,
        kind: given.value("--kind").map(str::to_owned),
        limit: limit.unwrap_or(0),
        cursor: None,
    })
}

/// The effective events window: the explicit `to`, else now, and the
/// explicit `from`, else one hour before the end.
pub(crate) fn events_window(from: Option<u64>, to: Option<u64>, now: u64) -> (u64, u64) {
    let end = to.unwrap_or(now);
    let start = from.unwrap_or(end.saturating_sub(EVENT_LOOKBACK_MS));
    (start, end)
}

/// Whether an events window breaks the contract before any contact:
/// the effective end precedes the start, or the span exceeds 24 hours.
/// Shared with the telemetry bridge.
pub(crate) fn events_window_error(from: Option<u64>, to: Option<u64>, now: u64) -> bool {
    let (start, end) = events_window(from, to, now);
    end < start || end - start > EVENT_MAX_WINDOW_MS
}

/// Unix milliseconds; the daemon still validates every window, so an
/// unreadable clock only shifts the default lookback.
fn now_ms() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|span| span.as_millis() as u64)
        .map_err(|_| "cannot read the system clock".to_owned())
}

/// Runs one analyst read: grammar first, then the socket, then the
/// daemon call.
pub fn run(command: &str, args: &[&str], json: bool) -> Result<(), (i32, String)> {
    let request = match command {
        "telemetry" => telemetry_request(args)?,
        "history" => history_request(args)?,
        _ => events_request(args)?,
    };
    let socket = endpoint::socket_path(|name| env::var_os(name))
        .map_err(|_| (1, code_line(command, "daemon_unavailable")))?;
    let client = Client::connect(&socket, CALL)
        .map_err(|error| (1, code_line(command, &connect_code(&error))))?;
    let value = client
        .call(request, CALL)
        .map_err(|error| (1, code_line(command, &call_code(&error))))?;
    let line = if json {
        serde_json::to_string(&value).expect("ok values are valid JSON")
    } else {
        match command {
            "telemetry" => telemetry_text(&value),
            "history" => history_text(&value),
            _ => events_text(&value),
        }
    };
    crate::cli::print_result(&line)
}

/// `<command>: <code>`: the static code of one operational failure.
pub(crate) fn code_line(command: &str, code: &str) -> String {
    format!("{command}: {code}")
}

/// The static codes an analyst surface may print: the daemon's read
/// refusals and the client's own transport failures. Any other text,
/// including a foreign daemon's code, collapses to `daemon_error`.
pub(crate) fn read_code(code: &str) -> &str {
    if matches!(
        code,
        "busy"
            | "unsupported_version"
            | "invalid_request"
            | "invalid_workspace"
            | "unknown_workspace"
            | "foreign_cursor"
            | "expired_cursor"
            | "history_unavailable"
            | "journal_unavailable"
            | "daemon_timeout"
            | "daemon_unavailable"
            | "daemon_error"
    ) {
        code
    } else {
        "daemon_error"
    }
}

/// The static code of a refused connection; the refusal code passes
/// the shared allowlist.
fn connect_code(error: &ConnectError) -> String {
    match error {
        ConnectError::Refused { code, .. } => read_code(code).to_owned(),
        ConnectError::Closed | ConnectError::Io(_) => "daemon_unavailable".to_owned(),
    }
}

fn call_code(error: &CallError) -> String {
    match error {
        CallError::Fault { code, .. } => read_code(code).to_owned(),
        CallError::Timeout => "daemon_timeout".to_owned(),
        CallError::Closed | CallError::Io(_) => "daemon_unavailable".to_owned(),
    }
}

/// A count reading; absent members print only through their own
/// presence checks, never as invented zeros.
fn count(value: &Value, key: &str) -> u64 {
    value.get(key).and_then(Value::as_u64).unwrap_or(0)
}

/// A string reading cleaned for output; missing and null print as `-`.
fn text(value: &Value, key: &str) -> String {
    match value.get(key).and_then(Value::as_str) {
        Some(text) => clean(text),
        None => "-".to_owned(),
    }
}

/// `k:v` pairs of a JSON object; absent and empty print as `-`.
fn pairs(value: Option<&Value>) -> String {
    let Some(map) = value.and_then(Value::as_object) else {
        return "-".to_owned();
    };
    if map.is_empty() {
        return "-".to_owned();
    }
    map.iter()
        .map(|(key, value)| format!("{}:{}", clean(key), number(value)))
        .collect::<Vec<_>>()
        .join(",")
}

/// One JSON number as text; anything else stays `-`.
fn number(value: &Value) -> String {
    match value.as_u64() {
        Some(number) => number.to_string(),
        None => match value {
            Value::Number(number) => number.to_string(),
            _ => "-".to_owned(),
        },
    }
}

/// The live snapshot as text: scope, slots, turns and outcomes,
/// rejections, coverage, history and journal state, engines.
fn telemetry_text(value: &Value) -> String {
    let Some(object) = value.as_object() else {
        return json_line(value);
    };
    let Some(scope_value) = object.get("scope") else {
        return json_line(value);
    };
    let mut lines = vec![format!("Scope: {}", text(scope_value, "label"))];
    if let Some(slots) = object.get("slots") {
        lines.push(format!(
            "Slots: used={} pending={}",
            count(slots, "used"),
            count(slots, "pendingStarts")
        ));
    }
    if let Some(turns) = object.get("turns") {
        lines.push(format!(
            "Turns: completed={} outcomes={}",
            count(turns, "completed"),
            pairs(turns.get("outcomes"))
        ));
    }
    if let Some(rejections) = object.get("rejections") {
        lines.push(format!("Rejections: {}", pairs(Some(rejections))));
    }
    if let Some(coverage) = object.get("coverage") {
        let mut line = format!(
            "Coverage: lost={} overflow={}",
            count(coverage, "lost"),
            count(coverage, "overflow")
        );
        if let Some(labels) = coverage.get("labels") {
            line.push_str(&format!(" labels={}", number(labels)));
        }
        if let Some(tools) = coverage.get("tools") {
            line.push_str(&format!(" tools={}", number(tools)));
        }
        line.push_str(&format!(" sequence={}", count(coverage, "sequence")));
        lines.push(line);
    }
    if let Some(history) = object.get("history") {
        lines.push(format!(
            "History: {} retainedBytes={} lastError={}",
            text(history, "state"),
            count(history, "retainedBytes"),
            text(history, "lastError")
        ));
        if let Some(journal) = history.get("journal") {
            lines.push(format!(
                "Journal: {} retainedBytes={} dropped={} gaps={} lastError={}",
                text(journal, "state"),
                count(journal, "retainedBytes"),
                count(journal, "dropped"),
                count(journal, "gaps"),
                text(journal, "lastError")
            ));
        }
    }
    for engine in object
        .get("engines")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        lines.push(format!(
            "Engine: {} {} findings={} dropped={} gaps={}",
            text(engine, "name"),
            text(engine, "state"),
            count(engine, "findings"),
            count(engine, "dropped"),
            count(engine, "gaps")
        ));
    }
    lines.join("\n")
}

/// The history page as text: one row per minute, then findings, then
/// the continuation cursor when the page has one.
fn history_text(value: &Value) -> String {
    let Some(object) = value.as_object() else {
        return json_line(value);
    };
    let Some(rows) = object.get("rows").and_then(Value::as_array) else {
        return json_line(value);
    };
    let mut lines: Vec<String> = Vec::new();
    for row in rows {
        let Some(at) = row.get("at").and_then(Value::as_u64) else {
            return json_line(value);
        };
        if row.get("state").and_then(Value::as_str) == Some("gap") {
            lines.push(format!("{} * * * gap={}", at / 60, text(row, "reason")));
            continue;
        }
        lines.push(format!(
            "{} {} {} {} turns={} outcomes={} tools={} rejections={}",
            at / 60,
            star(row, "source"),
            star(row, "agent"),
            star(row, "controller"),
            count(row, "turns"),
            pairs(row.get("outcomes")),
            pairs(row.get("tools")),
            pairs(row.get("rejections")),
        ));
    }
    for finding in object
        .get("findings")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        let mut line = format!(
            "Finding: {} {}/{} {} {} {}",
            count(finding, "at"),
            text(finding, "detector"),
            text(finding, "rule"),
            text(finding, "severity"),
            star(finding, "source"),
            workspace(finding),
        );
        if let Some(evidence) = finding.get("evidence") {
            let pairs = pairs(Some(evidence));
            if pairs != "-" {
                line.push_str(&format!(" evidence={pairs}"));
            }
        }
        lines.push(line);
    }
    if let Some(cursor) = object.get("cursor").and_then(Value::as_str) {
        lines.push(format!("Cursor: {}", clean(cursor)));
    }
    if lines.is_empty() {
        return "No history rows in this window.".to_owned();
    }
    lines.join("\n")
}

/// The events page as text: one line per event with its daemon
/// instance, then coverage, then the continuation cursor.
fn events_text(value: &Value) -> String {
    let Some(object) = value.as_object() else {
        return json_line(value);
    };
    let Some(events) = object.get("events").and_then(Value::as_array) else {
        return json_line(value);
    };
    let mut lines: Vec<String> = Vec::new();
    for event in events {
        let at = match event.get("at").and_then(Value::as_str) {
            Some(at) => clean(at),
            None => number(&event.get("atMs").cloned().unwrap_or(Value::Null)),
        };
        lines.push(format!(
            "{} {} {} {} {} {} {} instance={}",
            count(event, "seq"),
            at,
            text(event, "kind"),
            dash(event, "source"),
            dash(event, "agent"),
            match event.get("worker").and_then(Value::as_u64) {
                Some(worker) => worker.to_string(),
                None => "-".to_owned(),
            },
            dash(event, "outcome"),
            dash(event, "instance"),
        ));
    }
    if let Some(coverage) = object.get("coverage") {
        lines.push(format!(
            "Coverage: gaps={} lost={} retainedFrom={}",
            count(coverage, "gaps"),
            match coverage.get("lost") {
                Some(lost @ Value::Number(_)) => number(lost),
                _ => "-".to_owned(),
            },
            match object.get("retainedFrom") {
                Some(from @ Value::Number(_)) => number(from),
                _ => "-".to_owned(),
            }
        ));
    }
    if let Some(cursor) = object.get("cursor").and_then(Value::as_str) {
        lines.push(format!("Cursor: {}", clean(cursor)));
    }
    if lines.is_empty() {
        return "No events in this window.".to_owned();
    }
    lines.join("\n")
}

/// A label reading, `*` when absent: the unattributed marker of the
/// history grammar.
fn star(value: &Value, key: &str) -> String {
    match value.get(key).and_then(Value::as_str) {
        Some(text) => clean(text),
        None => "*".to_owned(),
    }
}

/// A label reading, `-` when absent.
fn dash(value: &Value, key: &str) -> String {
    match value.get(key).and_then(Value::as_str) {
        Some(text) => clean(text),
        None => "-".to_owned(),
    }
}

/// The approved display label of a finding's workspace, or its opaque
/// key; never a path.
fn workspace(finding: &Value) -> String {
    let label = finding
        .get("label")
        .and_then(Value::as_str)
        .filter(|label| !label.is_empty());
    let key = finding.get("workspace").and_then(Value::as_str);
    match (label, key) {
        (Some(label), _) => clean(label),
        (None, Some(key)) => clean(key),
        _ => "*".to_owned(),
    }
}

/// One compact JSON line for a shape the projection does not know, so
/// nothing is invented.
fn json_line(value: &Value) -> String {
    serde_json::to_string(value).expect("ok values are valid JSON")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request_of(command: &str, args: &[&str]) -> Request {
        match command {
            "telemetry" => telemetry_request(args).unwrap(),
            "history" => history_request(args).unwrap(),
            _ => events_request(args).unwrap(),
        }
    }

    fn refused(command: &str, args: &[&str]) {
        let error = match command {
            "telemetry" => telemetry_request(args),
            "history" => history_request(args),
            _ => events_request(args),
        }
        .expect_err("the grammar refuses these args");
        assert_eq!(error.0, 2);
        assert!(error.1.starts_with("invalid arguments. Usage: acporter"));
    }

    #[test]
    fn telemetry_scopes_map_to_the_snapshot_selector() {
        assert_eq!(
            request_of("telemetry", &["--all"]),
            Request::AnalystSnapshot { cwd: None }
        );
        assert_eq!(
            request_of("telemetry", &["--workspace", "/w"]),
            Request::AnalystSnapshot {
                cwd: Some("/w".to_owned())
            }
        );
        refused("telemetry", &["--all", "--workspace", "/w"]);
        refused("telemetry", &["--workspace", ""]);
        refused("telemetry", &["--workspace", "--json"]);
        refused("telemetry", &["--bogus"]);
        refused("telemetry", &["--workspace"]);
        refused("telemetry", &["--all", "--all"]);
        refused("telemetry", &["extra"]);
    }

    #[test]
    fn history_filters_reject_mixed_paging_offline() {
        assert_eq!(
            request_of(
                "history",
                &[
                    "--all",
                    "--source",
                    "peer",
                    "--agent",
                    "a",
                    "--controller",
                    "c",
                    "--from",
                    "5",
                    "--to",
                    "6",
                    "--limit",
                    "7"
                ]
            ),
            Request::AnalystHistory {
                cwd: None,
                workspace: None,
                source: Some("peer".to_owned()),
                agent: Some("a".to_owned()),
                controller: Some("c".to_owned()),
                from: Some(5),
                to: Some(6),
                cursor: None,
                limit: Some(7),
            }
        );
        refused("history", &["--cursor", "t1", "--from", "5"]);
        refused("history", &["--cursor", "t1", "--limit", "5"]);
        refused("history", &["--from", "-1"]);
        refused("history", &["--source", ""]);
        refused("history", &["--source", "--json"]);
        refused("history", &["--agent"]);
        refused("history", &["--from", "6", "--to", "5"]);
        let equal = request_of("history", &["--all", "--from", "5", "--to", "5"]);
        let Request::AnalystHistory { from, to, .. } = equal else {
            panic!("history expected");
        };
        assert_eq!((from, to), (Some(5), Some(5)));
    }

    #[test]
    fn only_the_json_marker_is_refused_as_a_value() {
        let request = request_of("history", &["--source", "--all"]);
        let Request::AnalystHistory { source, .. } = request else {
            panic!("history expected");
        };
        assert_eq!(
            source.as_deref(),
            Some("--all"),
            "a flag-looking filter value stays data"
        );
    }

    #[test]
    fn events_window_and_identity_rules_hold_offline() {
        let request = request_of(
            "events",
            &["--from", "1000", "--to", "2000", "--limit", "5"],
        );
        let Request::Events {
            from, to, limit, ..
        } = request
        else {
            panic!("events expected");
        };
        assert_eq!((from, to, limit), (1000, Some(2000), 5));
        refused("events", &["--from", "2000", "--to", "1000"]);
        request_of("events", &["--from", "0", "--to", "86400000"]);
        refused("events", &["--from", "0", "--to", "86400001"]);
        refused("events", &["--limit", "0"]);
        refused("events", &["--limit", "2001"]);
        refused("events", &["--worker", "2"]);
        refused("events", &["--worker", "0", "--instance", "i"]);
        refused("events", &["--cursor", "t1", "--to", "5"]);
        refused("events", &["--instance", ""]);
        refused("events", &["--kind", "--json"]);
        let now = now_ms().expect("the test clock reads");
        refused(
            "events",
            &["--from", &now.saturating_sub(25 * 3600 * 1000).to_string()],
        );
        refused(
            "events",
            &["--from", &now.saturating_add(3_600_000).to_string()],
        );
        request_of(
            "events",
            &["--to", &now.saturating_add(1_800_000).to_string()],
        );
    }

    #[test]
    fn events_cursor_pages_carry_only_scope_and_filters() {
        let request = request_of(
            "events",
            &[
                "--cursor",
                "t1",
                "--instance",
                "i",
                "--worker",
                "1",
                "--kind",
                "k",
            ],
        );
        let Request::Events {
            from,
            to,
            limit,
            cursor,
            instance,
            worker,
            ..
        } = request
        else {
            panic!("events expected");
        };
        assert_eq!((from, to, limit), (0, None, 0));
        assert_eq!(cursor.as_deref(), Some("t1"));
        assert_eq!(instance.as_deref(), Some("i"));
        assert_eq!(worker, Some(1));
    }

    #[test]
    fn telemetry_text_uses_the_safe_projection() {
        let value = json!({
            "scope": {"workspace": "abc", "label": "proj/one"},
            "slots": {"used": 2, "pendingStarts": 1},
            "turns": {"completed": 3, "outcomes": {"cancelled": 1, "end_turn": 2}},
            "rejections": {"capacity": 1, "busy": 0},
            "coverage": {"lost": 0, "overflow": 4, "sequence": 9},
            "history": {
                "state": "ok", "retainedBytes": 12, "lastError": null,
                "journal": {"state": "ok", "retainedBytes": 5, "dropped": 1, "gaps": 2, "lastError": null}
            },
            "engines": [{"name": "slow", "state": "ready", "findings": 1, "dropped": 0, "gaps": 0}],
        });
        assert_eq!(
            telemetry_text(&value),
            "Scope: proj/one\nSlots: used=2 pending=1\nTurns: completed=3 outcomes=cancelled:1,end_turn:2\nRejections: capacity:1,busy:0\nCoverage: lost=0 overflow=4 sequence=9\nHistory: ok retainedBytes=12 lastError=-\nJournal: ok retainedBytes=5 dropped=1 gaps=2 lastError=-\nEngine: slow ready findings=1 dropped=0 gaps=0"
        );
    }

    #[test]
    fn pairs_clean_hostile_map_keys() {
        let value = json!({"ok\u{7}\u{202E}": 2});
        assert_eq!(pairs(Some(&value)), "ok\u{FFFD}\u{FFFD}:2");
    }

    #[test]
    fn history_text_renders_rows_findings_and_cursor() {
        let value = json!({
            "rows": [
                {"at": 120, "state": "data", "source": "peer", "agent": null, "controller": null,
                 "turns": 2, "outcomes": {"end_turn": 2},
                 "tools": {"bash.completed": 1}, "rejections": {"capacity": 0, "busy": 0}},
                {"at": 180, "state": "gap", "reason": "lost"},
            ],
            "findings": [
                {"at": 150, "detector": "slow", "rule": "no_progress", "severity": "info",
                 "source": "peer", "workspace": "abc", "label": "proj/one", "evidence": {"turns": 2}},
            ],
            "cursor": "t9",
        });
        assert_eq!(
            history_text(&value),
            "2 peer * * turns=2 outcomes=end_turn:2 tools=bash.completed:1 rejections=capacity:0,busy:0\n3 * * * gap=lost\nFinding: 150 slow/no_progress info peer proj/one evidence=turns:2\nCursor: t9"
        );
    }

    #[test]
    fn events_text_renders_rows_coverage_and_cursor() {
        let value = json!({
            "events": [
                {"seq": 7, "at": "2026-01-01T00:00:07Z", "kind": "turn_ended", "source": "peer",
                 "agent": "probe", "worker": 1, "outcome": "end_turn", "instance": "aaaa-bbbb"},
                {"seq": 8, "atMs": 5, "kind": "capacity", "source": null, "agent": null,
                 "worker": null, "outcome": null},
            ],
            "retainedFrom": 45,
            "coverage": {"gaps": 1, "lost": 3},
            "cursor": null,
        });
        assert_eq!(
            events_text(&value),
            "7 2026-01-01T00:00:07Z turn_ended peer probe 1 end_turn instance=aaaa-bbbb\n8 5 capacity - - - - instance=-\nCoverage: gaps=1 lost=3 retainedFrom=45"
        );
        assert_eq!(
            events_text(&json!({"events": []})),
            "No events in this window."
        );
    }

    #[test]
    fn unexpected_shapes_keep_their_json() {
        assert_eq!(
            telemetry_text(&json!({"unexpected": true})),
            "{\"unexpected\":true}"
        );
        assert_eq!(history_text(&json!({"rows": 5})), "{\"rows\":5}");
        assert_eq!(events_text(&json!(3)), "3");
    }

    #[test]
    fn empty_pages_name_the_window() {
        assert_eq!(
            history_text(&json!({"rows": [], "findings": []})),
            "No history rows in this window."
        );
    }

    #[test]
    fn fault_codes_follow_the_shared_allowlist() {
        for code in [
            "busy",
            "unsupported_version",
            "invalid_request",
            "invalid_workspace",
            "unknown_workspace",
            "foreign_cursor",
            "expired_cursor",
            "history_unavailable",
            "journal_unavailable",
            "daemon_timeout",
            "daemon_unavailable",
            "daemon_error",
        ] {
            assert_eq!(read_code(code), code, "a supported code keeps its name");
        }
        for code in ["MARK_CODE_9f2a", "", "mystery", "denied:/probe/path"] {
            assert_eq!(read_code(code), "daemon_error", "code {code:?}");
        }
        assert_eq!(
            call_code(&CallError::Fault {
                code: "MARK_CALL_LEAK".to_owned(),
                message: "MARK_CALL_WORDS".to_owned(),
            }),
            "daemon_error"
        );
        assert_eq!(
            call_code(&CallError::Fault {
                code: "expired_cursor".to_owned(),
                message: String::new(),
            }),
            "expired_cursor",
            "an allowed code stays itself"
        );
        assert_eq!(
            connect_code(&ConnectError::Refused {
                code: "MARK_CONNECT_LEAK".to_owned(),
                message: String::new(),
            }),
            "daemon_error"
        );
        assert_eq!(
            connect_code(&ConnectError::Refused {
                code: "unknown_workspace".to_owned(),
                message: "MARK_CONNECT_WORDS".to_owned(),
            }),
            "unknown_workspace",
            "the allowed handshake refusal keeps its static code without detail"
        );
        assert_eq!(
            connect_code(&ConnectError::Refused {
                code: "busy".to_owned(),
                message: String::new(),
            }),
            "busy",
            "an allowed handshake refusal stays itself"
        );
    }
}
