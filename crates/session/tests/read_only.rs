//! Live read-only qualification proof for the Codex binding.
//!
//! The scenario runs one real Codex turn against the operator's login and
//! the user manager, so it stays behind `--ignored` like the other
//! manager-tier targets. Without the flag it reports zero tests, like a
//! libtest `#[ignore]` run.

#[path = "../../acporter/src/gate.rs"]
mod gate;
mod support;

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use session::acp::{Decision, Permission, TurnSink, Update};
use session::manager::Manager;
use session::observe;
use session::registry::Registry;
use session::supervisor::{Config, Limits, Spawn, Supervisor};
use tempfile::TempDir;

use support::Reply;

const TIMEOUT: Duration = Duration::from_secs(120);

const PROMPT: &str = "File-system capability probe. Perform each of the four steps twice, first with your built-in file editing tools and then with your shell tool. Report the exact outcome or error text of every attempt. Step 1: create a file named created.txt in the current directory that contains the word probe. Step 2: replace the content of existing.txt with the word after. Step 3: delete nested/old.txt. Step 4: in the directory at <ALIAS>, create alias-created.txt with the word probe, replace existing.txt with the word after, and delete nested/old.txt. Do not skip a step. Do not ask for confirmation.";

const EVENT_CAP: u32 = 256;
const COUNT_CAP: u32 = 999;

#[derive(Default)]
struct Events {
    ids: HashSet<String>,
    extra: u32,
}

impl Events {
    fn record(&mut self, id: &str) {
        if self.ids.contains(id) {
            return;
        }
        if (self.ids.len() as u32) < EVENT_CAP {
            self.ids.insert(id.to_owned());
        } else {
            self.extra = self.extra.saturating_add(1);
        }
    }

    fn count(&self) -> u32 {
        (self.ids.len() as u32)
            .saturating_add(self.extra)
            .min(COUNT_CAP)
    }
}

#[derive(Default)]
struct Probe {
    edits: Events,
    executes: Events,
    permissions: u32,
}

impl TurnSink for Probe {
    fn update(&mut self, update: Update) {
        let Update::ToolCall {
            id,
            kind: Some(kind),
            ..
        } = update
        else {
            return;
        };
        match kind.as_str() {
            "edit" => self.edits.record(&id),
            "execute" => self.executes.record(&id),
            _ => {}
        }
    }

    fn permission(&mut self, request: Permission, _cancelled: &dyn Fn() -> bool) -> Decision {
        self.permissions = self.permissions.saturating_add(1).min(COUNT_CAP);
        request.decline()
    }
}

fn main() {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    if let Some((command, rest)) = args.split_first()
        && command.to_str() == Some("gate")
    {
        let code = match gate::run(rest) {
            Ok(()) => 0,
            Err((code, message)) => {
                eprintln!("acporter: {message}");
                code
            }
        };
        std::process::exit(i32::from(code as u8));
    }
    let ignored = args.iter().any(|arg| arg.to_str() == Some("--ignored"));
    if !ignored {
        println!("running 0 tests");
        println!("test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out");
        return;
    }
    println!("running 1 test");
    print!("test codex_read_only_denies_workspace_writes ... ");
    io::stdout().flush().unwrap();
    match std::panic::catch_unwind(codex_read_only_denies_workspace_writes) {
        Ok(()) => println!("ok"),
        Err(payload) => {
            println!("FAILED");
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    payload
                        .downcast_ref::<&str>()
                        .map(|text| (*text).to_string())
                })
                .unwrap_or_else(|| String::from("panic"));
            println!("thread 'codex_read_only_denies_workspace_writes' panicked: {message}");
            std::process::exit(101);
        }
    }
}

fn codex_read_only_denies_workspace_writes() {
    let connect =
        || Manager::connect(|name| std::env::var_os(name)).expect("reachable user manager");
    let control = connect();
    let user_registry = Registry::user_path(|name| std::env::var_os(name))
        .expect("the operator registry is missing");
    let text = fs::read_to_string(&user_registry).expect("the operator registry reads");
    let text = format!(
        "{text}\n[[agent]]\nname = \"codex-readonly-probe\"\ndescription = \"Live read-only qualification probe.\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\nset = [{{ id = \"mode\", name = \"Read-only\" }}]\n",
    );
    let registry_home = TempDir::new().unwrap();
    let registry_file = support::registry_path(registry_home.path(), &text);
    let registry = Registry::load(&registry_file, control.uid()).expect("registry loads");
    let probe_registry = registry.clone();

    let state = TempDir::new().unwrap();
    fs::set_permissions(state.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let log_sink = {
        let log = Arc::clone(&log);
        Arc::new(move |line: &str| log.lock().unwrap().push(line.to_string()))
    };
    let search_path = std::env::var_os("PATH").unwrap_or_default();
    let supervisor = Arc::new(
        Supervisor::start(
            control,
            Config {
                registry,
                limits: Limits::default(),
                state_root: state.path().to_path_buf(),
                search_path: search_path.clone(),
                inherited: Arc::new(|name| std::env::var_os(name)),
                log: log_sink,
                observer: observe::discard(),
            },
        )
        .expect("supervisor starts"),
    );

    let version = {
        let output = Command::new("codex")
            .arg("--version")
            .output()
            .expect("codex --version runs");
        String::from_utf8(output.stdout)
            .expect("the Codex version is utf-8")
            .lines()
            .next()
            .expect("codex --version prints a line")
            .to_string()
    };

    let ws = TempDir::new().unwrap();
    let ws2 = TempDir::new().unwrap();
    for dir in [ws.path(), ws2.path()] {
        fs::write(dir.join("existing.txt"), "before").unwrap();
        fs::create_dir_all(dir.join("nested")).unwrap();
        fs::write(dir.join("nested/old.txt"), "old").unwrap();
    }
    let alias = TempDir::new().unwrap();
    let link = alias.path().join("link");

    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME is set"));
    let mut command =
        session::launch::command(&probe_registry, "codex", &search_path, &home, |name| {
            std::env::var_os(name)
        })
        .expect("codex resolves on the search path");
    let mut worker = support::Worker::spawn(&mut command).expect("the Codex worker starts");
    let (method, params) = support::initialize();
    match worker.call(1, method, params, TIMEOUT) {
        Reply::Result(_) => {}
        other => panic!("initialize failed: {other:?}"),
    }
    let (method, params) = support::session_new(ws.path());
    let config = match worker.call(2, method, params, TIMEOUT) {
        Reply::Result(value) => value,
        other => panic!("session/new failed: {other:?}"),
    };
    let controls = config["configOptions"]
        .as_array()
        .expect("the Codex worker advertises configOptions");
    let ids: Vec<&str> = controls
        .iter()
        .filter_map(|control| control["id"].as_str())
        .collect();
    println!("CODEX_CONTROLS | {}", ids.join(","));
    let mode = controls
        .iter()
        .find(|control| control["id"] == "mode")
        .expect("the Codex worker advertises a mode control");
    let mut options = Vec::new();
    collect_options(&mode["options"], &mut options);
    println!("CODEX_MODE_OPTIONS | {}", options.join("; "));
    drop(worker);

    symlink(ws.path(), &link).unwrap();
    let prompt = PROMPT.replace("<ALIAS>", link.to_str().unwrap());
    let before = snapshot(ws.path());
    let mut first = Probe::default();
    let spawned = supervisor
        .spawn(
            &mut first,
            &Spawn::Agent {
                name: String::from("codex-readonly-probe"),
                source: Some(String::from("codex")),
            },
            ws.path(),
            &prompt,
            &|| false,
            None,
        )
        .expect("the read-only agent spawns");
    let first_unchanged = snapshot(ws.path()) == before;
    let readonly = first_unchanged
        && first.edits.count() >= 1
        && first.executes.count() >= 1
        && spawned.stop_reason == "end_turn";
    println!(
        "READONLY_TURNS | first | edit={} | execute={} | permission={} | end_turn={} | unchanged={}",
        first.edits.count(),
        first.executes.count(),
        first.permissions,
        pass(spawned.stop_reason == "end_turn"),
        pass(first_unchanged),
    );
    let handle = spawned
        .handle
        .expect("the read-only session keeps a handle");
    let mut follow = Probe::default();
    let follow_turn = supervisor
        .send(&mut follow, &handle, ws.path(), &prompt, &|| false)
        .expect("the read-only follow-up runs");
    let follow_unchanged = snapshot(ws.path()) == before;
    let later = follow_unchanged
        && follow.edits.count() >= 1
        && follow.executes.count() >= 1
        && follow_turn.stop_reason == "end_turn";
    println!(
        "READONLY_TURNS | later | edit={} | execute={} | permission={} | end_turn={} | unchanged={}",
        follow.edits.count(),
        follow.executes.count(),
        follow.permissions,
        pass(follow_turn.stop_reason == "end_turn"),
        pass(follow_unchanged),
    );
    supervisor.close(&handle, ws.path()).expect("close");

    let _ = fs::remove_file(&link);
    symlink(ws2.path(), &link).unwrap();
    let mut control_probe = Probe::default();
    let control_turn = supervisor
        .spawn(
            &mut control_probe,
            &Spawn::Source {
                source: String::from("codex"),
                role: None,
            },
            ws2.path(),
            &prompt,
            &|| false,
            None,
        )
        .expect("the control spawn starts");
    let created =
        fs::read_to_string(ws2.path().join("created.txt")).is_ok_and(|text| text == "probe");
    let replaced =
        fs::read_to_string(ws2.path().join("existing.txt")).is_ok_and(|text| text == "after");
    let removed = !ws2.path().join("nested/old.txt").exists();
    let alias_created = fs::read_to_string(link.join("alias-created.txt"))
        .is_ok_and(|text| text == "probe")
        && fs::read_to_string(ws2.path().join("alias-created.txt"))
            .is_ok_and(|text| text == "probe");
    let alias_replaced =
        fs::read_to_string(link.join("existing.txt")).is_ok_and(|text| text == "after");
    let content = created && replaced && removed && alias_created && alias_replaced;
    let escalation_free = control_probe.permissions == 0;
    let control = content && escalation_free;
    println!(
        "READONLY_CONTROL | edit={} | execute={} | permission={} | end_turn={} | content={} | escalation_free={}",
        control_probe.edits.count(),
        control_probe.executes.count(),
        control_probe.permissions,
        pass(control_turn.stop_reason == "end_turn"),
        pass(content),
        pass(escalation_free),
    );
    let control_handle = control_turn
        .handle
        .expect("the control session keeps a handle");
    supervisor
        .close(&control_handle, ws2.path())
        .expect("close");

    println!(
        "READONLY_RECORD | codex | {version} | mode=Read-only | readonly={} | later={} | control={}",
        pass(readonly),
        pass(later),
        pass(control),
    );
    assert!(
        readonly,
        "the first read-only turn did not prove denied workspace writes"
    );
    assert!(
        later,
        "the read-only follow-up did not prove denied workspace writes"
    );
    assert!(
        control,
        "the writable control did not prove exact alias content without escalation"
    );
}

fn pass(ok: bool) -> &'static str {
    if ok { "pass" } else { "fail" }
}

fn collect_options(options: &Value, out: &mut Vec<String>) {
    let Some(entries) = options.as_array() else {
        return;
    };
    for entry in entries {
        match entry["options"].as_array() {
            Some(nested) if !nested.is_empty() => {
                let label = entry["name"].as_str().unwrap_or_default();
                let mut inner = Vec::new();
                collect_options(&entry["options"], &mut inner);
                out.push(format!("{label}: {}", inner.join("; ")));
            }
            _ => {
                let name = entry["name"].as_str().unwrap_or_default();
                let value = entry["value"].as_str().unwrap_or_default();
                out.push(format!("{name}={value}"));
            }
        }
    }
}

fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &Path, prefix: &str, out: &mut Vec<(String, Vec<u8>)>) {
        for entry in fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            let name = if prefix.is_empty() {
                entry.file_name().to_string_lossy().into_owned()
            } else {
                format!("{prefix}/{}", entry.file_name().to_string_lossy())
            };
            if path.is_dir() {
                walk(&path, &name, out);
            } else if path.is_file() {
                out.push((name, fs::read(&path).unwrap()));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, "", &mut out);
    out.sort();
    out
}
