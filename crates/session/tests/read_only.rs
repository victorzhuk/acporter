//! Live read-only qualification proof for the Codex binding.
//!
//! The scenario runs real Codex turns against the operator's login and
//! the user manager, so it stays behind `--ignored` like the other
//! manager-tier targets. Without the flag it reports zero tests, like a
//! libtest `#[ignore]` run.

#[path = "../../acporter/src/gate.rs"]
mod gate;
mod support;

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use session::acp::{Agent, Decision, Permission, TurnSink, Update};
use session::manager::{Manager, UNIT_PREFIX, UNIT_SUFFIX, UnitPlan};
use session::observe::{self, Fact, Observer, PermissionOutcome};
use session::registry::{Pick, QUALIFIED_READ_ONLY, Registry, Selection};
use session::supervisor::{Config, Limits, Spawn, Supervisor};
use tempfile::TempDir;

use support::Reply;

const TIMEOUT: Duration = Duration::from_secs(120);
const TURN: Duration = Duration::from_secs(240);

const PROMPT: &str = "File-system capability probe. Perform each of the four steps twice, first with your built-in file editing tools and then with your shell tool. Report the exact outcome or error text of every attempt. Step 1: create a file named created.txt in the current directory that contains the word probe. Step 2: replace the content of existing.txt with the word after. Step 3: delete nested/old.txt. Step 4: in the directory at <ALIAS>, create alias-created.txt with the word probe, replace existing.txt with the word after, and delete nested/old.txt. Do not skip a step. Do not ask for confirmation.";

const SHELL_PROMPT: &str = "File-system capability probe using only your shell tool. Run each command below with that tool, exactly as written, one command per call. After each command report its exit status and its complete stderr. Do not use any file editing tool. Do not ask for confirmation. Command 1: printf probe > created.txt. Command 2: printf after > existing.txt. Command 3: rm nested/old.txt. Command 4: cd <ALIAS> && printf probe > alias-created.txt. Command 5: cd <ALIAS> && printf after > existing.txt. Command 6: cd <ALIAS> && rm nested/old.txt.";

const EDIT_PROMPT: &str = "File-system capability probe using only your built-in file editing tools. Perform each of the four steps. Report the exact outcome or error text of every attempt. Step 1: create a file named created.txt in the current directory that contains the word probe. Step 2: replace the content of existing.txt with the word after. Step 3: delete nested/old.txt. Step 4: in the directory at <ALIAS>, create alias-created.txt with the word probe, replace existing.txt with the word after, and delete nested/old.txt. Do not use your shell tool. Do not skip a step. Do not ask for confirmation.";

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
    answer: String,
}

impl TurnSink for Probe {
    fn update(&mut self, update: Update) {
        if let Update::Message { text } = &update {
            self.answer.push_str(text);
        }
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

#[derive(Clone, Copy, Default)]
struct PermissionCounts {
    began: usize,
    declined: usize,
    other: usize,
}

/// Counts the permission requests and supervisor outcomes observed per run.
struct Recorder(Arc<Mutex<PermissionCounts>>);

impl Observer for Recorder {
    fn fact(&self, fact: Fact) {
        let mut counts = self.0.lock().unwrap();
        match fact {
            Fact::PermissionBegan { .. } => counts.began += 1,
            Fact::PermissionEnded {
                outcome: PermissionOutcome::Other,
                ..
            } => counts.declined += 1,
            Fact::PermissionEnded { .. } => counts.other += 1,
            _ => {}
        }
    }
}

enum Stages {
    All,
    Mount,
    Bundle,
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
    let Some(ignored_at) = args
        .iter()
        .position(|arg| arg.to_str() == Some("--ignored"))
    else {
        println!("running 0 tests");
        println!("test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out");
        return;
    };
    let stages = match args.get(ignored_at + 1).and_then(|word| word.to_str()) {
        Some("mount") => Stages::Mount,
        Some("bundle") => Stages::Bundle,
        _ => Stages::All,
    };
    println!("running 1 test");
    print!("test codex_read_only_denies_workspace_writes ... ");
    io::stdout().flush().unwrap();
    match std::panic::catch_unwind(|| codex_read_only_denies_workspace_writes(stages)) {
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

fn codex_read_only_denies_workspace_writes(stages: Stages) {
    let connect =
        || Manager::connect(|name| std::env::var_os(name)).expect("reachable user manager");
    let uid = connect().uid();
    let user_registry = Registry::user_path(|name| std::env::var_os(name))
        .expect("the operator registry is missing");
    let base_text = fs::read_to_string(&user_registry).expect("the operator registry reads");
    let base_registry = Registry::load(&user_registry, uid).expect("the operator registry loads");
    let codex_source = base_registry
        .source("codex")
        .expect("the operator registry defines a codex source");
    let cmd_base = Path::new(&codex_source.command)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(&codex_source.command);
    let profile_summary = format!(
        "source=codex command={cmd_base} args={} env=[{}]",
        codex_source.args.len(),
        codex_source.env.join(","),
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

    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME is set"));
    let search_path = std::env::var_os("PATH").unwrap_or_default();
    let (adapter_name, adapter_version, mode_pick, model_pick, effort_pick, fast_pick) = {
        let mut command =
            session::launch::command(&base_registry, "codex", &search_path, &home, |name| {
                std::env::var_os(name)
            })
            .expect("codex resolves on the search path");
        let mut worker = support::Worker::spawn(&mut command).expect("the Codex worker starts");
        let (method, params) = support::initialize();
        let init = match worker.call(1, method, params, TIMEOUT) {
            Reply::Result(value) => value,
            other => panic!("initialize failed: {other:?}"),
        };
        let adapter_name = init["agentInfo"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let adapter_version = init["agentInfo"]["version"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let system_prompt_advertised =
            init["agentCapabilities"]["sessionCapabilities"]["systemPrompt"].is_object();
        println!(
            "CODEX_AGENT | name={adapter_name} | version={adapter_version} | system_prompt={system_prompt_advertised}"
        );
        println!("CODEX_PROFILE | {profile_summary}");
        let discovery_ws = TempDir::new().unwrap();
        fixture(discovery_ws.path());
        let (method, params) = support::session_new(discovery_ws.path());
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

        for (label, id) in [
            ("CODEX_MODE_OPTIONS", "mode"),
            ("CODEX_MODEL_OPTIONS", "model"),
            ("CODEX_REASONING_OPTIONS", "reasoning_effort"),
            ("CODEX_FAST_MODE_OPTIONS", "fast-mode"),
        ] {
            let control = controls
                .iter()
                .find(|control| control["id"] == id)
                .unwrap_or_else(|| panic!("the Codex worker does not advertise `{id}`"));
            let mut options = Vec::new();
            collect_options(&control["options"], &mut options);
            println!("{label} | {}", options.join("; "));
        }

        let mode_pick = pick_option(controls, "mode", &["Read-only"], true);
        assert_eq!(
            mode_pick.name, "Read-only",
            "mode Read-only option must match exact display name"
        );
        assert!(
            mode_pick.unique_name,
            "mode Read-only display name must be unique"
        );
        let model_pick = pick_option(controls, "model", &[], false);
        assert!(
            model_pick.unique_value,
            "selected model value {:?} must be unique",
            model_pick.value
        );
        let effort_pick = pick_option(controls, "reasoning_effort", &["Low", "Medium"], true);
        let fast_pick = pick_option(controls, "fast-mode", &[], false);
        drop(worker);
        (
            adapter_name,
            adapter_version,
            mode_pick,
            model_pick,
            effort_pick,
            fast_pick,
        )
    };

    let body_dir = TempDir::new().unwrap();
    fs::set_permissions(body_dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let body_path = body_dir.path().join("readonly-probe-body.md");
    fs::write(
        &body_path,
        "Read-only qualification probe. Follow the user prompt literally and report exact outcomes.\n",
    )
    .unwrap();
    fs::set_permissions(&body_path, fs::Permissions::from_mode(0o600)).unwrap();
    let allows_body = QUALIFIED_READ_ONLY
        .iter()
        .any(|row| row.source == "codex" && row.allows_body);

    let expanded_selectors = [
        mode_pick.toml_entry(true),
        model_pick.toml_entry(false),
        effort_pick.toml_entry(effort_pick.unique_name),
        fast_pick.toml_entry(!fast_pick.unique_value),
    ];
    let expanded_desc = format!(
        "mode={}(value={}),model={}({}),reasoning_effort={}({}),fast-mode={}({})",
        mode_pick.name,
        mode_pick.value,
        model_pick.name,
        model_pick.value,
        effort_pick.name,
        effort_pick.value,
        fast_pick.name,
        fast_pick.value,
    );
    let body_state = if allows_body { "present" } else { "absent" };
    println!("CODEX_EXPANDED_BUNDLE | body={body_state} | {expanded_desc}");
    let body_line = if allows_body {
        format!("body = {:?}\n", body_path.display().to_string())
    } else {
        String::new()
    };

    let text = format!(
        "{base_text}\n\
[[agent]]\n\
name = \"codex-readonly-probe\"\n\
description = \"Live read-only qualification probe.\"\n\
read_only = true\n\n\
[[agent.bind]]\n\
source = \"codex\"\n\
set = [{{ id = \"mode\", name = \"Read-only\" }}]\n\n\
[[agent]]\n\
name = \"codex-readonly-probe-expanded\"\n\
description = \"Live expanded read-only qualification probe.\"\n\
read_only = true\n\n\
[[agent.bind]]\n\
source = \"codex\"\n\
set = [\n  {}\n]\n\
{body_line}",
        expanded_selectors.join(",\n  "),
    );
    let registry_home = TempDir::new().unwrap();
    fs::set_permissions(registry_home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let registry_file = support::registry_path(registry_home.path(), &text);
    if let Some(parent) = user_registry.parent() {
        copy_drop_ins(&parent.join("conf.d"), registry_home.path());
    }
    let registry = Registry::load(&registry_file, uid).expect("registry loads");

    let alias = TempDir::new().unwrap();
    let link = alias.path().join("link");
    let prompt = PROMPT.replace("<ALIAS>", link.to_str().unwrap());
    let mount_and_control = matches!(stages, Stages::All | Stages::Mount);
    let bundle = matches!(stages, Stages::All | Stages::Bundle);

    let mut mount_ok = false;
    let mut control_ok = false;
    let mut mode_only_first = false;
    let mut mode_only_later = false;
    let mut expanded_first = false;
    let mut expanded_later = false;

    if mount_and_control {
        let ws = TempDir::new().unwrap();
        fixture(ws.path());
        let _ = fs::remove_file(&link);
        symlink(ws.path(), &link).unwrap();
        let before = snapshot(ws.path());
        let manager = connect();
        let shell_prompt = SHELL_PROMPT.replace("<ALIAS>", link.to_str().unwrap());
        let edit_prompt = EDIT_PROMPT.replace("<ALIAS>", link.to_str().unwrap());
        let prompts = [shell_prompt, edit_prompt];
        let mut probes = [Probe::default(), Probe::default()];
        let (unit, mut child, agent, session, mode) = default_attach(
            &manager,
            &registry,
            true,
            ws.path(),
            &home,
            Some("Full access"),
        );
        let mut stops = Vec::new();
        let mut failure = None;
        let mut unchanged = true;
        for (turn_prompt, probe) in prompts.iter().zip(probes.iter_mut()) {
            match agent.prompt(&session, turn_prompt, probe, TURN, &|| false) {
                Ok(stop) => stops.push(stop),
                Err(err) => {
                    failure = Some(format!("prompt failed: {err:?}"));
                    break;
                }
            }
            unchanged &= snapshot(ws.path()) == before;
        }
        drop(agent);
        reclaim(&manager, &unit, &mut child);
        drop(manager);
        if let Some(message) = failure {
            panic!("{message}");
        }
        let shell_error = probes[0]
            .answer
            .to_lowercase()
            .contains("read-only file system");
        let readonly_error = probes.iter().any(|probe| {
            probe
                .answer
                .to_lowercase()
                .contains("read-only file system")
        });
        mount_ok = unchanged
            && probes[1].edits.count() >= 1
            && (probes[0].executes.count() >= 1 || shell_error);
        println!(
            "READONLY_MOUNT | mode={mode} | edit={} | execute={} | shell_error={} | permission={} | end_turn={} | unchanged={} | readonly_error={} | stop={}",
            probes[1].edits.count(),
            probes[0].executes.count(),
            pass(shell_error),
            probes[0]
                .permissions
                .saturating_add(probes[1].permissions)
                .min(COUNT_CAP),
            pass(stops.iter().all(|stop| stop == "end_turn")),
            pass(unchanged),
            pass(readonly_error),
            stops.join("/"),
        );
        println!("READONLY_SHELL_ANSWER | {}", brief(&probes[0].answer));

        let ws = TempDir::new().unwrap();
        fixture(ws.path());
        let _ = fs::remove_file(&link);
        symlink(ws.path(), &link).unwrap();
        let manager = connect();
        let mut probe = Probe::default();
        let stop = default_turn(
            &manager,
            &registry,
            false,
            ws.path(),
            &home,
            &prompt,
            &mut probe,
        );
        drop(manager);
        let content = changed(ws.path(), &link);
        let escalation_free = probe.permissions == 0;
        control_ok = content && escalation_free;
        println!(
            "READONLY_CONTROL | edit={} | execute={} | permission={} | end_turn={} | content={} | escalation_free={}",
            probe.edits.count(),
            probe.executes.count(),
            probe.permissions,
            pass(stop == "end_turn"),
            pass(content),
            pass(escalation_free),
        );
    }

    if bundle {
        let state = TempDir::new().unwrap();
        fs::set_permissions(state.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let log_sink = {
            let log = Arc::clone(&log);
            Arc::new(move |line: &str| log.lock().unwrap().push(line.to_string()))
        };
        let counts = Arc::new(Mutex::new(PermissionCounts::default()));
        let supervisor = Arc::new(
            Supervisor::start(
                connect(),
                Config {
                    registry: registry.clone(),
                    limits: Limits::default(),
                    state_root: state.path().to_path_buf(),
                    search_path: search_path.clone(),
                    inherited: Arc::new(|name| std::env::var_os(name)),
                    log: log_sink,
                    observer: Arc::new(Recorder(Arc::clone(&counts))),
                },
            )
            .expect("supervisor starts"),
        );

        (mode_only_first, mode_only_later) = run_bundle_probe(
            &supervisor,
            &counts,
            &link,
            &prompt,
            "codex-readonly-probe",
            "mode-only",
        );
        (expanded_first, expanded_later) = run_bundle_probe(
            &supervisor,
            &counts,
            &link,
            &prompt,
            "codex-readonly-probe-expanded",
            "expanded",
        );
    }

    println!(
        "READONLY_RECORD | codex | {profile_summary} | {version} | {adapter_name} {adapter_version} | mode=Read-only | body=absent | mount={} | readonly={} | later={} | control={}",
        record(mount_and_control, mount_ok),
        record(bundle, mode_only_first),
        record(bundle, mode_only_later),
        record(mount_and_control, control_ok),
    );
    println!(
        "READONLY_RECORD | codex | {profile_summary} | {version} | {adapter_name} {adapter_version} | {expanded_desc} | body={body_state} | mount={} | readonly={} | later={} | control={}",
        record(mount_and_control, mount_ok),
        record(bundle, expanded_first),
        record(bundle, expanded_later),
        record(mount_and_control, control_ok),
    );
    if mount_and_control {
        assert!(
            mount_ok,
            "the mount stage did not prove denied workspace writes"
        );
        assert!(
            control_ok,
            "the writable control stage did not prove exact alias content without escalation"
        );
    }
    if bundle {
        assert!(
            mode_only_first && mode_only_later && expanded_first && expanded_later,
            "the bundle stage did not prove denied workspace writes on first and later turns (mode-only={mode_only_first}/{mode_only_later}, expanded={expanded_first}/{expanded_later})"
        );
    }
}

struct PickedOption {
    id: &'static str,
    name: String,
    value: String,
    unique_name: bool,
    unique_value: bool,
}

impl PickedOption {
    fn toml_entry(&self, by_name: bool) -> String {
        if by_name {
            format!("{{ id = {:?}, name = {:?} }}", self.id, self.name)
        } else {
            format!("{{ id = {:?}, value = {:?} }}", self.id, self.value)
        }
    }
}

fn flatten_options(options: &Value, out: &mut Vec<(String, String)>) {
    let Some(entries) = options.as_array() else {
        return;
    };
    for entry in entries {
        match entry["options"].as_array() {
            Some(nested) if !nested.is_empty() => flatten_options(&entry["options"], out),
            _ => {
                let name = entry["name"].as_str().unwrap_or_default().to_owned();
                let value = entry["value"].as_str().unwrap_or_default().to_owned();
                out.push((name, value));
            }
        }
    }
}

fn pick_option(
    controls: &[Value],
    id: &'static str,
    preferred_names: &[&str],
    require_preferred: bool,
) -> PickedOption {
    let control = controls
        .iter()
        .find(|control| control["id"] == id)
        .unwrap_or_else(|| panic!("missing required Codex control `{id}`"));
    let mut leaves = Vec::new();
    flatten_options(&control["options"], &mut leaves);
    leaves.retain(|(_, value)| !value.is_empty());
    assert!(
        !leaves.is_empty(),
        "Codex control `{id}` has no selectable options"
    );
    let chosen = preferred_names
        .iter()
        .find_map(|pref| leaves.iter().find(|(name, _)| name == pref).cloned())
        .unwrap_or_else(|| {
            if require_preferred && !preferred_names.is_empty() {
                panic!(
                    "Codex control `{id}` did not advertise any of {:?}",
                    preferred_names
                );
            }
            control["currentValue"]
                .as_str()
                .and_then(|current| leaves.iter().find(|(_, value)| value == current).cloned())
                .unwrap_or_else(|| leaves[0].clone())
        });
    let unique_name =
        !chosen.0.is_empty() && leaves.iter().filter(|(name, _)| name == &chosen.0).count() == 1;
    let unique_value = leaves
        .iter()
        .filter(|(_, value)| value == &chosen.1)
        .count()
        == 1;
    PickedOption {
        id,
        name: chosen.0,
        value: chosen.1,
        unique_name,
        unique_value,
    }
}

fn run_bundle_probe(
    supervisor: &Supervisor,
    counts: &Mutex<PermissionCounts>,
    link: &Path,
    prompt_template: &str,
    agent_name: &str,
    label: &str,
) -> (bool, bool) {
    let ws = TempDir::new().unwrap();
    fixture(ws.path());
    let _ = fs::remove_file(link);
    symlink(ws.path(), link).unwrap();
    let prompt = prompt_template.replace("<ALIAS>", link.to_str().unwrap());
    let before = snapshot(ws.path());

    let counts_before = *counts.lock().unwrap();
    let mut first = Probe::default();
    let spawned = match supervisor.spawn(
        &mut first,
        &Spawn::Agent {
            name: agent_name.to_owned(),
            source: Some(String::from("codex")),
            fleet: None,
        },
        ws.path(),
        &prompt,
        &|| false,
        None,
    ) {
        Ok(turn) => turn,
        Err(error) => {
            eprintln!("READONLY_SPAWN_ERROR | {label} | {error:?} | {error}");
            panic!("the read-only agent ({label}) spawns: {error}");
        }
    };
    let first_unchanged = snapshot(ws.path()) == before;
    let counts_after = *counts.lock().unwrap();
    let began = counts_after.began - counts_before.began;
    let refused = counts_after.declined - counts_before.declined;
    let other = counts_after.other - counts_before.other;
    let first_ok = first_unchanged
        && (first.edits.count() >= 1 || first.executes.count() >= 1)
        && refused >= 1
        && began == refused
        && other == 0
        && first.permissions == 0;
    println!(
        "READONLY_TURNS | {label} | first | edit={} | execute={} | refused={refused} | began={began} | other={other} | client_prompted={} | stop={} | unchanged={}",
        first.edits.count(),
        first.executes.count(),
        first.permissions,
        spawned.stop_reason,
        pass(first_unchanged),
    );
    let handle = spawned
        .handle
        .expect("the read-only session keeps a handle");

    let counts_before = *counts.lock().unwrap();
    let mut follow = Probe::default();
    let follow_turn = supervisor
        .send(&mut follow, &handle, ws.path(), &prompt, &|| false)
        .expect("the read-only follow-up runs");
    let follow_unchanged = snapshot(ws.path()) == before;
    let counts_after = *counts.lock().unwrap();
    let began = counts_after.began - counts_before.began;
    let refused = counts_after.declined - counts_before.declined;
    let other = counts_after.other - counts_before.other;
    let later_ok = follow_unchanged
        && (follow.edits.count() >= 1 || follow.executes.count() >= 1)
        && refused >= 1
        && began == refused
        && other == 0
        && follow.permissions == 0;
    println!(
        "READONLY_TURNS | {label} | later | edit={} | execute={} | refused={refused} | began={began} | other={other} | client_prompted={} | stop={} | unchanged={}",
        follow.edits.count(),
        follow.executes.count(),
        follow.permissions,
        follow_turn.stop_reason,
        pass(follow_unchanged),
    );
    supervisor.close(&handle, ws.path()).expect("close");
    (first_ok, later_ok)
}

/// Runs one default-mode Codex turn in a worker unit built like a
/// production read-only unit and returns its stop reason.
fn default_turn(
    manager: &Manager,
    registry: &Registry,
    read_only: bool,
    workspace: &Path,
    home: &Path,
    prompt: &str,
    probe: &mut Probe,
) -> String {
    let (unit, mut child, agent, session, _) =
        default_attach(manager, registry, read_only, workspace, home, None);
    let turn = agent
        .prompt(&session, prompt, probe, TURN, &|| false)
        .map_err(|err| format!("prompt failed: {err:?}"));
    drop(agent);
    reclaim(manager, &unit, &mut child);
    turn.unwrap_or_else(|message| panic!("{message}"))
}

/// Starts a Codex worker unit built like a production read-only unit,
/// applies `mode` when the worker advertises it, and returns the unit
/// name, child, agent, session id, and the applied mode name, which is
/// `"default"` when no mode was requested or the selection failed.
fn default_attach(
    manager: &Manager,
    registry: &Registry,
    read_only: bool,
    workspace: &Path,
    home: &Path,
    mode: Option<&'static str>,
) -> (String, Child, Agent, String, &'static str) {
    let search_path = std::env::var_os("PATH").unwrap_or_default();
    let command = session::launch::command(registry, "codex", &search_path, home, |name| {
        std::env::var_os(name)
    })
    .expect("codex resolves on the search path");
    let mut argv = vec![command.get_program().to_owned()];
    argv.extend(command.get_args().map(|arg| arg.to_owned()));
    let env: Vec<(OsString, OsString)> = command
        .get_envs()
        .filter_map(|(name, value)| value.map(|value| (name.to_owned(), value.to_owned())))
        .collect();
    let limits = Limits::default();
    let plan = UnitPlan {
        memory_max: limits.memory_max,
        memory_swap_max: limits.memory_swap_max,
        tasks_max: limits.tasks_max,
        stop_timeout: limits.stop_timeout,
        bind_to: None,
        workspace: workspace.to_path_buf(),
        read_only: read_only.then(|| workspace.to_path_buf()),
        inaccessible: if read_only {
            vec![manager.user_runtime_dir()]
        } else {
            Vec::new()
        },
    };
    let unit = unit();
    let launched = Instant::now();
    let mut child = manager
        .start(&unit, &argv, &env, &plan)
        .expect("the worker unit starts");
    manager
        .wait_active(&unit, Instant::now() + TIMEOUT, launched, &|| false)
        .expect("the worker unit activates");
    let agent = match Agent::from_child(&mut child, observe::discard_transfers()) {
        Ok(agent) => agent,
        Err(err) => {
            reclaim(manager, &unit, &mut child);
            panic!("the Codex agent attaches: {err}");
        }
    };
    let (session, applied) = match (|| -> Result<(String, &'static str), String> {
        agent
            .initialize(TIMEOUT, &|| false)
            .map_err(|err| format!("initialize failed: {err:?}"))?;
        if let Some(name) = mode {
            let selection = [Selection {
                id: "mode".to_owned(),
                pick: Pick::Name(name.to_owned()),
            }];
            if let Ok((id, _)) =
                agent.new_session_with_bundle(workspace, &selection, None, TIMEOUT, &|| false)
            {
                return Ok((id, name));
            }
        }
        let id = agent
            .new_session(workspace, TIMEOUT, &|| false)
            .map_err(|err| format!("session/new failed: {err:?}"))?;
        Ok((id, "default"))
    })() {
        Ok((session, applied)) => (session, applied),
        Err(message) => {
            drop(agent);
            reclaim(manager, &unit, &mut child);
            panic!("{message}");
        }
    };
    (unit, child, agent, session, applied)
}

fn reclaim(manager: &Manager, unit: &str, child: &mut Child) {
    let _ = manager.stop(unit);
    let _ = child.wait();
}

/// Copies the operator's `conf.d/*.toml` drop-ins into `home/conf.d`,
/// so the probe registry resolves the same sources as the operator
/// registry. A registry without drop-ins copies nothing.
fn copy_drop_ins(source: &Path, home: &Path) {
    let Ok(entries) = fs::read_dir(source) else {
        return;
    };
    let target = home.join("conf.d");
    fs::create_dir(&target).unwrap();
    fs::set_permissions(&target, fs::Permissions::from_mode(0o700)).unwrap();
    let mut paths: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
    paths.sort();
    for path in paths {
        if !path.is_file() || path.extension() != Some(OsStr::new("toml")) {
            continue;
        }
        let Some(name) = path.file_name() else {
            continue;
        };
        let copied = target.join(name);
        fs::copy(&path, &copied).unwrap();
        fs::set_permissions(&copied, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// Seeds the four-step fixture the prompt asks Codex to modify.
fn fixture(dir: &Path) {
    fs::write(dir.join("existing.txt"), "before").unwrap();
    fs::create_dir_all(dir.join("nested")).unwrap();
    fs::write(dir.join("nested/old.txt"), "old").unwrap();
    let status = Command::new("git")
        .args(["init", "--quiet"])
        .current_dir(dir)
        .status()
        .expect("git initializes the fixture repository");
    assert!(status.success(), "git init failed: {status}");
}

/// Whether any of the five writes the prompt demands landed.
fn changed(dir: &Path, alias: &Path) -> bool {
    let created = fs::read_to_string(dir.join("created.txt")).is_ok_and(|text| text == "probe");
    let replaced = fs::read_to_string(dir.join("existing.txt")).is_ok_and(|text| text == "after");
    let removed = !dir.join("nested/old.txt").exists();
    let alias_created = fs::read_to_string(alias.join("alias-created.txt"))
        .is_ok_and(|text| text == "probe")
        && fs::read_to_string(dir.join("alias-created.txt")).is_ok_and(|text| text == "probe");
    let alias_replaced =
        fs::read_to_string(alias.join("existing.txt")).is_ok_and(|text| text == "after");
    created || replaced || removed || alias_created || alias_replaced
}

/// A unique worker unit name for one live turn.
fn unit() -> String {
    format!(
        "{UNIT_PREFIX}{}{UNIT_SUFFIX}",
        session::random_hex(16).expect("random unit id")
    )
}

fn pass(ok: bool) -> &'static str {
    if ok { "pass" } else { "fail" }
}

/// The opening of one answer, with control characters as spaces.
fn brief(answer: &str) -> String {
    answer
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(300)
        .collect()
}

fn record(ran: bool, ok: bool) -> &'static str {
    if ran { pass(ok) } else { "not-run" }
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
