mod support;

use std::{
    ffi::OsStr,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use session::{
    launch::{self, LaunchError},
    registry::Registry,
};
use support::{Reply, Worker, contains, initialize, owner_of, prompt, session_new};

const INIT: Duration = Duration::from_secs(120);
const SESSION: Duration = Duration::from_secs(120);
const PROMPT: Duration = Duration::from_secs(180);

struct Steps {
    values: [String; 3],
    passed: [bool; 3],
}

impl Steps {
    fn pair(&self, other: &Steps, index: usize) -> String {
        format!("{}/{}", self.values[index], other.values[index])
    }
}

fn value(reply: &Reply) -> (String, bool) {
    match reply {
        Reply::Result(_) => ("pass".to_owned(), true),
        Reply::Error(code) => (format!("error({code})"), false),
        Reply::Timeout => ("timeout".to_owned(), false),
        Reply::Closed => ("closed".to_owned(), false),
    }
}

fn steps(worker: &mut Worker, workspace: &Path, marker: &str) -> Steps {
    let mut steps = Steps {
        values: std::array::from_fn(|_| "not-run".to_owned()),
        passed: [false; 3],
    };
    let (method, params) = initialize();
    (steps.values[0], steps.passed[0]) = value(&worker.call(1, method, params, INIT));
    if !steps.passed[0] {
        return steps;
    }
    let (method, params) = session_new(workspace);
    let reply = worker.call(2, method, params, SESSION);
    (steps.values[1], steps.passed[1]) = value(&reply);
    let Reply::Result(result) = reply else {
        return steps;
    };
    let Some(session_id) = result["sessionId"].as_str() else {
        steps.values[1] = "error(missing sessionId)".to_owned();
        steps.passed[1] = false;
        return steps;
    };
    let text = format!("Reply with exactly OK. Reference acp-probe-{marker}.");
    let (method, params) = prompt(session_id, &text);
    (steps.values[2], steps.passed[2]) = value(&worker.call(3, method, params, PROMPT));
    steps
}

fn start(
    registry: &Registry,
    name: &str,
    search_path: &OsStr,
    home: &Path,
    source_env: &[String],
) -> Worker {
    let mut command = launch::command(registry, name, search_path, home, |variable| {
        (!source_env.iter().any(|name| name == variable))
            .then(|| std::env::var_os(variable))
            .flatten()
    })
    .unwrap();
    Worker::spawn(&mut command).unwrap()
}

fn version(registry: &Registry, name: &str, search_path: &OsStr) -> String {
    let mut version = std::process::Command::new(
        match launch::command(registry, name, search_path, Path::new("/"), |_| None) {
            Ok(command) => command.get_program().to_owned(),
            Err(LaunchError::ExecutableNotFound { command }) => {
                panic!("executable missing: {command}")
            }
            Err(other) => panic!("executable missing: {other}"),
        },
    )
    .arg("--version")
    .output()
    .unwrap();
    version.stderr.clear();
    String::from_utf8_lossy(&version.stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .chars()
        .take(60)
        .collect::<String>()
}

fn probe(name: &str) {
    let scratch = tempfile::tempdir().unwrap();
    let registry = Registry::load(
        &scratch.path().join("absent.toml"),
        owner_of(scratch.path()),
    )
    .unwrap();
    let source = registry.source(name).unwrap().clone();
    let search_path = std::env::var_os("PATH").unwrap();

    let version = version(&registry, name, &search_path);

    let dir = |prefix: &str| tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    let (home_a, home_b, home_c) = (dir("acp-home-a-"), dir("acp-home-b-"), dir("acp-home-c-"));
    let (work_a, work_b, work_c) = (dir("acp-work-a-"), dir("acp-work-b-"), dir("acp-work-c-"));
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let marker = |letter: char| {
        format!(
            "{:08x}{:016x}{:08x}",
            std::process::id(),
            nanos,
            letter as u32
        )
    };
    let (marker_a, marker_b) = (marker('a'), marker('b'));

    let mut worker_a = start(&registry, name, &search_path, home_a.path(), &[]);
    let mut worker_b = start(&registry, name, &search_path, home_b.path(), &[]);
    let a = steps(&mut worker_a, work_a.path(), &marker_a);
    let b = steps(&mut worker_b, work_b.path(), &marker_b);
    worker_a.finish();
    worker_b.finish();

    let injects_state = source.state_env.is_some() || !source.state_args.is_empty();
    let isolation = if !(injects_state && a.passed[2] && b.passed[2]) {
        "not-checked"
    } else {
        let own = contains(home_a.path(), &marker_a) && contains(home_b.path(), &marker_b);
        let leaked = contains(home_b.path(), &marker_a) || contains(home_a.path(), &marker_b);
        match (own, leaked) {
            (true, false) => "isolated",
            (_, true) => "shared",
            (false, false) => "unproven",
        }
    };

    let no_auth = if source.env.is_empty() {
        "not-exercised".to_owned()
    } else {
        let mut worker_c = start(&registry, name, &search_path, home_c.path(), &source.env);
        let c = steps(&mut worker_c, work_c.path(), "no-auth");
        worker_c.finish();
        c.values.join("/")
    };

    let credentials = if source.env.is_empty() {
        "none".to_owned()
    } else {
        source
            .env
            .iter()
            .map(|variable| {
                let state = if std::env::var_os(variable).is_some_and(|value| !value.is_empty()) {
                    "set"
                } else {
                    "unset"
                };
                format!("{variable}:{state}")
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let state = match (&source.state_env, source.state_args.first()) {
        (Some(variable), _) => format!("env:{variable}"),
        (None, Some(flag)) => format!("args:{flag}"),
        (None, None) => "none".to_owned(),
    };
    println!(
        "LIVE_RECORD | {name} | {version} | {state} | {} | {} | {} | {isolation} | {no_auth} | {credentials}",
        a.pair(&b, 0),
        a.pair(&b, 1),
        a.pair(&b, 2),
    );

    assert!(a.passed[0] && b.passed[0], "{name}: initialize failed");
    assert!(a.passed[1] && b.passed[1], "{name}: session/new failed");
    assert!(a.passed[2] && b.passed[2], "{name}: session/prompt failed");
    if injects_state {
        assert_eq!(isolation, "isolated", "{name}: state is not isolated");
    }
    assert!(
        !no_auth.contains("timeout") && !no_auth.contains("closed"),
        "{name}: no-auth run hung"
    );
}

#[test]
#[ignore]
fn live_agy() {
    probe("agy");
}

#[test]
#[ignore]
fn live_agy_model_config() {
    let scratch = tempfile::tempdir().unwrap();
    let registry = Registry::load(
        &scratch.path().join("absent.toml"),
        owner_of(scratch.path()),
    )
    .unwrap();
    let search_path = std::env::var_os("PATH").unwrap();
    let home = std::env::var_os("HOME").unwrap();
    let mut worker = start(&registry, "agy", &search_path, Path::new(&home), &[]);

    let (method, params) = initialize();
    let (outcome, passed) = value(&worker.call(1, method, params, INIT));
    assert!(passed, "agy initialize: {outcome}");

    let (method, params) = session_new(scratch.path());
    let reply = worker.call(2, method, params, SESSION);
    let Reply::Result(result) = reply else {
        panic!("agy session/new: {}", value(&reply).0);
    };
    assert!(
        result["sessionId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    for control in result["configOptions"].as_array().into_iter().flatten() {
        println!("config id={}", control["id"]);
        if control["id"] != "model" {
            continue;
        }
        for option in control["options"].as_array().into_iter().flatten() {
            if let Some(group) = option["group"].as_str() {
                println!("model group={group}");
                if group == "@meta" {
                    for option in option["options"].as_array().into_iter().flatten() {
                        println!("model name={} value={}", option["name"], option["value"]);
                    }
                }
            } else if option["name"].is_string() && option["value"].is_string() {
                println!(
                    "ungrouped model name={} value={}",
                    option["name"], option["value"]
                );
            }
        }
    }
    worker.finish();
}

#[test]
#[ignore]
fn live_omp() {
    probe("omp");
}

#[test]
#[ignore]
fn live_dsh() {
    probe("dsh");
}

#[test]
#[ignore]
fn live_droid() {
    let scratch = tempfile::tempdir().unwrap();
    let registry = Registry::load(
        &scratch.path().join("absent.toml"),
        owner_of(scratch.path()),
    )
    .unwrap();
    let search_path = std::env::var_os("PATH").unwrap();
    let droid_version = version(&registry, "droid", &search_path);

    let dir = |prefix: &str| tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    let (home_a, home_b) = (dir("acp-home-a-"), dir("acp-home-b-"));
    let (work_a, work_b) = (dir("acp-work-a-"), dir("acp-work-b-"));
    let mut worker_a = start(&registry, "droid", &search_path, home_a.path(), &[]);
    let mut worker_b = start(&registry, "droid", &search_path, home_b.path(), &[]);

    let (method, params) = initialize();
    let (init_a, passed_a) = value(&worker_a.call(1, method, params.clone(), INIT));
    let (init_b, passed_b) = value(&worker_b.call(1, method, params, INIT));

    let (method, params) = session_new(work_a.path());
    let reply_a = worker_a.call(2, method, params, SESSION);
    let (method, params) = session_new(work_b.path());
    let reply_b = worker_b.call(2, method, params, SESSION);
    worker_a.finish();
    worker_b.finish();

    let config_ids = |reply: &Reply| match reply {
        Reply::Result(result) => result["configOptions"]
            .as_array()
            .map(|options| {
                options
                    .iter()
                    .filter_map(|option| option["id"].as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default(),
        _ => String::new(),
    };
    println!(
        "DROID_CONFIG_IDS | a:{} | b:{}",
        config_ids(&reply_a),
        config_ids(&reply_b),
    );

    let (session_a, session_passed_a) = value(&reply_a);
    let (session_b, session_passed_b) = value(&reply_b);
    let a = Steps {
        values: [init_a, session_a, "not-run".to_owned()],
        passed: [passed_a, session_passed_a, false],
    };
    let b = Steps {
        values: [init_b, session_b, "not-run".to_owned()],
        passed: [passed_b, session_passed_b, false],
    };
    println!(
        "LIVE_RECORD | droid | {droid_version} | none | {} | {} | not-exercised | not-checked | not-exercised | none",
        a.pair(&b, 0),
        a.pair(&b, 1),
    );

    assert!(
        a.passed[0] && b.passed[0],
        "droid: initialize failed: {}/{}",
        a.values[0],
        b.values[0],
    );
}
