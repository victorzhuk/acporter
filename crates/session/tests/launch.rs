mod support;

use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

use serde_json::json;
use session::{
    launch::{self, LaunchError},
    registry::{Registry, RegistryError},
};
use support::{Reply, Worker, initialize, owner_of, registry_path, session_new};

const CALL: Duration = Duration::from_secs(20);
const LITERAL: &str = "one arg with spaces; $(rm -rf /tmp/x) `echo hi` *";

fn user(text: &str) -> (tempfile::TempDir, Registry) {
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::load(&registry_path(dir.path(), text), owner_of(dir.path())).unwrap();
    (dir, registry)
}

fn packaged() -> Registry {
    let dir = tempfile::tempdir().unwrap();
    Registry::load(&dir.path().join("absent.toml"), owner_of(dir.path())).unwrap()
}

fn peer_registry() -> (tempfile::TempDir, Registry) {
    user(&format!(
        "[sources.peer]\ncommand = {:?}\nargs = [{:?}]\nstate_env = \"ACP_PEER_HOME\"\nenv = [\"ACP_PEER_REPORT\", \"ACP_PEER_TOKEN\"]\n",
        env!("CARGO_BIN_EXE_acp_peer"),
        LITERAL,
    ))
}

fn peer(registry: &Registry, home: &Path, inherited: impl Fn(&str) -> Option<OsString>) -> Worker {
    let search_path = std::env::var_os("PATH").unwrap();
    let mut command = launch::command(registry, "peer", &search_path, home, inherited).unwrap();
    Worker::spawn(&mut command).unwrap()
}

#[test]
fn fourth_source_starts_with_literal_argv() {
    let (dir, registry) = peer_registry();
    let report = dir.path().join("report.json");
    let state = dir.path().join("state");
    fs::create_dir(&state).unwrap();
    let inherited: BTreeMap<&str, OsString> = BTreeMap::from([
        ("HOME", "/home/u".into()),
        ("LANG", "C".into()),
        ("TMPDIR", "/tmp".into()),
        ("ACP_PEER_TOKEN", "s3cret".into()),
        ("ACP_PEER_REPORT", report.as_os_str().to_owned()),
        ("UNAPPROVED_KEY", "leak".into()),
    ]);
    let mut worker = peer(&registry, &state, |name| inherited.get(name).cloned());

    let end = Instant::now() + Duration::from_secs(10);
    let text = loop {
        if let Ok(text) = fs::read_to_string(&report) {
            break text;
        }
        assert!(Instant::now() < end, "peer wrote no report");
        std::thread::sleep(Duration::from_millis(50));
    };
    let report: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        report["argv"],
        json!([env!("CARGO_BIN_EXE_acp_peer"), LITERAL])
    );
    assert_eq!(
        report["env_names"],
        json!([
            "ACP_PEER_HOME",
            "ACP_PEER_REPORT",
            "ACP_PEER_TOKEN",
            "HOME",
            "LANG",
            "PATH",
            "TMPDIR",
        ])
    );

    let (method, params) = initialize();
    let Reply::Result(result) = worker.call(1, method, params, CALL) else {
        panic!("initialize failed");
    };
    assert_eq!(result["protocolVersion"], 1);
    let (method, params) = session_new(dir.path());
    let Reply::Result(result) = worker.call(2, method, params, CALL) else {
        panic!("session/new failed");
    };
    assert!(result["sessionId"].as_str().unwrap().starts_with("peer-"));
    assert!(worker.finish().is_some());
}

#[test]
fn isolated_state_and_credentials() {
    let (_, registry) = peer_registry();
    let home = |prefix: &str| {
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir()
            .unwrap()
            .keep()
    };
    let token = |home: &Path, token: &'static str| {
        peer(&registry, home, |name| {
            (name == "ACP_PEER_TOKEN").then(|| OsString::from(token))
        })
    };

    let homes = [
        home("acp-a-"),
        home("acp-b-"),
        home("acp-c-"),
        home("acp-d-"),
    ];
    let tokens = ["s3cret", "s3cret", "", ""];
    let mut peers: Vec<Worker> = homes
        .iter()
        .zip(tokens)
        .map(|(home, value)| token(home, value))
        .collect();
    let new_session = |worker: &mut Worker, home: &Path| {
        let (method, params) = session_new(home);
        worker.call(1, method, params, CALL)
    };
    let reply = new_session(&mut peers[0], &homes[0]);
    let Reply::Result(first) = reply else {
        panic!("session A failed: {reply:?}")
    };
    let Reply::Result(second) = new_session(&mut peers[1], &homes[1]) else {
        panic!("session B failed");
    };
    let first_id = first["sessionId"].as_str().unwrap();
    let second_id = second["sessionId"].as_str().unwrap();
    assert_ne!(first_id, second_id);
    assert_eq!(
        fs::read_to_string(homes[0].join("session.txt")).unwrap(),
        format!("{first_id}\n")
    );
    assert_eq!(
        fs::read_to_string(homes[1].join("session.txt")).unwrap(),
        format!("{second_id}\n")
    );
    for (worker, home) in peers.iter_mut().skip(2).zip(&homes[2..]) {
        assert_eq!(new_session(worker, home), Reply::Error(-32000));
        assert!(!home.join("session.txt").exists());
    }
    for worker in &mut peers {
        assert!(worker.finish().is_some());
    }
    for home in &homes {
        fs::remove_dir_all(home).unwrap();
    }
}

#[test]
fn unregistered_source_fails_before_spawn() {
    let registry = packaged();
    for name in ["agy acp", "../agy"] {
        let failed = launch::command(
            &registry,
            name,
            OsStr::new("/bin"),
            Path::new("/state"),
            |_| None,
        );
        assert!(
            matches!(
                failed,
                Err(LaunchError::Registry(RegistryError::UnknownSource(_)))
            ),
            "{name:?}"
        );
    }
}

#[test]
fn missing_executable_fails_before_spawn() {
    let dir = tempfile::tempdir().unwrap();
    let private = dir.path().join("private");
    fs::write(&private, "x").unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o600)).unwrap();
    let directory = dir.path().join("dir");
    fs::create_dir(&directory).unwrap();
    let commands = [
        "acp-peer-does-not-exist".to_owned(),
        dir.path().join("absent").to_string_lossy().into_owned(),
        private.to_string_lossy().into_owned(),
        directory.to_string_lossy().into_owned(),
    ];
    for command in commands {
        let (_, registry) = user(&format!("[sources.x]\ncommand = {command:?}\n"));
        let failed = launch::command(
            &registry,
            "x",
            OsStr::new("/bin"),
            Path::new("/state"),
            |_| None,
        );
        let Err(LaunchError::ExecutableNotFound { command: found }) = failed else {
            panic!("{command}: {failed:?}");
        };
        assert_eq!(found, command);
    }
}

#[test]
fn search_path_entry_must_be_absolute() {
    let (_, registry) = user("[sources.x]\ncommand = \"true\"\n");
    for (path, index) in [
        ("/usr/bin:rel:/bin", 1),
        ("/usr/bin::/bin", 1),
        ("/usr/bin:", 1),
        ("", 0),
    ] {
        let failed = launch::command(
            &registry,
            "x",
            OsStr::new(path),
            Path::new("/state"),
            |_| None,
        );
        let Err(LaunchError::SearchPathEntry { index: found }) = failed else {
            panic!("{path}: {failed:?}");
        };
        assert_eq!(found, index);
    }
}

#[test]
fn bare_command_resolves_first_executable() {
    let dir = tempfile::tempdir().unwrap();
    let mut candidates = Vec::new();
    for (name, mode) in [("first", 0o644), ("second", 0o755)] {
        let candidate = dir.path().join(name).join("acp-fixture");
        fs::create_dir_all(candidate.parent().unwrap()).unwrap();
        fs::write(&candidate, "x").unwrap();
        fs::set_permissions(&candidate, fs::Permissions::from_mode(mode)).unwrap();
        candidates.push(candidate);
    }
    let entries: Vec<&OsStr> = candidates
        .iter()
        .map(|candidate| candidate.parent().unwrap().as_os_str())
        .collect();
    let search_path: OsString = entries.join(OsStr::new(":"));
    let (_, registry) = user("[sources.x]\ncommand = \"acp-fixture\"\n");
    let command =
        launch::command(&registry, "x", &search_path, Path::new("/state"), |_| None).unwrap();
    assert_eq!(command.get_program(), candidates[1].as_os_str());
}

#[test]
fn state_directory_must_be_absolute() {
    let (_, registry) = user("[sources.x]\ncommand = \"true\"\n");
    let failed = launch::command(
        &registry,
        "x",
        OsStr::new("/bin"),
        Path::new("relative/state"),
        |_| None,
    );
    assert!(
        matches!(failed, Err(LaunchError::RelativeStateDir)),
        "{failed:?}"
    );
}

#[test]
fn command_with_orders_base_source_literals_state() {
    let (dir, registry) = peer_registry();
    let state = dir.path().join("state");
    let report = dir.path().join("report.json");
    let search_path = std::env::var_os("PATH").unwrap();
    let inherited: BTreeMap<&str, OsString> = BTreeMap::from([
        ("HOME", "/home/u".into()),
        ("LANG", "C".into()),
        ("TMPDIR", "/tmp".into()),
        ("ACP_PEER_TOKEN", "source-token".into()),
        ("ACP_PEER_REPORT", report.clone().into_os_string()),
    ]);
    let literals = BTreeMap::from([
        ("ACP_PEER_TOKEN".to_string(), "literal-token".to_string()),
        ("ZZ_LITERAL".to_string(), "zz".to_string()),
    ]);
    let command = launch::command_with(
        &registry,
        "peer",
        &search_path,
        &state,
        |name| inherited.get(name).cloned(),
        &literals,
    )
    .unwrap();
    let environment: Vec<(String, String)> = command
        .get_envs()
        .map(|(name, value)| {
            (
                name.to_string_lossy().into_owned(),
                value.unwrap().to_string_lossy().into_owned(),
            )
        })
        .collect();
    // get_envs iterates in name order; the values carry the contract: the
    // base variables, the source `env`, then the literals, then the state
    // variable, and a literal equal to a source name keeps the literal.
    assert_eq!(
        environment,
        vec![
            (
                "ACP_PEER_HOME".to_string(),
                state.to_string_lossy().into_owned()
            ),
            (
                "ACP_PEER_REPORT".to_string(),
                report.to_string_lossy().into_owned()
            ),
            ("ACP_PEER_TOKEN".to_string(), "literal-token".to_string()),
            ("HOME".to_string(), "/home/u".to_string()),
            ("LANG".to_string(), "C".to_string()),
            (
                "PATH".to_string(),
                search_path.to_string_lossy().into_owned()
            ),
            ("TMPDIR".to_string(), "/tmp".to_string()),
            ("ZZ_LITERAL".to_string(), "zz".to_string()),
        ],
    );

    let command = launch::command(&registry, "peer", &search_path, &state, |name| {
        inherited.get(name).cloned()
    })
    .unwrap();
    let environment: Vec<(String, String)> = command
        .get_envs()
        .map(|(name, value)| {
            (
                name.to_string_lossy().into_owned(),
                value.unwrap().to_string_lossy().into_owned(),
            )
        })
        .collect();
    assert_eq!(
        environment,
        vec![
            (
                "ACP_PEER_HOME".to_string(),
                state.to_string_lossy().into_owned()
            ),
            (
                "ACP_PEER_REPORT".to_string(),
                report.to_string_lossy().into_owned()
            ),
            ("ACP_PEER_TOKEN".to_string(), "source-token".to_string()),
            ("HOME".to_string(), "/home/u".to_string()),
            ("LANG".to_string(), "C".to_string()),
            (
                "PATH".to_string(),
                search_path.to_string_lossy().into_owned()
            ),
            ("TMPDIR".to_string(), "/tmp".to_string()),
        ],
    );
}
