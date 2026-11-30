//! Nested-spawn guard and the stability of source launch settings while a
//! host registration is verified.

mod support;

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use serde_json::Value;
use session::launch;
use session::registry::Registry;

use support::{Daemon, Reply, close, kill, message, private_dir, spawn, status};

const CALL: Duration = Duration::from_secs(20);

fn ok_of(reply: Reply) -> Value {
    match reply {
        Reply::Ok(value) => value,
        other => panic!("expected an ok reply, got {other:?}"),
    }
}

fn handle_of(spawned: Value) -> String {
    spawned["handle"]
        .as_str()
        .expect("the spawn returns a handle")
        .to_string()
}

/// The uid the fixture files belong to: the daemon, the registry trust
/// checks and the setup run all act as this test process.
fn uid() -> u32 {
    fs::metadata("/proc/self").expect("/proc/self").uid()
}

/// One built-in launch command reduced to the parts a host registration
/// must not change.
#[derive(Debug, Eq, PartialEq)]
struct Launch {
    program: OsString,
    args: Vec<OsString>,
    envs: Vec<(OsString, Option<OsString>)>,
}

/// The launch command of every built-in source the fixture relies on.
fn launch_of(config: &Path, state: &Path) -> Vec<Launch> {
    let registry = Registry::load(config, uid()).expect("the fixture registry loads");
    let search = std::env::var_os("PATH").expect("PATH is set");
    ["omp", "dsh", "droid"]
        .into_iter()
        .map(|name| {
            let command = launch::command(&registry, name, &search, state, |variable| {
                std::env::var_os(variable)
            })
            .unwrap_or_else(|error| panic!("launch {name}: {error}"));
            Launch {
                program: command.get_program().to_owned(),
                args: command.get_args().map(ToOwned::to_owned).collect(),
                envs: command
                    .get_envs()
                    .map(|(name, value)| (name.to_owned(), value.map(ToOwned::to_owned)))
                    .collect(),
            }
        })
        .collect()
}

#[test]
#[ignore]
fn nested_worker_cannot_spawn_while_the_parent_can() {
    let home = private_dir();
    let config = home.path().join(".omp").join("agent").join("mcp.json");
    let ws = private_dir();
    let home_text = home.path().to_string_lossy().into_owned();
    let config_text = config.to_string_lossy().into_owned();
    let daemon = Daemon::start(
        &["XDG_RUNTIME_DIR", "ACP_PEER_HOST_CONFIG"],
        &[("HOME", &home_text), ("ACP_PEER_HOST_CONFIG", &config_text)],
        &[],
    );

    fs::create_dir_all(config.parent().expect("agent directory")).expect("agent directory created");
    fs::write(
        &config,
        serde_json::json!({"mcpServers": {"acporter": {
            "command": env!("CARGO_BIN_EXE_acporter"),
            "args": ["stdio-bridge"],
        }}})
        .to_string(),
    )
    .expect("host registration written");
    assert!(
        config.is_file(),
        "the omp destination is missing: {}",
        config.display()
    );

    let mut client = daemon.client();
    let reply = ok_of(client.call(spawn(ws.path(), "peer", "bridge"), CALL));
    assert_eq!(reply["answer"], "bridge:4:nested_spawn");
    let worker = handle_of(reply);

    let listed = ok_of(client.call(status(ws.path()), CALL));
    let sessions = listed["sessions"]
        .as_array()
        .expect("the status lists sessions");
    assert_eq!(
        sessions.len(),
        1,
        "only the worker session remains: {sessions:?}"
    );

    let parent = ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL));
    ok_of(client.call(close(ws.path(), &worker), CALL));
    ok_of(client.call(close(ws.path(), &handle_of(parent)), CALL));
}

#[test]
#[ignore]
fn droid_shaped_child_cannot_spawn_or_control_while_the_parent_can() {
    let home = private_dir();
    let config = home.path().join(".factory").join("mcp.json");
    let ws = private_dir();
    let home_text = home.path().to_string_lossy().into_owned();
    let config_text = config.to_string_lossy().into_owned();
    let daemon = Daemon::start(
        &["XDG_RUNTIME_DIR", "ACP_PEER_HOST_CONFIG"],
        &[("HOME", &home_text), ("ACP_PEER_HOST_CONFIG", &config_text)],
        &[],
    );

    fs::create_dir_all(config.parent().expect("factory directory"))
        .expect("factory directory created");
    fs::write(
        &config,
        serde_json::json!({"mcpServers": {"acporter": {
            "type": "stdio",
            "command": env!("CARGO_BIN_EXE_acporter"),
            "args": ["stdio-bridge"],
            "disabled": false,
        }}})
        .to_string(),
    )
    .expect("host registration written");
    assert!(
        config.is_file(),
        "the droid destination is missing: {}",
        config.display()
    );

    let mut client = daemon.client();
    let reply = ok_of(client.call(spawn(ws.path(), "peer", "controls"), CALL));
    let answer = reply["answer"]
        .as_str()
        .expect("the controls turn answers")
        .to_string();
    let fields: Vec<&str> = answer.split('|').collect();
    assert_eq!(fields.len(), 5, "the controls answer is complete: {answer}");
    assert_eq!(
        fields[0], "controls:bridge:4:nested_spawn",
        "the bridge child keeps its spawn refusal: {answer}"
    );
    let worker: u64 = fields[1]
        .parse()
        .unwrap_or_else(|error| panic!("the snapshot carries the worker id: {answer} ({error})"));
    assert_eq!(
        &fields[2..],
        ["nested_control", "nested_control", "nested_control"],
        "the worker cannot control itself: {answer}"
    );

    let listed = ok_of(client.call(status(ws.path()), CALL));
    let sessions = listed["sessions"]
        .as_array()
        .expect("the status lists sessions");
    assert_eq!(
        sessions.len(),
        1,
        "only the worker session remains: {sessions:?}"
    );

    ok_of(client.call(message(ws.path(), worker, "reply parent"), CALL));
    ok_of(client.call(kill(ws.path(), worker), CALL));

    let parent = ok_of(client.call(spawn(ws.path(), "peer", "echo"), CALL));
    ok_of(client.call(close(ws.path(), &handle_of(parent)), CALL));
}

#[test]
#[ignore]
fn host_setup_keeps_source_launch_settings() {
    let report_dir = private_dir();
    let report = report_dir.path().join("peer-report.json");
    let report_text = report.to_string_lossy().into_owned();
    let daemon = Daemon::start(
        &["ACP_PEER_REPORT"],
        &[("ACP_PEER_REPORT", &report_text)],
        &[],
    );
    let ws = private_dir();

    let config = daemon
        .runtime
        .join("xdg")
        .join("acporter")
        .join("config.toml");
    let state = daemon.runtime.join("state");
    let before_bytes = fs::read(&config).expect("the registry reads");
    let before = launch_of(&config, &state);

    let mut client = daemon.client();
    let first = ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    let first_report: Value =
        serde_json::from_slice(&fs::read(&report).expect("the first peer report"))
            .expect("the peer report parses");

    let home = private_dir();
    let mcp = home.path().join(".omp").join("agent").join("mcp.json");
    fs::create_dir_all(mcp.parent().expect("agent directory")).expect("agent directory created");
    fs::write(
        &mcp,
        serde_json::json!({"mcpServers": {"acporter": {
            "command": env!("CARGO_BIN_EXE_acporter"),
            "args": ["stdio-bridge"],
        }}})
        .to_string(),
    )
    .expect("host registration written");
    let mut setup = daemon.command(&["setup", "omp", "--verify"]);
    setup.env("HOME", home.path());
    let output = setup.output().expect("setup omp --verify runs");
    assert!(
        output.status.success(),
        "setup omp --verify failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let after_bytes = fs::read(&config).expect("the registry reads");
    assert_eq!(before_bytes, after_bytes, "setup omp rewrote the registry");
    assert_eq!(
        before,
        launch_of(&config, &state),
        "the launch commands changed"
    );

    let factory = home.path().join(".factory").join("mcp.json");
    fs::create_dir_all(factory.parent().expect("factory directory"))
        .expect("factory directory created");
    fs::write(
        &factory,
        serde_json::json!({"mcpServers": {"acporter": {
            "type": "stdio",
            "command": env!("CARGO_BIN_EXE_acporter"),
            "args": ["stdio-bridge"],
            "disabled": false,
        }}})
        .to_string(),
    )
    .expect("droid registration written");
    let fake = private_dir();
    let droid = fake.path().join("droid");
    fs::write(
        &droid,
        "#!/bin/sh\nprintf 'Connecting to configured MCP servers to check status...\\nSERVER    STATUS     SOURCE  TRANSPORT  TOOLS  PROTOCOL\\nacporter  connected  user    stdio          4  2025-11-25\\n'\n",
    )
    .expect("the fake droid is written");
    fs::set_permissions(&droid, fs::Permissions::from_mode(0o755))
        .expect("the fake droid is executable");
    let mut droid_setup = daemon.command(&["setup", "droid", "--verify"]);
    droid_setup
        .env("HOME", home.path())
        .env("PATH", fake.path());
    let droid_output = droid_setup.output().expect("setup droid --verify runs");
    assert!(
        droid_output.status.success(),
        "setup droid --verify failed: {}",
        String::from_utf8_lossy(&droid_output.stderr)
    );

    let droid_bytes = fs::read(&config).expect("the registry reads");
    assert_eq!(
        before_bytes, droid_bytes,
        "setup droid rewrote the registry"
    );
    assert_eq!(
        before,
        launch_of(&config, &state),
        "the launch commands changed"
    );

    let second = ok_of(client.call(spawn(ws.path(), "peer", "notify"), CALL));
    let second_report: Value =
        serde_json::from_slice(&fs::read(&report).expect("the second peer report"))
            .expect("the peer report parses");
    assert_eq!(first_report, second_report);

    ok_of(client.call(close(ws.path(), &handle_of(first)), CALL));
    ok_of(client.call(close(ws.path(), &handle_of(second)), CALL));
}
