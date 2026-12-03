//! Nested-spawn guard and the stability of source launch settings while a
//! host registration is verified.

mod support;

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use session::launch;
use session::registry::Registry;

use support::{
    Client, Daemon, Reply, agents, agents_in, cgroup_dir, close, hello, kill, message, private_dir,
    spawn, status, unit_name, wait_until,
};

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
    ["omp", "dsh", "droid", "agy"]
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

/// An agy-shaped registration loads the bridge through the host
/// configuration the same way: the broker-owned child keeps its nested
/// denial and the parent keeps spawning.
#[test]
#[ignore]
fn agy_shaped_child_cannot_spawn_while_the_parent_can() {
    let home = private_dir();
    let config = home.path().join(".gemini/config/mcp_config.json");
    let ws = private_dir();
    let home_text = home.path().to_string_lossy().into_owned();
    let config_text = config.to_string_lossy().into_owned();
    let daemon = Daemon::start(
        &["XDG_RUNTIME_DIR", "ACP_PEER_HOST_CONFIG"],
        &[("HOME", &home_text), ("ACP_PEER_HOST_CONFIG", &config_text)],
        &[],
    );

    fs::create_dir_all(config.parent().expect("gemini directory"))
        .expect("gemini directory created");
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
        "the agy destination is missing: {}",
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
        "the agy-shaped bridge child keeps its spawn refusal: {answer}"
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

/// A dsh-shaped registration loads the bridge through the patch row the
/// same way: the broker-owned child keeps its nested denial and the
/// parent keeps spawning.
#[test]
#[ignore]
fn dsh_shaped_child_cannot_spawn_while_the_parent_can() {
    let home = private_dir();
    let config = home.path().join(".dsh/profiles/acp/cordis.patch.yml");
    let ws = private_dir();
    let home_text = home.path().to_string_lossy().into_owned();
    let config_text = config.to_string_lossy().into_owned();
    let daemon = Daemon::start(
        &["XDG_RUNTIME_DIR", "ACP_PEER_HOST_CONFIG"],
        &[("HOME", &home_text), ("ACP_PEER_HOST_CONFIG", &config_text)],
        &[],
    );

    fs::create_dir_all(config.parent().expect("dsh profile directory"))
        .expect("dsh profile directory created");
    fs::write(
        &config,
        format!(
            "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: '{}'\n        args:\n          - stdio-bridge\n",
            env!("CARGO_BIN_EXE_acporter")
        ),
    )
    .expect("host registration written");
    assert!(
        config.is_file(),
        "the dsh destination is missing: {}",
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
        "the dsh-shaped bridge child keeps its spawn refusal: {answer}"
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

/// A droid-shaped registration with exact fleet arguments sends a
/// fleet-scoped spawn from inside a broker-owned worker. The nested gate
/// answers first (`nested_spawn`, not `not_in_fleet`) even though the
/// configured fleet excludes the raw peer source, and the parent's own
/// calls are untouched.
#[test]
#[ignore]
fn droid_shaped_fleet_child_keeps_its_nested_denial() {
    let home = private_dir();
    let config = home.path().join(".factory").join("mcp.json");
    let ws = private_dir();
    let home_text = home.path().to_string_lossy().into_owned();
    let config_text = config.to_string_lossy().into_owned();
    let dir = private_dir();
    let fleet_toml = "
[fleets.review]
description = \"Excludes the nested peer source\"
sources = [\"dsh\"]
";
    let mut daemon = Daemon::launch_with_config(
        &["XDG_RUNTIME_DIR", "ACP_PEER_HOST_CONFIG"],
        &[("HOME", &home_text), ("ACP_PEER_HOST_CONFIG", &config_text)],
        &[],
        &[],
        Some(dir.path()),
        fleet_toml,
    );
    daemon.await_ready();

    fs::create_dir_all(config.parent().expect("factory directory"))
        .expect("factory directory created");
    fs::write(
        &config,
        serde_json::json!({"mcpServers": {"acporter": {
            "type": "stdio",
            "command": env!("CARGO_BIN_EXE_acporter"),
            "args": ["stdio-bridge", "--fleet", "review"],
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
        "the fleet-scoped bridge child keeps its nested refusal: {answer}"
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
    assert!(
        wait_until(CALL, || daemon.state_dirs().is_empty()),
        "the fleet child left state: {:?}",
        daemon.state_dirs()
    );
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

    // The dsh leg: a real dsh profile registers acporter, and the dsh
    // source keeps its launch settings while the registry stays as is.
    let dsh_home = private_dir();
    let dsh_profile = dsh_home.path().join(".dsh/profiles/acp");
    let dsh_dump = Command::new("dsh")
        .args(["--profile", "acp", "--dump-config"])
        .env("HOME", dsh_home.path())
        .env("DSH_HOME", dsh_home.path().join(".dsh"))
        .output()
        .expect("dsh runs");
    assert_eq!(
        dsh_dump.status.code(),
        Some(0),
        "dsh profile bootstrap: {}",
        String::from_utf8_lossy(&dsh_dump.stderr)
    );
    assert!(
        dsh_profile.join("package.json").is_file(),
        "dsh did not create the acp profile"
    );
    fs::write(
        dsh_profile.join("cordis.patch.yml"),
        format!(
            "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: '{}'\n        args:\n          - stdio-bridge\n",
            env!("CARGO_BIN_EXE_acporter")
        ),
    )
    .expect("the dsh registration is written");
    let mut dsh_setup = daemon.command(&["setup", "dsh", "--profile", "acp", "--verify"]);
    dsh_setup.env("HOME", dsh_home.path());
    let dsh_output = dsh_setup.output().expect("setup dsh --verify runs");
    assert!(
        dsh_output.status.success(),
        "setup dsh --verify failed: {}",
        String::from_utf8_lossy(&dsh_output.stderr)
    );
    let dsh_bytes = fs::read(&config).expect("the registry reads");
    assert_eq!(before_bytes, dsh_bytes, "setup dsh rewrote the registry");
    assert_eq!(
        before,
        launch_of(&config, &state),
        "the launch commands changed"
    );

    // The agy leg: the real agy registers acporter, and the built-in agy
    // source keeps its launch settings while the registry stays as is.
    let agy_home = private_dir();
    let agy_added = Command::new("agy")
        .args([
            "mcp",
            "add",
            "acporter",
            env!("CARGO_BIN_EXE_acporter"),
            "stdio-bridge",
        ])
        .env("HOME", agy_home.path())
        .output()
        .expect("agy mcp add runs");
    assert_eq!(
        agy_added.status.code(),
        Some(0),
        "agy mcp add: {}",
        String::from_utf8_lossy(&agy_added.stderr)
    );
    let agy_config = agy_home.path().join(".gemini/config/mcp_config.json");
    assert!(
        agy_config.is_file(),
        "the agy destination is missing: {}",
        agy_config.display()
    );
    let mut agy_setup = daemon.command(&["setup", "agy", "--verify"]);
    agy_setup.env("HOME", agy_home.path());
    let agy_output = agy_setup.output().expect("setup agy --verify runs");
    assert!(
        agy_output.status.success(),
        "setup agy --verify failed: {}",
        String::from_utf8_lossy(&agy_output.stderr)
    );
    let agy_bytes = fs::read(&config).expect("the registry reads");
    assert_eq!(before_bytes, agy_bytes, "setup agy rewrote the registry");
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

/// The text after `tag` up to the end of its line. The helper runs under
/// libtest, which prints the test's own output inline, so the marker sits
/// inside a line instead of at its start.
fn after_tag(text: &str, tag: &str) -> String {
    let start = text
        .find(tag)
        .unwrap_or_else(|| panic!("the marker {tag} is missing from: {text}"));
    let rest = &text[start + tag.len()..];
    let end = rest.find('\n').unwrap_or(rest.len());
    rest[..end].trim().to_owned()
}

/// The nested speaker of `a_nested_worker_may_list_the_catalog`: re-executed
/// with this exact filter, it waits until it runs inside the worker's
/// control group, proves the daemon read the connection as a nested one,
/// lists the catalog on the daemon socket, and prints both answers.
#[test]
#[ignore]
fn nested_catalog_helper() {
    let Ok(socket) = std::env::var("ACP_TEST_NESTED_SOCKET") else {
        return;
    };
    let unit = std::env::var("ACP_TEST_NESTED_UNIT").expect("the worker unit name is known");
    let cwd = std::env::var("ACP_TEST_NESTED_CWD").expect("the workspace is known");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let group = fs::read_to_string("/proc/self/cgroup").expect("/proc/self/cgroup");
        if group.contains(&unit) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the helper never joined a worker control group: {group}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let mut client = Client::raw(Path::new(&socket)).expect("the socket accepts the helper");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(reply.contains("\"ok\""), "the hello failed: {reply}");

    // A spawn from inside the worker is refused. The refusal is the
    // observable proof that the daemon read this connection as a nested one:
    // a top-level connection to the same socket answers with a different
    // error and starts a worker.
    let probe = serde_json::json!({
        "id": 1,
        "op": "spawn",
        "cwd": cwd,
        "source": "nested-probe",
        "prompt": "reply ok",
    });
    client.send_raw(format!("{probe}\n").as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the spawn refusal arrives");
    let frame: Value = serde_json::from_str(reply.trim()).expect("the refusal is JSON");
    let code = frame["error"]["code"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert_eq!(
        code, "nested_spawn",
        "the connection is not nested: {reply}"
    );
    println!("NESTED_SPAWN {code}");

    client.send_raw(format!("{}\n", agents()).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the catalog reply arrives");
    let frame: Value = serde_json::from_str(reply.trim()).expect("the catalog reply is JSON");
    assert!(
        frame.get("ok").is_some(),
        "the catalog request was refused: {reply}"
    );
    println!("NESTED_AGENTS {}", frame["ok"]);
}

/// A process inside a live worker's control group is a nested connection,
/// and the daemon still answers its `agents` request with the catalog.
#[test]
#[ignore]
fn a_nested_worker_may_list_the_catalog() {
    let ws = private_dir();
    let daemon = Daemon::start(&[], &[], &[]);
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "reply ok"), CALL));
    let mut worker = String::new();
    assert!(
        wait_until(CALL, || {
            if let Some(dir) = daemon.state_dirs().first() {
                worker.clone_from(dir);
                true
            } else {
                false
            }
        }),
        "the worker state directory never appeared"
    );
    let unit = unit_name(&worker);
    // The spawn reply arrives after the first turn, and the worker registers
    // its control group before that turn runs, so the daemon reads a process
    // in that group as nested already.
    let cgroup = cgroup_dir(&unit).expect("the worker cgroup is known");
    let listed = ok_of(client.call(agents(), CALL));

    let exe = std::env::current_exe().expect("the test binary is known");
    let mut command = Command::new(exe);
    command
        .args([
            "nested_catalog_helper",
            "--exact",
            "--ignored",
            "--test-threads=1",
            "--nocapture",
        ])
        .env("ACP_TEST_NESTED_SOCKET", &daemon.socket)
        .env("ACP_TEST_NESTED_UNIT", &unit)
        .env("ACP_TEST_NESTED_CWD", ws.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = command.spawn().expect("the nested helper starts");
    let procs = cgroup.join("cgroup.procs");
    fs::write(&procs, format!("{}\n", child.id()))
        .expect("the helper joins the worker control group");
    let output = child
        .wait_with_output()
        .expect("the nested helper finishes");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "the nested helper failed ({}): {stdout}\n{stderr}",
        output.status
    );
    assert_eq!(
        after_tag(&stdout, "NESTED_SPAWN "),
        "nested_spawn",
        "the daemon did not read the connection as nested: {stdout}\n{stderr}"
    );
    let reply: Value =
        serde_json::from_str(&after_tag(&stdout, "NESTED_AGENTS ")).expect("the reply is JSON");
    assert_eq!(reply, listed, "the nested worker sees the same catalog");

    ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL));
}

/// The nested speaker of `a_nested_worker_keeps_its_denial_for_fleet_spawns`:
/// re-executed with this exact filter, it joins the worker control group,
/// sends a fleet-scoped spawn and a fleet-scoped catalog listing from
/// inside the worker, and prints both answers.
#[test]
#[ignore]
fn nested_fleet_helper() {
    let Ok(socket) = std::env::var("ACP_TEST_NESTED_SOCKET") else {
        return;
    };
    let unit = std::env::var("ACP_TEST_NESTED_UNIT").expect("the worker unit name is known");
    let cwd = std::env::var("ACP_TEST_NESTED_CWD").expect("the workspace is known");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let group = fs::read_to_string("/proc/self/cgroup").expect("/proc/self/cgroup");
        if group.contains(&unit) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the helper never joined a worker control group: {group}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let mut client = Client::raw(Path::new(&socket)).expect("the socket accepts the helper");
    client.send_raw(format!("{}\n", hello()).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the hello reply arrives");
    assert!(reply.contains("\"ok\""), "the hello failed: {reply}");

    // A fleet-scoped spawn from inside the worker is still refused as a
    // nested spawn: the nested gate answers before any fleet is read. The
    // source is fleet-admitted, so the nested gate is the only denial.
    let probe = serde_json::json!({
        "id": 1,
        "op": "spawn",
        "cwd": cwd,
        "source": "peer",
        "fleet": "review",
        "prompt": "reply ok",
    });
    client.send_raw(format!("{probe}\n").as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the spawn refusal arrives");
    let frame: Value = serde_json::from_str(reply.trim()).expect("the refusal is JSON");
    let code = frame["error"]["code"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert_eq!(
        code, "nested_spawn",
        "the refusal is not the nested one: {reply}"
    );
    println!("NESTED_FLEET_SPAWN {code}");

    // A fleet-scoped catalog listing stays allowed for nested callers.
    client.send_raw(format!("{}\n", agents_in("review")).as_bytes());
    let reply = client
        .read_line(Duration::from_secs(5))
        .expect("the catalog reply arrives");
    let frame: Value = serde_json::from_str(reply.trim()).expect("the catalog reply is JSON");
    assert!(
        frame.get("ok").is_some(),
        "the fleet catalog request was refused: {reply}"
    );
    println!("NESTED_FLEET_AGENTS {}", frame["ok"]);
}

/// A fleet-scoped spawn from inside a broker-owned worker keeps its
/// `nested_spawn` denial without changing state, while the parent spawns
/// under the same fleet.
#[test]
#[ignore]
fn a_nested_worker_keeps_its_denial_for_fleet_spawns() {
    let ws = private_dir();
    let dir = private_dir();
    let nested_toml = "
[fleets.review]
description = \"Nested fleet\"
sources = [\"peer\"]
";
    let mut daemon = Daemon::launch_with_config(&[], &[], &[], &[], Some(dir.path()), nested_toml);
    daemon.await_ready();
    let mut client = daemon.client();
    let spawned = ok_of(client.call(spawn(ws.path(), "peer", "reply ok"), CALL));
    let mut worker = String::new();
    assert!(
        wait_until(CALL, || {
            if let Some(dir) = daemon.state_dirs().first() {
                worker.clone_from(dir);
                true
            } else {
                false
            }
        }),
        "the worker state directory never appeared"
    );
    let unit = unit_name(&worker);
    let cgroup = cgroup_dir(&unit).expect("the worker cgroup is known");
    let parent_catalog = ok_of(client.call(agents_in("review"), CALL));

    let exe = std::env::current_exe().expect("the test binary is known");
    let mut command = Command::new(exe);
    command
        .args([
            "nested_fleet_helper",
            "--exact",
            "--ignored",
            "--test-threads=1",
            "--nocapture",
        ])
        .env("ACP_TEST_NESTED_SOCKET", &daemon.socket)
        .env("ACP_TEST_NESTED_UNIT", &unit)
        .env("ACP_TEST_NESTED_CWD", ws.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = command.spawn().expect("the nested helper starts");
    let procs = cgroup.join("cgroup.procs");
    fs::write(&procs, format!("{}\n", child.id()))
        .expect("the helper joins the worker control group");
    let output = child
        .wait_with_output()
        .expect("the nested helper finishes");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "the nested helper failed ({}): {stdout}\n{stderr}",
        output.status
    );
    assert_eq!(
        after_tag(&stdout, "NESTED_FLEET_SPAWN "),
        "nested_spawn",
        "the daemon did not read the connection as nested: {stdout}\n{stderr}"
    );
    let reply: Value = serde_json::from_str(&after_tag(&stdout, "NESTED_FLEET_AGENTS "))
        .expect("the reply is JSON");
    assert_eq!(
        reply, parent_catalog,
        "the nested worker sees the same fleet catalog"
    );
    assert_eq!(
        daemon.state_dirs(),
        vec![worker.clone()],
        "the denied fleet spawn left no extra state"
    );

    let mut parent = spawn(ws.path(), "peer", "echo");
    parent["fleet"] = serde_json::json!("review");
    let fleet_spawn = ok_of(client.call(parent, CALL));
    assert_eq!(fleet_spawn["stopReason"], "end_turn", "{fleet_spawn}");
    ok_of(client.call(close(ws.path(), &handle_of(spawned)), CALL));
    ok_of(client.call(close(ws.path(), &handle_of(fleet_spawn)), CALL));
    assert!(
        wait_until(Duration::from_secs(10), || daemon.state_dirs().is_empty()),
        "the fleet spawns left state: {:?}",
        daemon.state_dirs()
    );
}
